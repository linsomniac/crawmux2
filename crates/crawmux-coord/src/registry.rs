//! The Coordinator's in-memory **Registry** (spec §5.2): the authoritative map
//! `(host_id, instance_id) → InstanceRecord`, plus short-lived **reservations** bound to
//! a host control connection.
//!
//! This module is pure and synchronous — every method takes `now` (ms since the Unix
//! epoch) so reservation expiry is testable without a real clock; the async HostHandler
//! ([`crate::handlers`]) holds it behind a `Mutex` and stamps `now` from the
//! Coordinator's own wall clock (§79 clock domain). The SQLite Store (M4 line 72) loads
//! persisted records/metadata into this map at startup; durable persistence + the full
//! liveness/attention/clock fields are the following M4 items, so this record carries
//! only what `Register`/`StatusUpdate` and operator edits produce so far.

use std::collections::BTreeMap;

use crawmux_core::ids::InstanceId;
use crawmux_core::status::{Status, StatusSummary};
use crawmux_core::wire::{ArgvRepr, AttachEndpoint, ExitReason, HostId};

/// A unique id assigned to each accepted `HOST_COORD` control connection, so a
/// reservation/registration can be bound to *the connection that owns it* — the basis
/// for the late-`Register` re-check (§5.2 COMP-r7) and reservation release on EOF.
pub type ConnId = u64;

/// The Registry key (§5.2): `(host_id, instance_id)`.
pub type InstanceKey = (HostId, InstanceId);

/// Which editable metadata field values the Coordinator currently holds, with their
/// **provenance** — an operator edit (via `VIEWER_COORD`, M4 line 77) takes precedence
/// over a host `Register` (D17), and is pushed back to the host as `ApplyMetadata` so a
/// host re-register cannot clobber a rename.
#[derive(Debug, Clone, Default)]
struct EditableMeta {
    name: String,
    /// `true` once an operator `SetName` set `name` — then a host `Register` must not
    /// overwrite it (D17).
    name_operator_set: bool,
    description: String,
    description_operator_set: bool,
}

/// A short-lived id reservation (§5.2): bound to the control connection that made it,
/// with a bounded TTL generous enough to cover spawn. A reserved-but-unregistered id
/// collides like a live one until it expires.
#[derive(Debug, Clone, Copy)]
struct Reservation {
    conn: ConnId,
    /// Absolute expiry, ms since the Unix epoch (`reserved_at + reserve_id_ttl`).
    expires_at: u64,
}

impl Reservation {
    fn is_active(&self, now: u64) -> bool {
        now < self.expires_at
    }
}

/// The authoritative per-instance record (§5.2). Editable metadata (`name`/
/// `description`) carries provenance for D17 precedence; `note`/`manual_label` are
/// Coordinator-owned (operator-only, never host-set). Liveness/attention/full clock
/// fields land with M4 lines 76/78/79.
#[derive(Debug, Clone)]
pub struct InstanceRecord {
    pub host_id: HostId,
    pub instance_id: InstanceId,
    /// The control connection that currently owns this registration (for the
    /// late-`Register` re-check and EOF handling).
    conn: ConnId,

    // --- from `Register` ---
    pub host_label: String,
    pub program: String,
    pub argv_repr: ArgvRepr,
    pub cwd: String,
    pub host_pid: u32,
    /// Host-authored start time (ms since epoch) — **diagnostic only** per §79; the
    /// dashboard orders by the Coordinator-stamped [`Self::first_seen`].
    pub started_at: u64,
    pub attach_endpoint: AttachEndpoint,

    // --- editable metadata (D17 precedence) ---
    meta: EditableMeta,
    /// Operator-only note (Coordinator-owned; never host-set), M4 line 77.
    pub note: Option<String>,
    /// Operator-only manual status label (the only non-Claude status affordance, §8.5),
    /// M4 line 77.
    pub manual_label: Option<String>,

    // --- status (from `StatusUpdate`) ---
    pub status: Status,
    pub status_summary: Option<StatusSummary>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<ExitReason>,

    // --- Coordinator-stamped clock (§79; display/ordering rules formalized at line 79) ---
    /// When the Coordinator first registered this instance (its own wall clock).
    pub first_seen: u64,
    /// When the Coordinator last received any message for it (its own wall clock).
    pub last_seen: u64,
}

impl InstanceRecord {
    /// The effective display name (operator edit if set, else the host's).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.meta.name
    }

    /// The effective display description.
    #[must_use]
    pub fn description(&self) -> &str {
        &self.meta.description
    }
}

/// Fields the host supplies on `Register` (the wire `HostToCoord::Register` minus the
/// key), passed to [`Registry::register`].
#[derive(Debug, Clone)]
pub struct RegisterFields {
    pub host_label: String,
    pub name: String,
    pub description: String,
    pub host_pid: u32,
    pub program: String,
    pub argv_repr: ArgvRepr,
    pub cwd: String,
    pub started_at: u64,
    pub attach_endpoint: AttachEndpoint,
}

/// The status fields a host `StatusUpdate` carries (the wire body minus the key +
/// host-authored `activity_at`), passed to [`Registry::apply_status`].
#[derive(Debug, Clone)]
pub struct StatusFields {
    pub status: Status,
    pub status_summary: Option<StatusSummary>,
    /// Carried on `EXITED` (§9.1); `None` leaves a previously-set exit code intact.
    pub exit_code: Option<i32>,
    pub exit_reason: Option<ExitReason>,
}

/// Metadata the host must adopt because the Coordinator's operator-set value (D17) won
/// over what the host sent on `Register`. Pushed to the host as
/// `CoordToHost::ApplyMetadata`; `None` fields mean "no override — keep yours".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataPush {
    pub name: Option<String>,
    pub description: Option<String>,
}

impl MetadataPush {
    fn is_empty(&self) -> bool {
        self.name.is_none() && self.description.is_none()
    }
}

/// The outcome of [`Registry::reserve_id`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReserveOutcome {
    /// Reserved (or refreshed by the same connection).
    Reserved,
    /// The id is taken (registered, or actively reserved by another connection) — the
    /// host must resample a fresh `instance_id`.
    Collision,
}

/// The outcome of [`Registry::register`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegisterOutcome {
    /// Accepted — a fresh registration, a promotion of this connection's reservation, or
    /// a re-establish of a lapsed-but-uncontested id (§5.2 COMP-r7). If `apply_metadata`
    /// is `Some`, an operator edit (D17) overrode the host's submitted value(s) and the
    /// host must adopt them.
    Accepted {
        apply_metadata: Option<MetadataPush>,
    },
    /// id collision — `(host_id, instance_id)` is registered, or actively reserved, by a
    /// **different** connection (§5.2). The host runs full child teardown then fails
    /// startup (M4 line 80).
    Collision,
}

/// The authoritative directory of instances + reservations (§5.2).
#[derive(Debug, Default)]
pub struct Registry {
    instances: BTreeMap<InstanceKey, InstanceRecord>,
    reservations: BTreeMap<InstanceKey, Reservation>,
}

impl Registry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The number of registered instances (advertised in a `HelloAck`, §9).
    #[must_use]
    pub fn live_instance_count(&self) -> u32 {
        self.instances.len() as u32
    }

    /// Whether the Registry is **quiescent** for idle-shutdown (§5.3/§14): no instance of
    /// any lifecycle (active or `lingering`) and no still-*active* reservation. An
    /// expired-but-not-yet-reclaimed reservation does not count as busy (a host that
    /// never registered). `now` is the Coordinator wall clock (§79).
    #[must_use]
    pub fn is_quiescent(&self, now: u64) -> bool {
        self.instances.is_empty() && self.reservations.values().all(|r| !r.is_active(now))
    }

    /// Whether `(host_id, instance_id)` is registered.
    #[must_use]
    pub fn is_registered(&self, key: &InstanceKey) -> bool {
        self.instances.contains_key(key)
    }

    /// Look up a registered instance.
    #[must_use]
    pub fn get(&self, key: &InstanceKey) -> Option<&InstanceRecord> {
        self.instances.get(key)
    }

    /// Pre-spawn id reservation (§4.4 step 3 / §5.2). A reservation collides with a live
    /// id or another connection's **active** reservation; the same connection may refresh
    /// its own, and an **expired** reservation by anyone is reclaimable.
    pub fn reserve_id(
        &mut self,
        key: &InstanceKey,
        conn: ConnId,
        now: u64,
        ttl_ms: u64,
    ) -> ReserveOutcome {
        if self.instances.contains_key(key) {
            return ReserveOutcome::Collision;
        }
        if let Some(existing) = self.reservations.get(key) {
            if existing.conn != conn && existing.is_active(now) {
                return ReserveOutcome::Collision;
            }
        }
        self.reservations.insert(
            key.clone(),
            Reservation {
                conn,
                expires_at: now.saturating_add(ttl_ms),
            },
        );
        ReserveOutcome::Reserved
    }

    /// Promote a reservation into a full registration, or re-establish a lapsed-but-
    /// uncontested id (§5.2 COMP-r7). Accept when the id is owned by `conn` or otherwise
    /// **free** (no registration and no *active* reservation by a different connection);
    /// reject as a collision only when a **different** connection registered or actively
    /// reserved it. On accept, D17 metadata precedence is applied: an operator-set
    /// `name`/`description` is kept and returned as an [`MetadataPush`] for the host.
    pub fn register(
        &mut self,
        key: &InstanceKey,
        conn: ConnId,
        fields: RegisterFields,
        now: u64,
    ) -> RegisterOutcome {
        // 1) An existing registration: idempotent re-establish iff it is ours.
        if let Some(existing) = self.instances.get(key) {
            if existing.conn != conn {
                return RegisterOutcome::Collision;
            }
        } else if let Some(resv) = self.reservations.get(key) {
            // 2) No registration, but a reservation exists: a *different* connection's
            //    **active** reservation blocks us; ours (or any **expired** one) does not
            //    — the late-`Register` re-check (the lapsed reservation wasn't re-taken).
            if resv.conn != conn && resv.is_active(now) {
                return RegisterOutcome::Collision;
            }
        }

        // Accepted. The reservation (if any) is consumed.
        self.reservations.remove(key);

        let existing = self.instances.remove(key);
        // Preserve operator-set metadata (D17) across a re-establish / fresh register;
        // a fresh record starts from the host's values with host provenance.
        let mut meta = existing
            .as_ref()
            .map_or_else(EditableMeta::default, |r| r.meta.clone());
        let mut push = MetadataPush {
            name: None,
            description: None,
        };
        if meta.name_operator_set {
            // Operator wins; tell the host to adopt it if it differs from what it sent.
            if fields.name != meta.name {
                push.name = Some(meta.name.clone());
            }
        } else {
            meta.name = fields.name.clone();
        }
        if meta.description_operator_set {
            if fields.description != meta.description {
                push.description = Some(meta.description.clone());
            }
        } else {
            meta.description = fields.description.clone();
        }

        let first_seen = existing.as_ref().map_or(now, |r| r.first_seen);
        let record = InstanceRecord {
            host_id: key.0,
            instance_id: key.1.clone(),
            conn,
            host_label: fields.host_label,
            program: fields.program,
            argv_repr: fields.argv_repr,
            cwd: fields.cwd,
            host_pid: fields.host_pid,
            started_at: fields.started_at,
            attach_endpoint: fields.attach_endpoint,
            meta,
            note: existing.as_ref().and_then(|r| r.note.clone()),
            manual_label: existing.as_ref().and_then(|r| r.manual_label.clone()),
            status: existing.as_ref().map_or(Status::Starting, |r| r.status),
            status_summary: existing.as_ref().and_then(|r| r.status_summary.clone()),
            exit_code: existing.as_ref().and_then(|r| r.exit_code),
            exit_reason: existing.as_ref().and_then(|r| r.exit_reason),
            first_seen,
            last_seen: now,
        };
        self.instances.insert(key.clone(), record);

        RegisterOutcome::Accepted {
            apply_metadata: if push.is_empty() { None } else { Some(push) },
        }
    }

    /// Apply a host `StatusUpdate` to the record (§9.1). Coordinator-stamps `last_seen`
    /// from `now`; the host's `activity_at` is diagnostic only (§79). No-op for an
    /// unknown id (a status for a never-registered/deregistered instance is dropped).
    /// `conn` must be the connection that **owns** the registration (§5.2/§13): because a
    /// `host_id` is shared by every instance on a machine (§10), keying by
    /// `(host_id, instance_id)` alone would let one host connection mutate another's live
    /// record. A status from a non-owning (or unknown) connection is dropped.
    pub fn apply_status(
        &mut self,
        key: &InstanceKey,
        conn: ConnId,
        fields: StatusFields,
        now: u64,
    ) {
        if let Some(rec) = self.instances.get_mut(key) {
            if rec.conn != conn {
                return; // not this connection's record
            }
            rec.status = fields.status;
            rec.status_summary = fields.status_summary;
            // A `None` exit field does not clear a previously-set one (EXITED is terminal
            // per §5.5/§8, so a later running-status update never legitimately reverts it).
            if fields.exit_code.is_some() {
                rec.exit_code = fields.exit_code;
            }
            if fields.exit_reason.is_some() {
                rec.exit_reason = fields.exit_reason;
            }
            rec.last_seen = now;
        }
    }

    /// Record liveness contact (a `Heartbeat`) — stamps `last_seen` (§5.5 stale
    /// detection is M4 line 76). Only the **owning** connection (`conn`) may touch the
    /// record; an unknown/foreign id is a no-op.
    pub fn touch(&mut self, key: &InstanceKey, conn: ConnId, now: u64) {
        if let Some(rec) = self.instances.get_mut(key) {
            if rec.conn == conn {
                rec.last_seen = now;
            }
        }
    }

    /// Operator metadata edit (D17) from a `VIEWER_COORD` request (M4 line 77). Sets the
    /// field **and** marks it operator-owned so a later host `Register` cannot clobber it.
    /// Returns whether the instance existed.
    pub fn set_operator_name(&mut self, key: &InstanceKey, name: String) -> bool {
        if let Some(rec) = self.instances.get_mut(key) {
            rec.meta.name = name;
            rec.meta.name_operator_set = true;
            true
        } else {
            false
        }
    }

    /// Operator description edit (D17), as [`Self::set_operator_name`].
    pub fn set_operator_description(&mut self, key: &InstanceKey, description: String) -> bool {
        if let Some(rec) = self.instances.get_mut(key) {
            rec.meta.description = description;
            rec.meta.description_operator_set = true;
            true
        } else {
            false
        }
    }

    /// Remove a registration outright (a host `Deregister`). Only the **owning**
    /// connection (`conn`) may deregister — a different connection sharing the `host_id`
    /// cannot drop this instance's record (§5.2/§13). Returns the removed record, or
    /// `None` if it was absent or owned by another connection.
    pub fn deregister(&mut self, key: &InstanceKey, conn: ConnId) -> Option<InstanceRecord> {
        match self.instances.get(key) {
            Some(rec) if rec.conn == conn => self.instances.remove(key),
            _ => None,
        }
    }

    /// Release everything a control connection owns when it ends (EOF/abort, §5.2): drop
    /// its still-unpromoted **reservations** so a reserved-but-spawn-aborted id frees
    /// immediately. Registrations owned by the connection are NOT removed here — a clean
    /// EOF of a *registered* host is the liveness/deregister path (M4 line 76, with the
    /// §5.5 restart grace), not a reservation release.
    pub fn release_connection(&mut self, conn: ConnId) {
        self.reservations.retain(|_, resv| resv.conn != conn);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> InstanceKey {
        let iid = InstanceId::parse("ABCDEFGH").unwrap();
        // Distinct host ids per `n` so keys differ when needed.
        let host = HostId::from_uuid(uuid::Uuid::from_u128(u128::from(n)));
        (host, iid)
    }

    fn fields(name: &str) -> RegisterFields {
        RegisterFields {
            host_label: "laptop".into(),
            name: name.into(),
            description: "desc".into(),
            host_pid: 4242,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 1,
            },
            cwd: "/home/u/proj".into(),
            started_at: 1_700_000_000_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
        }
    }

    const TTL: u64 = 30_000;

    #[test]
    fn is_quiescent_only_when_no_instances_and_no_active_reservation() {
        let mut r = Registry::new();
        let k = key(1);
        // Empty registry → quiescent (the idle-shutdown "no instances AND no viewers"
        // registry half, §5.3/§14).
        assert!(r.is_quiescent(1_000), "an empty registry is quiescent");

        // An active reservation (a host mid-spawn) is busy.
        r.reserve_id(&k, 1, 1_000, TTL); // expires at 1_000 + 30_000
        assert!(
            !r.is_quiescent(2_000),
            "an active reservation must not be quiescent (host mid-spawn)"
        );
        // Once the reservation lapses (now >= expiry) and nothing registered, quiescent.
        assert!(
            r.is_quiescent(1_000 + TTL),
            "an expired reservation does not keep it busy"
        );

        // A registered instance is busy regardless of reservations.
        r.register(&k, 1, fields("build"), 1_500);
        assert!(
            !r.is_quiescent(1_000 + TTL),
            "a registered instance must not be quiescent"
        );
        // A lingering (EXITED-not-dismissed) instance is still a record → still busy.
        r.apply_status(
            &k,
            1,
            StatusFields {
                status: Status::Exited,
                status_summary: None,
                exit_code: Some(0),
                exit_reason: None,
            },
            2_000,
        );
        assert!(
            !r.is_quiescent(2_000),
            "a lingering EXITED instance keeps the Coordinator busy"
        );

        // Dropping the registration leaves it quiescent again.
        r.deregister(&k, 1);
        assert!(r.is_quiescent(2_000), "deregistered → quiescent");
    }

    #[test]
    fn reserve_then_register_promotes() {
        let mut r = Registry::new();
        let k = key(1);
        assert_eq!(r.reserve_id(&k, 1, 1000, TTL), ReserveOutcome::Reserved);
        // A different connection cannot reserve the same id while active.
        assert_eq!(r.reserve_id(&k, 2, 1000, TTL), ReserveOutcome::Collision);
        // The owning connection promotes it.
        assert_eq!(
            r.register(&k, 1, fields("build"), 2000),
            RegisterOutcome::Accepted {
                apply_metadata: None
            }
        );
        assert!(r.is_registered(&k));
        assert_eq!(r.live_instance_count(), 1);
        assert_eq!(r.get(&k).unwrap().name(), "build");
        assert_eq!(r.get(&k).unwrap().first_seen, 2000);
    }

    #[test]
    fn register_without_a_reservation_is_accepted_when_free() {
        // A host whose reservation never existed (or was cleaned) registers a free id.
        let mut r = Registry::new();
        let k = key(1);
        assert!(matches!(
            r.register(&k, 1, fields("x"), 5000),
            RegisterOutcome::Accepted { .. }
        ));
    }

    #[test]
    fn a_registered_id_collides_for_a_different_connection() {
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("a"), 1000);
        // A different connection trying to register the same id → collision.
        assert_eq!(
            r.register(&k, 2, fields("b"), 1100),
            RegisterOutcome::Collision
        );
        // The same connection re-establishing is accepted (idempotent reconnect).
        assert!(matches!(
            r.register(&k, 1, fields("a"), 1200),
            RegisterOutcome::Accepted { .. }
        ));
        // A reserve for a registered id collides (resample).
        assert_eq!(r.reserve_id(&k, 3, 1300, TTL), ReserveOutcome::Collision);
    }

    #[test]
    fn late_register_after_lapsed_reservation_re_establishes_when_free() {
        // COMP-r7: reservation TTL lapsed, the id was NOT re-taken → accept.
        let mut r = Registry::new();
        let k = key(1);
        r.reserve_id(&k, 1, 1000, TTL); // expires at 31000
        let late = 1000 + TTL + 1; // past expiry
        assert!(matches!(
            r.register(&k, 1, fields("late"), late),
            RegisterOutcome::Accepted { .. }
        ));
        assert!(r.is_registered(&k));
    }

    #[test]
    fn late_register_rejects_when_re_reserved_by_a_different_connection() {
        // COMP-r7: reservation lapsed, then a DIFFERENT connection re-reserved the id →
        // the late Register is a collision.
        let mut r = Registry::new();
        let k = key(1);
        r.reserve_id(&k, 1, 1000, TTL); // conn 1, expires 31000
        let after_lapse = 1000 + TTL + 1;
        // conn 2 re-reserves the now-free id.
        assert_eq!(
            r.reserve_id(&k, 2, after_lapse, TTL),
            ReserveOutcome::Reserved
        );
        // conn 1's late Register now collides (conn 2 holds an active reservation).
        assert_eq!(
            r.register(&k, 1, fields("late"), after_lapse + 1),
            RegisterOutcome::Collision
        );
    }

    #[test]
    fn an_expired_reservation_is_reclaimable_by_a_new_connection() {
        let mut r = Registry::new();
        let k = key(1);
        r.reserve_id(&k, 1, 1000, TTL);
        let after = 1000 + TTL + 1;
        // A different connection reserves the lapsed id — fine.
        assert_eq!(r.reserve_id(&k, 2, after, TTL), ReserveOutcome::Reserved);
        assert!(matches!(
            r.register(&k, 2, fields("y"), after + 1),
            RegisterOutcome::Accepted { .. }
        ));
    }

    #[test]
    fn operator_metadata_precedence_pushes_apply_metadata_on_re_register() {
        // D17: an operator rename wins over a host re-register, and the host is told to
        // adopt it via ApplyMetadata.
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("host-name"), 1000);
        assert!(r.set_operator_name(&k, "operator-name".into()));
        // The host re-registers (e.g. after a Coordinator restart) with its OWN name.
        let outcome = r.register(&k, 1, fields("host-name"), 2000);
        match outcome {
            RegisterOutcome::Accepted {
                apply_metadata: Some(push),
            } => {
                assert_eq!(push.name.as_deref(), Some("operator-name"));
                assert_eq!(push.description, None);
            }
            other => panic!("expected an ApplyMetadata push, got {other:?}"),
        }
        // The registry kept the operator value, not the host's.
        assert_eq!(r.get(&k).unwrap().name(), "operator-name");
    }

    #[test]
    fn no_apply_metadata_when_host_already_matches_the_operator_value() {
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("n"), 1000);
        r.set_operator_name(&k, "agreed".into());
        // Host re-registers with the SAME name the operator set → no push needed.
        let outcome = r.register(&k, 1, fields("agreed"), 2000);
        assert_eq!(
            outcome,
            RegisterOutcome::Accepted {
                apply_metadata: None
            }
        );
    }

    #[test]
    fn release_connection_drops_only_that_connections_reservations() {
        let mut r = Registry::new();
        let (k1, k2) = (key(1), key(2));
        r.reserve_id(&k1, 1, 1000, TTL);
        r.reserve_id(&k2, 2, 1000, TTL);
        r.register(&k2, 2, fields("kept"), 1100); // k2 promoted to a registration
        r.release_connection(1); // conn 1's reservation goes
        r.release_connection(2); // conn 2 had no remaining reservation (it was promoted)
                                 // conn 1's id is now free to reserve by anyone.
        assert_eq!(r.reserve_id(&k1, 9, 2000, TTL), ReserveOutcome::Reserved);
        // The registration survives a connection release (deregister-on-EOF is line 76).
        assert!(r.is_registered(&k2));
    }

    #[test]
    fn apply_status_and_deregister() {
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("n"), 1000);
        r.apply_status(
            &k,
            1,
            StatusFields {
                status: Status::Exited,
                status_summary: Some(StatusSummary::Exited),
                exit_code: Some(3),
                exit_reason: Some(ExitReason::NonzeroExit),
            },
            1500,
        );
        let rec = r.get(&k).unwrap();
        assert_eq!(rec.status, Status::Exited);
        assert_eq!(rec.exit_code, Some(3));
        assert_eq!(rec.last_seen, 1500);
        // A status for an unknown id is dropped, not panicking.
        r.apply_status(
            &key(7),
            1,
            StatusFields {
                status: Status::Working,
                status_summary: None,
                exit_code: None,
                exit_reason: None,
            },
            1600,
        );
        // Deregister removes it.
        assert!(r.deregister(&k, 1).is_some());
        assert!(!r.is_registered(&k));
        assert_eq!(r.live_instance_count(), 0);
    }

    #[test]
    fn per_instance_ops_are_connection_owned() {
        // §5.2/§13: a host_id is shared across all of a machine's instances, so a
        // DIFFERENT connection (same host_id) must not mutate or drop another
        // connection's live record by key alone.
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("n"), 1000); // owned by conn 1
        let before = r.get(&k).unwrap().last_seen;

        // conn 2 tries to mutate / heartbeat / deregister conn 1's record → all no-ops.
        r.apply_status(
            &k,
            2,
            StatusFields {
                status: Status::Exited,
                status_summary: None,
                exit_code: Some(9),
                exit_reason: None,
            },
            2000,
        );
        r.touch(&k, 2, 2000);
        assert!(
            r.deregister(&k, 2).is_none(),
            "a foreign conn cannot deregister"
        );
        let rec = r.get(&k).expect("record survives foreign tampering");
        assert_eq!(
            rec.status,
            Status::Starting,
            "foreign apply_status was ignored"
        );
        assert_eq!(rec.exit_code, None);
        assert_eq!(rec.last_seen, before, "foreign touch was ignored");

        // The OWNING connection still controls it.
        r.touch(&k, 1, 3000);
        assert_eq!(r.get(&k).unwrap().last_seen, 3000);
        assert!(r.deregister(&k, 1).is_some());
    }
}
