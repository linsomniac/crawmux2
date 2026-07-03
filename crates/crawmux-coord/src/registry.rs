//! The Coordinator's in-memory **Registry** (spec §5.2): the authoritative map
//! `(host_id, instance_id) → InstanceRecord`, plus short-lived **reservations** bound to
//! a host control connection.
//!
//! This module is pure and synchronous — every method takes `now` (ms since the Unix
//! epoch) so reservation expiry is testable without a real clock; the async HostHandler
//! ([`crate::handlers`]) holds it behind a `Mutex` and stamps `now` from the
//! Coordinator's own wall clock. The SQLite Store (M4 line 72) loads persisted
//! records/metadata into this map at startup.
//!
//! **Clock domain (§79/D39b, M4 line 79):** every Coordinator-stamped timestamp on a record
//! — `first_seen`, `last_seen`, `last_status_change_at` — comes from the Coordinator's own
//! wall clock (`now`) at message receipt, the single authoritative clock for the whole
//! dashboard. The host-authored timestamps that ride the wire (`Register.started_at`,
//! `StatusUpdate.activity_at`, `Heartbeat.ts`) are **diagnostics-only**: `started_at` is kept
//! on the record for inspection but never displayed/ordered, and `activity_at`/`ts` are
//! dropped at the handler. A skewed host clock therefore cannot affect the displayed/ordered
//! dashboard (§18).

use std::collections::BTreeMap;

use crawmux_core::ids::InstanceId;
use crawmux_core::status::{Liveness, Status, StatusSummary};
use crawmux_core::wire::{ArgvRepr, AttachEndpoint, ExitReason, HostId, StallHint};

/// A unique id assigned to each accepted `HOST_COORD` control connection, so a
/// reservation/registration can be bound to *the connection that owns it* — the basis
/// for the late-`Register` re-check (§5.2 COMP-r7) and reservation release on EOF.
pub type ConnId = u64;

/// The sentinel "no live connection owns this record" id, given to records **seeded from
/// persistence** at Coordinator startup (§5.5 restart-load). No real connection is ever
/// allocated `0` ([`crate::context::CoordContext`] hands out ids from `1`), so the
/// connection-owned ops ([`Registry::apply_status`]/[`Registry::touch`]/
/// [`Registry::deregister`]) never match a seeded record until a reconnecting host
/// re-`Register`s it (which rebinds ownership) — and a foreign connection can never mutate
/// it by key alone (§13).
pub const UNOWNED_CONN: ConnId = 0;

/// The Registry key (§5.2): `(host_id, instance_id)`.
pub type InstanceKey = (HostId, InstanceId);

// AIDEV-NOTE: The Registry's per-record liveness is the canonical
// [`crawmux_core::status::Liveness`] (Live/Stale) — the **same** type the wire
// `InstanceInfo`/AttentionModel (§8.4, line 78) consume — so the Coordinator's in-memory
// liveness and what it reports to viewers cannot drift. It is **orthogonal to `Status`**
// (§5.5 liveness ≠ status): a `Working` record can be `Stale` without its status changing.
// Recomputed by [`Registry::recompute_liveness`]; never derived from / written into `status`.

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
    /// The latest host-supplied stall hint (§8.4), from which the Coordinator derives
    /// `attention_reason` ([`crate::attention::derive`], M4 line 78). Current-state only:
    /// each `StatusUpdate` overwrites it (a host that clears the condition sends `None`).
    /// Transient/in-memory — never persisted (like [`Self::liveness`], §12).
    pub stall_hint: Option<StallHint>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<ExitReason>,

    // --- liveness (§5.5; orthogonal to `status`) ---
    /// Whether the host has been heard from recently. Recomputed on the Coordinator's
    /// liveness tick; **never** entangled with `status` (liveness ≠ status).
    pub liveness: Liveness,
    /// `true` for a record **seeded from persistence at Coordinator startup** that is
    /// waiting for its host to reconnect (§5.5 restart grace). While set, the record is
    /// re-establishable by a fresh control connection ([`Registry::register`]) and is
    /// staled by the **restart grace** (not the heartbeat rule). Cleared the instant the
    /// host re-`Register`s (or it is reconciled to EXITED).
    awaiting_reconnect: bool,

    // --- Coordinator-stamped clock (§79/D39b) ---
    // These are the **authoritative** displayed/ordered timestamps: the Coordinator's own
    // wall clock at message receipt (one clock for the whole dashboard). The host-authored
    // [`Self::started_at`] above / `StatusUpdate.activity_at` / `Heartbeat.ts` are
    // **diagnostics-only** and never land here, so a skewed host clock cannot corrupt the
    // dashboard's time view (§18 skew assertion).
    /// When the Coordinator first registered this instance (its own wall clock). Maps to the
    /// wire `InstanceInfo.started_at` ([`crate::viewmap`]) and the persisted `first_seen`.
    pub first_seen: u64,
    /// When the Coordinator last received any message for it (its own wall clock). Maps to the
    /// wire `InstanceInfo.last_activity_at` and the persisted `last_seen`.
    pub last_seen: u64,
    /// When this record's [`Self::status`] last *changed value* — stamped from the
    /// Coordinator's wall clock on a status **transition** only (a repeated same-status
    /// `StatusUpdate` or a `Heartbeat` refreshes [`Self::last_seen`] but not this). **In-memory
    /// only (§12/§79):** never persisted and never projected to the wire (`InstanceInfo` carries
    /// no such field) — a Coordinator-local "how long in the current status" diagnostic.
    pub last_status_change_at: u64,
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

    /// Whether the operator has set `name` via `VIEWER_COORD` (D17 provenance) — the durable
    /// projection ([`crate::rowmap`]) persists this so a restart can re-mark the record
    /// operator-owned and a host re-`Register` cannot clobber the operator's rename.
    #[must_use]
    pub fn name_operator_set(&self) -> bool {
        self.meta.name_operator_set
    }

    /// The D17 provenance twin of [`Self::name_operator_set`] for `description`.
    #[must_use]
    pub fn description_operator_set(&self) -> bool {
        self.meta.description_operator_set
    }

    /// Whether this record was seeded from persistence and is still awaiting its host's
    /// reconnect (§5.5). The Coordinator's Reconciler and liveness tick read this.
    #[must_use]
    pub fn awaiting_reconnect(&self) -> bool {
        self.awaiting_reconnect
    }

    /// The control connection that currently owns this registration, or [`UNOWNED_CONN`]
    /// for a seeded/disowned (host-gone) record. The ViewerHandler reads this to route an
    /// operator `ApplyMetadata`/`Terminate`/`FinalizeExited` to the owning host (M4 line 77).
    #[must_use]
    pub fn owner_conn(&self) -> ConnId {
        self.conn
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
    /// The host-supplied stall hint (§8.4) → Coordinator-derived `attention_reason`. Current
    /// state, so it **overwrites** the record's hint each update (including to `None` when the
    /// host clears the condition).
    pub stall_hint: Option<StallHint>,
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

/// A record restored from the durable Store at Coordinator startup (§12 restart-load),
/// passed to [`Registry::seed_persisted`]. It carries only the **persisted** fields; the
/// live-only fields an instance needs (`host_pid`, `attach_endpoint`, `host_label`, …) are
/// filled with placeholders until the host re-`Register`s (§5.5). `name`/`description` are
/// seeded with **host provenance** — persisted-operator-edit precedence surviving a
/// restart (D17) is the line-81 DoD, which needs a provenance column the Store does not
/// carry yet.
#[derive(Debug, Clone)]
pub struct PersistedInstance {
    pub host_id: HostId,
    pub instance_id: InstanceId,
    pub name: String,
    pub description: String,
    /// D17 provenance restored from persistence (line 81): when `true`, the seeded record is
    /// marked operator-owned, so a host re-`Register` after a Coordinator restart cannot
    /// clobber the persisted operator name (the §18 D17-survives-restart DoD).
    pub name_operator_set: bool,
    pub description_operator_set: bool,
    pub manual_label: Option<String>,
    /// The operator note restored from the durable `notes` table (line 81), matched to this
    /// record by key. `None` when the instance has no persisted note.
    pub note: Option<String>,
    pub program: String,
    pub argv_repr: ArgvRepr,
    pub cwd: String,
    pub first_seen: u64,
    pub last_seen: u64,
    pub status: Status,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<ExitReason>,
}

/// What [`Registry::reconcile_connection_lost`] did to one of a lost connection's
/// registrations (so the caller persists the matching Store write — the registry is itself
/// store-free).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LostAction {
    /// A **running** instance was reconciled to EXITED (lingering, host-gone) and kept in
    /// the Registry for the operator to see/dismiss → the caller `upsert`s it lingering.
    ReconciledExited,
    /// An **already-lingering** (EXITED) instance was removed (its host, which was keeping
    /// the linger alive, is gone) → the caller `finalize_exited`s it in the Store.
    Finalized,
}

/// The outcome of an operator [`Registry::dismiss`] (`VIEWER_COORD::Dismiss`, §11.4).
#[derive(Debug, Clone)]
pub enum DismissOutcome {
    /// The EXITED-lingering record was removed; the boxed record is the removed record so
    /// the caller can finalize it in the Store + notify its (still live) host. Boxed so the
    /// large variant does not bloat the unit variants (`clippy::large_enum_variant`), as
    /// [`crate::store_task::StoreCmd::Upsert`] does.
    Dismissed(Box<InstanceRecord>),
    /// The instance exists but is still **running** (not EXITED) — it cannot be dismissed
    /// (the operator must `Kill` it first).
    NotExited,
    /// No such instance.
    Unknown,
}

/// The outcome of [`Registry::apply_status`] — for the handler's persistence wiring (line
/// 81). The handler refreshes the durable instance row whenever the update was `Applied`, and
/// appends a status-history event only on a real value `Transition` (so a same-status refresh
/// does not bloat the append-only history, §12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusOutcome {
    /// The owning connection's update was applied. `transitioned` is whether the status
    /// **value** changed (vs a same-status activity refresh).
    Applied { transitioned: bool },
    /// Ignored: an unknown id, or a non-owning connection (§5.2/§13) — nothing was mutated.
    Ignored,
}

/// One registration affected by a host-gone connection loss
/// ([`Registry::reconcile_connection_lost`]). `record` is the post-transition record for a
/// [`LostAction::ReconciledExited`] (to persist) and the removed record for a
/// [`LostAction::Finalized`].
#[derive(Debug, Clone)]
pub struct LostInstance {
    pub key: InstanceKey,
    pub action: LostAction,
    pub record: InstanceRecord,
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

    /// Recompute every record's [`Liveness`] from the Coordinator's clock (§5.5). A record
    /// is `Stale` when:
    /// - it is **awaiting reconnect** (seeded at startup) and the **restart grace** has
    ///   elapsed since the Coordinator started
    ///   (`now > coord_started_at_ms + restart_grace_ms`); or
    /// - otherwise, no contact within the heartbeat window
    ///   (`now > last_seen + missed_threshold × heartbeat_ms`).
    ///
    /// Otherwise `Live`. This writes **only** `liveness` — never `status` (liveness ≠
    /// status, §5.5): a stale `Working` instance keeps showing `Working`; the EXITED
    /// transition is the dead-host reconcile's job ([`Self::reconcile_to_exited`]), not
    /// this tick. All arithmetic saturates, so a pathological clock can never panic.
    pub fn recompute_liveness(
        &mut self,
        now: u64,
        heartbeat_ms: u64,
        missed_threshold: u32,
        restart_grace_ms: u64,
        coord_started_at_ms: u64,
    ) {
        let window = heartbeat_ms.saturating_mul(u64::from(missed_threshold));
        let reconnect_deadline = coord_started_at_ms.saturating_add(restart_grace_ms);
        for rec in self.instances.values_mut() {
            let stale = if rec.awaiting_reconnect {
                now > reconnect_deadline
            } else {
                now > rec.last_seen.saturating_add(window)
            };
            rec.liveness = if stale {
                Liveness::Stale
            } else {
                Liveness::Live
            };
        }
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
        // 1) An existing registration: idempotent re-establish iff it is ours — OR it is
        //    a record **seeded from persistence** still awaiting reconnect (§5.5), which a
        //    fresh control connection re-establishes after a Coordinator restart (rebinding
        //    ownership below). A live record owned by a *different* connection still
        //    collides (§5.2/§13: one owner per registration).
        if let Some(existing) = self.instances.get(key) {
            if existing.conn != conn && !existing.awaiting_reconnect {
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
            // Preserve a prior in-flight hint across a re-establish (the host re-sends its
            // current status on reconnect anyway); a fresh registration starts with none.
            stall_hint: existing.as_ref().and_then(|r| r.stall_hint),
            exit_code: existing.as_ref().and_then(|r| r.exit_code),
            exit_reason: existing.as_ref().and_then(|r| r.exit_reason),
            // A (re-)`Register` is fresh contact → Live, and clears the seeded
            // awaiting-reconnect flag: the host has reconnected and now owns the record.
            liveness: Liveness::Live,
            awaiting_reconnect: false,
            first_seen,
            last_seen: now,
            // §79: a **fresh** register's status is `Starting` — a genuine first transition,
            // stamped `now`. A **re-establish** preserves the prior status (above), so it
            // preserves that status's change time: a host reconnecting does not "change" the
            // status, so the in-memory change clock must not jump forward.
            last_status_change_at: existing.as_ref().map_or(now, |r| r.last_status_change_at),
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
    ) -> StatusOutcome {
        let Some(rec) = self.instances.get_mut(key) else {
            return StatusOutcome::Ignored; // unknown id
        };
        if rec.conn != conn {
            return StatusOutcome::Ignored; // not this connection's record
        }
        // EXITED is terminal (§5.5/§8): once a record has exited, a later host status update
        // must never revert it to a running state. Ignoring it keeps the record lingering
        // (so it cannot be durably de-lingered or re-marked `active`, and no bogus
        // EXITED→running transition is appended to the history). A repeated terminal refresh is
        // allowed through (a no-op transition that may carry a late exit code/reason). Expressed
        // via `Status::is_terminal` so terminality stays single-sourced.
        if rec.status.is_terminal() && !fields.status.is_terminal() {
            return StatusOutcome::Ignored;
        }
        // §79: stamp the in-memory status-change clock from the Coordinator's wall clock
        // on a real **transition** only — a repeated same-status update is activity
        // (refreshes `last_seen` below) but not a status change.
        let transitioned = rec.status != fields.status;
        if transitioned {
            rec.last_status_change_at = now;
        }
        rec.status = fields.status;
        rec.status_summary = fields.status_summary;
        // The stall hint is current-state: overwrite it (incl. clearing to `None`), so a
        // resolved condition stops driving `attention_reason` (§8.4, M4 line 78).
        rec.stall_hint = fields.stall_hint;
        // A `None` exit field does not clear a previously-set one (EXITED is terminal
        // per §5.5/§8, so a later running-status update never legitimately reverts it).
        if fields.exit_code.is_some() {
            rec.exit_code = fields.exit_code;
        }
        if fields.exit_reason.is_some() {
            rec.exit_reason = fields.exit_reason;
        }
        // Fresh contact from the owner → Live (recovers a transiently-stale record).
        rec.liveness = Liveness::Live;
        rec.last_seen = now;
        StatusOutcome::Applied { transitioned }
    }

    /// Record liveness contact (a `Heartbeat`) — stamps `last_seen` (§5.5 stale
    /// detection is M4 line 76). Only the **owning** connection (`conn`) may touch the
    /// record; an unknown/foreign id is a no-op.
    pub fn touch(&mut self, key: &InstanceKey, conn: ConnId, now: u64) {
        if let Some(rec) = self.instances.get_mut(key) {
            if rec.conn == conn {
                rec.liveness = Liveness::Live;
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

    /// Operator note edit (`VIEWER_COORD::SetNote`, M4 line 77). The note is
    /// **Coordinator-owned** — never host-set and never pushed back to the host (unlike
    /// `name`/`description`, which carry D17 provenance). An **empty** string clears the
    /// note (`None`), the natural "remove the note" affordance. Returns whether the
    /// instance existed.
    pub fn set_note(&mut self, key: &InstanceKey, note: String) -> bool {
        if let Some(rec) = self.instances.get_mut(key) {
            rec.note = if note.is_empty() { None } else { Some(note) };
            true
        } else {
            false
        }
    }

    /// Operator manual-status-label edit (`VIEWER_COORD::SetManualLabel`, the only
    /// non-Claude status affordance, §8.5; M4 line 77). Coordinator-owned like
    /// [`Self::set_note`]; an **empty** string clears it. Returns whether the instance
    /// existed.
    pub fn set_manual_label(&mut self, key: &InstanceKey, label: String) -> bool {
        if let Some(rec) = self.instances.get_mut(key) {
            rec.manual_label = if label.is_empty() { None } else { Some(label) };
            true
        } else {
            false
        }
    }

    /// Operator **dismiss** of an EXITED-lingering instance (`VIEWER_COORD::Dismiss` →
    /// `FinalizeExited`, §11.4; M4 line 77). By **Coordinator authority** (not
    /// connection-owned — a viewer is not the host): an instance whose status is `Exited`
    /// is removed from the Registry and returned ([`DismissOutcome::Dismissed`]) so the
    /// caller finalizes it in the durable Store and pushes `FinalizeExited` to its (still
    /// live) host. A **running** instance cannot be dismissed
    /// ([`DismissOutcome::NotExited`] — the operator must `Kill` it first); an unknown id
    /// is [`DismissOutcome::Unknown`].
    pub fn dismiss(&mut self, key: &InstanceKey) -> DismissOutcome {
        match self.instances.get(key) {
            None => DismissOutcome::Unknown,
            Some(rec) if rec.status != Status::Exited => DismissOutcome::NotExited,
            Some(_) => {
                // Safe: just checked it is present and EXITED.
                let record = self.instances.remove(key).expect("present");
                DismissOutcome::Dismissed(Box::new(record))
            }
        }
    }

    /// Every registered instance record, in key order (`(host_id, instance_id)`) — the
    /// source for the `VIEWER_COORD` dashboard snapshot ([`crate::viewmap`], M4 line 77).
    pub fn records(&self) -> impl Iterator<Item = &InstanceRecord> {
        self.instances.values()
    }

    /// Diagnostic (`crawmux diag`, §16) view of the id reservations: each
    /// `(host_id, instance_id, expiry_ms, active_at_now)`. Read-only.
    #[must_use]
    pub fn reservation_diag(&self, now: u64) -> Vec<(HostId, InstanceId, u64, bool)> {
        self.reservations
            .iter()
            .map(|((host, id), r)| (*host, id.clone(), r.expires_at, r.is_active(now)))
            .collect()
    }

    /// The control connection that owns `key`'s registration ([`UNOWNED_CONN`] for a
    /// seeded/disowned record), or `None` if unregistered — the ViewerHandler reads this to
    /// route an operator push to the owning host (M4 line 77).
    #[must_use]
    pub fn owner_conn(&self, key: &InstanceKey) -> Option<ConnId> {
        self.instances.get(key).map(InstanceRecord::owner_conn)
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
    /// immediately. Registrations owned by the connection are NOT removed here — the
    /// host-gone policy for a *registered* host is [`Self::reconcile_connection_lost`].
    pub fn release_connection(&mut self, conn: ConnId) {
        self.reservations.retain(|_, resv| resv.conn != conn);
    }

    /// Seed the Registry from durable persistence at Coordinator startup (§12/§5.5
    /// restart-load). Every row becomes an `awaiting_reconnect` record owned by
    /// [`UNOWNED_CONN`] (until its host re-`Register`s within the restart grace): both
    /// active and lingering hosts reconnect after a restart (§5.5), so both are
    /// re-establishable; a lingering row's seeded `status` is simply EXITED. Returns how
    /// many records were inserted. Intended to run **once** on an empty Registry — an
    /// existing key is left untouched (a live registration always wins over a stale
    /// persisted row).
    pub fn seed_persisted(&mut self, rows: impl IntoIterator<Item = PersistedInstance>) -> usize {
        let mut seeded = 0;
        for p in rows {
            let key = (p.host_id, p.instance_id.clone());
            if self.instances.contains_key(&key) {
                continue; // a live record already owns this id — never clobber it
            }
            let record = InstanceRecord {
                host_id: p.host_id,
                instance_id: p.instance_id,
                conn: UNOWNED_CONN,
                // Live-only fields are placeholders until the host re-`Register`s (§5.5).
                host_label: String::new(),
                program: p.program,
                argv_repr: p.argv_repr,
                cwd: p.cwd,
                host_pid: 0,
                started_at: p.first_seen,
                attach_endpoint: AttachEndpoint::LocalSocket(String::new()),
                meta: EditableMeta {
                    name: p.name,
                    // D17: restore operator provenance so a host re-`Register` after a restart
                    // cannot clobber a persisted operator-set name/description (line 81).
                    name_operator_set: p.name_operator_set,
                    description: p.description,
                    description_operator_set: p.description_operator_set,
                },
                note: p.note,
                manual_label: p.manual_label,
                status: p.status,
                status_summary: None,
                // Stall hints are transient (§12) — never persisted, so a seeded record
                // carries none until its host reconnects and re-sends status.
                stall_hint: None,
                exit_code: p.exit_code,
                exit_reason: p.exit_reason,
                // Within the restart grace a seeded record reads Live; the first liveness
                // tick after the grace stales one whose host never reconnected. EVERY seeded
                // row is `awaiting_reconnect` — both active and lingering hosts reconnect and
                // re-`Register` after a Coordinator restart (§5.5), so both must be
                // re-establishable and both get the restart grace (a lingering row's status
                // is EXITED regardless, so its liveness is moot for display).
                liveness: Liveness::Live,
                awaiting_reconnect: true,
                first_seen: p.first_seen,
                last_seen: p.last_seen,
                // In-memory only (§12/§79): the true status-change time is never persisted, so
                // restore a best-effort proxy — the status was last known current at `last_seen`.
                // AIDEV-NOTE: this proxy is also the EXITED linger clock (line 121) across a
                // Coordinator restart. It trends LATER than the true exit — a re-registering
                // lingering host bumps persisted `last_seen` — so a finite `exited_linger` may
                // finalize a restart-surviving EXITED row LATER than configured, but NEVER
                // prematurely (the safe direction). An exact cross-restart linger would need a
                // persisted `last_status_change_at`; deferred by the §12 in-memory-only model.
                last_status_change_at: p.last_seen,
            };
            self.instances.insert(key, record);
            seeded += 1;
        }
        seeded
    }

    /// Reconcile an instance to **EXITED (lingering)** by **Coordinator authority** — the
    /// dead-host paths (the periodic Reconciler and a host-gone control-connection EOF),
    /// NOT a host message. Unlike [`Self::apply_status`] this is deliberately **not**
    /// connection-owned (a dead host has no connection). Idempotent: a record already
    /// `Exited` keeps its original exit fields (`reconcile` won't overwrite the real exit
    /// reason/code with a later host-gone). Always clears `awaiting_reconnect` and marks
    /// `Stale`. Returns `true` iff the record existed and was transitioned from a
    /// non-terminal status.
    ///
    /// On transition it also **disowns** the record (`conn → UNOWNED_CONN`): the host is
    /// gone, so no live connection owns it. This is what distinguishes a Coordinator-
    /// reconciled host-gone EXITED (kept lingering for the operator) from a **host-reported**
    /// EXITED linger (still owned by the host's live connection) — so the host-gone EOF path
    /// ([`Self::reconcile_connection_lost`]) finalizes only the latter, and the Reconciler
    /// racing ahead of an EOF can never have its host-gone linger finalized out from under
    /// the operator.
    pub fn reconcile_to_exited(
        &mut self,
        key: &InstanceKey,
        now: u64,
        exit_reason: ExitReason,
    ) -> bool {
        let Some(rec) = self.instances.get_mut(key) else {
            return false;
        };
        rec.awaiting_reconnect = false;
        rec.liveness = Liveness::Stale;
        if rec.status == Status::Exited {
            return false; // already terminal — preserve the original exit + owner
        }
        rec.status = Status::Exited;
        rec.exit_reason = Some(exit_reason);
        rec.conn = UNOWNED_CONN; // host gone → no live connection owns it
        rec.last_seen = now;
        rec.last_status_change_at = now; // §79: a real transition (→ EXITED)
        true
    }

    /// Apply the §5.5 **host-gone** policy when a control connection ends with a bare EOF
    /// — the host crashed / was kill-9'd with no clean `Deregister` (operator decision).
    /// For each registration owned by `conn`:
    /// - a **running** (non-EXITED) instance is reconciled to EXITED (lingering, host-gone)
    ///   and **kept** for the operator to see + dismiss ([`LostAction::ReconciledExited`]);
    /// - an **already-lingering** (EXITED) instance is **removed** — its exit was already
    ///   shown and the host that lingered it is gone ([`LostAction::Finalized`]).
    ///
    /// Returns what happened for each, so the caller mirrors it into the Store (upsert /
    /// finalize) — the registry itself is store-free. The orphaned child reap + descriptor
    /// cleanup is the Reconciler's job, not this one's.
    pub fn reconcile_connection_lost(
        &mut self,
        conn: ConnId,
        now: u64,
        exit_reason: ExitReason,
    ) -> Vec<LostInstance> {
        // Collect the owned keys first — we mutate `instances` in the loop below.
        let owned: Vec<InstanceKey> = self
            .instances
            .iter()
            .filter(|(_, r)| r.conn == conn)
            .map(|(k, _)| k.clone())
            .collect();
        let mut out = Vec::with_capacity(owned.len());
        for key in owned {
            let already_exited = self
                .instances
                .get(&key)
                .is_some_and(|r| r.status == Status::Exited);
            if already_exited {
                if let Some(record) = self.instances.remove(&key) {
                    out.push(LostInstance {
                        key,
                        action: LostAction::Finalized,
                        record,
                    });
                }
            } else {
                self.reconcile_to_exited(&key, now, exit_reason);
                if let Some(record) = self.instances.get(&key).cloned() {
                    out.push(LostInstance {
                        key,
                        action: LostAction::ReconciledExited,
                        record,
                    });
                }
            }
        }
        out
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

    /// A minimal running-status `StatusFields` (no summary/hint/exit) for the cases that
    /// only vary the `status` value.
    fn sf(status: Status) -> StatusFields {
        StatusFields {
            status,
            status_summary: None,
            stall_hint: None,
            exit_code: None,
            exit_reason: None,
        }
    }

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
                stall_hint: None,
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
                stall_hint: None,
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
                stall_hint: None,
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
    fn last_status_change_at_tracks_only_real_status_transitions() {
        // §79: the in-memory status-change clock advances on a real **transition** only —
        // never on a same-status refresh, a heartbeat, or a host reconnect — and always from
        // the Coordinator clock (`now`), never any host-authored timestamp.
        let mut r = Registry::new();
        let k = key(1);
        // A fresh register starts at `Starting`: a genuine first transition stamped at `now`.
        r.register(&k, 1, fields("x"), 1_000);
        assert_eq!(r.get(&k).unwrap().status, Status::Starting);
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 1_000);

        // Starting → Working is a transition → re-stamped.
        r.apply_status(&k, 1, sf(Status::Working), 2_000);
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 2_000);

        // A repeated Working update is **activity**, not a transition: `last_seen` advances,
        // the change clock holds.
        r.apply_status(&k, 1, sf(Status::Working), 3_000);
        assert_eq!(r.get(&k).unwrap().last_seen, 3_000);
        assert_eq!(
            r.get(&k).unwrap().last_status_change_at,
            2_000,
            "a same-status update is not a status change"
        );

        // A heartbeat is liveness only — never a status change.
        r.touch(&k, 1, 4_000);
        assert_eq!(r.get(&k).unwrap().last_seen, 4_000);
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 2_000);

        // Working → Idle transitions.
        r.apply_status(&k, 1, sf(Status::Idle), 5_000);
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 5_000);

        // A host reconnect (re-register, same conn) preserves the status → preserves the
        // change clock: the status did not change because the host reconnected.
        r.register(&k, 1, fields("x"), 6_000);
        assert_eq!(r.get(&k).unwrap().status, Status::Idle);
        assert_eq!(
            r.get(&k).unwrap().last_status_change_at,
            5_000,
            "a re-establish must not jump the status-change clock forward"
        );

        // A Coordinator reconcile to EXITED is a real transition.
        assert!(r.reconcile_to_exited(&k, 7_000, ExitReason::Other));
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 7_000);
        // An idempotent second reconcile (already EXITED) is a no-op → the clock holds.
        assert!(!r.reconcile_to_exited(&k, 8_000, ExitReason::Signal));
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 7_000);
    }

    fn persisted(n: u8, status: Status) -> PersistedInstance {
        let (host, iid) = key(n);
        PersistedInstance {
            host_id: host,
            instance_id: iid,
            name: "seeded".into(),
            description: "d".into(),
            name_operator_set: false,
            description_operator_set: false,
            manual_label: None,
            note: None,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 1,
            },
            cwd: "/p".into(),
            first_seen: 1000,
            last_seen: 1000,
            status,
            exit_code: None,
            exit_reason: None,
        }
    }

    #[test]
    fn recompute_liveness_stales_after_the_heartbeat_window() {
        // §5.5: window = missed_threshold × heartbeat = 3 × 5000 = 15000ms.
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("x"), 10_000);
        assert_eq!(
            r.get(&k).unwrap().liveness,
            Liveness::Live,
            "fresh register is Live"
        );
        // Just inside the window (10_000 + 15_000 = 25_000) → Live.
        r.recompute_liveness(24_000, 5_000, 3, 10_000, 0);
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Live);
        // Past the window → Stale (status untouched).
        r.recompute_liveness(26_000, 5_000, 3, 10_000, 0);
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Stale);
        assert_eq!(
            r.get(&k).unwrap().status,
            Status::Starting,
            "liveness tick never touches status"
        );
        // A fresh heartbeat recovers it.
        r.touch(&k, 1, 30_000);
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Live);
        r.recompute_liveness(40_000, 5_000, 3, 10_000, 0); // 30_000 + 15_000 = 45_000 > 40_000
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Live);
    }

    #[test]
    fn seeded_record_uses_the_restart_grace_then_stales() {
        // A persisted active row is seeded awaiting_reconnect; the restart grace runs from
        // the Coordinator's start (not the ancient persisted last_seen), §5.5.
        let mut r = Registry::new();
        assert_eq!(r.seed_persisted([persisted(1, Status::Working)]), 1);
        let k = key(1);
        assert!(r.get(&k).unwrap().awaiting_reconnect());
        // §79: the in-memory status-change clock is never persisted, so a seeded record
        // restores the best-effort proxy (`last_seen`, here 1_000).
        assert_eq!(r.get(&k).unwrap().last_status_change_at, 1_000);
        // coord started at 100_000, grace 10_000 → reconnect deadline 110_000.
        // Within the grace → Live, even though last_seen (1000) is ancient.
        r.recompute_liveness(105_000, 5_000, 3, 10_000, 100_000);
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Live);
        // Past the grace, no reconnect → Stale; status is preserved (liveness ≠ status).
        r.recompute_liveness(115_000, 5_000, 3, 10_000, 100_000);
        assert_eq!(r.get(&k).unwrap().liveness, Liveness::Stale);
        assert_eq!(r.get(&k).unwrap().status, Status::Working);
    }

    #[test]
    fn a_lingering_row_is_seeded_exited_but_still_re_establishable() {
        // A lingering (EXITED) instance's host also reconnects + re-registers after a
        // Coordinator restart (§5.5: it keeps heartbeating while lingering), so a seeded
        // lingering row is EXITED **and** awaiting_reconnect (re-establishable) — not a
        // terminal dead-end that wrongly collides the reconnecting host.
        let mut r = Registry::new();
        r.seed_persisted([persisted(1, Status::Exited)]);
        let k = key(1);
        {
            let rec = r.get(&k).unwrap();
            assert_eq!(rec.status, Status::Exited);
            assert!(
                rec.awaiting_reconnect(),
                "a lingering row is re-establishable too"
            );
        }
        // The reconnecting host re-registers it — accepted (re-establish), not a collision;
        // the status stays EXITED (preserved), ownership rebinds so a later EOF finalizes it.
        let outcome = r.register(&k, 7, fields("host-name"), 200_000);
        assert!(matches!(outcome, RegisterOutcome::Accepted { .. }));
        let rec = r.get(&k).unwrap();
        assert_eq!(
            rec.status,
            Status::Exited,
            "re-establish preserves the lingering status"
        );
        assert!(!rec.awaiting_reconnect());

        // seed_persisted never clobbers a live record already at the key.
        r.register(&key(2), 1, fields("live"), 1000);
        assert_eq!(r.seed_persisted([persisted(2, Status::Working)]), 0);
        assert_eq!(r.get(&key(2)).unwrap().name(), "live");
    }

    #[test]
    fn a_seeded_record_is_reestablished_by_a_reconnecting_host() {
        // §5.5: a fresh control connection re-Registers a seeded awaiting_reconnect record
        // — accepted (not a collision), ownership rebinds, the flag clears, first_seen kept.
        let mut r = Registry::new();
        r.seed_persisted([persisted(1, Status::Working)]);
        let k = key(1);
        let outcome = r.register(&k, 7, fields("host-name"), 200_000);
        assert!(matches!(outcome, RegisterOutcome::Accepted { .. }));
        {
            let rec = r.get(&k).unwrap();
            assert!(
                !rec.awaiting_reconnect(),
                "reconnect clears the awaiting flag"
            );
            assert_eq!(rec.liveness, Liveness::Live);
            assert_eq!(
                rec.first_seen, 1000,
                "persisted first_seen survives the restart"
            );
            assert_eq!(
                rec.status,
                Status::Working,
                "the running status is preserved"
            );
        }
        // It is now owned by conn 7.
        r.touch(&k, 7, 210_000);
        assert_eq!(r.get(&k).unwrap().last_seen, 210_000);
    }

    #[test]
    fn seeded_operator_provenance_survives_a_host_re_register() {
        // §18 D17-survives-restart: a record seeded with operator-set name/description + a
        // note (the persisted provenance) must NOT be clobbered when its host re-`Register`s
        // with its own (different) values — instead the host is told to adopt the operator's.
        let mut r = Registry::new();
        let mut p = persisted(1, Status::Working);
        p.name = "operator-name".into();
        p.name_operator_set = true;
        p.description = "operator-desc".into();
        p.description_operator_set = true;
        p.note = Some("operator note".into());
        r.seed_persisted([p]);
        let k = key(1);

        // Sanity: the seed restored provenance + note.
        {
            let rec = r.get(&k).unwrap();
            assert!(rec.name_operator_set() && rec.description_operator_set());
            assert_eq!(rec.note.as_deref(), Some("operator note"));
        }

        // The host reconnects with DIFFERENT name/description (its own register values).
        let outcome = r.register(&k, 7, fields("host-name"), 200_000);
        match outcome {
            RegisterOutcome::Accepted {
                apply_metadata: Some(push),
            } => {
                assert_eq!(push.name.as_deref(), Some("operator-name"));
                assert_eq!(push.description.as_deref(), Some("operator-desc"));
            }
            other => panic!("expected Accepted with an ApplyMetadata push, got {other:?}"),
        }
        let rec = r.get(&k).unwrap();
        assert_eq!(
            rec.name(),
            "operator-name",
            "the operator name (D17) survived the restart + re-register"
        );
        assert_eq!(rec.description(), "operator-desc");
        assert!(rec.name_operator_set() && rec.description_operator_set());
    }

    #[test]
    fn apply_status_treats_exited_as_terminal() {
        // EXITED is terminal (§5.5/§8): a later running-status update from the owning host is
        // ignored, so an exited instance can never be de-lingered (in memory or, via the
        // persistence wiring, on disk).
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("x"), 1_000);
        assert_eq!(
            r.apply_status(&k, 1, sf(Status::Exited), 2_000),
            StatusOutcome::Applied { transitioned: true }
        );
        // A running update after EXITED is refused and does not change the status.
        assert_eq!(
            r.apply_status(&k, 1, sf(Status::Working), 3_000),
            StatusOutcome::Ignored
        );
        assert_eq!(r.get(&k).unwrap().status, Status::Exited, "stays exited");
        // A repeated EXITED is allowed through as a no-op transition (no status change).
        assert_eq!(
            r.apply_status(&k, 1, sf(Status::Exited), 4_000),
            StatusOutcome::Applied {
                transitioned: false
            }
        );
    }

    #[test]
    fn reconcile_to_exited_is_idempotent_and_preserves_the_original_exit() {
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("x"), 1000);
        // Running → reconciled to EXITED (host-gone).
        assert!(r.reconcile_to_exited(&k, 2000, ExitReason::Other));
        {
            let rec = r.get(&k).unwrap();
            assert_eq!(rec.status, Status::Exited);
            assert_eq!(rec.exit_reason, Some(ExitReason::Other));
            assert_eq!(rec.liveness, Liveness::Stale);
        }
        // A second reconcile (e.g. EOF then the Reconciler) is a no-op that does NOT
        // clobber the original exit reason with a later host-gone.
        assert!(!r.reconcile_to_exited(&k, 3000, ExitReason::Signal));
        assert_eq!(r.get(&k).unwrap().exit_reason, Some(ExitReason::Other));
        // A reconcile of an unknown id is a benign false.
        assert!(!r.reconcile_to_exited(&key(9), 4000, ExitReason::Other));
    }

    #[test]
    fn reconcile_connection_lost_applies_the_host_gone_policy() {
        // conn 1 owns a RUNNING instance (k1) and an already-LINGERING (EXITED) one (k2).
        let mut r = Registry::new();
        let (k1, k2) = (key(1), key(2));
        r.register(&k1, 1, fields("running"), 1000);
        r.register(&k2, 1, fields("lingering"), 1000);
        r.apply_status(
            &k2,
            1,
            StatusFields {
                status: Status::Exited,
                status_summary: None,
                stall_hint: None,
                exit_code: Some(0),
                exit_reason: Some(ExitReason::NonzeroExit),
            },
            1500,
        );

        let lost = r.reconcile_connection_lost(1, 2000, ExitReason::Other);
        assert_eq!(lost.len(), 2);
        // Running → ReconciledExited, KEPT (lingering) for the operator to see/dismiss.
        let running = lost.iter().find(|l| l.key == k1).unwrap();
        assert_eq!(running.action, LostAction::ReconciledExited);
        assert_eq!(running.record.status, Status::Exited);
        assert_eq!(running.record.exit_reason, Some(ExitReason::Other));
        assert!(
            r.is_registered(&k1),
            "a reconciled-running instance is kept lingering"
        );
        // Already-lingering → Finalized, REMOVED (its host that lingered it is gone).
        let lingering = lost.iter().find(|l| l.key == k2).unwrap();
        assert_eq!(lingering.action, LostAction::Finalized);
        assert_eq!(
            lingering.record.exit_reason,
            Some(ExitReason::NonzeroExit),
            "original exit kept"
        );
        assert!(
            !r.is_registered(&k2),
            "the lingering instance is removed on host-gone"
        );
    }

    #[test]
    fn a_reconciler_reconciled_record_is_not_finalized_by_a_later_eof() {
        // Race guard (the Reconciler/EOF interleave): the Reconciler marks a running
        // host-gone instance EXITED and DISOWNS it (conn → UNOWNED); a subsequent EOF on the
        // original connection must NOT mistake it for a host-reported linger and finalize it
        // — the operator must still see the host-gone linger.
        let mut r = Registry::new();
        let k = key(1);
        r.register(&k, 1, fields("running"), 1000);
        assert!(r.reconcile_to_exited(&k, 2000, ExitReason::Other));
        // conn 1 now EOFs; the record is unowned, so nothing is finalized.
        let lost = r.reconcile_connection_lost(1, 3000, ExitReason::Other);
        assert!(
            lost.is_empty(),
            "a Reconciler-reconciled (disowned) record is not finalized by the dead conn's EOF"
        );
        let rec = r.get(&k).expect("the host-gone linger survives the EOF");
        assert_eq!(rec.status, Status::Exited);
        assert_eq!(rec.exit_reason, Some(ExitReason::Other));
    }

    #[test]
    fn set_note_and_manual_label_are_coordinator_owned_and_clearable() {
        // §8.5 / line 77: note + manual_label are operator-only Coordinator-owned fields;
        // an empty string clears them (the "remove" affordance).
        let mut r = Registry::new();
        let k = key(1);
        assert!(!r.set_note(&k, "n".into()), "no instance yet → false");
        r.register(&k, 1, fields("x"), 1000);

        assert!(r.set_note(&k, "flaky build".into()));
        assert_eq!(r.get(&k).unwrap().note.as_deref(), Some("flaky build"));
        assert!(r.set_manual_label(&k, "blocked".into()));
        assert_eq!(r.get(&k).unwrap().manual_label.as_deref(), Some("blocked"));

        // An empty string clears each.
        assert!(r.set_note(&k, String::new()));
        assert_eq!(r.get(&k).unwrap().note, None);
        assert!(r.set_manual_label(&k, String::new()));
        assert_eq!(r.get(&k).unwrap().manual_label, None);
    }

    #[test]
    fn dismiss_removes_only_an_exited_instance() {
        let mut r = Registry::new();
        let k = key(1);
        // Unknown id.
        assert!(matches!(r.dismiss(&k), DismissOutcome::Unknown));
        // A running instance cannot be dismissed.
        r.register(&k, 1, fields("x"), 1000);
        assert!(matches!(r.dismiss(&k), DismissOutcome::NotExited));
        assert!(r.is_registered(&k), "a running instance survives a dismiss");
        // Once EXITED (lingering), dismiss removes it and hands back the record.
        r.apply_status(
            &k,
            1,
            StatusFields {
                status: Status::Exited,
                status_summary: None,
                stall_hint: None,
                exit_code: Some(0),
                exit_reason: Some(ExitReason::NonzeroExit),
            },
            1500,
        );
        match r.dismiss(&k) {
            DismissOutcome::Dismissed(rec) => {
                assert_eq!(rec.status, Status::Exited);
                assert_eq!(rec.conn, 1, "the removed record carries its owning conn");
            }
            other => panic!("expected Dismissed, got {other:?}"),
        }
        assert!(!r.is_registered(&k), "a dismissed instance is removed");
    }

    #[test]
    fn records_iterates_every_registration_in_key_order() {
        let mut r = Registry::new();
        r.register(&key(2), 1, fields("two"), 1000);
        r.register(&key(1), 1, fields("one"), 1000);
        let names: Vec<&str> = r.records().map(InstanceRecord::name).collect();
        // BTreeMap key order: key(1) < key(2) (host uuid from_u128(1) < from_u128(2)).
        assert_eq!(names, vec!["one", "two"]);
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
                stall_hint: None,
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
