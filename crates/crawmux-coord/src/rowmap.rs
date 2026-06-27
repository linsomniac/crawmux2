//! Mapping between the in-memory [`InstanceRecord`] / [`PersistedInstance`] (typed) and the
//! durable [`InstanceRow`] (Strings) — the glue that keeps [`crate::store`] domain-free.
//!
//! Line 76 only ever persists an instance once it has been **reconciled to EXITED
//! (lingering)** (the §5.5 host-gone / Reconciler paths) — full register/status persistence
//! is lines 77/80 — so the only record→row direction needed here is [`lingering_row`]. The
//! reverse, [`persisted_from_row`], rebuilds the typed seed for the startup restart-load
//! ([`Registry::seed_persisted`](crate::registry::Registry::seed_persisted)).

use crawmux_core::ids::InstanceId;
use crawmux_core::status::Status;
use crawmux_core::wire::{ArgvRepr, HostId};

use crate::registry::{InstanceRecord, PersistedInstance};
use crate::store::{InstanceRow, Lifecycle};

/// Clamp a Coordinator-stamped `u64` ms-timestamp into the Store's `i64` column (a value
/// beyond `i64::MAX`, which would require a clock ~292 million years past the epoch,
/// saturates).
fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Recover a `u64` ms-timestamp from the Store's `i64` column (a negative value — never
/// written by us — floors to `0`).
fn from_i64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

/// `""` → `None`, else `Some(owned)` — the dashboard `name`/`description` columns are
/// nullable, and an empty effective value is stored as `NULL`.
fn non_empty(s: &str) -> Option<String> {
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

/// Build the durable **lingering EXITED** row for a record the Coordinator just reconciled
/// to EXITED (§5.5 host-gone / the Reconciler). `argv_repr` is serialized as JSON (the
/// Store treats the column opaquely); it already honors `persist-argv` (the record carries
/// the redacted-or-full [`ArgvRepr`] the host chose).
#[must_use]
pub fn lingering_row(rec: &InstanceRecord) -> InstanceRow {
    InstanceRow {
        host_id: rec.host_id.to_string(),
        instance_id: rec.instance_id.as_str().to_string(),
        name: non_empty(rec.name()),
        description: non_empty(rec.description()),
        manual_label: rec.manual_label.clone(),
        program: rec.program.clone(),
        // `ArgvRepr` is a small plain enum; serialization cannot realistically fail, but
        // fall back to a basename-only redaction rather than panicking if it somehow does.
        // Construct + serialize the value (don't hand-write JSON) so the fallback can never
        // drift from the `#[serde(rename_all = "kebab-case")]` wire form.
        argv_repr: serde_json::to_string(&rec.argv_repr).unwrap_or_else(|_| {
            serde_json::to_string(&ArgvRepr::Redacted {
                program_basename: String::new(),
                argc: 0,
            })
            .unwrap_or_default()
        }),
        cwd: rec.cwd.clone(),
        first_seen: to_i64(rec.first_seen),
        last_seen: to_i64(rec.last_seen),
        last_status: rec.status.as_str().to_string(),
        exit_code: rec.exit_code.map(i64::from),
        lifecycle: Lifecycle::Lingering,
        finalized_at: None,
    }
}

/// Rebuild the typed [`PersistedInstance`] seed from a durable [`InstanceRow`] for the
/// startup restart-load (§12/§5.5). Returns `None` for a row whose key columns cannot be
/// parsed (a corrupt `host_id`/`instance_id`/`last_status`) **or whose lifecycle is
/// `Finalized`** — a dismissed/timed-out instance must never be re-seeded onto the dashboard
/// (the §12 HIGH-r7 anti-resurrection guarantee). The sole caller already passes only
/// `load_dashboard` rows (active/lingering), so this is defence-in-depth, matching the
/// module's other fail-closed mappings.
#[must_use]
pub fn persisted_from_row(row: InstanceRow) -> Option<PersistedInstance> {
    match row.lifecycle {
        Lifecycle::Active | Lifecycle::Lingering => {}
        Lifecycle::Finalized => return None, // never resurrect a dismissed instance (§12)
    }
    let host_id = HostId::parse(&row.host_id)?;
    let instance_id = InstanceId::parse(&row.instance_id).ok()?;
    let status = Status::parse(&row.last_status)?;
    // A corrupt/legacy argv_repr falls back to a basename-only redaction (the program is a
    // plain column) rather than dropping the whole record.
    let argv_repr = serde_json::from_str(&row.argv_repr).unwrap_or(ArgvRepr::Redacted {
        program_basename: row.program.clone(),
        argc: 0,
    });
    Some(PersistedInstance {
        host_id,
        instance_id,
        name: row.name.unwrap_or_default(),
        description: row.description.unwrap_or_default(),
        manual_label: row.manual_label,
        program: row.program,
        argv_repr,
        cwd: row.cwd,
        first_seen: from_i64(row.first_seen),
        last_seen: from_i64(row.last_seen),
        status,
        // An out-of-`i32` persisted exit code (never written by us) is dropped to `None`.
        exit_code: row.exit_code.and_then(|c| i32::try_from(c).ok()),
        exit_reason: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::Registry;
    use crawmux_core::status::Liveness;
    use crawmux_core::wire::ExitReason;
    use uuid::Uuid;

    fn a_reconciled_record() -> InstanceRecord {
        // Drive a record through the registry so its private fields are set the real way,
        // then reconcile it to EXITED (host-gone), as the EOF/Reconciler paths do.
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(7));
        let id = InstanceId::parse("ABCDEFGH").unwrap();
        let key = (host, id);
        r.register(
            &key,
            1,
            crate::registry::RegisterFields {
                host_label: "laptop".into(),
                name: "build".into(),
                description: "desc".into(),
                host_pid: 4242,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 2,
                },
                cwd: "/home/u/proj".into(),
                started_at: 1_700_000_000_000,
                attach_endpoint: crawmux_core::wire::AttachEndpoint::LocalSocket(
                    "/run/x.sock".into(),
                ),
            },
            1_000,
        );
        r.reconcile_to_exited(&key, 2_000, ExitReason::Other);
        r.get(&key).unwrap().clone()
    }

    #[test]
    fn lingering_row_then_persisted_round_trips_the_persisted_fields() {
        let rec = a_reconciled_record();
        let row = lingering_row(&rec);
        assert_eq!(row.lifecycle, Lifecycle::Lingering);
        assert_eq!(row.last_status, "exited");
        assert_eq!(row.name.as_deref(), Some("build"));
        assert_eq!(row.first_seen, 1_000);

        let back = persisted_from_row(row).expect("a well-formed row parses");
        assert_eq!(back.host_id, rec.host_id);
        assert_eq!(back.instance_id, rec.instance_id);
        assert_eq!(back.name, "build");
        assert_eq!(back.status, Status::Exited);
        assert_eq!(back.first_seen, 1_000);
        // The argv redaction survives the JSON round-trip.
        assert!(matches!(back.argv_repr, ArgvRepr::Redacted { argc: 2, .. }));

        // And it seeds back into a fresh Registry as a lingering (EXITED) record that the
        // host can still re-establish on reconnect (§5.5), so it carries awaiting_reconnect.
        let mut r2 = Registry::new();
        assert_eq!(r2.seed_persisted([back]), 1);
        let seeded = r2.get(&(rec.host_id, rec.instance_id.clone())).unwrap();
        assert_eq!(seeded.status, Status::Exited);
        assert_eq!(seeded.liveness, Liveness::Live); // recomputed by the first tick
        assert!(seeded.awaiting_reconnect());
    }

    #[test]
    fn persisted_from_row_never_resurrects_a_finalized_row() {
        // §12 HIGH-r7 anti-resurrection: a dismissed/timed-out (finalized) row must never be
        // re-seeded onto the dashboard, even if a future caller feeds it one (defence in
        // depth — the production caller already SQL-filters finalized rows out).
        let rec = a_reconciled_record();
        let mut row = lingering_row(&rec);
        row.lifecycle = Lifecycle::Finalized;
        row.finalized_at = Some(9_999);
        assert!(
            persisted_from_row(row).is_none(),
            "a finalized row must never be re-seeded (anti-resurrection, §12)"
        );
    }

    #[test]
    fn persisted_from_row_rejects_a_corrupt_key() {
        let rec = a_reconciled_record();
        let mut row = lingering_row(&rec);
        row.host_id = "not-a-uuid".into();
        assert!(
            persisted_from_row(row).is_none(),
            "a corrupt host_id is skipped, not panicked"
        );
    }
}
