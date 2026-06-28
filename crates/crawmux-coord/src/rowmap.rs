//! Mapping between the in-memory [`InstanceRecord`] / [`PersistedInstance`] (typed) and the
//! durable [`InstanceRow`] (Strings) — the glue that keeps [`crate::store`] domain-free.
//!
//! Line 76 first needed only the EXITED-lingering direction (the §5.5 host-gone / Reconciler
//! paths). Line 81 adds the general live-persistence direction ([`live_row`]: a record persists
//! `active` while running, `lingering` once EXITED) so a normal `Register`/`StatusUpdate`/
//! operator-edit is durable, and threads the D17 provenance + operator note through both
//! directions. The reverse, [`persisted_from_row`], rebuilds the typed seed for the startup
//! restart-load ([`Registry::seed_persisted`](crate::registry::Registry::seed_persisted)).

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

/// Build the durable row for `rec` at the given `lifecycle` (the shared core of
/// [`lingering_row`]/[`live_row`]). `argv_repr` is serialized as JSON (the Store treats the
/// column opaquely); it already honors `persist-argv` (the record carries the redacted-or-full
/// [`ArgvRepr`] the host chose). The D17 provenance flags come from the record's editable
/// metadata. `finalized_at` is always `None` — finalizing is the Store's `finalize_exited`
/// path only (the §12 invariant), never an upsert.
fn instance_row(rec: &InstanceRecord, lifecycle: Lifecycle) -> InstanceRow {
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
        lifecycle,
        finalized_at: None,
        name_operator_set: rec.name_operator_set(),
        description_operator_set: rec.description_operator_set(),
    }
}

/// Build the durable **lingering EXITED** row for a record the Coordinator just reconciled
/// to EXITED (§5.5 host-gone / the Reconciler) — the lifecycle is forced `lingering`
/// regardless of the (already-EXITED) status.
#[must_use]
pub fn lingering_row(rec: &InstanceRecord) -> InstanceRow {
    instance_row(rec, Lifecycle::Lingering)
}

/// Build the durable row reflecting the record's **current** lifecycle — `active` while
/// running, `lingering` once its status is EXITED (M4 line 81). This is the general
/// live-persistence path (a host `Register`/`StatusUpdate`, an operator metadata edit): a
/// restart reloads an `active` row as awaiting-reconnect and an EXITED row as EXITED-lingering
/// (§5.5/§12), exactly mirroring what the host-gone reconcile path persists.
#[must_use]
pub fn live_row(rec: &InstanceRecord) -> InstanceRow {
    let lifecycle = if rec.status == Status::Exited {
        Lifecycle::Lingering
    } else {
        Lifecycle::Active
    };
    instance_row(rec, lifecycle)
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
        // D17 provenance: a persisted operator-set name/description re-marks the seeded
        // record operator-owned, so a host re-`Register` after a restart cannot clobber it.
        name_operator_set: row.name_operator_set,
        description_operator_set: row.description_operator_set,
        manual_label: row.manual_label,
        // The note lives in the separate `notes` table (not on this row); the daemon attaches
        // it after loading, matched by key (§12). Seeded `None` here.
        note: None,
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

/// Build the typed restart-load seeds from the durable dashboard rows + notes (§12): map each
/// row through [`persisted_from_row`] and attach its operator note by key. Returns the seeds and
/// the count of rows that failed to map (corrupt/finalized — skipped). Shared by the daemon
/// startup ([`crate::daemon`]) and the §18 restart-reload test so both exercise the same mapping.
#[must_use]
pub fn seeds_from_persistence(
    rows: Vec<InstanceRow>,
    notes: Vec<(String, String, String)>,
) -> (Vec<PersistedInstance>, usize) {
    use std::collections::HashMap;
    let notes_by_key: HashMap<(String, String), String> =
        notes.into_iter().map(|(h, i, n)| ((h, i), n)).collect();
    let mut skipped = 0_usize;
    let seeds = rows
        .into_iter()
        .filter_map(|row| {
            let mut p = persisted_from_row(row);
            match &mut p {
                Some(pi) => {
                    let key = (pi.host_id.to_string(), pi.instance_id.as_str().to_string());
                    pi.note = notes_by_key.get(&key).cloned();
                }
                None => skipped += 1,
            }
            p
        })
        .collect();
    (seeds, skipped)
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
    fn live_row_picks_active_or_lingering_by_status() {
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(11));
        let id = InstanceId::parse("ABCDEFGH").unwrap();
        let key = (host, id);
        r.register(
            &key,
            1,
            crate::registry::RegisterFields {
                host_label: "laptop".into(),
                name: "n".into(),
                description: "d".into(),
                host_pid: 1,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 1,
                },
                cwd: "/p".into(),
                started_at: 1,
                attach_endpoint: crawmux_core::wire::AttachEndpoint::LocalSocket("/s".into()),
            },
            1_000,
        );
        // A running record persists `active`.
        assert_eq!(live_row(r.get(&key).unwrap()).lifecycle, Lifecycle::Active);
        // Once EXITED it persists `lingering` (a restart reloads it EXITED-lingering, §5.5).
        r.reconcile_to_exited(&key, 2_000, ExitReason::Other);
        assert_eq!(
            live_row(r.get(&key).unwrap()).lifecycle,
            Lifecycle::Lingering
        );
    }

    #[test]
    fn operator_provenance_round_trips_through_the_row() {
        // D17: an operator-set name/description carries its provenance into the row and back
        // out through `persisted_from_row`, so a restart can re-mark the record operator-owned.
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(13));
        let id = InstanceId::parse("ABCDEFGH").unwrap();
        let key = (host, id);
        r.register(
            &key,
            1,
            crate::registry::RegisterFields {
                host_label: "laptop".into(),
                name: "host-name".into(),
                description: "host-desc".into(),
                host_pid: 1,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 1,
                },
                cwd: "/p".into(),
                started_at: 1,
                attach_endpoint: crawmux_core::wire::AttachEndpoint::LocalSocket("/s".into()),
            },
            1_000,
        );
        r.set_operator_name(&key, "operator-name".into());

        let row = live_row(r.get(&key).unwrap());
        assert!(
            row.name_operator_set,
            "operator-set name → provenance on row"
        );
        assert!(!row.description_operator_set, "description stays host-set");
        assert_eq!(row.name.as_deref(), Some("operator-name"));

        let back = persisted_from_row(row).expect("well-formed row");
        assert!(back.name_operator_set);
        assert!(!back.description_operator_set);
        assert_eq!(back.name, "operator-name");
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
