//! Mapping from the in-memory [`InstanceRecord`] to the `VIEWER_COORD` wire row
//! ([`InstanceInfo`]) — the dashboard projection (spec §9.2; M4 line 77).
//!
//! This is the viewer-facing twin of [`crate::rowmap`] (record → durable Store row): it
//! keeps [`crate::handlers::run_viewer`] free of the field-by-field wire construction.
//!
//! **Clock domain (§79/D39b, formalized at M4 line 79):** the dashboard's
//! `started_at`/`last_activity_at` are the **Coordinator-stamped** `first_seen`/`last_seen`
//! (its own wall clock at receipt) — never the host-authored `InstanceRecord::started_at`,
//! which is diagnostics-only and never displayed/ordered. Because the projected
//! `started_at`/`last_activity_at` (which the viewer also orders on, §9.2) are the
//! Coordinator clock, a skewed host clock cannot reorder or misdate the dashboard (§18). The
//! record's `last_status_change_at` is in-memory only and has no wire field here.
//!
//! **`attention_reason`** is the **AttentionModel**'s derivation from
//! `(status, liveness, stall-hint)` over the closed §8.4 set ([`crate::attention::derive`],
//! M4 line 78), recomputed on every projection so a dashboard row always reflects the
//! record's current attention.

use crawmux_core::wire::viewer_coord::InstanceInfo;

use crate::attention;
use crate::registry::InstanceRecord;

/// Project one [`InstanceRecord`] into its `VIEWER_COORD` dashboard row ([`InstanceInfo`]).
/// Operator free-text (`name`/`description`/`note`/`manual_label`) is carried verbatim — the
/// **viewer** sanitizes it at render (§13); the Coordinator must not mangle what it stores.
#[must_use]
pub fn instance_info(rec: &InstanceRecord) -> InstanceInfo {
    InstanceInfo {
        host_id: rec.host_id,
        host_label: rec.host_label.clone(),
        instance_id: rec.instance_id.clone(),
        name: rec.name().to_string(),
        description: rec.description().to_string(),
        note: rec.note.clone(),
        manual_label: rec.manual_label.clone(),
        program: rec.program.clone(),
        cwd: rec.cwd.clone(),
        status: rec.status,
        liveness: rec.liveness,
        status_summary: rec.status_summary.clone(),
        // Derived by the AttentionModel from (status, liveness, stall-hint), §8.4.
        attention_reason: attention::derive(rec.status, rec.liveness, rec.stall_hint),
        exit_code: rec.exit_code,
        // §79: display/order by the Coordinator clock, not the host-authored timestamps.
        last_activity_at: rec.last_seen,
        started_at: rec.first_seen,
        attach_endpoint: rec.attach_endpoint.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{RegisterFields, Registry, StatusFields};
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{AttentionReason, Liveness, Status, StatusSummary};
    use crawmux_core::wire::{ArgvRepr, AttachEndpoint, ExitReason, HostId, StallHint};
    use uuid::Uuid;

    fn fields() -> RegisterFields {
        RegisterFields {
            host_label: "laptop".into(),
            name: "build".into(),
            description: "the build session".into(),
            host_pid: 4242,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 2,
            },
            cwd: "/home/u/proj".into(),
            started_at: 1_700_000_000_000, // host-authored — must NOT surface as started_at
            attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
        }
    }

    #[test]
    fn instance_info_projects_the_record_with_the_coordinator_clock() {
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(7));
        let id = InstanceId::parse("ABCDEFGH").unwrap();
        let key = (host, id.clone());
        r.register(&key, 1, fields(), 1_000); // first_seen = 1_000 (Coordinator clock)
        r.apply_status(
            &key,
            1,
            StatusFields {
                status: Status::Working,
                status_summary: Some(StatusSummary::Working),
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
            },
            1_500, // last_seen = 1_500
        );
        r.set_note(&key, "flaky".into());
        r.set_manual_label(&key, "blocked".into());

        let info = instance_info(r.get(&key).unwrap());
        assert_eq!(info.host_id, host);
        assert_eq!(info.instance_id, id);
        assert_eq!(info.name, "build");
        assert_eq!(info.description, "the build session");
        assert_eq!(info.note.as_deref(), Some("flaky"));
        assert_eq!(info.manual_label.as_deref(), Some("blocked"));
        assert_eq!(info.program, "claude");
        assert_eq!(info.status, Status::Working);
        assert_eq!(info.liveness, Liveness::Live);
        assert_eq!(info.status_summary, Some(StatusSummary::Working));
        // A healthy WORKING + live host with no stall hint needs no attention (§8.4).
        assert_eq!(info.attention_reason, None);
        // §79: Coordinator-stamped clock, NOT the host-authored started_at.
        assert_eq!(info.started_at, 1_000, "started_at = first_seen");
        assert_eq!(info.last_activity_at, 1_500, "last_activity_at = last_seen");
        assert_ne!(
            info.started_at, 1_700_000_000_000,
            "the host-authored started_at must never surface on the dashboard (§79)"
        );
    }

    #[test]
    fn instance_info_carries_an_exited_records_exit_fields() {
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(1));
        let key = (host, InstanceId::parse("ABCDEFGH").unwrap());
        r.register(&key, 1, fields(), 1_000);
        r.apply_status(
            &key,
            1,
            StatusFields {
                status: Status::Exited,
                status_summary: Some(StatusSummary::Exited),
                stall_hint: None,
                exit_code: Some(3),
                exit_reason: Some(ExitReason::NonzeroExit),
            },
            2_000,
        );
        let info = instance_info(r.get(&key).unwrap());
        assert_eq!(info.status, Status::Exited);
        assert_eq!(info.exit_code, Some(3));
        // The AttentionModel derives `exited` for a terminal record (§8.4).
        assert_eq!(info.attention_reason, Some(AttentionReason::Exited));
    }

    #[test]
    fn a_skewed_host_started_at_never_reaches_or_reorders_the_dashboard() {
        // §79/D39b + §18: host-authored `started_at` is diagnostics-only. Two instances are
        // registered in Coordinator-clock order A-then-B (first_seen 1_000 then 2_000), but
        // the hosts claim the OPPOSITE order via wildly skewed `started_at` (A far-future
        // `u64::MAX`, B at the epoch `0`). The dashboard must (a) show the Coordinator clock,
        // never the host value, and (b) order by `started_at` = `first_seen` (Coordinator
        // clock), so a skewed host clock cannot reorder the rows.
        let mut r = Registry::new();
        let id = InstanceId::parse("ABCDEFGH").unwrap();
        let key_a = (HostId::from_uuid(Uuid::from_u128(1)), id.clone());
        let key_b = (HostId::from_uuid(Uuid::from_u128(2)), id);

        let mut fa = fields();
        fa.name = "alpha".into();
        fa.started_at = u64::MAX; // host claims a far-future start
        r.register(&key_a, 1, fa, 1_000); // Coordinator first_seen = 1_000

        let mut fb = fields();
        fb.name = "beta".into();
        fb.started_at = 0; // host claims an epoch start
        r.register(&key_b, 2, fb, 2_000); // Coordinator first_seen = 2_000

        // (A skewed host `activity_at` never even reaches the registry — the handler drops
        // it — so `last_activity_at` is purely the Coordinator clock.)
        let working = StatusFields {
            status: Status::Working,
            status_summary: Some(StatusSummary::Working),
            stall_hint: None,
            exit_code: None,
            exit_reason: None,
        };
        r.apply_status(&key_a, 1, working.clone(), 1_500);
        r.apply_status(&key_b, 2, working, 2_500);

        let a = instance_info(r.get(&key_a).unwrap());
        let b = instance_info(r.get(&key_b).unwrap());

        // (a) The displayed timestamps are the Coordinator clock, never the host values.
        assert_eq!(a.started_at, 1_000);
        assert_eq!(b.started_at, 2_000);
        assert_eq!(a.last_activity_at, 1_500);
        assert_eq!(b.last_activity_at, 2_500);
        assert_ne!(
            a.started_at,
            u64::MAX,
            "host far-future start must not surface"
        );
        assert_ne!(b.started_at, 0, "host epoch start must not surface");

        // (b) Ordering by `started_at` follows the Coordinator clock (alpha before beta),
        // NOT the host-claimed order (which would sort beta's epoch-0 before alpha's
        // `u64::MAX`). The rows start in the host-claimed order to make the sort meaningful.
        let mut rows = [b, a];
        rows.sort_by_key(|i| i.started_at);
        assert_eq!(
            rows.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(),
            ["alpha", "beta"],
            "the dashboard orders by the Coordinator clock, not the skewed host started_at"
        );
    }

    #[test]
    fn instance_info_derives_attention_from_the_stall_hint() {
        // End-to-end: a host `denied` stall hint stored on the record surfaces as the
        // derived `attention_reason = denied` on the projected dashboard row (§8.4, line 78).
        let mut r = Registry::new();
        let host = HostId::from_uuid(Uuid::from_u128(3));
        let key = (host, InstanceId::parse("ABCDEFGH").unwrap());
        r.register(&key, 1, fields(), 1_000);
        r.apply_status(
            &key,
            1,
            StatusFields {
                status: Status::Working,
                status_summary: Some(StatusSummary::Denied),
                stall_hint: Some(StallHint::Denied),
                exit_code: None,
                exit_reason: None,
            },
            1_500,
        );
        let info = instance_info(r.get(&key).unwrap());
        assert_eq!(info.status, Status::Working);
        assert_eq!(info.attention_reason, Some(AttentionReason::Denied));
    }
}
