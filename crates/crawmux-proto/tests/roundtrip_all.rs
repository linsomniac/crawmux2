//! M3 §18 DoD — **round-trip EVERY message on ALL channels** through the proto
//! codec in **both** codecs (postcard + json-debug), proving postcard/JSON
//! equivalence.
//!
//! `channels.rs` (line 64) and `dod.rs` round-trip a *representative* per channel
//! plus the heavy bodies (`ScreenSnapshot`/`ScreenDelta`/`HookEvent`); this file is
//! the **exhaustive** companion — it constructs a value of EVERY top-level variant
//! of all six channel enums and round-trips each through both codecs, so a newly
//! added (or wire-broken) variant fails here rather than slipping through. One
//! `#[test]` per channel enum (six tests) plus the shared helper.
//!
//! The construction patterns mirror the core wire submodules' own `#[cfg(test)]`
//! pinning tests (`host_to_coord_indices_are_pinned`, …); the `Snapshot`/`Delta`
//! bodies are built from a real `Vt100Backend` (the same path `dod.rs` uses).
//!
//! One `#[test]` per channel **enum** — `{HostToCoord, CoordToHost,
//! ViewerToCoord, CoordToViewer, ViewerToHost, HostToViewer}` (six tests).

use std::fmt::Debug;

use crawmux_core::ids::InstanceId;
use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
use crawmux_core::status::{AttentionReason, Liveness, Status, StatusSummary, SummaryTail};
use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
use crawmux_core::wire::viewer_coord::{CoordToViewer, HistoryEvent, InstanceInfo, ViewerToCoord};
use crawmux_core::wire::viewer_host::{DeniedReason, HostToViewer, ViewerToHost};
use crawmux_core::wire::{ArgvRepr, AttachEndpoint, ExitReason, HostId, ReqId, Role, StallHint};
use crawmux_proto::codec::{decode_body, encode_body};
use crawmux_proto::CodecId;
use crawmux_vt::{Vt100Backend, VtBackend};
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Round-trip `value` through both codecs and assert it survives unchanged
/// (proves postcard ⇄ json-debug equivalence for the value's type).
fn roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    for codec in [CodecId::Postcard, CodecId::JsonDebug] {
        let bytes = encode_body(value, codec).expect("encode");
        let back: T = decode_body(&bytes, codec).expect("decode");
        assert_eq!(&back, value, "round-trip mismatch under {codec:?}");
    }
}

fn iid() -> InstanceId {
    InstanceId::parse("ABCDEFGH").unwrap()
}

/// A full dashboard row (mirrors `viewer_coord::tests::info`).
fn info() -> InstanceInfo {
    InstanceInfo {
        host_id: HostId::generate(),
        host_label: "laptop".into(),
        instance_id: iid(),
        name: "build".into(),
        description: "build session".into(),
        note: Some("flaky".into()),
        manual_label: Some("pinned".into()),
        program: "claude".into(),
        cwd: "/home/u/p".into(),
        status: Status::Working,
        liveness: Liveness::Live,
        status_summary: Some(StatusSummary::Working),
        attention_reason: Some(AttentionReason::Permission),
        exit_code: None,
        last_activity_at: 1_700_000_000_100,
        started_at: 1_700_000_000_000,
        attach_endpoint: AttachEndpoint::LocalSocket("/run/u/1000/crawmux/i.sock".into()),
    }
}

// ---- HOST_COORD (§9.1) -------------------------------------------------------------

#[test]
fn host_to_coord_every_variant_round_trips_in_both_codecs() {
    // HostToCoord — all 5 variants.
    roundtrip(&HostToCoord::ReserveId {
        host_id: HostId::generate(),
        instance_id: iid(),
    });
    roundtrip(&HostToCoord::Register {
        host_id: HostId::generate(),
        host_label: "laptop".into(),
        instance_id: iid(),
        name: "build".into(),
        description: "the build session".into(),
        host_pid: 4242,
        program: "claude".into(),
        argv_repr: ArgvRepr::Redacted {
            program_basename: "claude".into(),
            argc: 2,
        },
        cwd: "/home/u/proj".into(),
        started_at: 1_700_000_000_000,
        attach_endpoint: AttachEndpoint::LocalSocket(
            "/run/user/1000/crawmux/inst-ABCDEFGH.sock".into(),
        ),
    });
    roundtrip(&HostToCoord::StatusUpdate {
        instance_id: iid(),
        status: Status::WaitingInput,
        status_summary: Some(StatusSummary::AwaitingPermission {
            tool: SummaryTail::new("Bash"),
        }),
        stall_hint: Some(StallHint::Stalled),
        exit_code: None,
        exit_reason: None,
        activity_at: 1_700_000_000_100,
    });
    roundtrip(&HostToCoord::StatusUpdate {
        instance_id: iid(),
        status: Status::Exited,
        status_summary: Some(StatusSummary::Exited),
        stall_hint: Some(StallHint::Error),
        exit_code: Some(1),
        exit_reason: Some(ExitReason::NonzeroExit),
        activity_at: 1_700_000_000_200,
    });
    roundtrip(&HostToCoord::Heartbeat {
        instance_id: iid(),
        ts: 1_700_000_000_300,
    });
    roundtrip(&HostToCoord::Deregister {
        instance_id: iid(),
        exit_code: Some(0),
        reason: "child exited".into(),
    });
}

#[test]
fn coord_to_host_every_variant_round_trips_in_both_codecs() {
    // CoordToHost — all 5 variants.
    roundtrip(&CoordToHost::IdResult {
        ok: false,
        resample: true,
    });
    roundtrip(&CoordToHost::Ack {
        ok: true,
        message: Some("registered".into()),
    });
    roundtrip(&CoordToHost::ApplyMetadata {
        instance_id: iid(),
        name: Some("renamed".into()),
        description: None,
    });
    roundtrip(&CoordToHost::Terminate {
        instance_id: iid(),
        grace_ms: 5000,
        force: false,
    });
    roundtrip(&CoordToHost::FinalizeExited { instance_id: iid() });
}

// ---- VIEWER_COORD (§9.2) -----------------------------------------------------------

#[test]
fn viewer_to_coord_every_variant_round_trips_in_both_codecs() {
    // ViewerToCoord — all 10 variants.
    roundtrip(&ViewerToCoord::Subscribe);
    roundtrip(&ViewerToCoord::Query);
    roundtrip(&ViewerToCoord::SetName {
        req_id: ReqId(1),
        host_id: HostId::generate(),
        instance_id: iid(),
        name: "renamed".into(),
    });
    roundtrip(&ViewerToCoord::SetDescription {
        req_id: ReqId(2),
        host_id: HostId::generate(),
        instance_id: iid(),
        description: "new desc".into(),
    });
    roundtrip(&ViewerToCoord::SetNote {
        req_id: ReqId(3),
        host_id: HostId::generate(),
        instance_id: iid(),
        note: "a note".into(),
    });
    roundtrip(&ViewerToCoord::SetManualLabel {
        req_id: ReqId(4),
        host_id: HostId::generate(),
        instance_id: iid(),
        label: "lbl".into(),
    });
    roundtrip(&ViewerToCoord::Kill {
        req_id: ReqId(5),
        host_id: HostId::generate(),
        instance_id: iid(),
        force: true,
    });
    roundtrip(&ViewerToCoord::Dismiss {
        req_id: ReqId(6),
        host_id: HostId::generate(),
        instance_id: iid(),
    });
    roundtrip(&ViewerToCoord::GetHistory {
        host_id: HostId::generate(),
        instance_id: iid(),
        limit: Some(50),
    });
    roundtrip(&ViewerToCoord::Unsubscribe);
}

#[test]
fn coord_to_viewer_every_variant_round_trips_in_both_codecs() {
    // CoordToViewer — all 6 variants.
    roundtrip(&CoordToViewer::Ack {
        req_id: ReqId(1),
        ok: true,
        message: Some("done".into()),
    });
    roundtrip(&CoordToViewer::History {
        host_id: HostId::generate(),
        instance_id: iid(),
        events: vec![HistoryEvent {
            ts: 1,
            status: Status::Idle,
        }],
    });
    roundtrip(&CoordToViewer::Dashboard {
        instances: vec![info()],
    });
    roundtrip(&CoordToViewer::InstanceAdded { info: info() });
    roundtrip(&CoordToViewer::InstanceUpdated { info: info() });
    roundtrip(&CoordToViewer::InstanceRemoved {
        host_id: HostId::generate(),
        instance_id: iid(),
    });
}

// ---- VIEWER_HOST (§9.3) ------------------------------------------------------------

#[test]
fn viewer_to_host_every_variant_round_trips_in_both_codecs() {
    // ViewerToHost — all 6 variants.
    roundtrip(&ViewerToHost::Attach {
        role: Role::Controller,
        steal: true,
        viewer_cols: 80,
        viewer_rows: 24,
    });
    roundtrip(&ViewerToHost::Input {
        event: InputEvent::Key {
            code: KeyCode::Char("a".into()),
            mods: Modifiers::CTRL | Modifiers::SHIFT,
            kind: KeyKind::Press,
        },
    });
    roundtrip(&ViewerToHost::Resize {
        cols: 100,
        rows: 40,
    });
    roundtrip(&ViewerToHost::RequestSnapshot {
        last_seen_seq: Some(5),
    });
    roundtrip(&ViewerToHost::Detach);
    roundtrip(&ViewerToHost::RequestNewWindow);
}

#[test]
fn host_to_viewer_every_variant_round_trips_in_both_codecs() {
    // The two screen-bearing variants are built from a real Vt100Backend (the same
    // path dod.rs uses) so Snapshot/Delta carry genuine grid content.
    let mut b = Vt100Backend::new(20, 4, 64);
    b.feed_bytes(b"hello");
    let snapshot = b.snapshot();
    b.feed_bytes(b" world\r\nsecond line");
    let delta = b.diff(&snapshot);

    // HostToViewer — all 7 variants.
    roundtrip(&HostToViewer::Attached {
        granted_role: Role::Observer,
        reason: Some("controller held".into()),
        cols: 80,
        rows: 24,
        seq: 1,
    });
    roundtrip(&HostToViewer::Snapshot(snapshot));
    roundtrip(&HostToViewer::Delta(delta));
    roundtrip(&HostToViewer::Bell);
    roundtrip(&HostToViewer::ControllerChanged {
        you_are_now: Role::Controller,
        cols: 80,
        rows: 24,
    });
    roundtrip(&HostToViewer::Exited { exit_code: Some(0) });
    roundtrip(&HostToViewer::Denied {
        reason: DeniedReason::Unsupported,
    });
}
