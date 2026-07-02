//! M3 DoD — the §18 **wire-codec** test suite. EVERY channel message round-trips in
//! `roundtrip_all.rs` (all 39 variants, both codecs); the representative-per-channel +
//! `InputEvent` round-trips are in `channels.rs`. This file covers the heavier wire
//! types (`ScreenSnapshot` / `ScreenDelta` / `HookEvent`), the codec/version/overflow
//! **rejections**, the VIEWER_HOST frame-budget fit, and ties the wire codec to vt's
//! `apply_delta`. The `--debug-protocol` payload **redaction** is in `src/debug.rs`.
//!
//! Two §18 items have their *behavioral resolver* in a later milestone; the wire branch
//! they ride on is covered here: the injected-**seq-gap** detection round-trips so a
//! receiver can spot a dropped frame ([`a_seq_gap_between_wire_deltas_is_detectable`]) —
//! the `RequestSnapshot` **resync** is the M5 ViewerHub; and bracketed-paste
//! **reassembly** is M5 (the paste `InputEvent`s round-trip in `channels.rs`).
//! STATUS-token **validation** is M6 (the token round-trips inside `HookEvent` here).

use std::fmt::Debug;

use crawmux_core::config::Config;
use crawmux_core::grid::{Cell, CellAttrs, CellWidth, Color, Rgb};
use crawmux_core::hook::{HookEvent, StatusToken};
use crawmux_core::ids::InstanceId;
use crawmux_core::screen::{ScreenDelta, MAX_TITLE_BYTES};
use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
use crawmux_proto::hello::{respond_to_hello, Hello, HelloError, PeerRole};
use crawmux_proto::status::decode_status_frame;
use crawmux_proto::{ChannelId, CodecId, PROTO_MAJOR};
use crawmux_vt::neutral::apply_delta;
use crawmux_vt::{Vt100Backend, VtBackend};
use serde::de::DeserializeOwned;
use serde::Serialize;

const BOTH: &[CodecId] = &[CodecId::Postcard, CodecId::JsonDebug];
/// The Coordinator's served channels (`coord.sock`); the Session Host serves only
/// VIEWER_HOST. Threaded into `respond_to_hello` so the channel gate is satisfied and
/// the test exercises the version/codec path it means to.
const COORD_CHANNELS: &[ChannelId] = &[ChannelId::HostCoord, ChannelId::ViewerCoord];
const HOST_CHANNELS: &[ChannelId] = &[ChannelId::ViewerHost];

/// Round-trip `value` through both codecs and assert it survives unchanged.
fn roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    for codec in [CodecId::Postcard, CodecId::JsonDebug] {
        let bytes = encode_body(value, codec).expect("encode");
        let back: T = decode_body(&bytes, codec).expect("decode");
        assert_eq!(&back, value, "round-trip mismatch under {codec:?}");
    }
}

fn sample_hook_event() -> HookEvent {
    HookEvent {
        instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
        token: StatusToken::new("a-secret-token"),
        session_id: Some("11111111-2222-3333-4444-555555555555".into()),
        event_name: "PreToolUse".into(),
        subtype: None,
        detail: Some("host-local detail".into()),
        ts: 1_700_000_000_000,
        tool_name: Some("Bash".into()),
    }
}

// ---- round-trip the heavy wire bodies (the simple enums are in channels.rs) --------

#[test]
fn snapshot_delta_and_hook_event_round_trip_in_both_codecs() {
    let mut b = Vt100Backend::new(20, 4, 64);
    b.feed_bytes(b"hello");
    let snapshot = b.snapshot();
    roundtrip(&snapshot);

    b.feed_bytes(b" world\r\nsecond line");
    let delta = b.diff(&snapshot);
    roundtrip(&delta);

    roundtrip(&sample_hook_event());
}

// ---- delta apply: a Delta round-tripped through the codec reconstructs the grid -----

#[test]
fn a_delta_through_the_codec_reconstructs_the_grid() {
    let mut b = Vt100Backend::new(24, 6, 64);
    b.feed_bytes(b"line one\r\nline two");
    let baseline = b.snapshot();

    b.feed_bytes(b"\r\nthird\x1b[2J\x1b[Hcleared then redrawn");
    let target = b.snapshot();
    let delta = b.diff(&baseline);

    // Guard against a vacuous reconstruction: the grid genuinely changed and the delta
    // genuinely carries ops (else the final equality would pass trivially).
    assert_ne!(
        baseline, target,
        "the baseline and target grids must differ"
    );
    assert!(!delta.ops.is_empty(), "the delta must carry ops");

    // Send the delta over the wire (postcard) and rebuild from the baseline.
    let bytes = encode_body(&delta, CodecId::Postcard).unwrap();
    let wire_delta: ScreenDelta = decode_body(&bytes, CodecId::Postcard).unwrap();

    let mut reconstructed = baseline.clone();
    assert_ne!(reconstructed, target); // pre-condition: apply must do work
    apply_delta(&mut reconstructed, &wire_delta);
    assert_eq!(
        reconstructed, target,
        "applying the wire delta to the baseline must reproduce the current grid"
    );
}

// ---- codec mismatch is a hard rejection, not a silent mis-decode -------------------

#[test]
fn a_codec_mismatch_is_rejected() {
    // At the Hello: a postcard-only peer rejects a json-debug requester.
    let json_hello = Hello::new(ChannelId::ViewerCoord, CodecId::JsonDebug);
    let ack = respond_to_hello(
        &json_hello,
        PeerRole::Coordinator,
        1,
        Some(0),
        COORD_CHANNELS,
        &[CodecId::Postcard],
    );
    assert!(!ack.ok);
    assert_eq!(ack.error_code, Some(HelloError::UnsupportedCodec));

    // At the body: bytes encoded as postcard do not silently decode as json.
    let event = sample_hook_event();
    let postcard = encode_body(&event, CodecId::Postcard).unwrap();
    assert!(decode_body::<HookEvent>(&postcard, CodecId::JsonDebug).is_err());
}

// ---- version mismatch: typed, actionable, surfaces the RESPONDER's version + pid ----

#[test]
fn a_version_mismatch_is_a_typed_rejection_surfacing_the_responder_identity() {
    let future = Hello {
        channel: ChannelId::HostCoord,
        proto_major: PROTO_MAJOR + 1,
        proto_minor: 0,
        codec: CodecId::Postcard,
    };

    // HOST_COORD and VIEWER_COORD are answered by the Coordinator → its version + pid.
    for channel in [ChannelId::HostCoord, ChannelId::ViewerCoord] {
        let hello = Hello { channel, ..future };
        let coord_pid = 5_555;
        let ack = respond_to_hello(
            &hello,
            PeerRole::Coordinator,
            coord_pid,
            Some(2),
            COORD_CHANNELS,
            BOTH,
        );
        // It RETURNS a typed rejection (never blocks/hangs on a version mismatch).
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(HelloError::UnsupportedProtocol));
        assert_eq!(ack.peer_role, PeerRole::Coordinator);
        assert_eq!(ack.peer_pid, coord_pid);
        assert_eq!(ack.peer_proto_major, PROTO_MAJOR); // ours, so the peer can act
                                                       // The Coordinator's reject still carries its live-instance guidance (D-…).
        assert_eq!(ack.live_instance_count, Some(2));
        assert!(ack.message.is_some(), "the rejection must be actionable");
    }

    // VIEWER_HOST is answered by the Session Host → its version + pid.
    let hello = Hello {
        channel: ChannelId::ViewerHost,
        ..future
    };
    let host_pid = 7_777;
    let ack = respond_to_hello(&hello, PeerRole::Host, host_pid, None, HOST_CHANNELS, BOTH);
    assert!(!ack.ok);
    assert_eq!(ack.error_code, Some(HelloError::UnsupportedProtocol));
    assert_eq!(ack.peer_role, PeerRole::Host);
    assert_eq!(ack.peer_pid, host_pid);
    // A Host has no live-instance count to offer (that is the Coordinator's).
    assert_eq!(ack.live_instance_count, None);
}

// ---- STATUS skew is reported distinctly (the full set is in status.rs) -------------

#[test]
fn a_status_version_skew_is_surfaced() {
    let event = sample_hook_event();
    let mut frame = crawmux_proto::status::encode_status_frame(&event).unwrap();
    frame[4] = 99; // an unknown frame_version
    assert!(matches!(
        decode_status_frame(&frame),
        Err(crawmux_proto::status::StatusFrameError::VersionSkew(99))
    ));
}

// ---- seq-gap: a dropped frame is detectable on the wire (resync is M5) --------------

#[test]
fn a_seq_gap_between_wire_deltas_is_detectable() {
    // The viewer's gap→RequestSnapshot resync is M5 (the ViewerHub); here we verify the
    // WIRE primitive it relies on — the per-frame `seq` round-trips so a receiver can
    // spot a missing frame.
    let mut b = Vt100Backend::new(10, 2, 64);
    b.feed_bytes(b"a");
    let base = b.snapshot();
    b.feed_bytes(b"b");
    let d = b.diff(&base);

    let mut d_n = d.clone();
    d_n.seq = 5;
    let mut d_gap = d;
    d_gap.seq = 7; // frame 6 was dropped

    let r_n: ScreenDelta = decode_body(
        &encode_body(&d_n, CodecId::Postcard).unwrap(),
        CodecId::Postcard,
    )
    .unwrap();
    let r_gap: ScreenDelta = decode_body(
        &encode_body(&d_gap, CodecId::Postcard).unwrap(),
        CodecId::Postcard,
    )
    .unwrap();
    assert_eq!(r_n.seq, 5);
    assert_eq!(r_gap.seq, 7);
    assert!(
        r_gap.seq > r_n.seq + 1,
        "a dropped frame is observable as a seq gap on the wire"
    );
}

// ---- frame overflow: per-channel max_frame_length enforced both ways + grid fit -----

#[test]
fn an_over_budget_frame_is_rejected_on_both_encode_and_decode() {
    use tokio_util::bytes::{Bytes, BytesMut};
    use tokio_util::codec::{Decoder, Encoder};

    let max = 64;
    let mut codec = length_delimited(max);

    // Decode side (the receive-side DoS guard): a length prefix exceeding the budget is
    // rejected as soon as the length field is read, before any body is buffered.
    let mut just_len = BytesMut::new();
    just_len.extend_from_slice(&((max as u32) + 1_000).to_be_bytes());
    let derr = codec
        .decode(&mut just_len)
        .expect_err("an over-budget length prefix must be rejected before buffering a body");
    assert_eq!(derr.kind(), std::io::ErrorKind::InvalidData);

    // Encode side (the send-side guard): the host cannot put an over-budget frame on the
    // wire in the first place.
    let mut out = BytesMut::new();
    let eerr = codec
        .encode(Bytes::from(vec![0u8; max + 1_000]), &mut out)
        .expect_err("an over-budget body must be rejected on encode");
    assert!(
        matches!(
            eerr.kind(),
            std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData
        ),
        "unexpected encode error kind: {:?}",
        eerr.kind()
    );
    assert!(
        out.is_empty(),
        "an over-budget frame must not be partially written"
    );
}

#[test]
fn a_worst_case_max_grid_snapshot_fits_the_derived_viewer_host_budget() {
    // §7.3/§18: the VIEWER_HOST frame budget is the canonical
    // `Config::derived_max_frame_bytes()` (`max_cells` × (max_glyph_bytes + per-cell
    // overhead) + header + the capped title), sized so a FULL ScreenSnapshot always
    // fits. The budget is the **postcard** (canonical) size; json-debug is a debug-only
    // aid and is not frame-budget-constrained.
    let cfg = Config::default();
    let budget = cfg.derived_max_frame_bytes();
    assert!(
        budget <= cfg.hard_frame_ceiling_bytes,
        "the derived budget must respect the hard ceiling"
    );

    let cols = cfg.max_cols;
    let rows = cfg.max_rows;
    let cells = (cols as usize) * (rows as usize);
    assert_eq!(
        cells, cfg.max_cells as usize,
        "default config has max_cells == max_cols*max_rows, so a full-grid snapshot \
         is exactly the max_cells worst case the budget covers"
    );

    // Build a genuine WORST-CASE snapshot: every cell carries a max-bytes glyph, RGB
    // fg+bg, and every rendition attribute; plus a max-length title. (Take a real
    // backend snapshot for a valid cursor/default-colors, then overwrite the cells.)
    let mut b = Vt100Backend::new(cols, rows, 64);
    b.feed_bytes(b"W");
    let mut snap = b.snapshot();
    let worst = Cell {
        glyph: "x".repeat(cfg.max_glyph_bytes),
        fg: Color::Rgb(Rgb { r: 1, g: 2, b: 3 }),
        bg: Color::Rgb(Rgb { r: 4, g: 5, b: 6 }),
        attrs: CellAttrs::all(),
        width: CellWidth::Single,
    };
    snap.cells = vec![worst; cells];
    snap.title = Some("z".repeat(MAX_TITLE_BYTES));

    let body = encode_body(&snap, CodecId::Postcard).unwrap();
    assert!(
        body.len() <= budget,
        "worst-case max-grid snapshot {} bytes exceeds the VIEWER_HOST budget {budget}",
        body.len()
    );
}
