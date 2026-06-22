//! M3 line 64: every connection-channel message enum (HOST_COORD / VIEWER_COORD /
//! VIEWER_HOST) round-trips through the proto codec in **both** codecs.
//!
//! The enums + their postcard variant order are defined and pinned in
//! `crawmux-core::wire` (P1). This verifies the proto layer wraps those core bodies —
//! in particular the json-debug path, which the core's postcard pinning tests do not
//! exercise. (`InputEvent` + the STATUS `HookEvent` are line 65.)

use std::fmt::Debug;

use crawmux_core::ids::InstanceId;
use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
use crawmux_core::wire::viewer_coord::{CoordToViewer, ViewerToCoord};
use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
use crawmux_core::wire::HostId;
use crawmux_proto::codec::{decode_body, encode_body};
use crawmux_proto::CodecId;
use serde::de::DeserializeOwned;
use serde::Serialize;

/// Round-trip `value` through both codecs and assert it survives unchanged.
fn roundtrip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    for codec in [CodecId::Postcard, CodecId::JsonDebug] {
        let bytes = encode_body(value, codec).expect("encode");
        let back: T = decode_body(&bytes, codec).expect("decode");
        assert_eq!(&back, value, "round-trip mismatch under {codec:?}");
    }
}

fn id() -> InstanceId {
    InstanceId::parse("ABCDEFGH").unwrap()
}

#[test]
fn host_coord_channel_round_trips_in_both_codecs() {
    roundtrip(&HostToCoord::Heartbeat {
        instance_id: id(),
        ts: 42,
    });
    roundtrip(&CoordToHost::Ack {
        ok: true,
        message: Some("registered".into()),
    });
}

#[test]
fn viewer_coord_channel_round_trips_in_both_codecs() {
    roundtrip(&ViewerToCoord::Unsubscribe);
    roundtrip(&CoordToViewer::InstanceRemoved {
        instance_id: id(),
        host_id: HostId::generate(),
    });
}

#[test]
fn viewer_host_channel_round_trips_in_both_codecs() {
    roundtrip(&ViewerToHost::Detach);
    roundtrip(&HostToViewer::Bell);
}

#[test]
fn input_event_key_and_paste_round_trip_in_both_codecs() {
    // §9.3 InputEvent — the Key/Paste framing carried by ViewerToHost::Input.
    roundtrip(&InputEvent::Key {
        code: KeyCode::Char("a".into()),
        mods: Modifiers::CTRL | Modifiers::SHIFT,
        kind: KeyKind::Press,
    });
    roundtrip(&InputEvent::Key {
        code: KeyCode::Enter,
        mods: Modifiers::empty(),
        kind: KeyKind::Press,
    });
    // The bracketed-paste sequence (the host coalesces the chunks; reassembly is the
    // line-67 DoD).
    roundtrip(&InputEvent::PasteBegin);
    roundtrip(&InputEvent::PasteChunk {
        text: "héllo, paste".into(),
    });
    roundtrip(&InputEvent::PasteEnd);
}
