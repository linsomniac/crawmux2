//! Frame codec (§9): a `LengthDelimitedCodec` (u32 big-endian length prefix) with a
//! per-channel `max_frame_length`, and message-body (de)serialization via the
//! [`CodecId`] selected at `Hello`.

use std::fmt;

use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio_util::codec::LengthDelimitedCodec;

use crate::CodecId;

/// The hard frame ceiling (§7.3/§14): no channel's `max_frame_length` may exceed
/// this, and a config whose derived worst-case frame would exceed it is rejected at
/// startup. Single source of truth with the core config validation (which rejects an
/// operator `hard_frame_ceiling_bytes` above it).
pub const FRAME_CEILING: usize = crawmux_core::config::ABSOLUTE_FRAME_CEILING_BYTES; // 16 MiB

/// Default `max_frame_length` for the coordinator-socket channels (HOST_COORD /
/// VIEWER_COORD) — their messages are small control/dashboard frames (§9).
pub const COORD_MAX_FRAME: usize = 4 * 1024 * 1024; // 4 MiB

// The VIEWER_HOST `max_frame_length` is **derived from the grid caps** so a full
// max-grid `ScreenSnapshot` always fits (§7.3/§9). The derivation is the canonical
// `crawmux_core::config::Config::derived_max_frame_bytes()` (it now also accounts for
// the capped title); the ViewerHub (M5) clamps it to [`FRAME_CEILING`] via
// `length_delimited`. Do not duplicate that formula here.

/// Build a `LengthDelimitedCodec` with a u32 big-endian length prefix and the given
/// `max_frame_length` (an over-sized frame is reported as an error / dropped, never
/// allocated). `max_frame_length` is clamped to the [`FRAME_CEILING`] as a backstop —
/// callers derive the per-channel value (a small constant for the coord channels, and
/// for VIEWER_HOST a value sized to the largest supported grid so a full
/// `ScreenSnapshot` always fits, §7.4) and reject an over-budget config at startup.
#[must_use]
pub fn length_delimited(max_frame_length: usize) -> LengthDelimitedCodec {
    LengthDelimitedCodec::builder()
        .length_field_length(4) // u32, big-endian (the default byte order)
        .max_frame_length(max_frame_length.min(FRAME_CEILING))
        .new_codec()
}

/// An error (de)serializing a message body.
#[derive(Debug)]
pub enum BodyError {
    Postcard(postcard::Error),
    Json(serde_json::Error),
    /// The frame body decoded a value but left trailing bytes — one frame must be
    /// exactly one body (a corrupt/oversized/ambiguous frame, §9).
    TrailingBytes(usize),
}

impl fmt::Display for BodyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Postcard(e) => write!(f, "postcard codec error: {e}"),
            Self::Json(e) => write!(f, "json codec error: {e}"),
            Self::TrailingBytes(n) => write!(f, "{n} trailing bytes after the frame body"),
        }
    }
}

impl std::error::Error for BodyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Postcard(e) => Some(e),
            Self::Json(e) => Some(e),
            Self::TrailingBytes(_) => None,
        }
    }
}

/// Encode a message body with the selected codec.
pub fn encode_body<T: Serialize>(value: &T, codec: CodecId) -> Result<Vec<u8>, BodyError> {
    match codec {
        CodecId::Postcard => postcard::to_stdvec(value).map_err(BodyError::Postcard),
        CodecId::JsonDebug => serde_json::to_vec(value).map_err(BodyError::Json),
    }
}

/// Decode a message body with the selected codec. Decoding is **exact-frame**: the
/// whole `bytes` slice must be consumed (postcard's `from_bytes` would silently ignore
/// a trailing junk suffix, so we use `take_from_bytes` and reject any remainder;
/// `serde_json::from_slice` already rejects trailing data). This keeps the
/// one-frame-one-body boundary and turns a codec mismatch / padded frame into a hard
/// error, never a silent partial decode (§9).
pub fn decode_body<T: DeserializeOwned>(bytes: &[u8], codec: CodecId) -> Result<T, BodyError> {
    match codec {
        CodecId::Postcard => {
            let (value, rest) = postcard::take_from_bytes(bytes).map_err(BodyError::Postcard)?;
            if rest.is_empty() {
                Ok(value)
            } else {
                Err(BodyError::TrailingBytes(rest.len()))
            }
        }
        CodecId::JsonDebug => serde_json::from_slice(bytes).map_err(BodyError::Json),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    struct Msg {
        a: u32,
        b: String,
        c: Vec<u8>,
    }

    fn sample() -> Msg {
        Msg {
            a: 42,
            b: "héllo".into(),
            c: vec![1, 2, 3, 255],
        }
    }

    #[test]
    fn postcard_body_round_trips() {
        let m = sample();
        let bytes = encode_body(&m, CodecId::Postcard).unwrap();
        assert_eq!(decode_body::<Msg>(&bytes, CodecId::Postcard).unwrap(), m);
    }

    #[test]
    fn json_body_round_trips() {
        let m = sample();
        let bytes = encode_body(&m, CodecId::JsonDebug).unwrap();
        assert_eq!(decode_body::<Msg>(&bytes, CodecId::JsonDebug).unwrap(), m);
    }

    #[test]
    fn the_two_codecs_produce_distinct_wire_bytes() {
        // postcard is compact binary; json is human-readable text — they must not be
        // confusable (a codec-mismatch is then a hard decode error, §9).
        let m = sample();
        let pc = encode_body(&m, CodecId::Postcard).unwrap();
        let js = encode_body(&m, CodecId::JsonDebug).unwrap();
        assert_ne!(pc, js);
        // Decoding postcard bytes as json (the mismatch) fails, not mis-decodes.
        assert!(decode_body::<Msg>(&pc, CodecId::JsonDebug).is_err());
    }

    #[test]
    fn postcard_decode_rejects_trailing_junk() {
        // A valid postcard body with appended junk must be a hard error (one frame =
        // one body), not a silent prefix-decode.
        let m = sample();
        let mut bytes = encode_body(&m, CodecId::Postcard).unwrap();
        bytes.extend_from_slice(b"junk");
        match decode_body::<Msg>(&bytes, CodecId::Postcard) {
            Err(BodyError::TrailingBytes(4)) => {}
            other => panic!("expected TrailingBytes(4), got {other:?}"),
        }
    }

    #[test]
    fn max_frame_length_is_clamped_to_the_ceiling() {
        let codec = length_delimited(usize::MAX);
        assert_eq!(codec.max_frame_length(), FRAME_CEILING);
        let codec = length_delimited(COORD_MAX_FRAME);
        assert_eq!(codec.max_frame_length(), COORD_MAX_FRAME);
    }
}
