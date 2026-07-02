//! The §9.4 STATUS frame — a **connectionless** frame with **no `Hello`** (the
//! Claude status hook fires a one-shot `HookEvent` at the host's status socket): a
//! `u32` big-endian length prefix, then a `u8 frame_version`, then the postcard-
//! encoded [`HookEvent`]. A version skew is reported **distinctly** from a malformed
//! body (the host logs it separately, §9.4), and an oversized frame is dropped.

use std::fmt;

use crawmux_core::hook::HookEvent;

use crate::codec::{decode_body, encode_body, BodyError};
use crate::CodecId;

/// The STATUS frame version — the `u8` after the length prefix.
///
/// AIDEV-NOTE: bump only on an incompatible STATUS frame change; the host treats a
/// different value as a logged version skew, not a malformed frame (§9.4).
/// v2: appended `HookEvent.tool_name` (the §8.4 summary-tail source; postcard is
/// not self-describing, so a struct field addition is a frame break).
pub const STATUS_FRAME_VERSION: u8 = 2;

/// Maximum STATUS frame body (`frame_version` + postcard `HookEvent`). A `HookEvent`
/// is small; an oversized frame is dropped (§9.4).
pub const STATUS_MAX_FRAME: usize = 64 * 1024; // 64 KiB

/// The bytes the length prefix + version byte occupy.
const HEADER_LEN: usize = 4 + 1;

/// Why a STATUS frame could not be decoded.
#[derive(Debug)]
pub enum StatusFrameError {
    /// Fewer bytes than the framing requires (a partial frame).
    Short,
    /// The declared length exceeds [`STATUS_MAX_FRAME`] — dropped without allocating.
    Oversized(usize),
    /// The `frame_version` is not [`STATUS_FRAME_VERSION`] — a **skew**, reported
    /// distinctly from a malformed body so the host can log it separately (§9.4).
    VersionSkew(u8),
    /// The postcard `HookEvent` body failed to decode.
    Body(BodyError),
}

impl fmt::Display for StatusFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Short => write!(f, "short STATUS frame"),
            Self::Oversized(n) => write!(f, "STATUS frame length {n} exceeds the cap"),
            Self::VersionSkew(v) => {
                write!(f, "STATUS frame version {v} != {STATUS_FRAME_VERSION}")
            }
            Self::Body(e) => write!(f, "STATUS frame body: {e}"),
        }
    }
}

impl std::error::Error for StatusFrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Body(e) => Some(e),
            _ => None,
        }
    }
}

/// Encode a [`HookEvent`] as a STATUS frame: `u32` BE length (covering the version
/// byte + the postcard body) + `u8` version + postcard `HookEvent`. Fails
/// [`StatusFrameError::Oversized`] if the frame would exceed [`STATUS_MAX_FRAME`] — the
/// host must never emit a frame its own decoder would drop (rather than silently
/// clamp the length and misframe it).
pub fn encode_status_frame(event: &HookEvent) -> Result<Vec<u8>, StatusFrameError> {
    let body = encode_body(event, CodecId::Postcard).map_err(StatusFrameError::Body)?;
    // The length prefix covers everything that follows it: the version byte + body.
    let payload_len = 1usize
        .checked_add(body.len())
        .filter(|n| *n <= STATUS_MAX_FRAME)
        .ok_or_else(|| StatusFrameError::Oversized(1usize.saturating_add(body.len())))?;
    // `payload_len <= STATUS_MAX_FRAME` (64 KiB), so the `as u32` cannot truncate.
    let mut frame = Vec::with_capacity(HEADER_LEN + body.len());
    frame.extend_from_slice(&(payload_len as u32).to_be_bytes());
    frame.push(STATUS_FRAME_VERSION);
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Decode one whole STATUS frame (length prefix included) into a [`HookEvent`]. The
/// caller (the host's StatusEngine, M6) reads the `u32` length, then that many bytes,
/// and hands the whole buffer here.
pub fn decode_status_frame(buf: &[u8]) -> Result<HookEvent, StatusFrameError> {
    if buf.len() < HEADER_LEN {
        return Err(StatusFrameError::Short);
    }
    let payload_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if payload_len > STATUS_MAX_FRAME {
        return Err(StatusFrameError::Oversized(payload_len));
    }
    // payload = version byte + postcard body.
    if payload_len < 1 || buf.len() < 4 + payload_len {
        return Err(StatusFrameError::Short);
    }
    let version = buf[4];
    if version != STATUS_FRAME_VERSION {
        return Err(StatusFrameError::VersionSkew(version));
    }
    let body = &buf[HEADER_LEN..4 + payload_len];
    decode_body(body, CodecId::Postcard).map_err(StatusFrameError::Body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::hook::StatusToken;
    use crawmux_core::ids::InstanceId;

    fn sample() -> HookEvent {
        HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("a-secret-token"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: Some("redacted host-local detail".into()),
            ts: 1_700_000_000_000,
            tool_name: Some("Bash".into()),
        }
    }

    #[test]
    fn the_frame_version_is_pinned_at_v2() {
        // v2 = HookEvent.tool_name appended. A revert would re-classify an
        // old v1 reporter's frame as a malformed Body error instead of the
        // logged VersionSkew the SS9.4 diagnostics distinguish.
        assert_eq!(STATUS_FRAME_VERSION, 2);
    }

    #[test]
    fn status_frame_round_trips() {
        let event = sample();
        let frame = encode_status_frame(&event).unwrap();
        // Frame = u32 len + u8 ver + body; the length covers ver + body.
        let declared = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
        assert_eq!(declared, frame.len() - 4);
        assert_eq!(frame[4], STATUS_FRAME_VERSION);
        assert_eq!(decode_status_frame(&frame).unwrap(), event);
    }

    #[test]
    fn a_version_skew_is_distinct_from_a_malformed_body() {
        let mut frame = encode_status_frame(&sample()).unwrap();
        frame[4] = 9; // a future/unknown frame version
        match decode_status_frame(&frame) {
            Err(StatusFrameError::VersionSkew(9)) => {}
            other => panic!("expected VersionSkew(9), got {other:?}"),
        }
    }

    #[test]
    fn an_oversized_length_is_dropped_without_reading_the_body() {
        let mut frame = encode_status_frame(&sample()).unwrap();
        let huge = (STATUS_MAX_FRAME as u32) + 1;
        frame[0..4].copy_from_slice(&huge.to_be_bytes());
        match decode_status_frame(&frame) {
            Err(StatusFrameError::Oversized(n)) if n == huge as usize => {}
            other => panic!("expected Oversized, got {other:?}"),
        }
    }

    #[test]
    fn a_truncated_frame_is_short() {
        let frame = encode_status_frame(&sample()).unwrap();
        assert!(matches!(
            decode_status_frame(&frame[..3]),
            Err(StatusFrameError::Short)
        ));
        // A header that claims more body than is present.
        assert!(matches!(
            decode_status_frame(&frame[..frame.len() - 1]),
            Err(StatusFrameError::Short)
        ));
    }

    #[test]
    fn encoding_a_too_large_event_is_rejected_not_misframed() {
        // A HookEvent whose body would exceed the cap must fail at ENCODE, so the host
        // never emits a frame its own decoder would drop.
        let mut event = sample();
        event.detail = Some("x".repeat(STATUS_MAX_FRAME + 1024));
        match encode_status_frame(&event) {
            Err(StatusFrameError::Oversized(n)) if n > STATUS_MAX_FRAME => {}
            other => panic!("expected Oversized, got {other:?}"),
        }
    }

    #[test]
    fn a_corrupt_body_is_a_body_error_not_a_skew() {
        // A valid version + a 1-byte body that cannot decode a full HookEvent → a
        // postcard Body error, reported distinctly from a version skew.
        let mut frame = Vec::new();
        frame.extend_from_slice(&2u32.to_be_bytes()); // payload = version(1) + body(1)
        frame.push(STATUS_FRAME_VERSION);
        frame.push(0xff); // garbage body
        assert!(matches!(
            decode_status_frame(&frame),
            Err(StatusFrameError::Body(_))
        ));
    }
}
