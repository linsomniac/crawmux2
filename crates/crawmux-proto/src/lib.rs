//! `crawmux-proto` — the wire layer (spec §9): the `Hello` byte-prelude + `HelloAck`
//! handshake, `LengthDelimitedCodec` framing with a per-channel `max_frame_length`,
//! and body-codec selection (postcard / json-debug). It adds only the framing and
//! handshake; the message *bodies* are defined in `crawmux-core::wire`.
//!
//! `deny(unsafe_code)` (not `forbid`) so the §13 peer-credential check can use a
//! single scoped `unsafe` for the BSD/macOS `getpeereid` (Linux + the rest are safe).
#![deny(unsafe_code)]

pub mod codec;
pub mod debug;
pub mod handshake;
pub mod hello;
pub mod status;

/// The wire protocol **major** version. A mismatch is a hard, typed rejection at
/// `Hello` (§9 version policy: exact major match, per channel).
pub const PROTO_MAJOR: u16 = 1;
/// The wire protocol **minor** version (informational; compatible across a major).
pub const PROTO_MINOR: u16 = 0;

/// The four-byte `Hello` magic.
pub const MAGIC: [u8; 4] = *b"CRWX";

/// The connection-oriented channel a `Hello` opens (§9). The STATUS frame is
/// connectionless and carries no `Hello`.
///
/// AIDEV-NOTE: the discriminants are the on-wire `channel_id` byte — **stable, append
/// only**; never renumber (see `channel_id_bytes_are_pinned`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ChannelId {
    /// Session Host ↔ Coordinator (§9.1).
    HostCoord = 0,
    /// Viewer ↔ Coordinator dashboard (§9.2).
    ViewerCoord = 1,
    /// Viewer ↔ Session Host attach (§9.3).
    ViewerHost = 2,
}

impl ChannelId {
    /// Parse the on-wire `channel_id` byte.
    #[must_use]
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::HostCoord),
            1 => Some(Self::ViewerCoord),
            2 => Some(Self::ViewerHost),
            _ => None,
        }
    }
}

/// The body codec selected at `Hello` for post-`HelloAck` frames (§9).
///
/// AIDEV-NOTE: the discriminants are the on-wire `codec_id` byte — **stable, append
/// only** (see `codec_id_bytes_are_pinned`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CodecId {
    /// Compact binary (the default).
    Postcard = 0,
    /// Human-inspectable JSON (`--debug-protocol`).
    JsonDebug = 1,
}

impl CodecId {
    /// Parse the on-wire `codec_id` byte.
    #[must_use]
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Postcard),
            1 => Some(Self::JsonDebug),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // AIDEV-NOTE: these pin the ON-WIRE bytes of ChannelId/CodecId. A reorder /
    // renumber must break this test, never the wire silently (§9 append-only).
    #[test]
    fn channel_id_bytes_are_pinned() {
        assert_eq!(ChannelId::HostCoord as u8, 0);
        assert_eq!(ChannelId::ViewerCoord as u8, 1);
        assert_eq!(ChannelId::ViewerHost as u8, 2);
        assert_eq!(ChannelId::from_u8(0), Some(ChannelId::HostCoord));
        assert_eq!(ChannelId::from_u8(3), None);
    }

    #[test]
    fn codec_id_bytes_are_pinned() {
        assert_eq!(CodecId::Postcard as u8, 0);
        assert_eq!(CodecId::JsonDebug as u8, 1);
        assert_eq!(CodecId::from_u8(1), Some(CodecId::JsonDebug));
        assert_eq!(CodecId::from_u8(2), None);
    }
}
