//! The §9 `Hello` handshake: a fixed-layout 11-byte byte-prelude — **not** a
//! serde/postcard struct, because postcard is not self-describing, so a future
//! incompatible `Hello` shape must still be reportable as a version mismatch *before*
//! any decode — followed by an **always-postcard** [`HelloAck`].

use serde::{Deserialize, Serialize};

use crate::{ChannelId, CodecId, MAGIC, PROTO_MAJOR, PROTO_MINOR};

/// The wire length of the `Hello` prelude: `magic`(4) + `channel`(1) + `major`(2) +
/// `minor`(2) + `codec`(1) + `flags`(1).
pub const PRELUDE_LEN: usize = 11;

/// The fixed-layout `Hello` prelude opening a connection-oriented channel (§9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hello {
    pub channel: ChannelId,
    pub proto_major: u16,
    pub proto_minor: u16,
    pub codec: CodecId,
}

/// Why a received `Hello` prelude could not be parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreludeError {
    /// Fewer than [`PRELUDE_LEN`] bytes are available.
    Short,
    /// The four magic bytes are not `CRWX`.
    BadMagic,
    /// The `channel_id` byte is not a known channel.
    UnknownChannel(u8),
    /// The `codec_id` byte is not a known codec.
    UnknownCodec(u8),
}

impl Hello {
    /// A `Hello` for `channel`/`codec` carrying this crate's protocol version.
    #[must_use]
    pub fn new(channel: ChannelId, codec: CodecId) -> Self {
        Self {
            channel,
            proto_major: PROTO_MAJOR,
            proto_minor: PROTO_MINOR,
            codec,
        }
    }

    /// Encode to the fixed 11-byte prelude (`proto_major`/`minor` big-endian).
    #[must_use]
    pub fn encode(&self) -> [u8; PRELUDE_LEN] {
        let mut b = [0u8; PRELUDE_LEN];
        b[0..4].copy_from_slice(&MAGIC);
        b[4] = self.channel as u8;
        b[5..7].copy_from_slice(&self.proto_major.to_be_bytes());
        b[7..9].copy_from_slice(&self.proto_minor.to_be_bytes());
        b[9] = self.codec as u8;
        b[10] = 0; // flags / reserved
        b
    }

    /// Decode from a buffer (at least [`PRELUDE_LEN`] bytes). Validates the magic and a
    /// known channel/codec; the version is parsed but its policy is applied by
    /// [`respond_to_hello`], so a version mismatch still decodes (and is then rejected
    /// with a typed `HelloAck`).
    pub fn decode(buf: &[u8]) -> Result<Self, PreludeError> {
        if buf.len() < PRELUDE_LEN {
            return Err(PreludeError::Short);
        }
        if buf[0..4] != MAGIC {
            return Err(PreludeError::BadMagic);
        }
        let channel = ChannelId::from_u8(buf[4]).ok_or(PreludeError::UnknownChannel(buf[4]))?;
        let proto_major = u16::from_be_bytes([buf[5], buf[6]]);
        let proto_minor = u16::from_be_bytes([buf[7], buf[8]]);
        let codec = CodecId::from_u8(buf[9]).ok_or(PreludeError::UnknownCodec(buf[9]))?;
        Ok(Self {
            channel,
            proto_major,
            proto_minor,
            codec,
        })
    }
}

/// The role of the peer answering a `Hello`.
///
/// AIDEV-NOTE: inside the always-postcard `HelloAck` — postcard encodes the variant
/// **declaration index**, so this order is **wire-significant: append only, never
/// reorder** (see `peer_role_postcard_indices_are_pinned`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerRole {
    Coordinator,
    Host,
    Viewer,
}

/// Why a `Hello` was rejected — a closed enum so a rejection is actionable, never an
/// opaque close (§9).
///
/// AIDEV-NOTE: postcard-encoded inside `HelloAck` — **wire-significant variant order;
/// append only** (see `hello_error_postcard_indices_are_pinned`). The declaration
/// order is the wire order, NOT the rejection precedence — `respond_to_hello` applies
/// protocol → channel → codec regardless of where the variants sit here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HelloError {
    /// The peer's `proto_major` does not match ours (incompatible).
    UnsupportedProtocol,
    /// The peer requested a body codec this peer does not accept.
    UnsupportedCodec,
    /// The peer opened a channel this endpoint does not serve (e.g. a `VIEWER_HOST`
    /// `Hello` arriving on the Coordinator's `coord.sock`, which serves only
    /// `HOST_COORD`/`VIEWER_COORD`). Appended after `UnsupportedCodec` — wire index 2.
    UnsupportedChannel,
}

/// The **always-postcard** acknowledgement of a `Hello` (§9). Sent regardless of the
/// requested `codec` so a peer can always decode it — even a rejection of the codec
/// itself; the requested codec takes effect for post-`HelloAck` frames only when
/// `ok == true`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloAck {
    /// Whether the handshake was accepted.
    pub ok: bool,
    /// The rejection reason when `!ok`.
    pub error_code: Option<HelloError>,
    /// The answering peer's role.
    pub peer_role: PeerRole,
    /// The answering peer's protocol version (so a rejected peer can report the
    /// mismatch + guide an upgrade).
    pub peer_proto_major: u16,
    pub peer_proto_minor: u16,
    /// The answering peer's pid (which process to look at — diagnostic).
    pub peer_pid: u32,
    /// For a Coordinator, the count of live instances (operator guidance); else `None`.
    pub live_instance_count: Option<u32>,
    /// An optional human-readable message (never secret-bearing).
    pub message: Option<String>,
}

impl HelloAck {
    /// Encode (always postcard, §9).
    pub fn encode(&self) -> Result<Vec<u8>, crate::codec::BodyError> {
        crate::codec::encode_body(self, CodecId::Postcard)
    }

    /// Decode (always postcard, §9; exact-frame — trailing bytes are rejected).
    pub fn decode(bytes: &[u8]) -> Result<Self, crate::codec::BodyError> {
        crate::codec::decode_body(bytes, CodecId::Postcard)
    }
}

/// Validate a received `Hello` against our identity (§9), producing the accepting or
/// rejecting [`HelloAck`] to send back. A rejection is returned for a `proto_major`
/// mismatch, a `channel` this endpoint does not serve (`accepted_channels`), **or** a
/// requested `codec` this peer does not accept (`accepted_codecs`) — so a misdirected
/// connection (e.g. a `VIEWER_HOST` `Hello` on `coord.sock`) and a codec disagreement
/// (a `--debug-protocol` JSON viewer vs a postcard-only peer) both get a typed,
/// actionable `HelloAck` rather than an opaque close (§9 "exact codec agreement").
///
/// Rejection precedence is **protocol → channel → codec** (the most fundamental
/// incompatibility first); this is independent of the enum's wire-significant
/// declaration order. The accepted channel/codec take effect for post-`HelloAck`
/// frames only when the returned `ok == true` — enforcing that (demuxing the channel,
/// framing with the codec) is the caller's job when it wires the connection (M4/M5/M6).
#[must_use]
pub fn respond_to_hello(
    received: &Hello,
    my_role: PeerRole,
    my_pid: u32,
    live_instance_count: Option<u32>,
    accepted_channels: &[ChannelId],
    accepted_codecs: &[CodecId],
) -> HelloAck {
    let make = |ok, error_code, message| HelloAck {
        ok,
        error_code,
        peer_role: my_role,
        peer_proto_major: PROTO_MAJOR,
        peer_proto_minor: PROTO_MINOR,
        peer_pid: my_pid,
        live_instance_count,
        message,
    };
    if received.proto_major != PROTO_MAJOR {
        return make(
            false,
            Some(HelloError::UnsupportedProtocol),
            Some(format!(
                "protocol major {} unsupported (this peer speaks {PROTO_MAJOR})",
                received.proto_major
            )),
        );
    }
    if !accepted_channels.contains(&received.channel) {
        return make(
            false,
            Some(HelloError::UnsupportedChannel),
            Some(format!(
                "channel {:?} not served by this peer",
                received.channel
            )),
        );
    }
    if !accepted_codecs.contains(&received.codec) {
        return make(
            false,
            Some(HelloError::UnsupportedCodec),
            Some(format!(
                "codec {:?} not accepted by this peer",
                received.codec
            )),
        );
    }
    make(true, None, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer that accepts both codecs (a debug-capable build).
    const BOTH: &[CodecId] = &[CodecId::Postcard, CodecId::JsonDebug];
    /// An endpoint that serves every channel (so a test exercises the codec/version
    /// path, not the channel gate).
    const ANY_CHANNEL: &[ChannelId] = &[
        ChannelId::HostCoord,
        ChannelId::ViewerCoord,
        ChannelId::ViewerHost,
    ];
    /// The Coordinator's served channels (`coord.sock`).
    const COORD_CHANNELS: &[ChannelId] = &[ChannelId::HostCoord, ChannelId::ViewerCoord];

    #[test]
    fn prelude_round_trips() {
        let h = Hello::new(ChannelId::ViewerHost, CodecId::JsonDebug);
        let bytes = h.encode();
        assert_eq!(bytes.len(), PRELUDE_LEN);
        assert_eq!(&bytes[0..4], b"CRWX");
        assert_eq!(Hello::decode(&bytes).unwrap(), h);
    }

    #[test]
    fn decode_rejects_malformed_preludes() {
        let good = Hello::new(ChannelId::HostCoord, CodecId::Postcard).encode();
        assert_eq!(Hello::decode(&good[..10]), Err(PreludeError::Short));
        let mut bad_magic = good;
        bad_magic[0] = b'X';
        assert_eq!(Hello::decode(&bad_magic), Err(PreludeError::BadMagic));
        let mut bad_channel = good;
        bad_channel[4] = 9;
        assert_eq!(
            Hello::decode(&bad_channel),
            Err(PreludeError::UnknownChannel(9))
        );
        let mut bad_codec = good;
        bad_codec[9] = 9;
        assert_eq!(
            Hello::decode(&bad_codec),
            Err(PreludeError::UnknownCodec(9))
        );
    }

    #[test]
    fn matching_version_and_accepted_codec_is_accepted() {
        let h = Hello::new(ChannelId::HostCoord, CodecId::Postcard);
        let ack = respond_to_hello(
            &h,
            PeerRole::Coordinator,
            4242,
            Some(3),
            COORD_CHANNELS,
            BOTH,
        );
        assert!(ack.ok && ack.error_code.is_none());
        assert_eq!(ack.peer_role, PeerRole::Coordinator);
        assert_eq!(ack.peer_proto_major, PROTO_MAJOR);
        assert_eq!(ack.peer_pid, 4242);
        assert_eq!(ack.live_instance_count, Some(3));
    }

    #[test]
    fn mismatched_major_is_rejected_with_a_typed_actionable_error() {
        let future = Hello {
            channel: ChannelId::HostCoord,
            proto_major: PROTO_MAJOR + 1,
            proto_minor: 0,
            codec: CodecId::Postcard,
        };
        let ack = respond_to_hello(&future, PeerRole::Host, 7, None, ANY_CHANNEL, BOTH);
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(HelloError::UnsupportedProtocol));
        // The rejection still surfaces OUR version + pid so the peer can act.
        assert_eq!(ack.peer_proto_major, PROTO_MAJOR);
        assert_eq!(ack.peer_pid, 7);
        assert!(ack.message.is_some());
    }

    #[test]
    fn an_unaccepted_codec_is_rejected_at_hello_ack() {
        // A --debug-protocol (JSON) viewer to a POSTCARD-ONLY peer must be rejected at
        // HelloAck, never silently agreed (§9 "exact codec agreement").
        let json_hello = Hello::new(ChannelId::ViewerCoord, CodecId::JsonDebug);
        let postcard_only: &[CodecId] = &[CodecId::Postcard];
        let ack = respond_to_hello(
            &json_hello,
            PeerRole::Coordinator,
            1,
            Some(0),
            COORD_CHANNELS,
            postcard_only,
        );
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(HelloError::UnsupportedCodec));
        // A peer that DOES accept JSON agrees.
        let ack2 = respond_to_hello(
            &json_hello,
            PeerRole::Coordinator,
            1,
            Some(0),
            COORD_CHANNELS,
            BOTH,
        );
        assert!(ack2.ok);
    }

    #[test]
    fn a_channel_this_endpoint_does_not_serve_is_rejected_at_hello_ack() {
        // A VIEWER_HOST Hello arriving on the Coordinator (which serves only
        // HOST_COORD/VIEWER_COORD) is a misdirected connection → a typed rejection,
        // never an opaque close (§9). Precedence: a matching version + accepted codec,
        // so it is the CHANNEL gate that fires.
        let stray = Hello::new(ChannelId::ViewerHost, CodecId::Postcard);
        let ack = respond_to_hello(
            &stray,
            PeerRole::Coordinator,
            1,
            Some(0),
            COORD_CHANNELS,
            BOTH,
        );
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(HelloError::UnsupportedChannel));
        assert!(ack.message.is_some(), "the rejection must be actionable");
        // The same channel IS accepted by an endpoint that serves it (the host's ViewerHub).
        let host_channels: &[ChannelId] = &[ChannelId::ViewerHost];
        let ack2 = respond_to_hello(&stray, PeerRole::Host, 1, None, host_channels, BOTH);
        assert!(ack2.ok);
    }

    #[test]
    fn hello_ack_round_trips_via_postcard() {
        let ack = respond_to_hello(
            &Hello::new(ChannelId::ViewerCoord, CodecId::Postcard),
            PeerRole::Coordinator,
            99,
            Some(0),
            COORD_CHANNELS,
            BOTH,
        );
        let bytes = ack.encode().unwrap();
        assert_eq!(HelloAck::decode(&bytes).unwrap(), ack);
    }

    // AIDEV-NOTE: pin the postcard variant INDICES of the wire-significant enums
    // inside HelloAck. A reorder/insert must break these, never the wire silently.
    #[test]
    fn peer_role_postcard_indices_are_pinned() {
        assert_eq!(postcard::to_stdvec(&PeerRole::Coordinator).unwrap(), [0]);
        assert_eq!(postcard::to_stdvec(&PeerRole::Host).unwrap(), [1]);
        assert_eq!(postcard::to_stdvec(&PeerRole::Viewer).unwrap(), [2]);
    }

    #[test]
    fn hello_error_postcard_indices_are_pinned() {
        assert_eq!(
            postcard::to_stdvec(&HelloError::UnsupportedProtocol).unwrap(),
            [0]
        );
        assert_eq!(
            postcard::to_stdvec(&HelloError::UnsupportedCodec).unwrap(),
            [1]
        );
        assert_eq!(
            postcard::to_stdvec(&HelloError::UnsupportedChannel).unwrap(),
            [2]
        );
    }
}
