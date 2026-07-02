//! The status hook event (spec §9.4) and the per-spawn status token.
//!
//! A `HookEvent` travels the connectionless STATUS channel from `hook-report` to
//! the Session Host. It carries secrets the StatusEngine validates — the
//! per-spawn `token` and the Claude `session_id` (§8.6 enforced drops) — and a
//! raw `detail` that is host-local and must never be logged or shipped to the
//! Coordinator (§13). The redacting `Debug`/[`Redact`](crate::redact::Redact)
//! impls guarantee none of that leaks into a log.

use std::fmt;

use rand::RngCore;
use serde::{Deserialize, Serialize};

use crate::ids::InstanceId;

/// A per-spawn status-reporting secret (`CRAWMUX_STATUS_TOKEN`). High-entropy;
/// the StatusEngine drops any hook event whose token does not match the live
/// spawn token (§8.6). Its `Debug` is **redacting** so the secret never lands in
/// a log via `{:?}`; [`StatusToken::fingerprint`] gives a non-reversible short
/// hash for a token-mismatch log line (so the StatusEngine never hashes
/// `as_str()` ad hoc).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StatusToken(String);

impl StatusToken {
    /// Wrap an existing token string (e.g. read from the spawn environment).
    #[must_use]
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }

    /// Generate a fresh 256-bit token from the OS CSPRNG, hex-encoded.
    #[must_use]
    pub fn generate() -> Self {
        let mut bytes = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut bytes);
        let mut s = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use fmt::Write;
            // Writing to a String is infallible.
            let _ = write!(s, "{b:02x}");
        }
        Self(s)
    }

    /// The token string. Use only for the match against a received token; never
    /// log this.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A non-reversible short fingerprint (first 8 hex of SHA-256) — safe to log
    /// for a §8.6 token-mismatch diagnostic without revealing the secret.
    #[must_use]
    pub fn fingerprint(&self) -> String {
        crate::hash::short_sha256_hex(self.0.as_bytes(), 8)
    }
}

impl fmt::Debug for StatusToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print the secret. Show only that a token is present + its length.
        write!(f, "StatusToken(redacted, len={})", self.0.len())
    }
}

/// A status hook event (§9.4). Sent by `hook-report` over the STATUS channel.
///
/// The derived field set is the §9.4 wire body. `Debug` is **redacting** (it
/// delegates to [`Redact`](crate::redact::Redact)) so neither the token nor the
/// raw `detail` nor the `session_id` value can leak via `{:?}`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookEvent {
    /// The instance this event is attributed to (socket-routed; re-checked).
    pub instance_id: InstanceId,
    /// The per-spawn secret; validated then discarded (§8.6).
    pub token: StatusToken,
    /// The Claude session UUID from the hook JSON, for the §8.6 enforced drop.
    pub session_id: Option<String>,
    /// `hook_event_name` (e.g. `PreToolUse`, `Stop`).
    pub event_name: String,
    /// `notification_type` for a `Notification` event (e.g. `permission_prompt`).
    pub subtype: Option<String>,
    /// The sanitized message / tool fields — **host-local, never logged/shipped**.
    pub detail: Option<String>,
    /// Event timestamp, milliseconds since the Unix epoch (set by the reporter).
    pub ts: u64,
    /// The hook JSON `tool_name`, carried **separately** from the composed
    /// [`detail`](Self::detail) because it is the §8.4 `status_summary` tail
    /// source (`awaiting-permission:<tool>`) — recovering it from `detail` would
    /// be ambiguous and could put message text where only a tool name belongs.
    /// Treated as secret-bearing like `detail` (an MCP tool name can embed a
    /// secret, §8.4): redacted in `Debug`; only the `SummaryTail`-sanitized
    /// projection ever reaches the wire.
    ///
    /// AIDEV-NOTE: appended for STATUS frame v2 (postcard field order is
    /// wire-significant — new fields go at the END, and the frame version was
    /// bumped with it; see `crawmux-proto::status::STATUS_FRAME_VERSION`).
    pub tool_name: Option<String>,
}

impl fmt::Debug for HookEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Debug == redaction: no token, no detail text, no session_id value.
        f.write_str(&crate::redact::Redact::redact(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> HookEvent {
        HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("supersecret-token-value"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: Some("rm -rf /home/user/secret".into()),
            ts: 1_700_000_000_000,
            tool_name: Some("mcp__srv__send_SECRETBEARINGNAME".into()),
        }
    }

    #[test]
    fn status_token_generate_is_high_entropy_and_distinct() {
        let a = StatusToken::generate();
        let b = StatusToken::generate();
        assert_eq!(a.as_str().len(), 64); // 32 bytes hex
        assert!(a.as_str().bytes().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }

    #[test]
    fn status_token_fingerprint_is_short_stable_and_non_revealing() {
        let t = StatusToken::new("supersecret-token");
        let fp = t.fingerprint();
        assert_eq!(fp.len(), 8);
        assert!(fp.bytes().all(|c| c.is_ascii_hexdigit()));
        assert!(!fp.contains("supersecret"));
        // Stable for the same token; different across tokens.
        assert_eq!(fp, StatusToken::new("supersecret-token").fingerprint());
        assert_ne!(fp, StatusToken::new("other-token").fingerprint());
    }

    #[test]
    fn status_token_debug_is_redacted() {
        let t = StatusToken::new("supersecret");
        let dbg = format!("{t:?}");
        assert!(
            !dbg.contains("supersecret"),
            "token must not appear in Debug"
        );
        assert!(dbg.contains("redacted"));
    }

    #[test]
    fn hook_event_debug_does_not_leak_secrets() {
        let dbg = format!("{:?}", sample());
        assert!(!dbg.contains("supersecret"), "no token");
        assert!(!dbg.contains("rm -rf"), "no detail text");
        assert!(!dbg.contains("11111111"), "no session_id value");
        // A tool name can be secret-bearing (§8.4) — presence only, never the text.
        assert!(!dbg.contains("SECRETBEARINGNAME"), "no tool_name text");
        // It DOES carry the non-sensitive routing/category metadata.
        assert!(dbg.contains("PreToolUse"));
    }

    #[test]
    fn hook_event_roundtrip() {
        let ev = sample();
        let bytes = postcard::to_allocvec(&ev).unwrap();
        assert_eq!(postcard::from_bytes::<HookEvent>(&bytes).unwrap(), ev);
    }
}
