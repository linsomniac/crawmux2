//! The closed status enums (spec §8). These appear on the wire
//! (`StatusUpdate`/`InstanceInfo`) and in SQLite, so they are intentionally
//! **closed** sets with stable serde representations.
//!
//! `Status`, `Liveness`, and `attention_reason` are **separate** fields — a
//! `stale` liveness never overwrites a terminal `EXITED` status (§5.5/§8.1).
//! `PENDING_IDLE` is deliberately absent: it is a host-internal settle state that
//! projects to `Working` on the wire (§8.2), never a transmitted value.
//!
//! AIDEV-NOTE: the wire codec is **postcard**, which encodes an enum variant by
//! its **declaration index** (a varint), NOT by the `#[serde(rename_all)]` label.
//! So **variant order is wire-significant**: reordering or inserting a variant is
//! a silent cross-version break (a frame would decode to the wrong variant). Add
//! new variants only at the **end**, and never reorder. `tests::postcard_*`
//! pin every variant's declaration index so an accidental reorder fails CI.

use serde::{Deserialize, Serialize};
use std::fmt;

use crate::sanitize::{sanitize_summary_tail, SUMMARY_TAIL_MAX};

/// The closed status enum used on the wire and in SQLite (§8.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Status {
    /// Host launched; program spawning; no authoritative signal yet.
    Starting,
    /// Claude actively processing.
    Working,
    /// Claude is blocked needing the operator now (permission/prompt).
    WaitingInput,
    /// Claude finished its turn (`Stop`); awaiting the next human prompt.
    Idle,
    /// Program process ended; carries an exit code elsewhere.
    Exited,
    /// Host alive but no authoritative status signal (non-Claude, or hooks absent).
    Unknown,
}

impl Status {
    /// The canonical kebab-case label (matches the serde representation).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Working => "working",
            Self::WaitingInput => "waiting-input",
            Self::Idle => "idle",
            Self::Exited => "exited",
            Self::Unknown => "unknown",
        }
    }

    /// Whether this is a terminal status (the process has ended).
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Exited)
    }

    /// Parse the canonical kebab-case label produced by [`Self::as_str`] (the inverse
    /// round-trip), e.g. for the Coordinator's persisted `last_status` column. Returns
    /// `None` for an unrecognized label.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "starting" => Some(Self::Starting),
            "working" => Some(Self::Working),
            "waiting-input" => Some(Self::WaitingInput),
            "idle" => Some(Self::Idle),
            "exited" => Some(Self::Exited),
            "unknown" => Some(Self::Unknown),
            _ => None,
        }
    }
}

impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Liveness of a Session Host's control connection — a field separate from
/// `Status` (§5.5), never a status overwrite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Liveness {
    /// Heartbeats arriving within tolerance.
    Live,
    /// Missed the configured number of heartbeats.
    Stale,
}

impl Liveness {
    /// The canonical kebab-case label.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Stale => "stale",
        }
    }
}

impl fmt::Display for Liveness {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Coordinator-derived attention reason (from `status` + `liveness` + the
/// host-supplied stall hint), §8.4. A closed set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AttentionReason {
    /// A live permission prompt — the urgent, high-confidence signal.
    Permission,
    /// Turn complete (`Stop`); awaiting the next prompt (best-effort).
    Idle,
    /// An IDLE that ended via `StopFailure`.
    Error,
    /// A soft note on a still-WORKING session whose tool call was auto-denied.
    Denied,
    /// The process ended; needs review/cleanup.
    Exited,
    /// A WORKING session with no activity past the stall timeout.
    Stalled,
    /// The host's control connection went stale (missed heartbeats).
    Stale,
    /// Hooks are not firing for a recognized Claude session.
    Degraded,
}

impl AttentionReason {
    /// The canonical kebab-case label.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Permission => "permission",
            Self::Idle => "idle",
            Self::Error => "error",
            Self::Denied => "denied",
            Self::Exited => "exited",
            Self::Stalled => "stalled",
            Self::Stale => "stale",
            Self::Degraded => "degraded",
        }
    }
}

impl fmt::Display for AttentionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A sanitized, length-capped `status_summary` tail — the single instance-derived
/// token allowed in a summary (a tool or MCP-server name), restricted to
/// `[A-Za-z0-9_-]` (§8.4). Constructed only via [`SummaryTail::new`] (or
/// deserialized through the same sanitizer), so the invariant always holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SummaryTail(String);

impl SummaryTail {
    /// Sanitize `raw` to the allowed charset and cap; returns `None` if nothing
    /// allowed remains (so the caller stores no tail rather than an empty one).
    #[must_use]
    pub fn new(raw: &str) -> Option<Self> {
        let s = sanitize_summary_tail(raw, SUMMARY_TAIL_MAX);
        if s.is_empty() {
            None
        } else {
            Some(Self(s))
        }
    }

    /// The tail text (always non-empty and within the allowed charset).
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for SummaryTail {
    type Error = &'static str;

    /// Deserialization path: re-sanitize, failing closed on an empty result so a
    /// malformed tail is rejected rather than silently rendered.
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(&value).ok_or("status summary tail empty after sanitizing")
    }
}

impl From<SummaryTail> for String {
    fn from(tail: SummaryTail) -> Self {
        tail.0
    }
}

/// The host-produced `status_summary`: a closed set of category labels, two of
/// which (and only those two) may carry a sanitized tail (§8.4). The type makes
/// "tail only on awaiting-permission/awaiting-elicitation" unrepresentable
/// otherwise. Carried structured on the wire; rendered `category[:tail]` by
/// [`fmt::Display`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StatusSummary {
    Starting,
    Working,
    /// Awaiting a tool-permission decision; optional tail = the tool name.
    AwaitingPermission {
        tool: Option<SummaryTail>,
    },
    /// Awaiting an MCP elicitation answer; optional tail = the server name.
    AwaitingElicitation {
        server: Option<SummaryTail>,
    },
    Denied,
    Idle,
    Error,
    Done,
    Exited,
    Stalled,
    Unknown,
    HooksDegraded,
}

impl StatusSummary {
    /// The category label without any tail (matches the serde tag).
    #[must_use]
    pub fn category(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Working => "working",
            Self::AwaitingPermission { .. } => "awaiting-permission",
            Self::AwaitingElicitation { .. } => "awaiting-elicitation",
            Self::Denied => "denied",
            Self::Idle => "idle",
            Self::Error => "error",
            Self::Done => "done",
            Self::Exited => "exited",
            Self::Stalled => "stalled",
            Self::Unknown => "unknown",
            Self::HooksDegraded => "hooks-degraded",
        }
    }

    /// The tail, if this category carries one and it is present.
    #[must_use]
    pub fn tail(&self) -> Option<&SummaryTail> {
        match self {
            Self::AwaitingPermission { tool } => tool.as_ref(),
            Self::AwaitingElicitation { server } => server.as_ref(),
            _ => None,
        }
    }
}

impl fmt::Display for StatusSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.category())?;
        if let Some(tail) = self.tail() {
            write!(f, ":{}", tail.as_str())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every `Status` round-trips through serde and its `as_str` matches the
    /// serialized form.
    #[test]
    fn status_serde_roundtrip_and_labels() {
        for s in [
            Status::Starting,
            Status::Working,
            Status::WaitingInput,
            Status::Idle,
            Status::Exited,
            Status::Unknown,
        ] {
            let json = serde_json::to_string(&s).unwrap();
            assert_eq!(json, format!("\"{}\"", s.as_str()));
            assert_eq!(serde_json::from_str::<Status>(&json).unwrap(), s);
        }
        assert_eq!(Status::WaitingInput.as_str(), "waiting-input");
        assert!(Status::Exited.is_terminal());
        assert!(!Status::Working.is_terminal());
        // `parse` is the inverse round-trip of `as_str` (the persisted last_status column).
        for s in [
            Status::Starting,
            Status::Working,
            Status::WaitingInput,
            Status::Idle,
            Status::Exited,
            Status::Unknown,
        ] {
            assert_eq!(Status::parse(s.as_str()), Some(s));
        }
        assert_eq!(Status::parse("nonsense"), None);
    }

    #[test]
    fn liveness_and_attention_labels_match_serde() {
        assert_eq!(
            serde_json::to_string(&Liveness::Stale).unwrap(),
            "\"stale\""
        );
        for a in [
            AttentionReason::Permission,
            AttentionReason::Idle,
            AttentionReason::Error,
            AttentionReason::Denied,
            AttentionReason::Exited,
            AttentionReason::Stalled,
            AttentionReason::Stale,
            AttentionReason::Degraded,
        ] {
            let json = serde_json::to_string(&a).unwrap();
            assert_eq!(json, format!("\"{}\"", a.as_str()));
        }
    }

    #[test]
    fn summary_display_with_and_without_tail() {
        assert_eq!(StatusSummary::Working.to_string(), "working");
        assert_eq!(StatusSummary::HooksDegraded.to_string(), "hooks-degraded");
        let p = StatusSummary::AwaitingPermission {
            tool: SummaryTail::new("Bash"),
        };
        assert_eq!(p.to_string(), "awaiting-permission:Bash");
        let e = StatusSummary::AwaitingElicitation {
            server: SummaryTail::new("github"),
        };
        assert_eq!(e.to_string(), "awaiting-elicitation:github");
        // No tail → just the category, no trailing colon.
        let p0 = StatusSummary::AwaitingPermission { tool: None };
        assert_eq!(p0.to_string(), "awaiting-permission");
    }

    #[test]
    fn summary_tail_sanitizes_secret_bearing_name() {
        // A secret-bearing MCP tool name is reduced to the safe charset.
        let tail = SummaryTail::new("mcp__srv__send_AKIASECRET/extra").unwrap();
        let s = StatusSummary::AwaitingPermission {
            tool: Some(tail.clone()),
        };
        assert_eq!(
            s.to_string(),
            format!("awaiting-permission:{}", tail.as_str())
        );
        assert!(!tail.as_str().contains('/'));
        // Nothing allowed → no tail.
        assert!(SummaryTail::new("!!! ///").is_none());
    }

    #[test]
    fn summary_serde_roundtrip_structured() {
        let s = StatusSummary::AwaitingPermission {
            tool: SummaryTail::new("Bash"),
        };
        let json = serde_json::to_string(&s).unwrap();
        let back: StatusSummary = serde_json::from_str(&json).unwrap();
        assert_eq!(s, back);
        assert_eq!(back.tail().unwrap().as_str(), "Bash");
    }

    #[test]
    fn summary_tail_deserialize_fails_closed_on_empty() {
        // A tail that sanitizes to empty is rejected rather than rendered.
        let json = r#"{"awaiting-permission":{"tool":"!@#"}}"#;
        assert!(serde_json::from_str::<StatusSummary>(json).is_err());
    }

    /// Pin every enum variant's postcard index. postcard encodes an enum variant
    /// by its declaration index as the first byte (varint; < 128 here), NOT by
    /// the kebab-case label — so a reorder is a SILENT cross-version wire break.
    /// This test makes a reorder/insert fail CI instead (see the module
    /// AIDEV-NOTE).
    #[test]
    fn postcard_variant_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // Status
        assert_eq!(idx(&Status::Starting), 0);
        assert_eq!(idx(&Status::Working), 1);
        assert_eq!(idx(&Status::WaitingInput), 2);
        assert_eq!(idx(&Status::Idle), 3);
        assert_eq!(idx(&Status::Exited), 4);
        assert_eq!(idx(&Status::Unknown), 5);
        // Liveness
        assert_eq!(idx(&Liveness::Live), 0);
        assert_eq!(idx(&Liveness::Stale), 1);
        // AttentionReason
        assert_eq!(idx(&AttentionReason::Permission), 0);
        assert_eq!(idx(&AttentionReason::Idle), 1);
        assert_eq!(idx(&AttentionReason::Error), 2);
        assert_eq!(idx(&AttentionReason::Denied), 3);
        assert_eq!(idx(&AttentionReason::Exited), 4);
        assert_eq!(idx(&AttentionReason::Stalled), 5);
        assert_eq!(idx(&AttentionReason::Stale), 6);
        assert_eq!(idx(&AttentionReason::Degraded), 7);
        // StatusSummary
        assert_eq!(idx(&StatusSummary::Starting), 0);
        assert_eq!(idx(&StatusSummary::Working), 1);
        assert_eq!(idx(&StatusSummary::AwaitingPermission { tool: None }), 2);
        assert_eq!(idx(&StatusSummary::AwaitingElicitation { server: None }), 3);
        assert_eq!(idx(&StatusSummary::Denied), 4);
        assert_eq!(idx(&StatusSummary::Idle), 5);
        assert_eq!(idx(&StatusSummary::Error), 6);
        assert_eq!(idx(&StatusSummary::Done), 7);
        assert_eq!(idx(&StatusSummary::Exited), 8);
        assert_eq!(idx(&StatusSummary::Stalled), 9);
        assert_eq!(idx(&StatusSummary::Unknown), 10);
        assert_eq!(idx(&StatusSummary::HooksDegraded), 11);
    }
}
