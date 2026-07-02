//! The §8.2 hook → state adapter (M6 line 107): the versioned, subtype-aware
//! mapping from a Claude Code hook event to a **state-transition intent**.
//!
//! This module is the single source of truth for *what a hook event means* — and
//! **only** that. It is a pure classifier: given an event name (`hook_event_name`)
//! and, for a `Notification`, its subtype (`notification_type`), it returns a
//! [`HookTransition`] describing the intended effect on the status model. It holds
//! **no state**, applies **no precedence**, and does **no I/O**. The stateful parts
//! layer on top in later M6 slices, each consuming this classification:
//!
//! - **Attribution/validation** (line 108): drops an event whose per-spawn `token`
//!   or Claude `session_id` does not match the live spawn (§8.6) *before* the
//!   transition is applied.
//! - **State-precedence guards + the `PENDING_IDLE` settle window** (line 109):
//!   resolves a [`HookTransition`] against the instance's *current* state — e.g. a
//!   [`SessionStarted`](HookTransition::SessionStarted) applies only from
//!   `STARTING`/`UNKNOWN`, and a [`TurnEnded`](HookTransition::TurnEnded) becomes a
//!   provisional settle rather than an immediate `IDLE` (§8.2 (a)–(d)).
//! - **Summary/diagnostics** (line 110): projects the transition + current state to
//!   the `status_summary` allowlist and any stall hint (`denied`/`error`).
//! - **The WORKING-stall backstop** (line 111).
//!
//! **Field-extraction boundary (§8.2).** The concrete JSON extraction
//! (`hook_event_name`, `notification_type`, `session_id`, the tool/`message` fields)
//! happens once, upstream, in `hook-report` (line 102), which lands them as the
//! typed fields of a [`HookEvent`]. This adapter consumes exactly two of them —
//! [`HookEvent::event_name`] and [`HookEvent::subtype`]. The `session_id` is the
//! line-108 concern and the host-local `detail` (the tool/permission text) is the
//! line-110 summary-tail source; **this module reads neither** (so it can never be a
//! path by which the §13-sensitive `detail`/`session_id` influence a log).

#![cfg(unix)]

use crawmux_core::hook::HookEvent;

/// The meaning of a single hook event for the status model (§8.2), decoupled from
/// the instance's current state. The StatusEngine (M6 lines 108–111) applies
/// validation, precedence and the settle window on top of this.
///
/// The enum is intentionally **exhaustive** (not `#[non_exhaustive]`): every
/// downstream `match` on a transition is host-internal, and keeping it exhaustive
/// means adding a future variant flags each consumer at compile time.
///
/// AIDEV-NOTE(M6 L107): this is the *classification*, never the resolved target
/// status. A row like `Stop` is [`TurnEnded`](Self::TurnEnded) here — whether that
/// projects to `WORKING` (settling) or `IDLE` (settled), and whether it clears a
/// pending prompt, is the line-109 precedence logic, NOT this table. Do not fold
/// current-state-dependent decisions into `classify`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HookTransition {
    /// `SessionStart` — the session has begun. Drives `STARTING` → `IDLE`, but the
    /// line-109 precedence guard applies it **only from `STARTING`/`UNKNOWN`** so a
    /// late/out-of-order `SessionStart` never demotes an already-active session
    /// (§8.2 (a)). A subsequent `UserPromptSubmit` then drives `WORKING`.
    SessionStarted,
    /// Genuine model activity — `UserPromptSubmit`, `PreToolUse`, `PostToolUse`, or
    /// `PostToolUseFailure`. Target `WORKING`; refresh `last_activity_at`.
    /// `PostToolUseFailure` (a failed/retried tool call — Claude is still working)
    /// maps here **on purpose**, so a session retrying failing tools is not misread
    /// as stalled (§8.2).
    Working,
    /// A permission prompt is blocking on the operator — `Notification` with the
    /// `permission_prompt` subtype (confirmed), or a bare `PermissionRequest` if the
    /// installed Claude emits one (R3). Target `WAITING_INPUT` (urgent); line 109
    /// sets `pending_permission`. The `awaiting-permission[:tool]` summary tail is
    /// derived downstream (line 110), not here.
    AwaitingPermission,
    /// An MCP server is requesting mid-task input via an interactive dialog —
    /// `Elicitation` (R3). Target `WAITING_INPUT` (`awaiting-elicitation[:server]`).
    AwaitingElicitation,
    /// An elicitation was answered — `ElicitationResult` (R3; installed so it can
    /// clear the prompt). Clears `WAITING_INPUT` → `WORKING`; refresh
    /// `last_activity_at`.
    ElicitationAnswered,
    /// An `auto`-mode permission denial — `PermissionDenied` if the installed Claude
    /// emits one (R3; fires **only** for auto-mode classifier denials, never a manual
    /// dialog denial or a `deny` rule). **No status change** — the model may
    /// continue/retry; line 110 emits a `denied` stall hint (→ Coordinator
    /// `attention_reason = denied`).
    Denied,
    /// An idle-prompt notification — `Notification` with the `idle_prompt` subtype.
    /// **Refresh `last_activity_at` only — not a state transition** (§8.2).
    ActivityRefreshOnly,
    /// The turn ended — `Stop` (the authoritative IDLE source). Line 109 treats it as
    /// **provisional**: it clears a resolved `WAITING_INPUT` + `pending_permission`
    /// and enters the host-internal `PENDING_IDLE` settle window (projecting `WORKING`
    /// on the wire) rather than emitting `IDLE` immediately (§8.2 (c)).
    TurnEnded,
    /// The turn ended with an error — `StopFailure` (turn ended with an error;
    /// confirmed in 2.1.185). Same provisional-idle handling as [`TurnEnded`], plus
    /// line 110 emits an `error` stall hint (→ `attention_reason = error`); Claude is
    /// **not** blocked on a prompt, so this is not `WAITING_INPUT`.
    ///
    /// [`TurnEnded`]: Self::TurnEnded
    TurnEndedError,
    /// A subagent finished — `SubagentStop`. **No top-level state change** (the parent
    /// session is still `WORKING`); an optional note only (§8.2).
    SubagentStopped,
    /// `SessionEnd` — **advisory** hint only. The authoritative `EXITED` is the
    /// PTY-EOF / `wait()` reap (§4.5), never a hook, so this must not itself drive a
    /// terminal state.
    SessionEndAdvisory,
    /// An unknown / future event, or a `Notification` with an unrecognized/absent
    /// subtype — **logged; no state change** (forward-compatible, §8.2). The engine
    /// logs the raw `event_name`/`subtype` (non-sensitive routing metadata, §13); the
    /// adapter itself does not log.
    Unknown,
}

/// Classify a hook event by its name and (for a `Notification`) subtype — the pure
/// §8.2 mapping table.
///
/// `event_name` is the Claude `hook_event_name`; `subtype` is the
/// `notification_type`, meaningful only for a `Notification`. Event names are matched
/// **exactly** (case-sensitive) — Claude emits fixed PascalCase names, so a
/// case-folded or otherwise-unrecognized name is [`Unknown`](HookTransition::Unknown)
/// (logged, no change) rather than silently coerced.
#[must_use]
pub fn classify(event_name: &str, subtype: Option<&str>) -> HookTransition {
    use HookTransition::*;
    match event_name {
        "SessionStart" => SessionStarted,
        "UserPromptSubmit" | "PreToolUse" | "PostToolUse" | "PostToolUseFailure" => Working,
        // Subtype-aware: only these two `Notification` subtypes carry meaning (§8.2);
        // any other/absent subtype is an unknown Notification → logged, no change.
        "Notification" => match subtype {
            Some("permission_prompt") => AwaitingPermission,
            Some("idle_prompt") => ActivityRefreshOnly,
            _ => Unknown,
        },
        // R3 speculative permission events — handled for forward-compatibility if the
        // installed Claude emits them (not in the installed HOOK_EVENTS bundle).
        "PermissionRequest" => AwaitingPermission,
        "PermissionDenied" => Denied,
        "Elicitation" => AwaitingElicitation,
        "ElicitationResult" => ElicitationAnswered,
        "Stop" => TurnEnded,
        "StopFailure" => TurnEndedError,
        "SubagentStop" => SubagentStopped,
        "SessionEnd" => SessionEndAdvisory,
        _ => Unknown,
    }
}

impl HookTransition {
    /// Classify a received [`HookEvent`] — reads **only** its `event_name` and
    /// `subtype` (the §8.2 field-extraction boundary; see the module docs). The
    /// `session_id`/`token`/`detail` fields are deliberately untouched here.
    #[must_use]
    pub fn from_event(ev: &HookEvent) -> Self {
        classify(&ev.event_name, ev.subtype.as_deref())
    }
}

#[cfg(test)]
mod tests {
    use super::HookTransition::*;
    use super::*;
    use crate::hook_settings::HOOK_EVENTS;
    use crawmux_core::hook::StatusToken;
    use crawmux_core::ids::InstanceId;

    /// The authoritative §8.2 expectation table: one `(event_name, subtype, expected)`
    /// row per meaningful `(name, subtype)`. Both the specific-transition oracle
    /// (`every_known_event_maps_to_its_documented_transition`) and the installed-bundle
    /// completeness check (`every_installed_hook_event_has_a_verified_transition`) drive
    /// from THIS single table, so the two can never silently drift apart. It is a
    /// superset of `HOOK_EVENTS` — it also pins the R3 speculative
    /// `PermissionRequest`/`PermissionDenied` rows, which are handled for
    /// forward-compatibility but not installed.
    const EXPECTED: &[(&str, Option<&str>, HookTransition)] = &[
        ("SessionStart", None, SessionStarted),
        ("UserPromptSubmit", None, Working),
        ("PreToolUse", None, Working),
        ("PostToolUse", None, Working),
        ("PostToolUseFailure", None, Working),
        (
            "Notification",
            Some("permission_prompt"),
            AwaitingPermission,
        ),
        ("Notification", Some("idle_prompt"), ActivityRefreshOnly),
        ("PermissionRequest", None, AwaitingPermission), // R3 (not installed)
        ("PermissionDenied", None, Denied),              // R3 (not installed)
        ("Elicitation", None, AwaitingElicitation),
        ("ElicitationResult", None, ElicitationAnswered),
        ("Stop", None, TurnEnded),
        ("StopFailure", None, TurnEndedError),
        ("SubagentStop", None, SubagentStopped),
        ("SessionEnd", None, SessionEndAdvisory),
    ];

    // --- the mapping table, event by event ----------------------------------

    #[test]
    fn every_known_event_maps_to_its_documented_transition() {
        for &(name, sub, want) in EXPECTED {
            assert_eq!(classify(name, sub), want, "{name}/{sub:?}");
            // Subtype-independence for the NON-`Notification` rows: a leftover/spurious
            // `notification_type` on a `Stop`/`SessionStart`/etc. frame must never alter
            // its classification (only `Notification` inspects the subtype). This pins
            // the contract so a subtype-first/tuple refactor that mis-routed e.g.
            // `("Stop", Some("permission_prompt"))` cannot pass unnoticed.
            if name != "Notification" {
                assert_eq!(classify(name, Some("permission_prompt")), want, "{name}+p");
                assert_eq!(classify(name, Some("idle_prompt")), want, "{name}+i");
            }
        }
    }

    #[test]
    fn notification_dispatches_on_its_subtype() {
        assert_eq!(
            classify("Notification", Some("permission_prompt")),
            AwaitingPermission
        );
        assert_eq!(
            classify("Notification", Some("idle_prompt")),
            ActivityRefreshOnly
        );
        // An unrecognized or absent subtype is an unknown Notification → logged, no
        // change (never silently coerced to a prompt/refresh).
        assert_eq!(classify("Notification", Some("future_subtype")), Unknown);
        assert_eq!(classify("Notification", None), Unknown);
    }

    // --- the subtle rows that guard specific §8.2 requirements ---------------

    #[test]
    fn post_tool_use_failure_is_working_not_a_turn_end() {
        // §8.2: a failed/retried tool call means Claude is STILL working; mapping it
        // to WORKING (not idle/stall) keeps a tool-retrying session from being misread
        // as stalled.
        assert_eq!(classify("PostToolUseFailure", None), Working);
        assert_ne!(classify("PostToolUseFailure", None), TurnEnded);
    }

    #[test]
    fn subagent_stop_is_distinct_from_a_turn_end() {
        // A subagent finishing is NOT the top-level turn ending — it must not settle
        // the session toward IDLE.
        assert_eq!(classify("SubagentStop", None), SubagentStopped);
        assert_ne!(classify("SubagentStop", None), TurnEnded);
    }

    #[test]
    fn stop_and_stop_failure_are_distinct_transitions() {
        // Both end the turn, but only StopFailure carries the `error` stall hint
        // (line 110) — so they must be distinguishable classifications.
        assert_eq!(classify("Stop", None), TurnEnded);
        assert_eq!(classify("StopFailure", None), TurnEndedError);
        assert_ne!(classify("Stop", None), classify("StopFailure", None));
    }

    #[test]
    fn session_end_is_advisory_never_terminal() {
        // The authoritative EXITED is the PTY-EOF/reap, not this hook; SessionEnd must
        // classify as advisory so it can never itself drive a terminal wire state.
        assert_eq!(classify("SessionEnd", None), SessionEndAdvisory);
    }

    #[test]
    fn elicitation_request_and_result_are_distinct() {
        assert_eq!(classify("Elicitation", None), AwaitingElicitation);
        assert_eq!(classify("ElicitationResult", None), ElicitationAnswered);
        assert_ne!(
            classify("Elicitation", None),
            classify("ElicitationResult", None)
        );
    }

    // --- forward-compatibility & robustness ---------------------------------

    #[test]
    fn unknown_and_future_events_are_unknown_not_a_state_change() {
        assert_eq!(classify("SomeFutureEvent", None), Unknown);
        assert_eq!(classify("", None), Unknown);
        // A subtype on a non-Notification event is irrelevant and still unknown.
        assert_eq!(
            classify("SomeFutureEvent", Some("permission_prompt")),
            Unknown
        );
    }

    #[test]
    fn event_names_are_matched_case_sensitively() {
        // Claude emits fixed PascalCase names; a case-folded name is unrecognized, not
        // silently mapped (a wrong-case name is a bug/attack signal worth logging).
        for name in ["sessionstart", "STOP", "userpromptsubmit", "pretooluse"] {
            assert_eq!(classify(name, None), Unknown, "{name}");
        }
    }

    // --- cross-module completeness: the adapter covers the installed bundle --

    #[test]
    fn every_installed_hook_event_has_a_verified_transition() {
        // The global-bundle / per-invocation settings install a handler on exactly
        // HOOK_EVENTS (line 105). Every one of those must have a SPECIFIC transition
        // pinned in EXPECTED — not merely be "recognized" — so a newly-installed event
        // whose transition is left unverified fails here, and a wrong-but-non-Unknown
        // mapping (e.g. Stop => Working) is caught by the exact-match assertion below.
        // This ties the two modules: adding to HOOK_EVENTS forces a pinned, checked
        // transition rather than a silent Unknown or an untested arm.
        for &event in HOOK_EVENTS {
            let rows: Vec<_> = EXPECTED.iter().filter(|(n, _, _)| *n == event).collect();
            assert!(
                !rows.is_empty(),
                "installed event {event} has no pinned transition in EXPECTED"
            );
            for &(name, sub, want) in rows {
                assert_ne!(want, Unknown, "installed event {name} is pinned to Unknown");
                assert_eq!(classify(name, sub), want, "{name}/{sub:?}");
            }
        }
    }

    // --- from_event reads only event_name + subtype -------------------------

    #[test]
    fn from_event_uses_only_event_name_and_subtype() {
        // The classification must depend ONLY on event_name + subtype. Vary EVERY other
        // field (instance_id, token, session_id, detail, ts) between two events sharing
        // the same name+subtype and assert an identical result — proving the §8.2 field
        // boundary and the §13 guard that no sensitive field (token/session_id/detail)
        // can steer the adapter.
        let a = HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("token-a"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "Notification".into(),
            subtype: Some("permission_prompt".into()),
            detail: Some("Bash: rm -rf /".into()),
            ts: 1,
            tool_name: Some("Bash".into()),
        };
        let b = HookEvent {
            instance_id: InstanceId::parse("23456789").unwrap(),
            token: StatusToken::new("token-b-entirely-different"),
            session_id: None,
            detail: None,
            ts: 9_999_999,
            tool_name: None,
            ..a.clone() // shares only event_name + subtype with `a`
        };
        assert_eq!(HookTransition::from_event(&a), AwaitingPermission);
        assert_eq!(
            HookTransition::from_event(&b),
            HookTransition::from_event(&a),
            "only event_name+subtype may affect the classification"
        );

        // A different name+subtype classifies purely by those two fields (a full detail
        // present but irrelevant).
        let working = HookEvent {
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: Some("secret detail".into()),
            ..a
        };
        assert_eq!(HookTransition::from_event(&working), Working);
    }
}
