//! The §8.6 status **attribution/validation** state machine (M6 line 108): the
//! per-instance gate that decides, for each received [`HookEvent`], whether it may
//! be **trusted** as an authoritative status signal for this instance.
//!
//! This is the security-critical layer between the transport ([`crate::status_listener`],
//! which peer-cred-gates and decodes frames, line 106) and the state model
//! ([`crate::hook_adapter`]'s §8.2 classification + the line-109 precedence/settle
//! logic that applies it). It holds **only** the small amount of per-instance state
//! §8.6 needs — the expected per-spawn token, the injected Claude `session_id`, and
//! where we are in the verbatim-echo handshake — and does **no** I/O beyond §13-safe
//! diagnostic logging. The run-loop that owns the `mpsc::Receiver<HookEvent>` end of
//! the line-106 sink, applies the accepted transition, and projects a degraded
//! instance to `UNKNOWN` is the line-109 StatusEngine that layers on top.
//!
//! ## The two enforced drops (§8.6)
//! 1. **Token** — an event whose per-spawn `token` ≠ the live spawn token is
//!    unattributable and dropped. (Cross-uid peers are already rejected by the
//!    line-106 peer-cred gate; the token closes the *same-uid* confused-deputy.)
//! 2. **`session_id`** — an event whose Claude `session_id` ≠ the UUID crawmux
//!    injected via `--session-id` (§4.4) is a **nested** Claude — one launched from a
//!    crawmux-managed shell (or any descendant under the global bundle) that
//!    **inherited** `CRAWMUX_STATUS_*`, so its token matches but its session differs.
//!    Enforcing the UUID keeps the nested session's hooks from corrupting the parent
//!    instance's status.
//!
//! ## The verbatim-echo fail-safe (§8.6 FEAS-2, HIGH-r8)
//! Drop (2) assumes the installed Claude **echoes** the injected UUID verbatim. To
//! keep a version drift from *silently* dropping **all** status, the **first**
//! token-valid event is special: if its `session_id` already disagrees with the
//! injected UUID, the echo assumption has broken (this is the parent's own first
//! event, not a nested intruder — a nested Claude can only appear *after* the parent
//! is running), so the instance falls back to **hooks-degraded** rather than a silent
//! drop-everything. Only *after* a valid session is established does a non-matching
//! `session_id` get dropped as nested.
//!
//! ## What hooks-degraded / token-only mode means (HIGH-r8)
//! When `session_id` **cannot** be enforced — injection was skipped/rejected (no
//! expected UUID), or the echo broke — a nested Claude with a valid inherited token
//! is **indistinguishable** from the parent. So in this mode the engine does **not**
//! trust hook-derived fine-grained states (`WORKING`/`WAITING_INPUT`/`IDLE`): the
//! instance shows `UNKNOWN` + `hooks-degraded`, and the **authoritative `EXITED`**
//! still comes from the host's own `wait()` reap (§4.5), never a hook. This module
//! encodes that as: once degraded, **no** token-valid event is ever [`Accept`]ed.
//!
//! [`Accept`]: Admission::Accept

#![cfg(unix)]

use std::fmt;

use crawmux_core::hook::{HookEvent, StatusToken};

/// The per-event decision produced by [`Attribution::admit`]. Exhaustive (not
/// `#[non_exhaustive]`) so the line-109 run-loop's `match` must handle every case at
/// compile time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Token **and** `session_id` valid (verbatim-echo confirmed): trust this event.
    /// The run-loop applies the §8.2 [`HookTransition`](crate::hook_adapter::HookTransition)
    /// under the line-109 precedence/settle rules.
    Accept,
    /// The `token` did not match the live spawn token (§8.6 drop 1) — unattributable;
    /// dropped with no state change. Logged via a non-reversible token fingerprint.
    WrongToken,
    /// Token-valid but the `session_id` ≠ the injected UUID **after** a valid session
    /// was already established (§8.6 drop 2) — a nested Claude / inherited-token
    /// confused-deputy; dropped with no state change (the parent's status is
    /// untouched, the instance is **not** degraded).
    SessionMismatch,
    /// Token-valid but the **first** token-valid event's `session_id` ≠ the injected
    /// UUID — the verbatim-echo assumption broke (§8.6 FEAS-2). This event **flips the
    /// instance into hooks-degraded** (never a silent drop-all); the run-loop projects
    /// `UNKNOWN` + `hooks-degraded` from here on.
    EchoMismatchDegraded,
    /// Token-valid but the instance is already in hooks-degraded / token-only mode
    /// (injection was skipped/rejected, or a prior echo break): the hook state is
    /// **not** trusted (HIGH-r8), so the event is ignored for status purposes.
    Degraded,
}

impl Admission {
    /// Whether this event may be trusted to drive an authoritative status transition.
    #[must_use]
    pub fn is_accepted(self) -> bool {
        matches!(self, Self::Accept)
    }
}

/// Where the instance is in the §8.6 `session_id` handshake. Immutable-UUID states
/// carry the injected UUID to enforce; [`Degraded`](Self::Degraded) carries none
/// because it can no longer enforce it.
enum Phase {
    /// `--session-id` injection was skipped/rejected, or the verbatim-echo broke —
    /// token-only mode. Hook-derived fine-grained states are not trusted (HIGH-r8).
    Degraded,
    /// `--session-id` was injected but the **first** token-valid event has not yet
    /// arrived, so the verbatim-echo assumption is still unproven. Holds the injected
    /// UUID to compare the first event against.
    AwaitingFirst { expected: String },
    /// The injected UUID was echoed by the first token-valid event — a valid session
    /// is established. A later non-matching `session_id` is a nested Claude (dropped).
    Established { expected: String },
}

/// The per-instance §8.6 attribution/validation state machine. Constructed once per
/// launched instance from the two retained §8.6 inputs — the generated per-spawn
/// [`StatusToken`] and the injected `--session-id` UUID (`None` when injection was
/// skipped, per §4.4) — and fed every decoded [`HookEvent`] via [`Attribution::admit`].
pub struct Attribution {
    /// The live spawn token; a received token must equal this (§8.6 drop 1).
    expected_token: StatusToken,
    /// The §8.6 `session_id` handshake state.
    phase: Phase,
}

impl Attribution {
    /// Build the attribution gate for one instance.
    ///
    /// `expected_session_id` is the UUID crawmux injected via `--session-id`
    /// (recorded on the [`RunningSession`](crate::supervisor::RunningSession)); `None`
    /// means injection was **skipped/rejected** (the §4.4 skip path), so the instance
    /// starts in **hooks-degraded / token-only mode** — token-valid events are never
    /// trusted for fine-grained status (§8.6, HIGH-r8).
    #[must_use]
    pub fn new(expected_token: StatusToken, expected_session_id: Option<String>) -> Self {
        let phase = match expected_session_id {
            Some(expected) => Phase::AwaitingFirst { expected },
            None => Phase::Degraded,
        };
        Self {
            expected_token,
            phase,
        }
    }

    /// Whether the instance is in hooks-degraded / token-only mode (so the run-loop
    /// must surface `UNKNOWN` + `hooks-degraded` and rely on the host-reaped `EXITED`,
    /// not hook states).
    #[must_use]
    pub fn is_degraded(&self) -> bool {
        matches!(self.phase, Phase::Degraded)
    }

    /// Validate and attribute one received event, advancing the handshake, and return
    /// whether it may be trusted (§8.6).
    ///
    /// AIDEV-NOTE(M6 L108, §13): this is the **single** site that logs a §8.6
    /// drop/degrade. It may log only the non-secret instance id and a non-reversible
    /// [`StatusToken::fingerprint`]; it must **never** log the raw `token`, the
    /// `session_id` value, or `detail`. (`diagnostics_never_log_token_or_session_id`
    /// guards this.)
    ///
    /// `#[must_use]`: the returned [`Admission`] is the trust verdict the L109
    /// run-loop must act on — and `admit` also mutates the handshake and emits its
    /// own §8.6 logs, so a discarded return would silently advance state / drop the
    /// accept without applying it. Force the caller to consume it.
    #[must_use]
    pub fn admit(&mut self, ev: &HookEvent) -> Admission {
        // §8.6 drop (1): the token must match the live spawn token. A wrong token is
        // unattributable — drop it, and (crucially) do NOT let it resolve the
        // verbatim-echo handshake: only a *token-valid* event may do that.
        //
        // AIDEV-NOTE: a plain (non-constant-time) compare is deliberate. The line-106
        // peer-cred gate already restricts the socket to same-uid peers, and a same-uid
        // peer can read the token straight from the child's environment — a timing
        // side-channel grants no capability the RC-1 same-uid model doesn't already
        // concede. The token defends against the *confused-deputy*, not a malicious
        // same-uid attacker.
        if ev.token != self.expected_token {
            tracing::warn!(
                instance = %ev.instance_id,
                expected_fp = %self.expected_token.fingerprint(),
                got_fp = %ev.token.fingerprint(),
                "STATUS token mismatch; dropping event (§8.6)"
            );
            return Admission::WrongToken;
        }

        // Token-valid past here. Resolve the §8.6 `session_id` handshake.
        match &self.phase {
            // Token-only mode: injection skipped/rejected, or a prior echo break. A
            // nested Claude with a valid inherited token is indistinguishable here, so
            // no hook state is trusted (HIGH-r8). Kept near-silent — the degrade itself
            // was already logged/surfaced when it happened.
            Phase::Degraded => {
                tracing::trace!(
                    instance = %ev.instance_id,
                    "STATUS event not trusted (hooks-degraded / token-only mode)"
                );
                Admission::Degraded
            }
            // The first token-valid event decides the verbatim-echo question.
            Phase::AwaitingFirst { expected } => {
                if ev.session_id.as_deref() == Some(expected.as_str()) {
                    // Echo confirmed — a valid session is established.
                    let expected = expected.clone();
                    self.phase = Phase::Established { expected };
                    Admission::Accept
                } else {
                    // Verbatim-echo fail-safe (§8.6 FEAS-2): the parent's own first
                    // event already disagrees with the injected UUID (or omits it), so
                    // the echo assumption has broken. Degrade rather than silently drop
                    // all status; never treat this as a nested intruder.
                    self.phase = Phase::Degraded;
                    tracing::warn!(
                        instance = %ev.instance_id,
                        "STATUS first token-valid event's session_id did not match the injected UUID (verbatim-echo broke); entering hooks-degraded (§8.6)"
                    );
                    Admission::EchoMismatchDegraded
                }
            }
            // A valid session is established; enforce the UUID strictly.
            Phase::Established { expected } => {
                if ev.session_id.as_deref() == Some(expected.as_str()) {
                    Admission::Accept
                } else {
                    // §8.6 drop (2): a nested Claude / inherited-token confused-deputy
                    // reporting into the parent's socket. Drop it; the parent stays
                    // trusted (NOT degraded).
                    //
                    // debug!, not warn!: §8.6 frames the nested Claude as a real
                    // *non-malicious* confused-deputy (claude-in-claude, or a `claude`
                    // spawned via a Bash tool — the M0 gate deliberately exercises it),
                    // and because the phase stays Established, EVERY hook that nested
                    // session emits for its whole lifetime re-enters this arm. Logging
                    // each at warn! would drown genuinely-anomalous warnings for a
                    // routine, expected condition — mirror the near-silent `Degraded`
                    // arm above (the one-time transitions WrongToken / echo-break stay
                    // warn!).
                    tracing::debug!(
                        instance = %ev.instance_id,
                        "STATUS session_id mismatch — nested Claude / inherited token; dropping event (§8.6)"
                    );
                    Admission::SessionMismatch
                }
            }
        }
    }
}

impl fmt::Debug for Attribution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // §13: never render the injected session_id UUID; `StatusToken`'s own Debug is
        // redacting. Show only the phase name + the redacted token.
        let phase = match self.phase {
            Phase::Degraded => "degraded",
            Phase::AwaitingFirst { .. } => "awaiting-first",
            Phase::Established { .. } => "established",
        };
        f.debug_struct("Attribution")
            .field("token", &self.expected_token)
            .field("phase", &phase)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use std::io;
    use std::sync::{Arc, Mutex};

    const TOKEN: &str = "live-spawn-token-value";
    const UUID: &str = "11111111-2222-3333-4444-555555555555";
    const OTHER_UUID: &str = "99999999-8888-7777-6666-555555555555";

    /// A token-valid event carrying `session_id` and (non-secret) detail, for the
    /// common case.
    fn event(token: &str, session_id: Option<&str>) -> HookEvent {
        HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new(token),
            session_id: session_id.map(str::to_string),
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: None,
            ts: 0,
            tool_name: None,
        }
    }

    /// A gate for an instance that DID get a `--session-id` injected.
    fn gate() -> Attribution {
        Attribution::new(StatusToken::new(TOKEN), Some(UUID.to_string()))
    }

    // --- the happy path ------------------------------------------------------

    #[test]
    fn matching_session_id_is_accepted_and_not_degraded() {
        let mut a = gate();
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
        assert!(!a.is_degraded());
        // A second matching event still accepts (the session stays established).
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
        assert!(!a.is_degraded());
    }

    // --- §8.6 drop (1): token -----------------------------------------------

    #[test]
    fn wrong_token_is_dropped() {
        let mut a = gate();
        assert_eq!(
            a.admit(&event("not-the-token", Some(UUID))),
            Admission::WrongToken
        );
        assert!(!a.is_degraded());
    }

    #[test]
    fn token_check_precedes_session_id_check() {
        // A wrong token with an OTHERWISE-perfect (matching) session_id must be dropped
        // as WrongToken, NOT accepted — and it must NOT resolve the verbatim-echo
        // handshake (only a token-valid event may). Prove the latter: after the
        // wrong-token event, the FIRST token-valid event still gets first-event
        // treatment — a mismatch degrades (echo fail-safe), it is not dropped as nested.
        let mut a = gate();
        assert_eq!(
            a.admit(&event("wrong", Some(UUID))),
            Admission::WrongToken,
            "token is checked before session_id"
        );
        assert_eq!(
            a.admit(&event(TOKEN, Some(OTHER_UUID))),
            Admission::EchoMismatchDegraded,
            "the wrong-token event must not have consumed the first-event slot"
        );
    }

    // --- §8.6 verbatim-echo fail-safe (FEAS-2) ------------------------------

    #[test]
    fn first_event_mismatch_enters_hooks_degraded_and_is_sticky() {
        let mut a = gate();
        // The very first token-valid event disagrees with the injected UUID → degrade,
        // never a silent drop-all.
        assert_eq!(
            a.admit(&event(TOKEN, Some(OTHER_UUID))),
            Admission::EchoMismatchDegraded
        );
        assert!(a.is_degraded());
        // Sticky: even a subsequent event bearing the CORRECT UUID stays degraded —
        // once the echo is deemed broken the engine cannot re-trust hook attribution.
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Degraded);
        assert!(a.is_degraded());
    }

    #[test]
    fn absent_session_id_on_first_event_degrades() {
        // A first token-valid event with NO session_id cannot confirm the echo → the
        // fail-safe degrades (it is not treated as an enforceable match).
        let mut a = gate();
        assert_eq!(
            a.admit(&event(TOKEN, None)),
            Admission::EchoMismatchDegraded
        );
        assert!(a.is_degraded());
    }

    // --- §8.6 drop (2): nested Claude after a valid session -----------------

    #[test]
    fn nested_session_after_established_is_dropped_and_parent_stays_trusted() {
        let mut a = gate();
        // Establish a valid session.
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
        // A nested Claude (valid inherited token, different session) is dropped...
        assert_eq!(
            a.admit(&event(TOKEN, Some(OTHER_UUID))),
            Admission::SessionMismatch
        );
        // ...WITHOUT degrading the parent — the parent's own next event still accepts.
        assert!(!a.is_degraded());
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
        // The token check is still enforced in the Established phase (an already-valid
        // socket does not exempt a later wrong-token event) — a refactor making the
        // token check phase-conditional would be caught here.
        assert_eq!(a.admit(&event("wrong", Some(UUID))), Admission::WrongToken);
        assert!(!a.is_degraded());
        // ...and the parent is still trusted afterwards.
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
    }

    #[test]
    fn absent_session_id_after_established_is_dropped_as_mismatch() {
        let mut a = gate();
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Accept);
        // A later event with no session_id can't be attributed → dropped, not degraded.
        assert_eq!(a.admit(&event(TOKEN, None)), Admission::SessionMismatch);
        assert!(!a.is_degraded());
    }

    // --- §8.6 injection-skipped: degraded from construction -----------------

    #[test]
    fn skipped_injection_is_degraded_from_construction() {
        // No injected UUID (the §4.4 skip path) ⇒ token-only mode from the start.
        let mut a = Attribution::new(StatusToken::new(TOKEN), None);
        assert!(a.is_degraded());
        // A token-valid event — even one bearing a plausible UUID — is NEVER trusted.
        assert_eq!(a.admit(&event(TOKEN, Some(UUID))), Admission::Degraded);
        assert!(a.is_degraded());
        // The token check still runs first even in degraded mode.
        assert_eq!(a.admit(&event("wrong", Some(UUID))), Admission::WrongToken);
    }

    // --- helpers & §13 -------------------------------------------------------

    #[test]
    fn admission_is_accepted_helper() {
        assert!(Admission::Accept.is_accepted());
        for other in [
            Admission::WrongToken,
            Admission::SessionMismatch,
            Admission::EchoMismatchDegraded,
            Admission::Degraded,
        ] {
            assert!(!other.is_accepted(), "{other:?}");
        }
    }

    #[test]
    fn debug_is_redacted() {
        // §13: the manual Debug must never render the injected UUID or the raw token in
        // ANY phase. `Established` (and `AwaitingFirst`) both carry the UUID, so assert
        // all three phases redact — a mutation interpolating `expected` into any arm's
        // output would be caught here.
        let assert_safe = |a: &Attribution, phase: &str| {
            let dbg = format!("{a:?}");
            assert!(
                !dbg.contains(UUID),
                "session_id must not appear ({phase}): {dbg}"
            );
            assert!(
                !dbg.contains(TOKEN),
                "the raw token must not appear ({phase}): {dbg}"
            );
            assert!(dbg.contains(phase), "phase name shown ({phase}): {dbg}");
            assert!(
                dbg.contains("redacted"),
                "the token renders via its redacting Debug ({phase}): {dbg}"
            );
        };

        // AwaitingFirst.
        let a = gate();
        assert_safe(&a, "awaiting-first");

        // Established (holds the UUID).
        let mut established = gate();
        assert_eq!(
            established.admit(&event(TOKEN, Some(UUID))),
            Admission::Accept
        );
        assert_safe(&established, "established");

        // Degraded.
        let degraded = Attribution::new(StatusToken::new(TOKEN), None);
        assert_safe(&degraded, "degraded");
    }

    /// §13 (CRITICAL): every §8.6 diagnostic path must be free of the raw token, the raw
    /// `session_id` value, AND the raw `detail` — proving the call-site contract directly
    /// (independent of the production field-name backstop). Capture the raw subscriber
    /// output at TRACE with NO redacting layer and drive ALL FOUR `admit` log sites
    /// (token-mismatch warn, echo-break warn, nested-drop debug, degraded-steady trace)
    /// over events carrying all three secrets; assert none appear, while the
    /// non-reversible fingerprint + non-secret instance id do.
    #[test]
    fn diagnostics_never_log_token_or_session_id() {
        #[derive(Clone)]
        struct SharedBuf(Arc<Mutex<Vec<u8>>>);
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedBuf {
            type Writer = Writer;
            fn make_writer(&'a self) -> Writer {
                Writer(self.0.clone())
            }
        }
        struct Writer(Arc<Mutex<Vec<u8>>>);
        impl io::Write for Writer {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        // EVERY value that flows through `admit` in this test is a distinct sentinel, so
        // the absence assertions below prove no site leaks ANY of them — including the
        // *valid* token and the *expected* UUID on the token-valid legs (not just the
        // wrong/mismatching ones). None can be a substring of an 8-hex fingerprint, the
        // "ABCDEFGH" instance id, or the tracing metadata.
        const WRONG_TOKEN: &str = "WRONGtokenSENTINEL01"; // received-but-invalid (leg a)
        const VALID_TOKEN: &str = "VALIDtokenSENTINEL02"; // the live spawn token (all legs)
        const EXPECTED_UUID: &str = "EXPECTEDuuidSENTINEL03"; // the injected --session-id
        const SECRET_SID: &str = "NESTEDsidSENTINEL04"; // a mismatching (nested/echo) session
        const SECRET_DETAIL: &str = "SECRETdetailSENTINEL05"; // host-local detail

        // Serialize with every other scoped-subscriber test (see
        // crate::testutil::capture_lock — the global max-level-hint race).
        let _capture_guard = crate::testutil::capture_lock();
        let buf = SharedBuf(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            // An event carrying ALL THREE secret-bearing fields (token/session_id/detail),
            // so every diagnostic path is checked against each.
            let secret_event = |token: &str, sid: Option<&str>| HookEvent {
                detail: Some(SECRET_DETAIL.to_string()),
                ..event(token, sid)
            };
            // A gate whose expected token + injected UUID are BOTH sentinels.
            let sentinel_gate =
                || Attribution::new(StatusToken::new(VALID_TOKEN), Some(EXPECTED_UUID.into()));

            // (a) token mismatch → WrongToken warn (site 1). Both the received token AND
            //     the expected token are sentinels — the diagnostic must reveal neither
            //     (only their fingerprints).
            let mut a = sentinel_gate();
            assert_eq!(
                a.admit(&secret_event(WRONG_TOKEN, Some(SECRET_SID))),
                Admission::WrongToken
            );

            // (b) verbatim-echo break → EchoMismatchDegraded warn (site 3). Token valid.
            let mut b = sentinel_gate();
            assert_eq!(
                b.admit(&secret_event(VALID_TOKEN, Some(SECRET_SID))),
                Admission::EchoMismatchDegraded
            );

            // (c) nested-session drop → SessionMismatch debug (site 4): establish with the
            //     matching (sentinel) UUID — the establishing Accept is silent — then a
            //     token-valid, secret-session nested event.
            let mut c = sentinel_gate();
            assert_eq!(
                c.admit(&secret_event(VALID_TOKEN, Some(EXPECTED_UUID))),
                Admission::Accept
            );
            assert_eq!(
                c.admit(&secret_event(VALID_TOKEN, Some(SECRET_SID))),
                Admission::SessionMismatch
            );

            // (d) token-only degraded steady-state → Degraded trace (site 2): the
            //     highest-frequency line (fires on EVERY token-valid event in degraded
            //     mode over a secret-bearing event — the whole HIGH-r8 posture).
            let mut d = Attribution::new(StatusToken::new(VALID_TOKEN), None);
            assert_eq!(
                d.admit(&secret_event(VALID_TOKEN, Some(SECRET_SID))),
                Admission::Degraded
            );
        });

        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        // No raw token (valid OR invalid), no session_id (expected OR mismatching), no
        // detail — across all four sites.
        for secret in [
            WRONG_TOKEN,
            VALID_TOKEN,
            EXPECTED_UUID,
            SECRET_SID,
            SECRET_DETAIL,
        ] {
            assert!(
                !out.contains(secret),
                "a raw secret leaked ({secret}): {out}"
            );
        }
        // The safe diagnostics ARE present: the non-secret instance id and non-reversible
        // token fingerprints (both the received and the expected token) on the mismatch line.
        assert!(
            out.contains("ABCDEFGH"),
            "the non-secret instance id is logged"
        );
        assert!(
            out.contains(&StatusToken::new(WRONG_TOKEN).fingerprint())
                && out.contains(&StatusToken::new(VALID_TOKEN).fingerprint()),
            "both tokens are identified by fingerprint, not by value: {out}"
        );
    }
}
