//! The §8.2 per-instance status state model (M6 line 109): **state-precedence
//! guards + the `PENDING_IDLE` settle window**.
//!
//! This is the pure, stateful core of the StatusEngine: given the instance's
//! *current* state and a classified [`HookTransition`] (line 107), it decides what
//! actually happens — the precedence rules (a)–(d) of §8.2. It does **no I/O**, owns
//! **no channel/timer**, and never sees a raw `HookEvent`: the run-loop (assembled
//! with lines 110–111) drains the line-106 receiver, gates each event through the
//! line-108 [`Attribution`], and only for an [`Admission::Accept`] calls
//! [`StatusModel::apply`] with `HookTransition::from_event(ev)`.
//!
//! **Why explicit precedence, not timestamps.** crawmux's hooks are *async
//! observers*: separate `hook-report` processes race one another, so arrival order
//! is unreliable and `HookEvent.ts` is stamped when the reporter runs (diagnostics
//! only, never a causal key). The model instead encodes, per §8.2:
//!
//! - **(a)** [`SessionStarted`](HookTransition::SessionStarted) applies **only from
//!   `STARTING`/`UNKNOWN`** — a late/out-of-order `SessionStart` never demotes an
//!   already-active session.
//! - **(b)** a [`TurnEnded`](HookTransition::TurnEnded)/
//!   [`TurnEndedError`](HookTransition::TurnEndedError) **clears `WAITING_INPUT`** —
//!   never ignored, because a *manual* permission-dialog denial (or a `deny` rule)
//!   fires **no** `PermissionDenied` hook, so `Stop` is frequently the only signal
//!   that clears a resolved prompt. To defeat a genuinely stale out-of-order `Stop`,
//!   the model tracks [`pending_permission`](StatusModel::pending_permission) (set by
//!   a `permission_prompt`; cleared by any `Stop`/`StopFailure`/`UserPromptSubmit`/
//!   tool-activity event) and a *subsequent* `permission_prompt` **always re-raises**
//!   `WAITING_INPUT`.
//! - **(c)** `Stop` is **provisional**: it moves the session to the host-internal
//!   [`PendingIdle`](ModelState::PendingIdle), whose **wire projection is `WORKING`**
//!   ([`wire_status`](StatusModel::wire_status)) — a `Stop` from `WAITING_INPUT`
//!   immediately drops the urgency to this non-urgent provisional `WORKING` (NOT
//!   kept urgent), a `Stop` from `WORKING` simply stays `WORKING`, and the `IDLE`
//!   emit is **withheld** until the settle window (§14 `pending_idle_settle_ms`)
//!   elapses quietly ([`settle_if_elapsed`](StatusModel::settle_if_elapsed)) — a
//!   premature `Stop` never shows a false `IDLE`.
//! - **(d)** after settling there is **no turn-id-less "ignore stale activity"
//!   heuristic** (Claude provides no causal turn id, so such a guess is unsound): a
//!   post-settle activity event moves the session back to `WORKING` (prefer
//!   needs-attention/`WORKING` over a possibly-wrong `IDLE`); the WORKING-stall
//!   timer (line 111) is the backstop that re-settles a session that went quiet.
//!
//! `EXITED` comes from the host PTY-EOF/`wait()` reap **only**
//! ([`on_process_exited`](StatusModel::on_process_exited)), never a hook; it is
//! terminal and a late hook event never resurrects an exited instance.
//!
//! **Time is injected.** Every time-dependent entry point takes an explicit
//! `now: Instant` and the settle window is a constructor parameter (production
//! passes `Config::pending_idle_settle()`), so the whole model is testable with
//! fabricated instants — no timer, no `tokio::time`. The run-loop arms its own
//! sleep from [`settle_deadline`](StatusModel::settle_deadline) and calls
//! [`settle_if_elapsed`](StatusModel::settle_if_elapsed) on wake.
//!
//! **§13.** This module handles no secret: it consumes a [`HookTransition`] (routing
//! metadata only), so the per-spawn `token`, the Claude `session_id`, and the
//! host-local `detail` structurally cannot reach it (they are dropped/handled at
//! lines 108 and 110). Its logs carry only the instance id, state names, and
//! transition names. The `WAITING_INPUT` `detail`/summary tail is line-110's
//! projection at emission time — the model deliberately does not store it.
//!
//! [`Attribution`]: crate::status_attribution::Attribution
//! [`Admission::Accept`]: crate::status_attribution::Admission::Accept

#![cfg(unix)]

use std::time::{Duration, Instant};

use crawmux_core::ids::InstanceId;
use crawmux_core::status::Status;

use crate::hook_adapter::HookTransition;

/// Why the session is in `WAITING_INPUT` — a permission prompt or an MCP
/// elicitation. Line 110 projects this to the `awaiting-permission[:tool]` /
/// `awaiting-elicitation[:server]` summary; the model needs it so an
/// [`ElicitationAnswered`](HookTransition::ElicitationAnswered) clears only an
/// elicitation-caused wait and never resolves a still-pending permission prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitKind {
    /// A permission prompt is blocking on the operator (§8.2 `permission_prompt` /
    /// R3 `PermissionRequest`).
    Permission,
    /// An MCP server is requesting mid-task input via an interactive dialog (R3
    /// `Elicitation`).
    Elicitation,
}

/// The host-internal per-instance state. This is a **superset** of the closed wire
/// [`Status`] enum: [`PendingIdle`](Self::PendingIdle) exists only here and
/// projects to [`Status::Working`] on the wire (§8.2 (c)) — it never crosses a
/// `StatusUpdate` and is not a SQLite value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelState {
    /// Host launched; no authoritative signal yet (§8.1).
    Starting,
    /// Claude actively processing.
    Working,
    /// Claude is blocked needing the operator now (urgent).
    WaitingInput(WaitKind),
    /// A `Stop`/`StopFailure` arrived; the `IDLE` emit is withheld until `deadline`
    /// passes with no genuine activity. Wire projection: `WORKING` (non-urgent).
    PendingIdle {
        /// When the settle window elapses (`stop-arrival + pending_idle_settle`).
        deadline: Instant,
    },
    /// The turn ended and the settle window elapsed quietly — awaiting the next
    /// human prompt (needs attention).
    Idle,
    /// Host alive but no authoritative status signal (non-Claude program, hooks
    /// absent/degraded — the STARTING→UNKNOWN flip policy is line 110's).
    Unknown,
    /// The program process ended (authoritative, from the host reap only).
    /// Terminal: no hook event ever applies past this.
    Exited,
}

/// The pure §8.2 precedence model for one instance. See the module docs for the
/// rules it encodes; construct one per launched session and keep it for the
/// session's lifetime (it is the "current state" the guards resolve against).
#[derive(Debug)]
pub struct StatusModel {
    /// Log-context only (instance ids are public routing metadata, §13).
    instance: InstanceId,
    /// The §14 `pending_idle_settle_ms` window, injected by the caller.
    settle: Duration,
    state: ModelState,
    /// §8.2 (b): a permission prompt was raised and no clearing signal
    /// (`Stop`/`StopFailure`/`UserPromptSubmit`/tool activity) has been seen since.
    pending_permission: bool,
    /// Refreshed exactly where the §8.2 table says "refresh `last_activity_at`":
    /// genuine activity, `ElicitationResult`, and `Notification(idle_prompt)`.
    /// Consumed by the line-111 WORKING-stall backstop.
    last_activity_at: Option<Instant>,
}

impl StatusModel {
    /// A new model for a just-launched instance, in [`ModelState::Starting`].
    /// `settle` is the §14 `pending_idle_settle` window (pass
    /// `Config::pending_idle_settle()` in production; a zero window settles on the
    /// first [`settle_if_elapsed`] poll, i.e. disables the withholding).
    ///
    /// [`settle_if_elapsed`]: Self::settle_if_elapsed
    #[must_use]
    pub fn new(instance: InstanceId, settle: Duration) -> Self {
        Self {
            instance,
            settle,
            state: ModelState::Starting,
            pending_permission: false,
            last_activity_at: None,
        }
    }

    /// The current host-internal state (includes [`ModelState::PendingIdle`], which
    /// the wire never sees — emit [`wire_status`](Self::wire_status) instead).
    #[must_use]
    pub fn state(&self) -> ModelState {
        self.state
    }

    /// The closed wire-enum projection of the current state (§8.2 (c)):
    /// [`ModelState::PendingIdle`] projects to [`Status::Working`] — during the
    /// settle window the session is reported as non-urgent `WORKING`, never a
    /// premature `IDLE`. Every other variant maps to its namesake.
    #[must_use]
    pub fn wire_status(&self) -> Status {
        match self.state {
            ModelState::Starting => Status::Starting,
            ModelState::Working | ModelState::PendingIdle { .. } => Status::Working,
            ModelState::WaitingInput(_) => Status::WaitingInput,
            ModelState::Idle => Status::Idle,
            ModelState::Unknown => Status::Unknown,
            ModelState::Exited => Status::Exited,
        }
    }

    /// §8.2 (b): whether a permission prompt is pending and unresolved. Line 110
    /// uses this (with [`WaitKind`]) for the summary projection.
    #[must_use]
    pub fn pending_permission(&self) -> bool {
        self.pending_permission
    }

    /// When the current settle window elapses, if one is running — the run-loop
    /// arms its wake-up from this and then calls [`settle_if_elapsed`].
    ///
    /// [`settle_if_elapsed`]: Self::settle_if_elapsed
    #[must_use]
    pub fn settle_deadline(&self) -> Option<Instant> {
        match self.state {
            ModelState::PendingIdle { deadline } => Some(deadline),
            _ => None,
        }
    }

    /// The most recent "refresh `last_activity_at`" point (§8.2 table). `None`
    /// until the first refreshing event. The line-111 WORKING-stall timer reads
    /// this.
    #[must_use]
    pub fn last_activity_at(&self) -> Option<Instant> {
        self.last_activity_at
    }

    /// Apply one classified, **already-admitted** hook transition under the §8.2
    /// precedence rules. `now` is the arrival instant (used only to start/extend a
    /// settle window and to refresh `last_activity_at` — never to order events).
    ///
    /// The caller detects a wire-visible change by comparing
    /// [`wire_status`](Self::wire_status) before/after (an internal
    /// `WORKING → PENDING_IDLE` move, for example, is wire-invisible on purpose).
    pub fn apply(&mut self, transition: HookTransition, now: Instant) {
        use HookTransition as T;
        use ModelState as S;

        // EXITED is terminal and authoritative (host reap, §4.5): a late async
        // hook event — including a permission prompt — never resurrects it.
        if self.state == S::Exited {
            tracing::debug!(
                instance = %self.instance,
                transition = ?transition,
                "hook event after process exit ignored (EXITED is terminal, §8.2)"
            );
            return;
        }

        match transition {
            // (a) SessionStart applies only from STARTING/UNKNOWN → IDLE (awaiting
            // the first human prompt); from anywhere else it is a late/out-of-order
            // duplicate and never demotes the active state.
            T::SessionStarted => match self.state {
                S::Starting | S::Unknown => {
                    self.state = S::Idle;
                    self.pending_permission = false;
                }
                _ => {
                    tracing::debug!(
                        instance = %self.instance,
                        state = ?self.state,
                        "stale SessionStart ignored (applies only from STARTING/UNKNOWN, §8.2 (a))"
                    );
                }
            },

            // Genuine activity → WORKING from any non-exited state: activity is the
            // only post-approval signal after a permission prompt (approval fires no
            // hook), it cancels a settle window (the provisional Stop was
            // premature), and post-settle it reopens WORKING (rule (d): prefer
            // needs-attention/WORKING; no turn-id-less staleness guess).
            T::Working => {
                self.state = S::Working;
                self.pending_permission = false;
                self.last_activity_at = Some(now);
            }

            // (b) A permission prompt ALWAYS (re-)raises WAITING_INPUT — from a
            // settle window, from IDLE, even before SessionStart arrives. Ambiguity
            // prefers needs-attention: a prompt that a stale Stop briefly cleared
            // is restored here by the next real prompt event.
            T::AwaitingPermission => {
                self.state = S::WaitingInput(WaitKind::Permission);
                self.pending_permission = true;
            }

            // An elicitation dialog likewise raises WAITING_INPUT. It does NOT
            // touch `pending_permission` (not in the §8.2 clear list): if it
            // overshadows a still-pending permission prompt, the flag records that
            // so ElicitationAnswered below re-raises the prompt instead of showing
            // a wrong WORKING.
            T::AwaitingElicitation => {
                self.state = S::WaitingInput(WaitKind::Elicitation);
            }

            // The elicitation was answered → the elicitation-caused wait clears to
            // WORKING (refresh). AIDEV-NOTE(M6 L109): two precedence subtleties on
            // top of the plain §8.2 row, both from "ambiguity prefers
            // needs-attention/WORKING":
            //   - it clears ONLY an elicitation wait — a pending permission prompt
            //     (WaitKind::Permission, or `pending_permission` set under an
            //     overshadowing elicitation) is NOT resolved by an elicitation
            //     answer, so the prompt stays/returns urgent;
            //   - from PENDING_IDLE/IDLE it counts as activity (the table says it
            //     refreshes `last_activity_at`) and reopens WORKING — the
            //     WORKING-stall backstop re-settles if that was wrong.
            T::ElicitationAnswered => {
                self.last_activity_at = Some(now);
                match self.state {
                    S::WaitingInput(WaitKind::Elicitation) => {
                        self.state = if self.pending_permission {
                            S::WaitingInput(WaitKind::Permission)
                        } else {
                            S::Working
                        };
                    }
                    S::WaitingInput(WaitKind::Permission) => {
                        // Still blocked on the operator; refresh only.
                    }
                    _ => self.state = S::Working,
                }
            }

            // An auto-mode classifier denial: no status change (the model may
            // continue/retry) and no activity refresh; the `denied` stall hint is
            // line-110's projection. NOT in the `pending_permission` clear list —
            // an auto denial shows no dialog, so no prompt pends because of it.
            T::Denied => {}

            // Notification(idle_prompt): refresh `last_activity_at` ONLY — not a
            // state transition (§8.2). Deliberately NOT in the settle-window
            // "genuine activity" list: an idle prompt is evidence OF idleness, so
            // it must neither cancel a running settle window nor clear a prompt.
            T::ActivityRefreshOnly => {
                self.last_activity_at = Some(now);
            }

            // (c) Stop/StopFailure: provisional. Clears WAITING_INPUT (and the
            // pending_permission flag — the §8.2 clear list) but withholds IDLE:
            // enter/extend PENDING_IDLE, projecting non-urgent WORKING on the wire.
            // From IDLE a duplicate/late Stop stays IDLE — re-entering the window
            // would flap the wire IDLE→WORKING→IDLE for no new information. The
            // error-vs-success distinction (`error` stall hint) is line-110's,
            // derived from the transition itself; the state handling is identical.
            T::TurnEnded | T::TurnEndedError => {
                self.pending_permission = false;
                match self.state {
                    S::Idle => {}
                    // A second Stop during the window restarts it: the "quiet
                    // window" runs from the LAST turn-end signal.
                    _ => {
                        self.state = S::PendingIdle {
                            deadline: now + self.settle,
                        };
                    }
                }
            }

            // A subagent finished — no top-level change (the parent is still on its
            // turn); not an activity refresh and not a settle-cancel (§8.2 table).
            T::SubagentStopped => {}

            // Advisory only: the authoritative EXITED is the PTY-EOF/reap (§4.5) —
            // a hook must never drive a terminal state.
            T::SessionEndAdvisory => {}

            // Unknown/future event: no state change (forward-compatible). The
            // run-loop logs the raw event name (routing metadata); the model has
            // nothing to do.
            T::Unknown => {}
        }

        debug_assert!(
            !self.pending_permission || matches!(self.state, S::WaitingInput(_)),
            "pending_permission must imply WAITING_INPUT"
        );
    }

    /// Poll the settle window (§8.2 (c)): if the model is in
    /// [`ModelState::PendingIdle`] and `now` has reached the deadline, the window
    /// elapsed quietly — the model moves to [`ModelState::Idle`] and this returns
    /// `true` (the withheld `IDLE` may now be emitted). Any other state, or a
    /// still-running window, returns `false` with no change.
    pub fn settle_if_elapsed(&mut self, now: Instant) -> bool {
        match self.state {
            ModelState::PendingIdle { deadline } if now >= deadline => {
                self.state = ModelState::Idle;
                true
            }
            _ => false,
        }
    }

    /// The host reaped the child (PTY-EOF/`wait()`, §4.5): the one authoritative
    /// route to `EXITED`, from **any** state (including hooks-degraded instances,
    /// HIGH-r8). Terminal — every later hook event is ignored by
    /// [`apply`](Self::apply). The exit code travels with the reap on the wire
    /// side; the model does not store it.
    pub fn on_process_exited(&mut self) {
        self.state = ModelState::Exited;
        self.pending_permission = false;
    }

    /// The STARTING→UNKNOWN flip (§8.1): a non-Claude program flips immediately
    /// once the child runs; a `claude` session flips at the STARTING timeout (that
    /// timing policy, and the hooks-degraded diagnostic, are line-110's — this is
    /// the state move only). Applies **only from** [`ModelState::Starting`]: the
    /// same never-demote principle as rule (a) — an already-active session is never
    /// pushed back to UNKNOWN by a late flip.
    pub fn mark_unknown(&mut self) {
        match self.state {
            ModelState::Starting => self.state = ModelState::Unknown,
            _ => {
                tracing::debug!(
                    instance = %self.instance,
                    state = ?self.state,
                    "STARTING->UNKNOWN flip ignored (instance already has an authoritative state)"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use HookTransition as T;
    use ModelState as S;

    const SETTLE: Duration = Duration::from_millis(1500);

    fn id() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    fn model() -> StatusModel {
        StatusModel::new(id(), SETTLE)
    }

    /// A model driven into `state` via real transitions (never by poking fields),
    /// so every fixture path itself exercises the precedence rules.
    fn model_in(state: ModelState, t0: Instant) -> StatusModel {
        let mut m = model();
        match state {
            S::Starting => {}
            S::Unknown => m.mark_unknown(),
            S::Idle => m.apply(T::SessionStarted, t0),
            S::Working => m.apply(T::Working, t0),
            S::WaitingInput(WaitKind::Permission) => m.apply(T::AwaitingPermission, t0),
            S::WaitingInput(WaitKind::Elicitation) => m.apply(T::AwaitingElicitation, t0),
            S::PendingIdle { .. } => {
                m.apply(T::Working, t0);
                m.apply(T::TurnEnded, t0);
            }
            S::Exited => m.on_process_exited(),
        }
        assert_eq!(
            std::mem::discriminant(&m.state()),
            std::mem::discriminant(&state),
            "fixture reached the wrong state"
        );
        m
    }

    // --- construction & wire projection --------------------------------------

    #[test]
    fn a_new_model_is_starting_with_nothing_pending() {
        let m = model();
        assert_eq!(m.state(), S::Starting);
        assert_eq!(m.wire_status(), Status::Starting);
        assert!(!m.pending_permission());
        assert_eq!(m.settle_deadline(), None);
        assert_eq!(m.last_activity_at(), None);
    }

    #[test]
    fn wire_projection_maps_pending_idle_to_working_and_the_rest_to_namesakes() {
        let t0 = Instant::now();
        let cases = [
            (S::Starting, Status::Starting),
            (S::Working, Status::Working),
            (S::WaitingInput(WaitKind::Permission), Status::WaitingInput),
            (S::WaitingInput(WaitKind::Elicitation), Status::WaitingInput),
            // The §8.2 (c) projection: PENDING_IDLE is host-internal and reports
            // as non-urgent WORKING on the wire, never as IDLE.
            (S::PendingIdle { deadline: t0 }, Status::Working),
            (S::Idle, Status::Idle),
            (S::Unknown, Status::Unknown),
            (S::Exited, Status::Exited),
        ];
        for (state, want) in cases {
            let m = model_in(state, t0);
            assert_eq!(m.wire_status(), want, "{state:?}");
        }
    }

    // --- (a) SessionStart precedence ------------------------------------------

    #[test]
    fn session_start_from_starting_or_unknown_goes_idle() {
        let t0 = Instant::now();
        for from in [S::Starting, S::Unknown] {
            let mut m = model_in(from, t0);
            m.apply(T::SessionStarted, t0);
            assert_eq!(m.state(), S::Idle, "from {from:?}");
            assert_eq!(m.wire_status(), Status::Idle);
        }
    }

    #[test]
    fn a_late_session_start_never_demotes_an_active_session() {
        let t0 = Instant::now();
        for from in [
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::WaitingInput(WaitKind::Elicitation),
            S::PendingIdle { deadline: t0 },
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            let (state, flag, deadline) = (m.state(), m.pending_permission(), m.settle_deadline());
            m.apply(T::SessionStarted, t0 + Duration::from_millis(1));
            assert_eq!(m.state(), state, "from {from:?}");
            assert_eq!(m.pending_permission(), flag, "from {from:?}");
            // In particular a running settle window is untouched (same deadline).
            assert_eq!(m.settle_deadline(), deadline, "from {from:?}");
        }
    }

    // --- activity → WORKING ----------------------------------------------------

    #[test]
    fn activity_reaches_working_from_any_live_state_and_clears_the_prompt_flag() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        for from in [
            S::Starting,
            S::Unknown,
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::WaitingInput(WaitKind::Elicitation),
            S::PendingIdle { deadline: t0 },
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            m.apply(T::Working, t1);
            assert_eq!(m.state(), S::Working, "from {from:?}");
            assert!(!m.pending_permission(), "from {from:?}");
            assert_eq!(m.last_activity_at(), Some(t1), "from {from:?}");
        }
    }

    // --- (b) permission prompts & the pending_permission flag ------------------

    #[test]
    fn a_permission_prompt_always_raises_waiting_input() {
        let t0 = Instant::now();
        for from in [
            S::Starting,
            S::Unknown,
            S::Working,
            S::WaitingInput(WaitKind::Elicitation),
            S::PendingIdle {
                deadline: t0 + SETTLE,
            },
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            m.apply(T::AwaitingPermission, t0 + Duration::from_millis(1));
            assert_eq!(
                m.state(),
                S::WaitingInput(WaitKind::Permission),
                "from {from:?}"
            );
            assert!(m.pending_permission(), "from {from:?}");
            // Raising a prompt cancels any settle window: the session is urgent,
            // not settling toward IDLE.
            assert_eq!(m.settle_deadline(), None, "from {from:?}");
        }
    }

    #[test]
    fn stop_clears_a_resolved_prompt_and_a_later_prompt_re_raises_it() {
        // The §18 WAITING_INPUT+Stop scenario: a manual dialog denial fires no
        // PermissionDenied hook, so Stop is the only clearing signal (b) — and if
        // that Stop was stale, the next real permission_prompt restores urgency.
        let t0 = Instant::now();
        let mut m = model_in(S::WaitingInput(WaitKind::Permission), t0);
        assert!(m.pending_permission());

        m.apply(T::TurnEnded, t0);
        // Urgency drops IMMEDIATELY to non-urgent provisional WORKING — not kept
        // as urgent WAITING_INPUT, and not yet IDLE.
        assert_eq!(
            m.state(),
            S::PendingIdle {
                deadline: t0 + SETTLE
            }
        );
        assert_eq!(m.wire_status(), Status::Working);
        assert!(!m.pending_permission());

        m.apply(T::AwaitingPermission, t0 + Duration::from_millis(100));
        assert_eq!(m.state(), S::WaitingInput(WaitKind::Permission));
        assert!(m.pending_permission());
    }

    #[test]
    fn stop_failure_clears_a_prompt_exactly_like_stop() {
        let t0 = Instant::now();
        for turn_end in [T::TurnEnded, T::TurnEndedError] {
            let mut m = model_in(S::WaitingInput(WaitKind::Permission), t0);
            m.apply(turn_end, t0);
            assert_eq!(
                m.state(),
                S::PendingIdle {
                    deadline: t0 + SETTLE
                },
                "{turn_end:?}"
            );
            assert_eq!(m.wire_status(), Status::Working, "{turn_end:?}");
            assert!(!m.pending_permission(), "{turn_end:?}");
        }
    }

    // --- (c) the settle window --------------------------------------------------

    #[test]
    fn idle_is_withheld_until_the_window_elapses_quietly() {
        let t0 = Instant::now();
        let mut m = model_in(S::Working, t0);
        m.apply(T::TurnEnded, t0);

        assert_eq!(m.wire_status(), Status::Working, "no premature IDLE");
        assert_eq!(m.settle_deadline(), Some(t0 + SETTLE));

        assert!(!m.settle_if_elapsed(t0 + SETTLE - Duration::from_millis(1)));
        assert_eq!(m.wire_status(), Status::Working, "still withheld");

        assert!(m.settle_if_elapsed(t0 + SETTLE));
        assert_eq!(m.state(), S::Idle);
        assert_eq!(m.wire_status(), Status::Idle);
    }

    #[test]
    fn a_premature_stop_never_shows_false_idle() {
        // Stop, then genuine activity inside the window: the provisional Stop was
        // premature — Claude continued. The session stays WORKING and no IDLE is
        // ever emitted from that window.
        let t0 = Instant::now();
        let mut m = model_in(S::Working, t0);
        m.apply(T::TurnEnded, t0);
        m.apply(T::Working, t0 + Duration::from_millis(500));

        assert_eq!(m.state(), S::Working);
        assert_eq!(m.settle_deadline(), None, "window canceled");
        assert!(!m.settle_if_elapsed(t0 + SETTLE * 10), "nothing to settle");
        assert_eq!(m.wire_status(), Status::Working);
    }

    #[test]
    fn a_prompt_inside_the_window_returns_waiting_input() {
        let t0 = Instant::now();
        for (raise, want) in [
            (T::AwaitingPermission, S::WaitingInput(WaitKind::Permission)),
            (
                T::AwaitingElicitation,
                S::WaitingInput(WaitKind::Elicitation),
            ),
        ] {
            let mut m = model_in(S::Working, t0);
            m.apply(T::TurnEnded, t0);
            m.apply(raise, t0 + Duration::from_millis(500));
            assert_eq!(m.state(), want, "{raise:?}");
            assert_eq!(m.wire_status(), Status::WaitingInput, "{raise:?}");
            assert!(!m.settle_if_elapsed(t0 + SETTLE * 10), "{raise:?}");
        }
    }

    #[test]
    fn a_second_stop_restarts_the_window() {
        // The quiet window runs from the LAST turn-end signal.
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(1000);
        let mut m = model_in(S::Working, t0);
        m.apply(T::TurnEnded, t0);
        m.apply(T::TurnEndedError, t1);

        assert_eq!(m.settle_deadline(), Some(t1 + SETTLE));
        assert!(!m.settle_if_elapsed(t0 + SETTLE), "old deadline is gone");
        assert!(m.settle_if_elapsed(t1 + SETTLE));
        assert_eq!(m.state(), S::Idle);
    }

    #[test]
    fn a_stop_when_already_idle_stays_idle_without_a_wire_blip() {
        // Re-entering the window from IDLE would flap the wire
        // IDLE→WORKING→IDLE on a duplicate/late Stop for no new information.
        let t0 = Instant::now();
        let mut m = model_in(S::Idle, t0);
        m.apply(T::TurnEnded, t0 + Duration::from_millis(1));
        assert_eq!(m.state(), S::Idle);
        assert_eq!(m.settle_deadline(), None);
        assert_eq!(m.wire_status(), Status::Idle);
    }

    #[test]
    fn a_stop_before_session_start_still_settles_to_idle() {
        // Late/lost SessionStart (e.g. reordered async reporters): a turn end from
        // STARTING/UNKNOWN still applies — the turn genuinely ended.
        let t0 = Instant::now();
        for from in [S::Starting, S::Unknown] {
            let mut m = model_in(from, t0);
            m.apply(T::TurnEnded, t0);
            assert_eq!(m.wire_status(), Status::Working, "from {from:?}");
            assert!(m.settle_if_elapsed(t0 + SETTLE), "from {from:?}");
            assert_eq!(m.state(), S::Idle, "from {from:?}");
        }
    }

    #[test]
    fn a_zero_window_settles_on_the_first_poll() {
        let t0 = Instant::now();
        let mut m = StatusModel::new(id(), Duration::ZERO);
        m.apply(T::Working, t0);
        m.apply(T::TurnEnded, t0);
        assert!(m.settle_if_elapsed(t0));
        assert_eq!(m.state(), S::Idle);
    }

    // --- (d) post-settle: prefer-WORKING, no staleness heuristic ---------------

    #[test]
    fn post_settle_activity_reopens_working() {
        let t0 = Instant::now();
        let mut m = model_in(S::Working, t0);
        m.apply(T::TurnEnded, t0);
        assert!(m.settle_if_elapsed(t0 + SETTLE));
        assert_eq!(m.state(), S::Idle);

        // No turn-id-less "ignore stale activity" guess: activity after settling
        // moves back to WORKING (prefer needs-attention over a possibly-wrong
        // IDLE); the line-111 WORKING-stall backstop re-settles if it was stale.
        m.apply(T::Working, t0 + SETTLE + Duration::from_millis(1));
        assert_eq!(m.state(), S::Working);
    }

    // --- idle_prompt: refresh only ----------------------------------------------

    #[test]
    fn idle_prompt_refreshes_activity_but_never_changes_state() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        for from in [
            S::Starting,
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            let (state, flag) = (m.state(), m.pending_permission());
            m.apply(T::ActivityRefreshOnly, t1);
            assert_eq!(m.state(), state, "from {from:?}");
            // In particular it must NOT clear a pending prompt.
            assert_eq!(m.pending_permission(), flag, "from {from:?}");
            assert_eq!(m.last_activity_at(), Some(t1), "from {from:?}");
        }
    }

    #[test]
    fn idle_prompt_does_not_cancel_the_settle_window() {
        // An idle prompt is evidence OF idleness — deliberately not in the §8.2
        // "genuine activity" list, so the window keeps running and settles.
        let t0 = Instant::now();
        let mut m = model_in(S::Working, t0);
        m.apply(T::TurnEnded, t0);
        m.apply(T::ActivityRefreshOnly, t0 + Duration::from_millis(500));
        assert_eq!(m.settle_deadline(), Some(t0 + SETTLE), "window unchanged");
        assert!(m.settle_if_elapsed(t0 + SETTLE));
        assert_eq!(m.state(), S::Idle);
    }

    // --- elicitation ------------------------------------------------------------

    #[test]
    fn elicitation_raises_and_its_answer_clears_to_working() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        let mut m = model_in(S::Working, t0);
        m.apply(T::AwaitingElicitation, t0);
        assert_eq!(m.state(), S::WaitingInput(WaitKind::Elicitation));
        assert!(!m.pending_permission(), "elicitation is not a permission");

        m.apply(T::ElicitationAnswered, t1);
        assert_eq!(m.state(), S::Working);
        assert_eq!(m.last_activity_at(), Some(t1));
    }

    #[test]
    fn an_elicitation_answer_does_not_resolve_a_pending_permission_prompt() {
        // Ambiguity prefers needs-attention: an (out-of-order) ElicitationResult
        // must not clear a WAITING_INPUT the operator still has to answer.
        let t0 = Instant::now();
        let mut m = model_in(S::WaitingInput(WaitKind::Permission), t0);
        m.apply(T::ElicitationAnswered, t0 + Duration::from_millis(1));
        assert_eq!(m.state(), S::WaitingInput(WaitKind::Permission));
        assert!(m.pending_permission());
    }

    #[test]
    fn an_overshadowed_permission_prompt_is_re_raised_when_the_elicitation_clears() {
        // permission_prompt, then an elicitation overshadows it, then the
        // elicitation is answered: the still-pending prompt returns to urgent
        // WAITING_INPUT (permission) instead of a wrong WORKING.
        let t0 = Instant::now();
        let mut m = model_in(S::WaitingInput(WaitKind::Permission), t0);
        m.apply(T::AwaitingElicitation, t0);
        assert_eq!(m.state(), S::WaitingInput(WaitKind::Elicitation));
        assert!(m.pending_permission(), "the prompt is still pending");

        m.apply(T::ElicitationAnswered, t0 + Duration::from_millis(1));
        assert_eq!(m.state(), S::WaitingInput(WaitKind::Permission));
        assert!(m.pending_permission());
    }

    #[test]
    fn an_elicitation_answer_counts_as_activity_from_a_settle_window_or_idle() {
        let t0 = Instant::now();
        for from in [
            S::PendingIdle {
                deadline: t0 + SETTLE,
            },
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            m.apply(T::ElicitationAnswered, t0 + Duration::from_millis(1));
            assert_eq!(m.state(), S::Working, "from {from:?}");
            assert_eq!(m.settle_deadline(), None, "from {from:?}");
        }
    }

    // --- no-change transitions ----------------------------------------------------

    #[test]
    fn denied_subagent_stop_session_end_and_unknown_change_nothing() {
        let t0 = Instant::now();
        for from in [
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::PendingIdle {
                deadline: t0 + SETTLE,
            },
            S::Idle,
        ] {
            for t in [
                T::Denied,
                T::SubagentStopped,
                T::SessionEndAdvisory,
                T::Unknown,
            ] {
                let mut m = model_in(from, t0);
                let (state, flag, deadline, activity) = (
                    m.state(),
                    m.pending_permission(),
                    m.settle_deadline(),
                    m.last_activity_at(),
                );
                m.apply(t, t0 + Duration::from_millis(1));
                assert_eq!(m.state(), state, "{t:?} from {from:?}");
                assert_eq!(m.pending_permission(), flag, "{t:?} from {from:?}");
                // A SubagentStop/SessionEnd/Denied must not settle, extend, or
                // cancel the window either.
                assert_eq!(m.settle_deadline(), deadline, "{t:?} from {from:?}");
                // None of these is an activity refresh (§8.2 table).
                assert_eq!(m.last_activity_at(), activity, "{t:?} from {from:?}");
            }
        }
    }

    // --- EXITED: authoritative & terminal ------------------------------------------

    #[test]
    fn the_reap_drives_exited_from_any_state() {
        let t0 = Instant::now();
        for from in [
            S::Starting,
            S::Unknown,
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::PendingIdle {
                deadline: t0 + SETTLE,
            },
            S::Idle,
        ] {
            let mut m = model_in(from, t0);
            m.on_process_exited();
            assert_eq!(m.state(), S::Exited, "from {from:?}");
            assert_eq!(m.wire_status(), Status::Exited, "from {from:?}");
            assert!(!m.pending_permission(), "from {from:?}");
            assert_eq!(m.settle_deadline(), None, "from {from:?}");
        }
    }

    #[test]
    fn no_hook_event_resurrects_an_exited_instance() {
        let t0 = Instant::now();
        for t in [
            T::SessionStarted,
            T::Working,
            T::AwaitingPermission,
            T::AwaitingElicitation,
            T::ElicitationAnswered,
            T::Denied,
            T::ActivityRefreshOnly,
            T::TurnEnded,
            T::TurnEndedError,
            T::SubagentStopped,
            T::SessionEndAdvisory,
            T::Unknown,
        ] {
            let mut m = model_in(S::Exited, t0);
            m.apply(t, t0 + Duration::from_millis(1));
            assert_eq!(m.state(), S::Exited, "{t:?}");
            assert!(!m.pending_permission(), "{t:?}");
            // A late idle_prompt/tool event must not even refresh activity — the
            // instance is gone.
            assert_eq!(m.last_activity_at(), None, "{t:?}");
        }
        let mut m = model_in(S::Exited, t0);
        assert!(!m.settle_if_elapsed(t0 + SETTLE * 10));
        assert_eq!(m.state(), S::Exited);
    }

    #[test]
    fn session_end_advisory_never_drives_exited() {
        // The hook is advisory (§8.2): only the reap is authoritative for EXITED.
        let t0 = Instant::now();
        let mut m = model_in(S::Working, t0);
        m.apply(T::SessionEndAdvisory, t0);
        assert_eq!(m.state(), S::Working);
        assert_ne!(m.wire_status(), Status::Exited);
    }

    // --- the STARTING->UNKNOWN flip -------------------------------------------------

    #[test]
    fn mark_unknown_applies_only_from_starting() {
        let t0 = Instant::now();
        let mut m = model();
        m.mark_unknown();
        assert_eq!(m.state(), S::Unknown);

        for from in [
            S::Working,
            S::WaitingInput(WaitKind::Permission),
            S::PendingIdle {
                deadline: t0 + SETTLE,
            },
            S::Idle,
            S::Exited,
        ] {
            let mut m = model_in(from, t0);
            let state = m.state();
            m.mark_unknown();
            assert_eq!(m.state(), state, "never demotes {from:?}");
        }
    }

    // --- activity-refresh coverage ---------------------------------------------------

    #[test]
    fn exactly_the_documented_transitions_refresh_last_activity() {
        // §8.2 table: Working events, ElicitationResult, and idle_prompt refresh;
        // nothing else does.
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        let refreshing = [T::Working, T::ElicitationAnswered, T::ActivityRefreshOnly];
        let non_refreshing = [
            T::SessionStarted,
            T::AwaitingPermission,
            T::AwaitingElicitation,
            T::Denied,
            T::TurnEnded,
            T::TurnEndedError,
            T::SubagentStopped,
            T::SessionEndAdvisory,
            T::Unknown,
        ];
        for t in refreshing {
            let mut m = model_in(S::Working, t0);
            let before = m.last_activity_at();
            m.apply(t, t1);
            assert_eq!(m.last_activity_at(), Some(t1), "{t:?} must refresh");
            assert_ne!(m.last_activity_at(), before, "{t:?}");
        }
        for t in non_refreshing {
            let mut m = model_in(S::Working, t0);
            let before = m.last_activity_at();
            m.apply(t, t1);
            assert_eq!(m.last_activity_at(), before, "{t:?} must not refresh");
        }
    }
}
