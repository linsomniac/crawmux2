//! The per-instance StatusEngine composition (M6 line 110): **§8.4
//! summary/diagnostics projection + the STARTING→UNKNOWN policy + the
//! hooks-degraded postures**, driving the line-106..109 seam end to end.
//!
//! One [`InstanceStatusEngine`] per launched session. It composes, in order:
//! the line-108 [`Attribution`] gate (admit/drop/degrade), the line-107
//! [`HookTransition`] classification, the line-109 [`StatusModel`] precedence
//! core, and this line's projection to the wire triple — `(Status,
//! StatusSummary, Option<StallHint>)` — that a `HostToCoord::StatusUpdate`
//! carries (§9.1). The Coordinator derives `attention_reason` from exactly that
//! triple plus its own `liveness` (§8.4, `crawmux-coord::attention`), and stores
//! the hint **last-write** — so every emission carries the *current* hint level
//! (a hint clears by the next emission carrying `None`, never by a special
//! message).
//!
//! **Emissions are change-driven.** Every input path funnels into one
//! private diff: the engine re-projects the triple and hands out a
//! [`StatusEmission`] only when it differs from the last one handed out. That
//! implements the line-109 `wire_view()` contract (intra-`WAITING_INPUT` kind
//! flips are summary-visible) and §9.2's "an `InstanceUpdated` whenever a
//! rendered field changes" — while a wire-invisible internal move (`WORKING` →
//! `PENDING_IDLE`, a settle-window restart) emits nothing.
//!
//! **Postures (§8.6/§8.1), fixed at construction:**
//! - **No status token** (a generic program, or a `claude` launched without hook
//!   status): no [`Attribution`] exists; every arriving event is dropped; the
//!   model flips STARTING→UNKNOWN **immediately** (§8.1 "non-claude immediate")
//!   with a plain `unknown` summary — the operator chose no hooks, so this is
//!   not a degraded badge.
//! - **Token but no injected `--session-id` UUID** (the §4.4 skip path):
//!   **hooks-degraded** from launch — `UNKNOWN` + `hooks-degraded` summary +
//!   `Degraded` hint immediately (no reason to wait out the STARTING window:
//!   hook states will never be trusted, HIGH-r8). Token-valid events are
//!   admitted as [`Admission::Degraded`] and change nothing.
//! - **Token + UUID**: the normal enforcing path. The session sits in
//!   `STARTING` under the claude STARTING→UNKNOWN timeout
//!   (`Config::starting_timeout_claude()`, default 60 s, `None` = disabled §8.1)
//!   because the first hook can lag startup/auth/MCP boot.
//!
//! **The two runtime degradations:**
//! - **Verbatim-echo break** ([`Admission::EchoMismatchDegraded`], FEAS-2):
//!   sticky hooks-degraded — `UNKNOWN` + `hooks-degraded` + `Degraded` hint,
//!   never a silent drop-all.
//! - **Hooks not firing** (§8.1): the STARTING deadline passes with **no event
//!   ever admitted** → `UNKNOWN` + `hooks-degraded` + `Degraded` hint, so a
//!   broken hook install is diagnosable rather than a silent `UNKNOWN`. This
//!   one is **reversible**: the first admitted event clears it (a late
//!   `SessionStart` still transitions cleanly to `IDLE`). If the deadline
//!   passes but something *was* admitted (the state just never left
//!   `STARTING`), the flip is a plain `unknown` — hooks are firing.
//!
//! `EXITED` (+ exit code/reason, attached by the driver from the reap) comes
//! only via [`on_process_exited`](InstanceStatusEngine::on_process_exited) —
//! in every posture, including degraded (HIGH-r8: reliable host-reaped EXITED).
//!
//! **Summary tails (§8.4).** On an admitted permission prompt the engine
//! projects the event's separately-carried `tool_name` through
//! [`SummaryTail::new`] (charset-restricted `[A-Za-z0-9_-]`, capped) into
//! `awaiting-permission[:tool]`, and **retains** the sanitized tail while the
//! prompt pends (`pending_permission`), so the line-109 overshadow re-raise
//! (elicitation answered → the still-pending prompt returns) re-emits the
//! right tail. The elicitation server tail is `None` for now.
//! AIDEV-TODO(M6/R3): extract the MCP server name for
//! `awaiting-elicitation[:server]` once a real `Elicitation` hook payload is
//! captured (line 112 / the M0 gate) — the field name is unverified at $0.
//!
//! **Time is injected** (explicit `now: Instant`, deadlines as data): the
//! driver (M7 glue) arms its sleeps from
//! [`settle_deadline`](InstanceStatusEngine::settle_deadline) /
//! [`starting_deadline`](InstanceStatusEngine::starting_deadline) and calls the
//! corresponding `on_*` poll on wake; a stale wake is safely a no-op. The
//! **WORKING-stall backstop** (line 111) works the same way: a session in the
//! host-internal `WORKING` state (never the wire projection — `PENDING_IDLE`
//! is settling, not stalled) whose stall clock goes quiet for the §14
//! `working_stall` interval gets the `stalled` summary + hint via
//! [`on_stall_elapsed`](InstanceStatusEngine::on_stall_elapsed) /
//! [`stall_deadline`](InstanceStatusEngine::stall_deadline). The stall clock
//! resets **only** on WORKING-refreshing transitions (a `Working` event or an
//! answered elicitation) — deliberately not on an `idle_prompt`, which
//! refreshes the model's activity clock but is evidence of idleness.
//!
//! **§13.** The engine reads exactly one instance-derived text field —
//! `tool_name`, which §8.4 treats as possibly secret-bearing — and only ever
//! through the `SummaryTail` sanitizer; the raw `detail` is **never read** by
//! this module (grep-provable), and nothing here logs a token/`session_id`/
//! `detail`/`tool_name` value (the §8.6 drop diagnostics live in
//! [`Attribution::admit`], fingerprints only).
//!
//! AIDEV-NOTE(M6 L110): [`StatusSummary::Done`] is deliberately **never
//! emitted**: no §8.2 path maps to it today (G7's "done" split into IDLE +
//! EXITED). It stays in the closed wire enum as a reserved dashboard label;
//! revisit if a distinct "clean one-shot completion" rendering is wanted.
//!
//! [`Attribution`]: crate::status_attribution::Attribution
//! [`Admission::Degraded`]: crate::status_attribution::Admission::Degraded
//! [`Admission::EchoMismatchDegraded`]: crate::status_attribution::Admission::EchoMismatchDegraded
//! [`Attribution::admit`]: crate::status_attribution::Attribution::admit

#![cfg(unix)]

use std::fmt;
use std::time::{Duration, Instant};

use crawmux_core::hook::{HookEvent, StatusToken};
use crawmux_core::ids::InstanceId;
use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_core::status::{Status, StatusSummary, SummaryTail};
use crawmux_core::wire::StallHint;

use crate::hook_adapter::HookTransition;
use crate::status_attribution::{Admission, Attribution};
use crate::status_model::{ModelState, StatusModel, WaitKind};

/// Cap for hook-JSON-derived labels in the §8.2 unknown-event log line
/// (mirrors the `Redact` impl's label cap).
const LOG_LABEL_CAP: usize = 64;

/// Everything a per-instance engine is constructed from. The token/UUID pair
/// comes from the supervisor's `RunningSession` (`status_token`,
/// `expected_session_id`); the windows from `Config` (`pending_idle_settle()`,
/// `starting_timeout_claude()` — already `None` when disabled).
///
/// `Debug` is hand-written and §13-safe (see below): the token self-redacts,
/// and the injected UUID renders presence-only — a stray
/// `tracing::debug!(?params)` in the M7 driver must not leak either.
pub struct EngineParams {
    /// The instance this engine models (log context; public metadata).
    pub instance: InstanceId,
    /// The per-spawn secret, `None` when no hook status was set up (generic
    /// program / hooks off) — selects the posture (see the module docs).
    pub status_token: Option<StatusToken>,
    /// The injected `--session-id` UUID; `None` = the §4.4 skip path →
    /// hooks-degraded from launch. Ignored when `status_token` is `None`.
    pub expected_session_id: Option<String>,
    /// The §14 `pending_idle_settle` window (line 109).
    pub settle: Duration,
    /// The claude STARTING→UNKNOWN timeout; `None` = disabled (§8.1). Only
    /// meaningful on the normal enforcing posture — the other postures flip to
    /// `UNKNOWN` at construction.
    pub starting_timeout: Option<Duration>,
    /// When the child was spawned — the STARTING deadline base.
    pub spawned_at: Instant,
    /// The §14 `working_stall` interval (line 111); `None` = the backstop is
    /// disabled (`Config::working_stall()` — already `None` when the key is 0).
    pub working_stall: Option<Duration>,
}

impl fmt::Debug for EngineParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // §13 (mirrors RunningSession): the token's own Debug redacts; the
        // injected --session-id UUID value must never render — presence only.
        f.debug_struct("EngineParams")
            .field("instance", &self.instance)
            .field("status_token", &self.status_token)
            .field(
                "expected_session_id",
                &self.expected_session_id.as_ref().map(|_| "<redacted>"),
            )
            .field("settle", &self.settle)
            .field("starting_timeout", &self.starting_timeout)
            .field("spawned_at", &self.spawned_at)
            .field("working_stall", &self.working_stall)
            .finish()
    }
}

/// One wire-bound status change: the payload of a `HostToCoord::StatusUpdate`
/// minus what the driver owns (`instance_id`, the wall-clock `activity_at`
/// stamp, and — on `EXITED` — the reap's `exit_code`/`exit_reason`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusEmission {
    /// The closed wire status (the line-109 projection; never `PENDING_IDLE`).
    pub status: Status,
    /// The §8.4 allowlist summary; the only instance-derived text is a
    /// [`SummaryTail`]-sanitized tool name.
    pub summary: StatusSummary,
    /// The current stall-hint **level** (the Coordinator stores it last-write):
    /// `Degraded` while hooks-degraded/silent, `Error` with an errored settled
    /// `IDLE`, `Denied` on an auto-denied still-`WORKING` session, `Stalled`
    /// when the §8.2 WORKING-stall backstop fired.
    pub stall_hint: Option<StallHint>,
}

/// The full StatusEngine for one instance. See the module docs; every mutator
/// returns `Some(StatusEmission)` iff the projected wire triple changed.
#[derive(Debug)]
pub struct InstanceStatusEngine {
    instance: InstanceId,
    /// `None` = no hook status for this spawn (drop every event).
    attribution: Option<Attribution>,
    model: StatusModel,
    /// The pending claude STARTING→UNKNOWN deadline (normal posture only;
    /// `None` once fired, disabled, or on the immediate-flip postures).
    starting_deadline: Option<Instant>,
    /// Sticky hooks-degraded posture (§8.6: skipped injection or echo break).
    degraded: bool,
    /// The reversible "hooks not firing" diagnostic (§8.1): STARTING deadline
    /// passed with nothing ever admitted; cleared by the first admitted event.
    hooks_silent: bool,
    /// Whether any event was ever admitted (drives the deadline diagnostic).
    any_admitted: bool,
    /// The soft `denied` note (§8.4/D28): an auto-mode denial on a session that
    /// keeps `WORKING`; cleared by activity or any state change.
    soft_denied: bool,
    /// Whether the settled `IDLE` we are showing ended via `StopFailure`
    /// (line 109 [`SettledIdle`](crate::status_model::SettledIdle)); cleared
    /// when the model leaves `Idle`.
    idle_errored: bool,
    /// The sanitized tool name of the pending permission prompt (§8.4 tail),
    /// retained while `pending_permission` so an overshadow re-raise re-emits
    /// it; dropped when the prompt resolves.
    permission_tool: Option<SummaryTail>,
    /// The §14 `working_stall` interval; `None` = the backstop is disabled.
    working_stall: Option<Duration>,
    /// The §8.2 WORKING-stall clock: the last WORKING-refreshing transition
    /// (a `Working` event or an answered elicitation) while the model is in
    /// the host-internal `WORKING` state; `None` outside it. Deliberately NOT
    /// the model's `last_activity_at` — that clock also refreshes on an
    /// `idle_prompt`, which must never reset this backstop (see
    /// [`on_stall_elapsed`](Self::on_stall_elapsed)).
    stall_clock: Option<Instant>,
    /// The backstop fired: this WORKING stretch has been quiet past the
    /// interval. Cleared by a WORKING-refreshing transition or leaving the
    /// WORKING state.
    stalled: bool,
    /// The last triple handed out — the emission diff key.
    last_emitted: Option<(Status, StatusSummary, Option<StallHint>)>,
}

impl InstanceStatusEngine {
    /// Build the engine in its launch posture (see the module docs). Call
    /// [`pending_emission`](Self::pending_emission) right after to get the
    /// initial `STARTING`/`UNKNOWN` update.
    #[must_use]
    pub fn new(params: EngineParams) -> Self {
        let instance = params.instance;
        let mut model = StatusModel::new(instance.clone(), params.settle);
        let (attribution, degraded, starting_deadline) = match params.status_token {
            // No hook status: nothing to attribute; §8.1 non-claude immediate.
            None => {
                model.mark_unknown();
                (None, false, None)
            }
            Some(token) => {
                let has_uuid = params.expected_session_id.is_some();
                let attribution = Attribution::new(token, params.expected_session_id);
                if has_uuid {
                    // Normal enforcing posture: hold STARTING under the claude
                    // timeout (checked_add: an absurd configured timeout is
                    // simply never armed, not a panic).
                    let deadline = params
                        .starting_timeout
                        .and_then(|t| params.spawned_at.checked_add(t));
                    (Some(attribution), false, deadline)
                } else {
                    // §4.4 skip path: hooks-degraded from launch (HIGH-r8) —
                    // no point waiting out a STARTING window that can never
                    // produce a trusted hook state.
                    tracing::warn!(
                        instance = %instance,
                        "--session-id injection skipped; hook status degraded from launch (§8.6)"
                    );
                    model.mark_unknown();
                    (Some(attribution), true, None)
                }
            }
        };
        Self {
            instance,
            attribution,
            model,
            starting_deadline,
            degraded,
            hooks_silent: false,
            any_admitted: false,
            soft_denied: false,
            idle_errored: false,
            permission_tool: None,
            working_stall: params.working_stall,
            stall_clock: None,
            stalled: false,
            last_emitted: None,
        }
    }

    /// One received, decoded `HookEvent` (from the line-106 listener). Gates it
    /// through the §8.6 [`Attribution`], applies an admitted transition under
    /// the line-109 precedence, and updates the projection state.
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn on_event(&mut self, ev: &HookEvent, now: Instant) -> Option<StatusEmission> {
        let Some(attribution) = &mut self.attribution else {
            // No hook status was set up for this spawn, so nothing may report
            // for it — a nested/foreign reporter or a stray socket write.
            tracing::warn!(
                instance = %self.instance,
                "STATUS event for an instance without hook status; dropping"
            );
            return None;
        };
        match attribution.admit(ev) {
            Admission::Accept => {
                self.any_admitted = true;
                // Hooks ARE firing — the §8.1 "hooks not firing" diagnostic
                // (if it was raised) is stale; a late SessionStart transitions
                // cleanly (§8.1).
                self.hooks_silent = false;
                let transition = HookTransition::from_event(ev);
                if transition == HookTransition::Unknown {
                    // §8.2: "any unknown/future event → logged; no state
                    // change" — the log obligation both upstream layers
                    // deferred here. Routing metadata only (§13), sanitized
                    // like the Redact impl since it comes from the hook JSON.
                    tracing::info!(
                        instance = %self.instance,
                        event = %sanitize_to_printable(&ev.event_name, LOG_LABEL_CAP),
                        subtype = %ev.subtype.as_deref().map_or_else(
                            || "absent".to_string(),
                            |s| sanitize_to_printable(s, LOG_LABEL_CAP),
                        ),
                        "unrecognized hook event; no state change (§8.2 forward-compat)"
                    );
                }
                if transition == HookTransition::AwaitingPermission {
                    // The §8.4 tail: the ONLY instance-derived text the engine
                    // touches, and only through the sanitizer. Updated on every
                    // raise (a tail-less prompt clears a stale tool name).
                    self.permission_tool = ev.tool_name.as_deref().and_then(SummaryTail::new);
                }
                let before = self.model.state();
                self.model.apply(transition, now);
                let changed = self.model.state() != before;
                // AIDEV-NOTE(M6 L110): the soft `denied` note (D28) clears on
                // genuine continuation — a Working event, an answered
                // elicitation (both refresh the model's activity clock), or any
                // state change. It deliberately SURVIVES an idle_prompt
                // (ActivityRefreshOnly): an idle nudge is evidence OF idleness,
                // not of the denial being overcome, and hiding the badge there
                // would hide *why* the session sits quiet (needs-attention
                // preference, §8.2/§8.4).
                match transition {
                    HookTransition::Denied => self.soft_denied = true,
                    HookTransition::Working | HookTransition::ElicitationAnswered => {
                        self.soft_denied = false;
                    }
                    _ if changed => self.soft_denied = false,
                    _ => {}
                }
                if before == ModelState::Idle && changed {
                    self.idle_errored = false;
                }
                // A late StopFailure landing on an already-settled IDLE: the
                // model deliberately stays Idle (no wire flap, line 109), but
                // the error annotation must not be lost — annotate in place
                // and let the triple diff emit (Idle, error, Error) (§8.4;
                // sticky like the in-window memory, needs-attention).
                if transition == HookTransition::TurnEndedError
                    && before == ModelState::Idle
                    && self.model.state() == ModelState::Idle
                {
                    self.idle_errored = true;
                }
                if !self.model.pending_permission() {
                    self.permission_tool = None;
                }
                // The §8.2 WORKING-stall clock (line 111). WORKING is entered
                // ONLY via these two transitions, so this arm both arms the
                // clock on entry and re-arms it on every genuine
                // refresh/continuation; anything else while WORKING (an
                // idle_prompt, a denial, a subagent stop, an unknown event)
                // leaves the clock ticking — the backstop exists precisely
                // for a "WORKING" session that only ever nudges.
                if self.model.state() == ModelState::Working {
                    if matches!(
                        transition,
                        HookTransition::Working | HookTransition::ElicitationAnswered
                    ) {
                        self.stall_clock = Some(now);
                        self.stalled = false;
                    }
                } else {
                    self.stall_clock = None;
                    self.stalled = false;
                }
            }
            // First token-valid event broke the verbatim-echo assumption
            // (FEAS-2): sticky hooks-degraded, visibly — never a silent
            // drop-all. `admit` logged the mismatch.
            Admission::EchoMismatchDegraded => {
                self.degraded = true;
                self.starting_deadline = None;
                self.model.mark_unknown();
            }
            // Enforced drops (§8.6) / already-degraded: no state change.
            // `admit` is the sole drop/degrade log site.
            Admission::WrongToken | Admission::SessionMismatch | Admission::Degraded => {}
        }
        // Invariant, BOTH directions: the stall clock exists exactly in the
        // host-internal WORKING state. clock => WORKING makes the state gates
        // in `on_stall_elapsed`/`stall_deadline` redundant defense in depth;
        // WORKING => clock keeps the backstop ALIVE — the arming match above
        // names the only two transitions that can enter WORKING (a documented
        // cross-module coupling with status_model), and if a future model
        // change adds a third entry path, this assert trips in tests instead
        // of silently killing the §8.2 backstop for that stretch.
        debug_assert_eq!(
            self.stall_clock.is_some(),
            self.model.state() == ModelState::Working,
            "stall_clock iff the host-internal WORKING state"
        );
        self.pending_emission()
    }

    /// Settle-window poll (arm a sleep from [`settle_deadline`]): the withheld
    /// `IDLE` emit, carrying the `error` summary/hint when the window saw a
    /// `StopFailure` (§8.4).
    ///
    /// [`settle_deadline`]: Self::settle_deadline
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn on_settle_elapsed(&mut self, now: Instant) -> Option<StatusEmission> {
        if let Some(settled) = self.model.settle_if_elapsed(now) {
            self.idle_errored = settled.errored;
        }
        self.pending_emission()
    }

    /// STARTING-deadline poll (arm a sleep from [`starting_deadline`]): the
    /// §8.1 STARTING→UNKNOWN flip — with the `hooks-degraded` diagnostic iff
    /// nothing was ever admitted. A stale/early wake is a no-op.
    ///
    /// [`starting_deadline`]: Self::starting_deadline
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn on_starting_elapsed(&mut self, now: Instant) -> Option<StatusEmission> {
        if self.model.state() == ModelState::Starting {
            if let Some(deadline) = self.starting_deadline {
                if now >= deadline {
                    self.starting_deadline = None;
                    self.hooks_silent = !self.any_admitted;
                    if self.hooks_silent {
                        tracing::warn!(
                            instance = %self.instance,
                            "no recognized hook by the STARTING timeout: \
                             hooks not firing - status degraded (§8.1)"
                        );
                    }
                    self.model.mark_unknown();
                }
            }
        }
        self.pending_emission()
    }

    /// The host reaped the child (§4.5): the one authoritative `EXITED`, in
    /// every posture (HIGH-r8). The driver attaches the reap's
    /// `exit_code`/`exit_reason` to the resulting `StatusUpdate`.
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn on_process_exited(&mut self) -> Option<StatusEmission> {
        self.model.on_process_exited();
        self.idle_errored = false;
        self.permission_tool = None;
        self.stall_clock = None;
        self.stalled = false;
        self.pending_emission()
    }

    /// WORKING-stall poll (arm a sleep from [`stall_deadline`]): the §8.2
    /// **primary missed-attention backstop**. A session in the host-internal
    /// `WORKING` state with no WORKING-refreshing hook for the configured
    /// interval gets the `stalled` summary + `Stalled` hint (the Coordinator
    /// derives `attention_reason = stalled`). Fires at most once per quiet
    /// stretch — a later refresh re-arms the clock and visibly recovers the
    /// session to plain `working`. A stale/early wake is a no-op, and the
    /// backstop never fires while settling (`PENDING_IDLE` projects `WORKING`
    /// on the wire but is not "WORKING with no activity" — the settle window
    /// has its own deadline).
    ///
    /// [`stall_deadline`]: Self::stall_deadline
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn on_stall_elapsed(&mut self, now: Instant) -> Option<StatusEmission> {
        if !self.stalled && self.model.state() == ModelState::Working {
            if let (Some(window), Some(clock)) = (self.working_stall, self.stall_clock) {
                if now.saturating_duration_since(clock) >= window {
                    self.stalled = true;
                    tracing::info!(
                        instance = %self.instance,
                        "no WORKING-refreshing hook for the working-stall interval; emitting stalled (§8.2 backstop)"
                    );
                }
            }
        }
        self.pending_emission()
    }

    /// The projected wire triple, iff it differs from the last one handed out.
    /// The first call after construction returns the initial
    /// `STARTING`/`UNKNOWN` emission. Every `on_*` method already returns this;
    /// calling it again right after is `None`.
    #[must_use = "a dropped StatusEmission is permanently lost - the change diff has already advanced"]
    pub fn pending_emission(&mut self) -> Option<StatusEmission> {
        let triple = (
            self.model.wire_status(),
            self.current_summary(),
            self.current_hint(),
        );
        if self.last_emitted.as_ref() == Some(&triple) {
            return None;
        }
        self.last_emitted = Some(triple.clone());
        let (status, summary, stall_hint) = triple;
        Some(StatusEmission {
            status,
            summary,
            stall_hint,
        })
    }

    /// The §8.4 summary projection of the current state (the closed allowlist;
    /// the only instance-derived text is the sanitized tail).
    fn current_summary(&self) -> StatusSummary {
        match self.model.state() {
            ModelState::Exited => StatusSummary::Exited,
            ModelState::Starting => StatusSummary::Starting,
            ModelState::Unknown => {
                if self.degraded || self.hooks_silent {
                    StatusSummary::HooksDegraded
                } else {
                    StatusSummary::Unknown
                }
            }
            ModelState::WaitingInput(WaitKind::Permission) => StatusSummary::AwaitingPermission {
                tool: self.permission_tool.clone(),
            },
            ModelState::WaitingInput(WaitKind::Elicitation) => {
                // Server tail: None until the R3 field is verified (module AIDEV-TODO).
                StatusSummary::AwaitingElicitation { server: None }
            }
            ModelState::Working | ModelState::PendingIdle { .. } => {
                // §8.4 ranking: WORKING(stalled) > WORKING(denied). `stalled`
                // is only ever true in the host-internal WORKING state (it
                // clears on leaving), so the PendingIdle leg renders it never.
                if self.stalled {
                    StatusSummary::Stalled
                } else if self.soft_denied {
                    StatusSummary::Denied
                } else {
                    StatusSummary::Working
                }
            }
            ModelState::Idle => {
                if self.idle_errored {
                    StatusSummary::Error
                } else {
                    StatusSummary::Idle
                }
            }
        }
    }

    /// The current stall-hint level (§8.4): what `attention::derive` refines
    /// the status with. Level semantics — included on every emission, cleared
    /// by the next emission without it.
    fn current_hint(&self) -> Option<StallHint> {
        match self.model.wire_status() {
            // Terminal: attention is `exited`; a stint's hint dies with it.
            Status::Exited => None,
            // IDLE(error): the settled turn ended via StopFailure.
            Status::Idle => self.idle_errored.then_some(StallHint::Error),
            Status::WaitingInput => None,
            Status::Working | Status::Starting | Status::Unknown => {
                if self.degraded || self.hooks_silent {
                    Some(StallHint::Degraded)
                } else if self.stalled {
                    // Only reachable with wire WORKING (host-internal gate).
                    Some(StallHint::Stalled)
                } else if self.soft_denied && self.model.wire_status() == Status::Working {
                    Some(StallHint::Denied)
                } else {
                    None
                }
            }
        }
    }

    /// The pending settle-window deadline (line 109), for arming the driver's
    /// sleep.
    #[must_use]
    pub fn settle_deadline(&self) -> Option<Instant> {
        self.model.settle_deadline()
    }

    /// The pending STARTING→UNKNOWN deadline, for arming the driver's sleep.
    /// State-derived like [`settle_deadline`](Self::settle_deadline): `None`
    /// when disabled, already fired, on an immediate-flip posture, **or once
    /// the state has left `STARTING`** (a hook arrived / the child exited) —
    /// so a driver loop that re-arms from this accessor never spins on a
    /// stale past deadline.
    #[must_use]
    pub fn starting_deadline(&self) -> Option<Instant> {
        self.starting_deadline
            .filter(|_| self.model.state() == ModelState::Starting)
    }

    /// The pending WORKING-stall deadline, for arming the driver's sleep.
    /// State-derived like the other two deadline accessors: `None` when the
    /// backstop is disabled, outside the host-internal `WORKING` state, or
    /// after it fired (a WORKING refresh re-arms it) — and `None` for an
    /// interval that overflows `Instant` arithmetic (un-armable = never
    /// stalls, no panic).
    #[must_use]
    pub fn stall_deadline(&self) -> Option<Instant> {
        if self.stalled || self.model.state() != ModelState::Working {
            return None;
        }
        self.working_stall
            .and_then(|window| self.stall_clock.and_then(|clock| clock.checked_add(window)))
    }

    /// Whether this instance is in the sticky hooks-degraded posture (§8.6).
    /// (The reversible §8.1 hooks-silent diagnostic is not "degraded" here —
    /// it clears on the first admitted event.)
    #[must_use]
    pub fn is_degraded(&self) -> bool {
        self.degraded
    }

    /// The current wire status (the line-109 projection).
    #[must_use]
    pub fn wire_status(&self) -> Status {
        self.model.wire_status()
    }

    /// Whether the model is in the host-internal `WORKING` state — the
    /// line-111 stall-timer gate (NOT the wire projection: `PENDING_IDLE`
    /// projects `WORKING` but is settling, not stalled).
    #[must_use]
    pub fn is_working(&self) -> bool {
        self.model.state() == ModelState::Working
    }

    /// The line-109 activity clock (diagnostics; refreshed by EVERY §8.2
    /// "refresh `last_activity_at`" row, including an `idle_prompt`). The
    /// WORKING-stall backstop deliberately does NOT read this — it keeps its
    /// own clock reset only by WORKING-refreshing transitions, so an idle
    /// nudge cannot mask a stall.
    #[must_use]
    pub fn last_activity_at(&self) -> Option<Instant> {
        self.model.last_activity_at()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SETTLE: Duration = Duration::from_millis(1500);
    const STARTING_TIMEOUT: Duration = Duration::from_secs(60);
    const STALL: Duration = Duration::from_secs(120);
    const TOKEN: &str = "the-live-spawn-token";
    const UUID: &str = "11111111-2222-3333-4444-555555555555";
    const NESTED_UUID: &str = "99999999-8888-7777-6666-555555555555";

    fn id() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    /// The normal enforcing posture: token + injected UUID + default windows.
    fn engine(t0: Instant) -> InstanceStatusEngine {
        InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: Some(UUID.to_string()),
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: t0,
            working_stall: Some(STALL),
        })
    }

    fn event(name: &str, subtype: Option<&str>) -> HookEvent {
        HookEvent {
            instance_id: id(),
            token: StatusToken::new(TOKEN),
            session_id: Some(UUID.to_string()),
            event_name: name.to_string(),
            subtype: subtype.map(str::to_string),
            detail: Some("host-local detail; never read by the engine".into()),
            ts: 0,
            tool_name: None,
        }
    }

    fn permission_event(tool: Option<&str>) -> HookEvent {
        HookEvent {
            tool_name: tool.map(str::to_string),
            ..event("Notification", Some("permission_prompt"))
        }
    }

    fn emit(status: Status, summary: StatusSummary, hint: Option<StallHint>) -> StatusEmission {
        StatusEmission {
            status,
            summary,
            stall_hint: hint,
        }
    }

    // --- postures at construction ---------------------------------------------

    #[test]
    fn no_token_flips_to_plain_unknown_immediately_and_drops_events() {
        // §8.1 non-claude immediate; §8.5 plain UNKNOWN, no degraded badge.
        let t0 = Instant::now();
        let mut e = InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: None,
            expected_session_id: None,
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: t0,
            working_stall: Some(STALL),
        });
        assert_eq!(
            e.pending_emission(),
            Some(emit(Status::Unknown, StatusSummary::Unknown, None))
        );
        assert_eq!(e.starting_deadline(), None);
        assert!(!e.is_degraded());

        // A stray/nested reporter's event changes nothing.
        assert_eq!(e.on_event(&event("SessionStart", None), t0), None);
        assert_eq!(e.wire_status(), Status::Unknown);

        // The reap is still authoritative.
        assert_eq!(
            e.on_process_exited(),
            Some(emit(Status::Exited, StatusSummary::Exited, None))
        );
    }

    #[test]
    fn skipped_session_id_injection_is_hooks_degraded_from_launch() {
        // §8.6/§4.4 skip path: UNKNOWN + hooks-degraded + Degraded hint at once.
        let t0 = Instant::now();
        let mut e = InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: None,
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: t0,
            working_stall: Some(STALL),
        });
        assert!(e.is_degraded());
        assert_eq!(
            e.starting_deadline(),
            None,
            "no STARTING window to wait out"
        );
        assert_eq!(
            e.pending_emission(),
            Some(emit(
                Status::Unknown,
                StatusSummary::HooksDegraded,
                Some(StallHint::Degraded)
            ))
        );

        // Token-valid events are Admission::Degraded — never trusted (HIGH-r8):
        // no WORKING/WAITING_INPUT/IDLE ever shows.
        for name in ["SessionStart", "UserPromptSubmit", "Stop"] {
            assert_eq!(e.on_event(&event(name, None), t0), None, "{name}");
            assert_eq!(e.wire_status(), Status::Unknown, "{name}");
        }

        // ...but the host-reaped EXITED is reliable, and ends the degraded hint.
        assert_eq!(
            e.on_process_exited(),
            Some(emit(Status::Exited, StatusSummary::Exited, None))
        );
    }

    #[test]
    fn normal_posture_starts_in_starting_with_the_deadline_armed() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        assert_eq!(
            e.pending_emission(),
            Some(emit(Status::Starting, StatusSummary::Starting, None))
        );
        assert_eq!(e.pending_emission(), None, "dedup: nothing changed");
        assert_eq!(e.starting_deadline(), Some(t0 + STARTING_TIMEOUT));
        assert!(!e.is_degraded());
    }

    // --- the happy hook path ----------------------------------------------------

    #[test]
    fn session_start_then_prompt_then_stop_walks_the_documented_states() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();

        assert_eq!(
            e.on_event(&event("SessionStart", None), t0),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
        assert_eq!(
            e.on_event(&event("UserPromptSubmit", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
        // More activity: state unchanged → no emission.
        assert_eq!(e.on_event(&event("PreToolUse", None), t0), None);

        // Turn end: urgency-free provisional WORKING (wire-invisible here),
        // then the withheld IDLE only after the quiet window.
        assert_eq!(e.on_event(&event("Stop", None), t0), None);
        assert_eq!(e.settle_deadline(), Some(t0 + SETTLE));
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE - Duration::from_millis(1)),
            None
        );
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
    }

    #[test]
    fn a_stop_failure_settles_to_an_error_idle_with_the_error_hint() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);

        assert_eq!(e.on_event(&event("StopFailure", None), t0), None);
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE),
            Some(emit(
                Status::Idle,
                StatusSummary::Error,
                Some(StallHint::Error)
            ))
        );

        // Post-settle activity reopens WORKING and drops the error annotation.
        assert_eq!(
            e.on_event(&event("PreToolUse", None), t0 + SETTLE + SETTLE),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
    }

    #[test]
    fn a_canceled_errored_window_leaves_no_error_residue() {
        // StopFailure window canceled by activity → later clean Stop settles
        // to a plain IDLE (the line-109 no-leak rule, visible on the wire).
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        assert_eq!(e.on_event(&event("StopFailure", None), t0), None);
        assert_eq!(
            e.on_event(&event("PreToolUse", None), t0),
            None,
            "wire-stable"
        );
        assert_eq!(e.on_event(&event("Stop", None), t0), None);
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE * 2),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
    }

    // --- permission prompts & tails ----------------------------------------------

    #[test]
    fn a_permission_prompt_carries_the_sanitized_tool_tail() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();

        assert_eq!(
            e.on_event(&permission_event(Some("Bash")), t0),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingPermission {
                    tool: SummaryTail::new("Bash")
                },
                None
            ))
        );

        // A secret-bearing MCP tool name is reduced to the safe charset/cap —
        // the §8.4 guarantee, end to end through the engine.
        let e2 = e.on_event(
            &permission_event(Some("mcp__srv__send_AKIA:secret/key")),
            t0,
        );
        let summary = e2.expect("tail changed → emission").summary;
        let tail = summary.tail().expect("tail present").as_str().to_string();
        assert!(!tail.contains(':') && !tail.contains('/'), "{tail:?}");
        assert!(tail.len() <= 32, "capped: {tail:?}");

        // Same prompt again (same tool): triple unchanged → no emission.
        assert_eq!(
            e.on_event(
                &permission_event(Some("mcp__srv__send_AKIA:secret/key")),
                t0
            ),
            None
        );
    }

    #[test]
    fn the_overshadow_re_raise_re_emits_the_retained_tool_tail() {
        // Permission(Bash) → elicitation overshadows → answered: the pending
        // prompt returns WITH its tail (the line-109/110 seam contract).
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&permission_event(Some("Bash")), t0);

        assert_eq!(
            e.on_event(&event("Elicitation", None), t0),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingElicitation { server: None },
                None
            )),
            "the kind flip is summary-visible (§9.2)"
        );
        assert_eq!(
            e.on_event(&event("ElicitationResult", None), t0),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingPermission {
                    tool: SummaryTail::new("Bash")
                },
                None
            ))
        );
    }

    #[test]
    fn a_resolved_prompt_drops_its_tool_tail() {
        // Stop clears the prompt (manual-deny path); a LATER tail-less prompt
        // must not inherit the stale tool name.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&permission_event(Some("Bash")), t0);

        assert_eq!(
            e.on_event(&event("Stop", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None)),
            "urgency drops immediately to provisional WORKING"
        );
        assert_eq!(
            e.on_event(&permission_event(None), t0),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingPermission { tool: None },
                None
            ))
        );
    }

    #[test]
    fn an_elicitation_wait_clears_through_a_turn_end() {
        // Also covers the L109 note: TurnEnded from WaitingInput(Elicitation).
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("Elicitation", None), t0);
        assert_eq!(e.wire_status(), Status::WaitingInput);

        assert_eq!(
            e.on_event(&event("Stop", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
    }

    // --- denied (D28, R3) ----------------------------------------------------------

    #[test]
    fn an_auto_denial_is_a_soft_note_on_a_working_session() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);

        assert_eq!(
            e.on_event(&event("PermissionDenied", None), t0),
            Some(emit(
                Status::Working,
                StatusSummary::Denied,
                Some(StallHint::Denied)
            )),
            "status stays WORKING; the hint drives attention_reason=denied"
        );
        // Genuine activity ends the denial stretch.
        assert_eq!(
            e.on_event(&event("PreToolUse", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
    }

    // --- §8.6 drops & degradations ---------------------------------------------------

    #[test]
    fn enforced_drops_change_nothing() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("SessionStart", None), t0);

        // Wrong token.
        let wrong = HookEvent {
            token: StatusToken::new("not-the-live-token"),
            ..event("UserPromptSubmit", None)
        };
        assert_eq!(e.on_event(&wrong, t0), None);
        assert_eq!(e.wire_status(), Status::Idle);

        // Nested Claude (inherited token, its own session).
        let nested = HookEvent {
            session_id: Some(NESTED_UUID.to_string()),
            ..event("UserPromptSubmit", None)
        };
        assert_eq!(e.on_event(&nested, t0), None);
        assert_eq!(e.wire_status(), Status::Idle, "the parent stays trusted");
    }

    #[test]
    fn a_broken_verbatim_echo_degrades_visibly_and_stays_degraded() {
        // FEAS-2: the FIRST token-valid event mismatches the injected UUID.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();

        let first = HookEvent {
            session_id: Some(NESTED_UUID.to_string()),
            ..event("SessionStart", None)
        };
        assert_eq!(
            e.on_event(&first, t0),
            Some(emit(
                Status::Unknown,
                StatusSummary::HooksDegraded,
                Some(StallHint::Degraded)
            )),
            "visible degraded badge, never a silent drop-all"
        );
        assert!(e.is_degraded());
        assert_eq!(e.starting_deadline(), None);

        // Sticky: even a correct-UUID event is no longer trusted.
        assert_eq!(e.on_event(&event("UserPromptSubmit", None), t0), None);
        assert_eq!(e.wire_status(), Status::Unknown);
    }

    // --- STARTING→UNKNOWN (§8.1) -------------------------------------------------------

    #[test]
    fn the_starting_deadline_with_silent_hooks_raises_the_degraded_diagnostic() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();

        // Early/stale wake: nothing.
        assert_eq!(e.on_starting_elapsed(t0 + STARTING_TIMEOUT / 2), None);

        assert_eq!(
            e.on_starting_elapsed(t0 + STARTING_TIMEOUT),
            Some(emit(
                Status::Unknown,
                StatusSummary::HooksDegraded,
                Some(StallHint::Degraded)
            )),
            "hooks not firing - diagnosable, not a silent UNKNOWN"
        );
        assert_eq!(e.starting_deadline(), None, "fired once");
        assert!(
            !e.is_degraded(),
            "a diagnostic, not the sticky §8.6 posture"
        );

        // Reversible: a LATE SessionStart still transitions cleanly to IDLE.
        assert_eq!(
            e.on_event(&event("SessionStart", None), t0 + STARTING_TIMEOUT + SETTLE),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
    }

    #[test]
    fn the_starting_deadline_after_an_admitted_event_flips_to_plain_unknown() {
        // Something WAS admitted (hooks fire) but the state never left STARTING
        // (a no-state-change transition): the flip is a plain unknown.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        assert_eq!(e.on_event(&event("SubagentStop", None), t0), None);

        assert_eq!(
            e.on_starting_elapsed(t0 + STARTING_TIMEOUT),
            Some(emit(Status::Unknown, StatusSummary::Unknown, None))
        );
    }

    #[test]
    fn a_hook_that_arrived_first_disarms_the_starting_flip() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("SessionStart", None), t0);

        // The state left STARTING; a later deadline wake is a no-op.
        assert_eq!(e.on_starting_elapsed(t0 + STARTING_TIMEOUT), None);
        assert_eq!(e.wire_status(), Status::Idle);
    }

    #[test]
    fn a_disabled_starting_timeout_never_flips() {
        let t0 = Instant::now();
        let mut e = InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: Some(UUID.to_string()),
            settle: SETTLE,
            starting_timeout: None,
            spawned_at: t0,
            working_stall: Some(STALL),
        });
        let _ = e.pending_emission();
        assert_eq!(e.starting_deadline(), None);
        assert_eq!(e.on_starting_elapsed(t0 + STARTING_TIMEOUT * 100), None);
        assert_eq!(e.wire_status(), Status::Starting);
    }

    // --- EXITED & terminality --------------------------------------------------------

    #[test]
    fn the_reap_emits_exited_once_from_any_posture_and_events_stop_mattering() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);

        assert_eq!(
            e.on_process_exited(),
            Some(emit(Status::Exited, StatusSummary::Exited, None))
        );
        assert_eq!(e.on_process_exited(), None, "dedup on a double reap signal");
        assert_eq!(
            e.on_event(&event("Notification", Some("permission_prompt")), t0),
            None
        );
        assert_eq!(e.wire_status(), Status::Exited, "no post-exit resurrection");
        assert_eq!(e.on_settle_elapsed(t0 + SETTLE * 100), None);
    }

    // --- driver seam ------------------------------------------------------------------

    #[test]
    fn deadline_accessors_track_the_engine_lifecycle() {
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        assert_eq!(e.starting_deadline(), Some(t0 + STARTING_TIMEOUT));
        assert_eq!(e.settle_deadline(), None);
        assert!(!e.is_working());

        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        assert!(e.is_working());
        assert_eq!(e.last_activity_at(), Some(t0), "the diagnostics clock");

        let _ = e.on_event(&event("Stop", None), t0);
        assert_eq!(e.settle_deadline(), Some(t0 + SETTLE));
        assert!(!e.is_working(), "settling, not stalled (L111 gate)");
    }

    #[test]
    fn starting_deadline_disarms_once_the_state_leaves_starting() {
        // State-derived like settle_deadline: a driver loop that re-arms its
        // sleep from the accessor must never spin on a stale past deadline.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        assert_eq!(e.starting_deadline(), Some(t0 + STARTING_TIMEOUT));

        let _ = e.on_event(&event("SessionStart", None), t0);
        assert_eq!(e.starting_deadline(), None, "left STARTING via a hook");

        // And via the reap, straight out of STARTING.
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_process_exited();
        assert_eq!(e.starting_deadline(), None, "left STARTING via the reap");
    }

    #[test]
    fn engine_params_debug_never_renders_the_uuid_or_token() {
        // §13 (the RunningSession precedent): a stray tracing::debug!(?params)
        // in the M7 driver must not leak the injected UUID or the token.
        let params = EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new("SECRETtokenSENTINEL")),
            expected_session_id: Some("SECRETuuidSENTINEL".to_string()),
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: Instant::now(),
            working_stall: Some(STALL),
        };
        let dbg = format!("{params:?}");
        assert!(!dbg.contains("SECRETtokenSENTINEL"), "{dbg}");
        assert!(!dbg.contains("SECRETuuidSENTINEL"), "{dbg}");
        assert!(dbg.contains("redacted"), "{dbg}");
        assert!(dbg.contains("ABCDEFGH"), "instance id is public: {dbg}");
    }

    #[test]
    fn clearing_the_hooks_silent_diagnostic_is_itself_wire_visible() {
        // The §8.1 diagnostic is REVERSIBLE: the first admitted event clears
        // it, and the clearing must reach the wire even when the model state
        // does not change (summary HooksDegraded -> Unknown, hint dropped).
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_starting_elapsed(t0 + STARTING_TIMEOUT);

        assert_eq!(
            e.on_event(&event("SubagentStop", None), t0 + STARTING_TIMEOUT),
            Some(emit(Status::Unknown, StatusSummary::Unknown, None)),
            "hooks fire after all - the degraded badge drops immediately"
        );
    }

    #[test]
    fn the_denied_note_clears_on_a_state_change() {
        // Denied -> a permission prompt (state change) -> Stop resolving it:
        // the provisional WORKING must NOT resurrect the stale denied note.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        let _ = e.on_event(&event("PermissionDenied", None), t0);
        let _ = e.on_event(&permission_event(Some("Bash")), t0);
        assert_eq!(
            e.on_event(&event("Stop", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None)),
            "not (Working, Denied, Denied): the note died with the state change"
        );
    }

    #[test]
    fn the_denied_note_clears_on_an_answered_elicitation() {
        // An answered elicitation is genuine continuation (it refreshes the
        // activity clock), so the denial stretch is over - even though the
        // model state (Working) does not change.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        let _ = e.on_event(&event("PermissionDenied", None), t0);
        assert_eq!(
            e.on_event(&event("ElicitationResult", None), t0),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
    }

    #[test]
    fn the_denied_note_survives_an_idle_prompt() {
        // Deliberate (see the AIDEV-NOTE): an idle nudge is evidence OF
        // idleness, not of the denial being overcome - the badge stays so the
        // operator can see WHY the session sits quiet.
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        let _ = e.on_event(&event("PermissionDenied", None), t0);

        assert_eq!(
            e.on_event(&event("Notification", Some("idle_prompt")), t1),
            None,
            "refresh only - the (Working, Denied, Denied) triple is unchanged"
        );
        assert_eq!(e.last_activity_at(), Some(t1), "the refresh leg still ran");
        assert_eq!(
            e.pending_emission(),
            None,
            "and the triple really is unchanged"
        );
    }

    #[test]
    fn a_denial_outside_working_carries_no_hint() {
        // D28 scopes `denied` to a still-WORKING session: a denial arriving
        // during STARTING must not surface attention_reason=denied.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        assert_eq!(e.on_event(&event("PermissionDenied", None), t0), None);
        assert_eq!(e.wire_status(), Status::Starting);
    }

    #[test]
    fn dropped_events_do_not_suppress_the_hooks_silent_diagnostic() {
        // §8.1 counts ADMITTED events only: wrong-token noise or a nested
        // Claude's rejected reports must not mask "hooks not firing".
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();

        let wrong = HookEvent {
            token: StatusToken::new("not-the-live-token"),
            ..event("SessionStart", None)
        };
        assert_eq!(e.on_event(&wrong, t0), None);
        let nested = HookEvent {
            session_id: Some(NESTED_UUID.to_string()),
            ..event("UserPromptSubmit", None)
        };
        // NB: the first token-valid mismatch is the echo fail-safe - use a
        // wrong-token second event instead to keep the gate in AwaitingFirst.
        let wrong2 = HookEvent {
            token: StatusToken::new("still-not-the-live-token"),
            ..nested
        };
        assert_eq!(e.on_event(&wrong2, t0), None);

        assert_eq!(
            e.on_starting_elapsed(t0 + STARTING_TIMEOUT),
            Some(emit(
                Status::Unknown,
                StatusSummary::HooksDegraded,
                Some(StallHint::Degraded)
            ))
        );
    }

    #[test]
    fn a_tail_less_prompt_directly_after_a_tooled_prompt_clears_the_tail() {
        // No interposed Stop: the raise itself must overwrite the stale tool.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&permission_event(Some("Bash")), t0);
        assert_eq!(
            e.on_event(&permission_event(None), t0),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingPermission { tool: None },
                None
            ))
        );
    }

    #[test]
    fn a_late_stop_failure_on_a_settled_idle_annotates_the_error_in_place() {
        // The model deliberately stays Idle (no wire flap), but the error must
        // not be lost: the engine annotates in place and the diff emits it.
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        let _ = e.on_event(&event("Stop", None), t0);
        assert_eq!(
            e.on_settle_elapsed(t0 + SETTLE),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );

        assert_eq!(
            e.on_event(&event("StopFailure", None), t0 + SETTLE),
            Some(emit(
                Status::Idle,
                StatusSummary::Error,
                Some(StallHint::Error)
            ))
        );
        // Sticky (needs-attention): a later duplicate clean Stop at IDLE does
        // not un-annotate.
        assert_eq!(e.on_event(&event("Stop", None), t0 + SETTLE), None);
    }

    #[test]
    fn an_unknown_event_is_admitted_but_changes_nothing() {
        // §8.2 forward-compat: logged (see the capture test), no state change,
        // no emission, no tail/flag disturbance - but it DOES count as
        // admitted (it clears/precludes the hooks-silent diagnostic).
        let t0 = Instant::now();
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&permission_event(Some("Bash")), t0);

        assert_eq!(e.on_event(&event("SomeFutureEvent", None), t0), None);
        assert_eq!(e.wire_status(), Status::WaitingInput);
        assert_eq!(
            e.pending_emission(),
            None,
            "tail and flags undisturbed by the unknown event"
        );
    }

    #[test]
    fn diagnostics_never_log_secrets() {
        // §13 capture guard over the engine's log sites (the L108 pattern):
        // the skip-path construction warn, the no-hook-status drop warn (with
        // the full secret-bearing event in scope), the hooks-silent warn, and
        // the §8.2 unknown-event info. Every secret-bearing value in play is a
        // distinct sentinel; none may reach the captured output.
        use std::io;
        use std::sync::{Arc, Mutex};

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

        const VALID_TOKEN: &str = "VALIDtokenSENTINEL01";
        const EXPECTED_UUID: &str = "EXPECTEDuuidSENTINEL02";
        const SECRET_DETAIL: &str = "SECRETdetailSENTINEL03";
        const SECRET_TOOL: &str = "SECRETtoolSENTINEL04";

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
            let secret_event = |name: &str| HookEvent {
                instance_id: id(),
                token: StatusToken::new(VALID_TOKEN),
                session_id: Some(EXPECTED_UUID.to_string()),
                event_name: name.to_string(),
                subtype: None,
                detail: Some(SECRET_DETAIL.to_string()),
                ts: 0,
                tool_name: Some(SECRET_TOOL.to_string()),
            };
            let t0 = Instant::now();

            // Site 1: the §4.4 skip-path construction warn.
            let mut skip = InstanceStatusEngine::new(EngineParams {
                instance: id(),
                status_token: Some(StatusToken::new(VALID_TOKEN)),
                expected_session_id: None,
                settle: SETTLE,
                starting_timeout: Some(STARTING_TIMEOUT),
                spawned_at: t0,
                working_stall: Some(STALL),
            });
            let _ = skip.pending_emission();
            let _ = skip.on_event(&secret_event("Stop"), t0);

            // Site 2: the no-hook-status drop warn (full secret event in scope).
            let mut none = InstanceStatusEngine::new(EngineParams {
                instance: id(),
                status_token: None,
                expected_session_id: None,
                settle: SETTLE,
                starting_timeout: Some(STARTING_TIMEOUT),
                spawned_at: t0,
                working_stall: Some(STALL),
            });
            let _ = none.pending_emission();
            let _ = none.on_event(&secret_event("Stop"), t0);

            // Sites 3+4: the hooks-silent warn, then the unknown-event info on
            // an engine whose expected UUID is the sentinel.
            let mut normal = InstanceStatusEngine::new(EngineParams {
                instance: id(),
                status_token: Some(StatusToken::new(VALID_TOKEN)),
                expected_session_id: Some(EXPECTED_UUID.to_string()),
                settle: SETTLE,
                starting_timeout: Some(STARTING_TIMEOUT),
                spawned_at: t0,
                working_stall: Some(STALL),
            });
            let _ = normal.pending_emission();
            let _ = normal.on_starting_elapsed(t0 + STARTING_TIMEOUT);
            let _ = normal.on_event(&secret_event("SomeFutureEvent"), t0);

            // Site 5: the WORKING-stall info (fixed text + instance only).
            let _ = normal.on_event(&secret_event("UserPromptSubmit"), t0);
            let _ = normal.on_stall_elapsed(t0 + STALL);
        });

        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(!out.is_empty(), "the log sites must actually have fired");
        for sentinel in [VALID_TOKEN, EXPECTED_UUID, SECRET_DETAIL, SECRET_TOOL] {
            assert!(!out.contains(sentinel), "leaked {sentinel}:\n{out}");
        }
        assert!(out.contains("ABCDEFGH"), "instance id is the log context");
        assert!(
            out.contains("SomeFutureEvent"),
            "the §8.2 unknown-event log names the event: {out}"
        );
        assert!(
            out.contains("working-stall"),
            "the stall site must actually have fired: {out}"
        );
    }

    // --- the WORKING-stall backstop (line 111, SS8.2) -------------------------

    /// A fresh engine already WORKING at t0 (prompt submitted), initial
    /// emissions consumed.
    fn working_engine(t0: Instant) -> InstanceStatusEngine {
        let mut e = engine(t0);
        let _ = e.pending_emission();
        let _ = e.on_event(&event("SessionStart", None), t0);
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        assert!(e.is_working());
        e
    }

    #[test]
    fn the_stall_fires_exactly_at_the_deadline_and_at_most_once() {
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        assert_eq!(e.stall_deadline(), Some(t0 + STALL));

        assert_eq!(
            e.on_stall_elapsed(t0 + STALL - Duration::from_millis(1)),
            None,
            "early/stale wake is a no-op"
        );
        assert_eq!(
            e.on_stall_elapsed(t0 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
        // At most once per quiet stretch; the deadline is gone until a refresh.
        assert_eq!(e.on_stall_elapsed(t0 + STALL * 2), None);
        assert_eq!(e.stall_deadline(), None, "fired - nothing to arm");
    }

    #[test]
    fn a_working_refresh_re_arms_the_stall_clock() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        let mut e = working_engine(t0);
        assert_eq!(e.on_event(&event("PreToolUse", None), t1), None);

        assert_eq!(e.stall_deadline(), Some(t1 + STALL), "clock moved");
        assert_eq!(e.on_stall_elapsed(t0 + STALL), None, "old deadline is dead");
        assert_eq!(
            e.on_stall_elapsed(t1 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
    }

    #[test]
    fn an_idle_prompt_does_not_reset_the_stall_clock() {
        // THE missed-attention case the backstop exists for: a "WORKING"
        // session that only ever nudges must still stall on schedule.
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        assert_eq!(
            e.on_event(&event("Notification", Some("idle_prompt")), t0 + STALL / 2),
            None
        );
        assert_eq!(e.stall_deadline(), Some(t0 + STALL), "clock NOT moved");
        assert_eq!(
            e.on_stall_elapsed(t0 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
    }

    #[test]
    fn non_refreshing_transitions_while_working_leave_the_clock_ticking() {
        // Denied / SubagentStop / unknown events are not WORKING-refreshing:
        // the stall still fires on the original schedule.
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        let _ = e.on_event(&event("PermissionDenied", None), t0 + STALL / 4);
        let _ = e.on_event(&event("SubagentStop", None), t0 + STALL / 3);
        let _ = e.on_event(&event("SomeFutureEvent", None), t0 + STALL / 2);
        assert_eq!(e.stall_deadline(), Some(t0 + STALL), "clock never moved");
        assert_eq!(
            e.on_stall_elapsed(t0 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
    }

    #[test]
    fn re_entering_working_arms_the_stall_clock_at_the_re_entry_instant() {
        // Working -> WaitingInput -> (post-approval activity) -> Working, and
        // Working -> PendingIdle -> (window-canceling activity) -> Working:
        // both re-entries arm a FRESH clock at the re-entry instant (the prior
        // clock was torn down on leaving WORKING).
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(30);
        let mut e = working_engine(t0);
        let _ = e.on_event(&permission_event(Some("Bash")), t0);
        assert_eq!(e.stall_deadline(), None, "not WORKING while waiting");
        let _ = e.on_event(&event("PreToolUse", None), t1);
        assert_eq!(
            e.stall_deadline(),
            Some(t1 + STALL),
            "fresh clock at re-entry"
        );

        let mut e = working_engine(t0);
        let _ = e.on_event(&event("Stop", None), t0);
        assert_eq!(e.stall_deadline(), None, "not WORKING while settling");
        let _ = e.on_event(&event("PostToolUse", None), t1);
        assert_eq!(
            e.stall_deadline(),
            Some(t1 + STALL),
            "fresh clock after cancel"
        );
    }

    #[test]
    fn an_answered_elicitation_resets_the_stall_clock() {
        // Genuine continuation (the same rule as the denied-note clear).
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        let mut e = working_engine(t0);
        assert_eq!(e.on_event(&event("ElicitationResult", None), t1), None);
        assert_eq!(e.stall_deadline(), Some(t1 + STALL));
        assert_eq!(e.on_stall_elapsed(t0 + STALL), None);
    }

    #[test]
    fn a_stalled_session_recovers_visibly_on_the_next_refresh() {
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        let _ = e.on_stall_elapsed(t0 + STALL);

        let t2 = t0 + STALL + Duration::from_secs(1);
        assert_eq!(
            e.on_event(&event("PostToolUse", None), t2),
            Some(emit(Status::Working, StatusSummary::Working, None)),
            "the stalled badge drops the moment real activity returns"
        );
        assert_eq!(e.stall_deadline(), Some(t2 + STALL), "re-armed");

        // A second quiet stretch stalls again — full cycle, not a one-shot.
        assert_eq!(
            e.on_stall_elapsed(t2 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
    }

    #[test]
    fn a_stalled_session_clears_through_a_turn_end_and_settles_clean() {
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        let _ = e.on_stall_elapsed(t0 + STALL);

        let t2 = t0 + STALL + Duration::from_secs(1);
        assert_eq!(
            e.on_event(&event("Stop", None), t2),
            Some(emit(Status::Working, StatusSummary::Working, None)),
            "settling is not stalled - the badge drops with the state change"
        );
        assert_eq!(
            e.stall_deadline(),
            None,
            "not WORKING (host-internal) anymore"
        );
        assert_eq!(
            e.on_settle_elapsed(t2 + SETTLE),
            Some(emit(Status::Idle, StatusSummary::Idle, None))
        );
    }

    #[test]
    fn a_stalled_session_yields_to_a_prompt() {
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        let _ = e.on_stall_elapsed(t0 + STALL);
        assert_eq!(
            e.on_event(&permission_event(Some("Bash")), t0 + STALL),
            Some(emit(
                Status::WaitingInput,
                StatusSummary::AwaitingPermission {
                    tool: SummaryTail::new("Bash")
                },
                None
            ))
        );
        assert_eq!(e.stall_deadline(), None);
    }

    #[test]
    fn stalled_outranks_the_denied_note() {
        // SS8.4 ranking: WORKING(stalled) > WORKING(denied).
        let t0 = Instant::now();
        let mut e = working_engine(t0);
        let _ = e.on_event(&event("PermissionDenied", None), t0);
        assert_eq!(
            e.on_stall_elapsed(t0 + STALL),
            Some(emit(
                Status::Working,
                StatusSummary::Stalled,
                Some(StallHint::Stalled)
            ))
        );
        // The refresh clears both notes at once.
        assert_eq!(
            e.on_event(&event("PreToolUse", None), t0 + STALL),
            Some(emit(Status::Working, StatusSummary::Working, None))
        );
    }

    #[test]
    fn the_stall_deadline_is_state_derived() {
        let t0 = Instant::now();
        // Not armed while STARTING / after the initial posture flips.
        let mut e = engine(t0);
        let _ = e.pending_emission();
        assert_eq!(e.stall_deadline(), None, "STARTING is not WORKING");
        let _ = e.on_event(&event("SessionStart", None), t0);
        assert_eq!(e.stall_deadline(), None, "IDLE is not WORKING");

        // Not armed while settling (PendingIdle projects Working on the wire).
        let mut e = working_engine(t0);
        let _ = e.on_event(&event("Stop", None), t0);
        assert_eq!(e.stall_deadline(), None, "settling, not stalled");
        assert_eq!(e.on_stall_elapsed(t0 + STALL * 10), None, "poll no-ops too");

        // Gone after exit.
        let mut e = working_engine(t0);
        let _ = e.on_process_exited();
        assert_eq!(e.stall_deadline(), None);
        assert_eq!(e.on_stall_elapsed(t0 + STALL * 10), None);
        assert_eq!(e.wire_status(), Status::Exited);
    }

    #[test]
    fn a_disabled_stall_backstop_never_fires() {
        let t0 = Instant::now();
        let mut e = InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: Some(UUID.to_string()),
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: t0,
            working_stall: None,
        });
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        assert!(e.is_working());
        assert_eq!(e.stall_deadline(), None);
        assert_eq!(e.on_stall_elapsed(t0 + STALL * 100), None);
        assert_eq!(e.wire_status(), Status::Working);
    }

    #[test]
    fn an_absurd_stall_interval_is_unarmable_but_never_panics() {
        let t0 = Instant::now();
        let mut e = InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: Some(UUID.to_string()),
            settle: SETTLE,
            starting_timeout: Some(STARTING_TIMEOUT),
            spawned_at: t0,
            working_stall: Some(Duration::MAX),
        });
        let _ = e.pending_emission();
        let _ = e.on_event(&event("UserPromptSubmit", None), t0);
        assert_eq!(
            e.stall_deadline(),
            None,
            "overflowing deadline is un-armable"
        );
        assert_eq!(e.on_stall_elapsed(t0 + STALL * 100), None, "never fires");
    }
}
