//! The **AttentionModel** (spec §8.4): derive a session's single `attention_reason`
//! from its `(status, liveness, host stall-hint)` over the **closed set**
//! `{permission, idle, error, denied, exited, stalled, stale, degraded}`.
//!
//! This is a pure function — the Coordinator owns the derivation (the host supplies the
//! `status`/`status_summary`/`stall_hint`; the Coordinator owns `liveness` and the final
//! `attention_reason`, §8.1/§8.4) — so [`crate::viewmap`] calls it when projecting an
//! [`InstanceRecord`](crate::registry::InstanceRecord) into a dashboard row, and the
//! dashboard delta fan-out ([`crate::dashboard`]) re-derives it on every tick.
//!
//! **A single value, by precedence.** `attention_reason` is one optional field, so when
//! several signals apply to one instance we pick the strongest. The viewer's *cross-row*
//! ranking (§8.4) is a separate concern (it sorts by `status` + `attention_reason` +
//! `liveness`); this function only decides the one reason for one row:
//!
//! - `WAITING_INPUT` → `permission` — a live permission prompt, the urgent high-confidence
//!   signal; it wins over everything else (even a stale control connection).
//! - `EXITED` → `exited` — the process ended (host-authoritative); a terminal status is
//!   never masked by a stall hint or staleness (the stale badge rides the separate
//!   `liveness` field, §5.5).
//! - `IDLE` → `error` if the turn ended via `StopFailure` (an `Error` stall hint), else
//!   `idle`.
//! - otherwise (`WORKING`/`STARTING`/`UNKNOWN`) a host **stall hint** refines: `Stalled`
//!   → `stalled`, `Denied` → `denied`, `Degraded` → `degraded` (e.g. a recognized Claude
//!   whose hooks are not firing surfaces as `UNKNOWN` + a `Degraded` hint → `degraded`,
//!   §8.1).
//! - otherwise, a **stale** control connection (`liveness = stale`) is itself
//!   attention-worthy → `stale` (the host may be dead; nothing else flagged it).
//! - otherwise → `None` — a healthy `WORKING`/`STARTING`, or an `UNKNOWN` non-Claude
//!   program with a live host, needs no operator attention.
//!
//! Note that `stale` is the *lowest-priority* reason: per §8.4 a stale badge "raises
//! attention within a status", so a row with a stronger status-derived reason keeps that
//! reason and renders the stale badge from its `liveness` field; `attention_reason = stale`
//! is reserved for a row that would otherwise carry no reason at all.

use crawmux_core::status::{AttentionReason, Liveness, Status};
use crawmux_core::wire::StallHint;

/// Derive the §8.4 `attention_reason` for one session. See the module docs for the full
/// precedence. `None` means "does not need the operator".
#[must_use]
pub fn derive(
    status: Status,
    liveness: Liveness,
    stall_hint: Option<StallHint>,
) -> Option<AttentionReason> {
    // 1. Blocking / terminal statuses dominate any hint or staleness.
    match status {
        // A live permission prompt is the urgent, high-confidence signal.
        Status::WaitingInput => return Some(AttentionReason::Permission),
        // The process ended (host-authoritative); never masked by a hint/staleness.
        Status::Exited => return Some(AttentionReason::Exited),
        // Turn complete; `error` only when it ended via StopFailure (an Error hint).
        Status::Idle => {
            return Some(match stall_hint {
                Some(StallHint::Error) => AttentionReason::Error,
                _ => AttentionReason::Idle,
            });
        }
        // Non-blocking statuses fall through to the hint / staleness rules.
        Status::Working | Status::Starting | Status::Unknown => {}
    }

    // 2. A host stall hint refines a non-blocking status.
    if let Some(hint) = stall_hint {
        return Some(match hint {
            StallHint::Stalled => AttentionReason::Stalled,
            StallHint::Denied => AttentionReason::Denied,
            StallHint::Degraded => AttentionReason::Degraded,
            // An `Error` hint normally pairs with IDLE (handled above); seen on a
            // non-IDLE status it is still an error worth surfacing.
            StallHint::Error => AttentionReason::Error,
        });
    }

    // 3. No status/hint signal: a stale control connection is itself attention-worthy
    //    (the host may be dead and nothing else flagged it).
    if liveness == Liveness::Stale {
        return Some(AttentionReason::Stale);
    }

    // 4. Healthy and unremarkable — no attention needed.
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    // Convenience: derive with a live host (the common case).
    fn live(status: Status, hint: Option<StallHint>) -> Option<AttentionReason> {
        derive(status, Liveness::Live, hint)
    }
    // ...and with a stale control connection.
    fn stale(status: Status, hint: Option<StallHint>) -> Option<AttentionReason> {
        derive(status, Liveness::Stale, hint)
    }

    #[test]
    fn waiting_input_is_always_permission() {
        // The urgent signal wins over any hint and over staleness.
        assert_eq!(
            live(Status::WaitingInput, None),
            Some(AttentionReason::Permission)
        );
        assert_eq!(
            stale(Status::WaitingInput, None),
            Some(AttentionReason::Permission)
        );
        assert_eq!(
            live(Status::WaitingInput, Some(StallHint::Denied)),
            Some(AttentionReason::Permission)
        );
    }

    #[test]
    fn exited_is_always_exited() {
        // Terminal status is authoritative; the stale badge rides the separate liveness field.
        assert_eq!(live(Status::Exited, None), Some(AttentionReason::Exited));
        assert_eq!(stale(Status::Exited, None), Some(AttentionReason::Exited));
        // A lingering exited host's leftover hint must not mask the exit.
        assert_eq!(
            stale(Status::Exited, Some(StallHint::Degraded)),
            Some(AttentionReason::Exited)
        );
    }

    #[test]
    fn idle_is_idle_unless_it_ended_in_error() {
        assert_eq!(live(Status::Idle, None), Some(AttentionReason::Idle));
        // StopFailure → an Error stall hint annotates the IDLE as `error` (§8.2).
        assert_eq!(
            live(Status::Idle, Some(StallHint::Error)),
            Some(AttentionReason::Error)
        );
        // A non-error hint on IDLE does not change the turn-complete reason.
        assert_eq!(
            live(Status::Idle, Some(StallHint::Denied)),
            Some(AttentionReason::Idle)
        );
        // Staleness does not override IDLE/error (badge is separate).
        assert_eq!(stale(Status::Idle, None), Some(AttentionReason::Idle));
        assert_eq!(
            stale(Status::Idle, Some(StallHint::Error)),
            Some(AttentionReason::Error)
        );
    }

    #[test]
    fn a_working_session_takes_its_stall_hint() {
        assert_eq!(
            live(Status::Working, Some(StallHint::Stalled)),
            Some(AttentionReason::Stalled)
        );
        assert_eq!(
            live(Status::Working, Some(StallHint::Denied)),
            Some(AttentionReason::Denied)
        );
        assert_eq!(
            live(Status::Working, Some(StallHint::Degraded)),
            Some(AttentionReason::Degraded)
        );
        // A WORKING session's hint dominates a stale connection (the hint is more specific;
        // the stale badge is still rendered from the liveness field).
        assert_eq!(
            stale(Status::Working, Some(StallHint::Stalled)),
            Some(AttentionReason::Stalled)
        );
    }

    #[test]
    fn a_healthy_working_session_needs_no_attention() {
        assert_eq!(live(Status::Working, None), None);
        assert_eq!(live(Status::Starting, None), None);
        // An UNKNOWN non-Claude program with a live host is not attention-worthy.
        assert_eq!(live(Status::Unknown, None), None);
    }

    #[test]
    fn a_degraded_hint_surfaces_on_a_non_blocking_status() {
        // The §8.1 hooks-not-firing case: a recognized Claude reads UNKNOWN + a Degraded hint.
        assert_eq!(
            live(Status::Unknown, Some(StallHint::Degraded)),
            Some(AttentionReason::Degraded)
        );
        assert_eq!(
            live(Status::Starting, Some(StallHint::Degraded)),
            Some(AttentionReason::Degraded)
        );
    }

    #[test]
    fn a_stale_connection_is_attention_worthy_when_nothing_else_flags_it() {
        // Working/Starting/Unknown with no hint but a stale control connection → `stale`.
        assert_eq!(stale(Status::Working, None), Some(AttentionReason::Stale));
        assert_eq!(stale(Status::Starting, None), Some(AttentionReason::Stale));
        assert_eq!(stale(Status::Unknown, None), Some(AttentionReason::Stale));
    }
}
