//! The host's **steady-state session loop** (M4 line 80c; spec §4.2/§5.5/§11.4).
//!
//! After [`crate::supervisor::launch`] reserves + registers the instance and spawns the
//! child, [`run_session`] drives the long-lived half of the host↔Coordinator relationship
//! over the [`CoordinatorConn`] (M4 line 80a): it heartbeats (§5.5), watches the child for
//! exit (reporting `EXITED`, §9.1), and reacts to the Coordinator's control pushes —
//! `ApplyMetadata` (adopt an operator edit, D17), `Terminate` (run the §4.5 teardown), and
//! `FinalizeExited` (unlink + exit, §11.4). A Coordinator restart is ridden out with the
//! reconnect-with-backoff built into the connection (§5.5), re-asserting the current status.
//!
//! It does **not** run the PtyIo loop (that is the M7 daemon's concurrent concern) — it owns
//! the child and `wait()`-reaps it for the authoritative exit status, independent of PtyIo's
//! master-EOF. The `crawmux run` CLI that *calls* `run_session` (fork, attach) is M7.

#![cfg(unix)]

use std::future::Future;
use std::process::Child;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::MissedTickBehavior;

use crawmux_core::ids::InstanceId;
use crawmux_core::status::Status;
use crawmux_core::wire::ExitReason;

use crate::coord_client::{CoordinatorConn, HostControl, StatusReport};
use crate::coordinator::CoordinatorError;
use crate::status_engine::StatusEmission;
use crate::supervisor::RunningSession;
use crate::teardown::{self, ExitOutcome};
use crate::viewer_hub::Exit;

/// How often the child-exit watcher polls `try_wait` (the future completes only when the
/// child exits, so this is just the granularity of noticing a natural exit).
const CHILD_POLL: Duration = Duration::from_millis(50);

/// Tunables for [`run_session`] (from §14 config, resolved by the caller).
pub struct SessionConfig {
    /// Liveness heartbeat interval (§5.5; `config.heartbeat()`, default 5 s).
    pub heartbeat: Duration,
}

/// The M7 daemon wiring into the session loop (both optional so the loop also
/// runs bare, e.g. in the M4-era tests). See `host_runtime` for the assembly.
#[derive(Default)]
pub struct SessionWiring {
    /// Change-driven wire triples from the status driver (M6/M7): forwarded as
    /// `StatusUpdate`s. The arm is **gated once `EXITED`** — the loop's own
    /// coded `EXITED` report is terminal and hook-derived states must never
    /// follow it (§4.5/HIGH-r8; the driver also swallows engine-side EXITED —
    /// this gate is the second defense).
    pub emissions: Option<tokio::sync::mpsc::Receiver<StatusEmission>>,
    /// Flipped to `Some(exit)` at the reap (natural exit AND operator
    /// `Terminate`): the status driver turns its engine terminal off this, and
    /// the daemon's finalizer pairs it with the producer's final grid for
    /// `publish_final` (§6.2 atomicity).
    pub exit_info: Option<tokio::sync::watch::Sender<Option<Exit>>>,
}

impl SessionWiring {
    /// Announce a reap to the daemon (no-op when unwired).
    fn announce_exit(&self, outcome: &ExitOutcome) {
        if let Some(tx) = &self.exit_info {
            let _ = tx.send(Some(Exit {
                code: outcome.exit_code,
            }));
        }
    }
}

/// Map a driver [`StatusEmission`] onto the wire [`StatusReport`] (§9.1): the
/// exit fields stay `None` (EXITED travels only via the loop's own reap
/// report), `activity_at` is the host wall clock (diagnostics-only, §79).
fn emission_report(e: StatusEmission) -> StatusReport {
    StatusReport {
        status: e.status,
        status_summary: Some(e.summary),
        stall_hint: e.stall_hint,
        exit_code: None,
        exit_reason: None,
        activity_at: now_ms(),
    }
}

/// How a [`run_session`] ended.
#[derive(Debug)]
pub enum SessionOutcome {
    /// The Coordinator finalized the EXITED-lingering instance (`FinalizeExited` — an operator
    /// `Dismiss` or the linger timeout, §11.4): the runtime files were unlinked and the host
    /// should exit.
    Finalized,
    /// The host was asked to shut down (the `shutdown` future fired): it sent a clean
    /// `Deregister` (§5.5) and left.
    Shutdown,
    /// The Coordinator connection was **permanently** lost — `reconnect` hit a terminal error
    /// (the id was re-taken, or a deterministic protocol fault) or exhausted its retry budget.
    /// Before returning this, `run_session` has already **clean-stopped** the instance via
    /// `finalize_on_disconnect` — the §4.5 teardown + finalize (reap the child if still running,
    /// unlink the runtime files) — rather than orphaning the child + leaking stale files with no
    /// Coordinator left to reconcile them (§5.2). This is a deliberate divergence from §15 (a
    /// Coordinator outage should NOT stop a running instance): full headless survival is deferred
    /// (see the `finalize_on_disconnect` AIDEV-TODO + the M7 checklist item). The caller typically
    /// logs and exits.
    Disconnected(CoordinatorError),
}

/// What an applied [`HostControl`] means for the loop.
enum ControlFlow {
    /// Keep running (e.g. an adopted metadata edit).
    Continue,
    /// The instance is now EXITED (a `Terminate` ran the teardown) — linger, keep
    /// heartbeating (§11.4). Carries the reap outcome so a reconnect can re-assert it.
    Exited(ExitOutcome),
    /// `FinalizeExited` — the caller must `finalize` (unlink) the session and exit.
    Finalized,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The `EXITED` [`StatusReport`] for a reaped child (§9.1). `status_summary`/`stall_hint` are
/// `None` at M4 line 80 — the redaction-aware summary + hooks are M6. `activity_at` is
/// host-authored, diagnostics-only on the Coordinator (§79).
fn exited_report(outcome: &ExitOutcome) -> StatusReport {
    StatusReport {
        status: Status::Exited,
        status_summary: None,
        stall_hint: None,
        exit_code: outcome.exit_code,
        exit_reason: outcome.exit_reason,
        activity_at: now_ms(),
    }
}

/// A future that resolves only when `child` exits, yielding the classified reap outcome. Used
/// as a `select!` branch so the loop notices a child that ends on its own. Cancel-safe — it
/// holds no state across a poll beyond the `&mut` borrow.
async fn wait_for_exit(child: &mut Child) -> ExitOutcome {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return teardown::classify_exit(status),
            Ok(None) => tokio::time::sleep(CHILD_POLL).await,
            // `try_wait` errored (e.g. the child was already reaped elsewhere — not expected
            // since the host owns the reap); classify defensively rather than spin.
            Err(_) => {
                return ExitOutcome {
                    exit_code: None,
                    exit_reason: Some(ExitReason::Other),
                }
            }
        }
    }
}

/// Apply one Coordinator→Host control push (§9.1). Borrows the session (`Terminate` reaps it
/// in place); `FinalizeExited` only signals — the owner ([`run_session`]) does the consuming
/// `finalize` so the runtime files + fds are released exactly once.
async fn apply_control(
    control: HostControl,
    conn: &mut CoordinatorConn,
    session: &mut RunningSession,
    exited: bool,
) -> ControlFlow {
    match control {
        HostControl::ApplyMetadata { name, description } => {
            // D17: fold the operator's edit into the retained Registration so a reconnect
            // re-`Register`s the operator's value. (The Descriptor carries no name/description.)
            conn.adopt_metadata(name, description);
            ControlFlow::Continue
        }
        // A `Terminate` for an instance that has ALREADY EXITED is a no-op: the child is reaped
        // and re-`killpg`-ing its old `child_pgid` could signal a **reused** process group (§13).
        // The instance simply stays lingering until a `FinalizeExited`.
        HostControl::Terminate { .. } if exited => ControlFlow::Continue,
        HostControl::Terminate { grace_ms, force } => {
            // Operator `Kill` → §4.5 process-group teardown. `force` (a re-issued `Kill` during
            // the grace) escalates straight to `SIGKILL` (grace 0).
            let grace = if force {
                Duration::ZERO
            } else {
                Duration::from_millis(u64::from(grace_ms))
            };
            let outcome = teardown::terminate(session, grace).await;
            // Report EXITED then LINGER (§11.4) — do NOT finalize/unlink yet. Best-effort: a
            // send failure is recovered by the next loop op's reconnect (which re-asserts).
            let _ = conn
                .status_update(session.instance_id.clone(), exited_report(&outcome))
                .await;
            ControlFlow::Exited(outcome)
        }
        // Operator `Dismiss` / linger timeout (§11.4): the owner unlinks + the host exits.
        HostControl::FinalizeExited => ControlFlow::Finalized,
    }
}

/// Re-establish a dropped Coordinator connection (§5.5) and **re-assert the current status**.
/// Returns `None` to continue the loop, or `Some(Disconnected)` if the reconnect was terminal
/// (the budget exhausted, or a terminal error).
///
/// The re-`Register` defaults the fresh record to `Starting` (its wire message carries no
/// status), so after a Coordinator restart the host MUST re-send its last status — for **any**
/// state, not just `EXITED` (a §8.4 needs-attention state like `WAITING_INPUT` would otherwise
/// be masked until the next change, since the engine is change-driven; HIGH-r-reconnect). It also
/// recovers a live emission whose forward *failed* (the failed report is the retained
/// `last_report`, so the reconnect re-sends exactly it).
async fn handle_disconnect(
    conn: &mut CoordinatorConn,
    instance_id: &InstanceId,
    last_report: &Option<StatusReport>,
) -> Option<SessionOutcome> {
    match conn.reconnect().await {
        Ok(()) => {
            if let Some(report) = last_report {
                // Best-effort: a failure here is caught by the next loop op → reconnect.
                let _ = conn
                    .status_update(instance_id.clone(), report.clone())
                    .await;
            }
            None
        }
        Err(e) => Some(SessionOutcome::Disconnected(e)),
    }
}

/// Cleanly stop the session on a **permanent** Coordinator disconnect (the sole terminal
/// [`handle_disconnect`] outcome). Spec §15 says a Coordinator going down must NOT stop a
/// running instance — full headless survival (keep the hub + child serving, re-enter a capped
/// reconnect cycle) is deferred (checklist §"host survives a Coordinator outage"; see the
/// AIDEV-TODO). For now the host stops CLEANLY rather than the alternative defect of orphaning
/// the child (PTY-master close → SIGHUP) and leaking the descriptor/sockets with no Coordinator
/// left to reconcile them: [`finalize_session`] reaps the child if it is still running (§5.2) and
/// unlinks the runtime files.
///
/// AIDEV-TODO(M7, §15 resilience): replace this clean-stop with headless survival — on a
/// permanent disconnect keep `run_instance`'s hub/producer serving and retry registration on a
/// timer (re-`Register` + re-assert on success), only exiting once the child itself exits. That
/// also needs the §11.4 "EXITED-linger with no Coordinator" semantics pinned down.
async fn finalize_on_disconnect(
    outcome: SessionOutcome,
    session: RunningSession,
    exited: bool,
) -> SessionOutcome {
    finalize_session(session, exited).await;
    outcome
}

/// Finalize an EXITED-lingering instance (§11.4): unlink the descriptor + sockets and let the
/// session's fds close. `already_exited` is normally `true` (`FinalizeExited` follows `EXITED`
/// per §11.4); a protocol-violating Coordinator that finalized a still-**running** instance would
/// otherwise drop a live `Child` **unreaped** (orphaning it), so as defence-in-depth we reap it
/// first — the host never leaks its child (§5.2).
async fn finalize_session(mut session: RunningSession, already_exited: bool) {
    if !already_exited {
        teardown::terminate(&mut session, Duration::ZERO).await;
    }
    teardown::finalize(session);
}

/// Drive the steady-state host↔Coordinator session to a terminal [`SessionOutcome`] (§4.2):
/// heartbeat (incl. while EXITED-lingering, §11.4), watch the child for a natural exit
/// (→ `EXITED`), service control pushes, and ride out a Coordinator restart by reconnecting.
/// `shutdown` (e.g. a daemon SIGTERM signal) triggers a clean `Deregister` and return; pass
/// `std::future::pending()` for a session with no external shutdown.
pub async fn run_session(
    mut conn: CoordinatorConn,
    mut session: RunningSession,
    config: SessionConfig,
    mut wiring: SessionWiring,
    shutdown: impl Future<Output = ()>,
) -> SessionOutcome {
    let id = session.instance_id.clone();
    // `tokio::time::interval` panics on a zero period; clamp to ≥1 ms so a misconfigured
    // `heartbeat_secs = 0` (no §14 floor today) degrades to a tight tick rather than a panic.
    // AIDEV-NOTE: M7 should also floor `heartbeat_secs >= 1` in `Config::validate`.
    let mut heartbeat = tokio::time::interval(config.heartbeat.max(Duration::from_millis(1)));
    // Don't burst missed ticks after a slow op (a reconnect can stall the loop briefly).
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);

    let mut exited = false;
    let mut last_exit: Option<ExitOutcome> = None;
    // The last status this host pushed to the Coordinator — replayed on reconnect so a restarted
    // Coordinator (which re-`Register`s us as `Starting`) learns our true current status, and a
    // forward that failed mid-drop is recovered (see [`handle_disconnect`]).
    let mut last_report: Option<StatusReport> = None;
    tokio::pin!(shutdown);

    // Drain any push buffered during the launch register (e.g. a bundled ApplyMetadata) before
    // entering the loop, where pushes arrive fresh off the wire.
    while let Some(control) = conn.take_pending() {
        match apply_control(control, &mut conn, &mut session, exited).await {
            ControlFlow::Continue => {}
            ControlFlow::Exited(outcome) => {
                exited = true;
                wiring.announce_exit(&outcome);
                // apply_control already pushed this EXITED report; retain it for reconnect.
                last_report = Some(exited_report(&outcome));
                last_exit = Some(outcome);
            }
            ControlFlow::Finalized => {
                finalize_session(session, exited).await;
                return SessionOutcome::Finalized;
            }
        }
    }

    loop {
        tokio::select! {
            // Host-initiated clean leave (§5.5): Deregister and go. Best-effort — if the
            // connection is already gone we leave anyway.
            () = &mut shutdown => {
                let exit_code = last_exit.as_ref().and_then(|o| o.exit_code);
                let _ = conn.deregister(id.clone(), exit_code, "host shutdown".into()).await;
                // A host leaving with its instance EXITED-lingering finalizes it (§5.5/§11.4) —
                // the files have no other owner. A still-RUNNING instance's files are left to the
                // M7 daemon (its child-on-shutdown policy decides).
                if exited {
                    finalize_session(session, true).await;
                }
                return SessionOutcome::Shutdown;
            }
            // Liveness heartbeat (§5.5) — continues while EXITED-lingering (§11.4).
            _ = heartbeat.tick() => {
                if conn.send_heartbeat(id.clone(), now_ms()).await.is_err() {
                    if let Some(out) = handle_disconnect(&mut conn, &id, &last_report).await {
                        return finalize_on_disconnect(out, session, exited).await;
                    }
                }
            }
            // A status-driver emission (M6/M7): forward as a StatusUpdate. Gated
            // once EXITED (the second defense behind the driver's swallow); the
            // channel closing (driver ended) just disables the arm.
            maybe_emission = async {
                match wiring.emissions.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => None,
                }
            }, if !exited && wiring.emissions.is_some() => {
                match maybe_emission {
                    Some(e) => {
                        debug_assert_ne!(e.status, Status::Exited,
                            "EXITED travels only via the reap report");
                        if e.status != Status::Exited {
                            let report = emission_report(e);
                            // Retain BEFORE the send: a failed forward is then replayed on
                            // reconnect (it is `last_report`), never silently lost.
                            last_report = Some(report.clone());
                            if conn.status_update(id.clone(), report).await.is_err() {
                                if let Some(out) = handle_disconnect(&mut conn, &id, &last_report).await {
                                    return finalize_on_disconnect(out, session, exited).await;
                                }
                            }
                        }
                    }
                    None => wiring.emissions = None, // driver gone; stop polling
                }
            }
            // The child exited on its own → report EXITED, then linger. Disabled once EXITED
            // (the child is already reaped — `try_wait` would return the cached status).
            reaped = wait_for_exit(&mut session.child), if !exited => {
                exited = true;
                wiring.announce_exit(&reaped);
                let report = exited_report(&reaped);
                last_report = Some(report.clone());
                last_exit = Some(reaped);
                if conn.status_update(id.clone(), report).await.is_err() {
                    if let Some(out) = handle_disconnect(&mut conn, &id, &last_report).await {
                        return finalize_on_disconnect(out, session, exited).await;
                    }
                }
            }
            // A Coordinator control push (or a dropped connection).
            control = conn.next_control() => {
                match control {
                    Ok(Some(c)) => match apply_control(c, &mut conn, &mut session, exited).await {
                        ControlFlow::Continue => {}
                        ControlFlow::Exited(outcome) => {
                            exited = true;
                            wiring.announce_exit(&outcome);
                            // apply_control already pushed this EXITED report; retain it.
                            last_report = Some(exited_report(&outcome));
                            last_exit = Some(outcome);
                        }
                        ControlFlow::Finalized => {
                            finalize_session(session, exited).await;
                            return SessionOutcome::Finalized;
                        }
                    },
                    // A clean EOF — the Coordinator went away (restart). Reconnect.
                    Ok(None) => {
                        if let Some(out) = handle_disconnect(&mut conn, &id, &last_report).await {
                            return finalize_on_disconnect(out, session, exited).await;
                        }
                    }
                    // A transport/protocol error on the read. Reconnect (a terminal one ends).
                    Err(_e) => {
                        if let Some(out) = handle_disconnect(&mut conn, &id, &last_report).await {
                            return finalize_on_disconnect(out, session, exited).await;
                        }
                    }
                }
            }
        }
    }
}
