//! The host's **steady-state session loop** (M4 line 80c; spec §4.2/§5.5/§11.4).
//!
//! After [`crate::supervisor::launch`] reserves + registers the instance and spawns the
//! child, [`run_session`] drives the long-lived half of the host↔Coordinator relationship
//! over the [`CoordinatorConn`] (M4 line 80a): it heartbeats (§5.5), watches the child for
//! exit (reporting `EXITED`, §9.1), and reacts to the Coordinator's control pushes —
//! `ApplyMetadata` (adopt an operator edit, D17), `Terminate` (run the §4.5 teardown), and
//! `FinalizeExited` (unlink + exit, §11.4). It also watches the daemon's **producer-failed**
//! signal ([`SessionWiring::producer_failed`], M7): a pump `Err` with a still-live child runs
//! the same §4.5 teardown a `Terminate` does, so a frozen input-dead session is not left for
//! the operator to Kill. A Coordinator restart is ridden out by reconnecting
//! and re-asserting the current status (§5.5); a **permanent** outage does NOT stop a running
//! instance — the loop enters **§15 headless survival** (keeps `run_instance`'s hub/producer +
//! child serving, retries reconnect on a timer) and ends only when the child itself exits.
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
use crate::status_engine::StatusEmission;
use crate::supervisor::RunningSession;
use crate::teardown::{self, ExitOutcome};
use crate::viewer_hub::Exit;

/// How often the child-exit watcher polls `try_wait` (the future completes only when the
/// child exits, so this is just the granularity of noticing a natural exit).
const CHILD_POLL: Duration = Duration::from_millis(50);

/// §15 headless-survival reconnect cadence — while serving a running child through a Coordinator
/// outage, the host re-attempts a SINGLE reconnect (`reconnect_once`, not the bounded budget) this
/// often. Matches the reconnect backoff ceiling (~5 s): prompt recovery without busy-polling.
const HEADLESS_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Tunables for [`run_session`] (from §14 config, resolved by the caller).
pub struct SessionConfig {
    /// Liveness heartbeat interval (§5.5; `config.heartbeat()`, default 5 s).
    pub heartbeat: Duration,
    /// Grace for an internally-initiated §4.5 teardown — used by the
    /// producer-failed arm (`SessionWiring::producer_failed`), which runs the
    /// same `SIGTERM`->grace->`SIGKILL` teardown a `Terminate` does but has no
    /// operator-supplied `grace_ms`, so it takes the §14 config default
    /// (`config.kill_grace()`, default 5 s — spec §4.5).
    pub kill_grace: Duration,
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
    /// Fired ONCE by the daemon's pump finalizer when `produce_screen` returns
    /// `Err` while the child is still alive (pathological: >`OUTBOUND_HARD_CAP`
    /// undrained, or a non-EPIPE master write error — see `pty_io`). The pump is
    /// dead, so the session is frozen and input-dead (the hub serves the stale
    /// grid); this arm runs the §4.5 teardown promptly — treated exactly like a
    /// `Terminate` (same reap + `announce_exit`), with `config.kill_grace()` as
    /// the grace (no operator `grace_ms` here). A firing that arrives once the
    /// child has ALREADY exited (reap in flight / done) is a no-op — the arm is
    /// gated `!exited`. Resolving (fired OR the sender dropped when the pump
    /// ended `Ok`, i.e. normal EOF) disables the arm so it never spins.
    pub producer_failed: Option<tokio::sync::oneshot::Receiver<()>>,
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
    /// The **child exited during a Coordinator outage** and the host finalized locally (§15/§11.4).
    /// Per §15 a Coordinator going down does NOT stop a running instance — [`run_session`] enters
    /// **headless survival** (keeps `run_instance`'s hub/producer + child serving and retries
    /// registration on a timer) and only ends when the child itself exits. With no Coordinator to
    /// deliver a `FinalizeExited`, an EXITED-lingering instance has nothing to linger for (a
    /// disconnected viewer can no longer discover it), so the host finalizes (unlinks the runtime
    /// files, §11.4) and exits **cleanly** (the child ran to completion). The caller exits `0`.
    HeadlessExited,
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

/// Try to re-establish a dropped Coordinator connection (§5.5) with the **bounded** reconnect
/// budget and, on success, **re-assert the current status**. Returns `true` if reconnected,
/// `false` if the budget was exhausted or the reconnect was terminal (id re-taken / a protocol
/// fault) — the caller then enters §15 **headless survival** (a running child) or finalizes (an
/// already-EXITED one).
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
) -> bool {
    match conn.reconnect().await {
        Ok(()) => {
            if let Some(report) = last_report {
                // Best-effort: a failure here is caught by the next loop op → reconnect.
                let _ = conn
                    .status_update(instance_id.clone(), report.clone())
                    .await;
            }
            true
        }
        Err(_) => false,
    }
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
    // The §4.5 grace for an internally-initiated teardown (the producer-failed arm below):
    // the operator `Terminate` path has its own `grace_ms`, but a pump failure has no operator
    // input, so it uses the §14 config default (`config.kill_grace()`).
    let kill_grace = config.kill_grace;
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

    // §15 headless survival: `connected` tracks the Coordinator link. On a permanent disconnect of
    // a RUNNING child we do NOT stop — we flip `connected = false`, keep `run_instance`'s
    // hub/producer + child serving (they are separate tasks that run as long as `run_session` does
    // not return), and retry a SINGLE reconnect every `HEADLESS_RETRY_INTERVAL`; on success we
    // re-`Register` + re-assert the last status and resume. The host ends only when the child
    // exits (§11.4: no Coordinator ⇒ no EXITED-linger ⇒ finalize + clean exit).
    let mut connected = true;
    let mut headless_retry = tokio::time::interval(HEADLESS_RETRY_INTERVAL);
    headless_retry.set_missed_tick_behavior(MissedTickBehavior::Skip);

    // A connection op failed. Two cases:
    //   • the child is still RUNNING (§15) → enter headless survival IMMEDIATELY (don't block on
    //     the bounded reconnect budget, which would stall the child-watch for minutes); the retry
    //     timer re-dials + re-Registers, its first tick immediate so a momentary blip recovers at
    //     once. The host keeps serving until the child exits.
    //   • the child already EXITED (lingering) → try the bounded reconnect to keep the linger alive
    //     for a restarted Coordinator; on permanent failure there is nothing to linger for (§11.4)
    //     → finalize + clean exit.
    macro_rules! on_conn_lost {
        () => {{
            if exited {
                if !handle_disconnect(&mut conn, &id, &last_report).await {
                    finalize_session(session, true).await;
                    return SessionOutcome::HeadlessExited;
                }
            } else {
                if connected {
                    tracing::warn!(
                        instance = %id,
                        "Coordinator unreachable; entering headless survival (§15) — the child keeps running"
                    );
                    // Fire the first reconnect attempt AT ONCE (a brief blip recovers immediately);
                    // reset because the interval's schedule advanced while we were connected, so its
                    // next tick could otherwise be up to a full period away (Skip drops missed ticks).
                    headless_retry.reset_immediately();
                }
                connected = false;
            }
        }};
    }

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
            // connection is already gone (headless) we just leave.
            () = &mut shutdown => {
                if connected {
                    let exit_code = last_exit.as_ref().and_then(|o| o.exit_code);
                    let _ = conn.deregister(id.clone(), exit_code, "host shutdown".into()).await;
                }
                // A host leaving with its instance EXITED-lingering finalizes it (§5.5/§11.4) —
                // the files have no other owner. A still-RUNNING instance's files are left to the
                // M7 daemon (its child-on-shutdown policy decides).
                if exited {
                    finalize_session(session, true).await;
                }
                return SessionOutcome::Shutdown;
            }
            // Liveness heartbeat (§5.5) — connected only; continues while EXITED-lingering (§11.4).
            _ = heartbeat.tick(), if connected => {
                if conn.send_heartbeat(id.clone(), now_ms()).await.is_err() {
                    on_conn_lost!();
                }
            }
            // §15 headless reconnect retry — a SINGLE fast attempt per tick, only while headless.
            _ = headless_retry.tick(), if !connected => {
                match conn.reconnect_once().await {
                    Ok(()) => {
                        // Re-`Register`ed as Starting → re-assert the true current status (§8.4,
                        // for ANY state, not just EXITED — the engine is change-driven).
                        if let Some(report) = &last_report {
                            let _ = conn.status_update(id.clone(), report.clone()).await;
                        }
                        connected = true;
                        tracing::info!(
                            instance = %id,
                            "reconnected to the Coordinator after a headless outage (§15)"
                        );
                    }
                    Err(e) => {
                        // Any error keeps us headless — INCLUDING a terminal `Rejected` (the id was
                        // re-taken) or `Protocol`: §15 says a running instance ends only when the
                        // CHILD exits, so we never finalize/stop it here (that would defeat headless
                        // survival). A persistently-rejected id simply keeps failing until the child
                        // exits — a near-unreachable case (the reservation model prevents id reuse).
                        tracing::debug!(
                            instance = %id, error = %e,
                            "headless reconnect attempt failed; still serving the child"
                        );
                    }
                }
            }
            // A status-driver emission (M6/M7): retain it as `last_report` ALWAYS (so a reconnect
            // re-asserts the latest), and forward it as a StatusUpdate when connected. Gated once
            // EXITED; the channel closing (driver ended) just disables the arm.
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
                            // Retain BEFORE the send: a failed/withheld forward is replayed on
                            // reconnect (it is `last_report`), never silently lost.
                            last_report = Some(report.clone());
                            if connected && conn.status_update(id.clone(), report).await.is_err() {
                                on_conn_lost!();
                            }
                        }
                    }
                    None => wiring.emissions = None, // driver gone; stop polling
                }
            }
            // The child exited on its own → report EXITED, then linger (connected) or, with no
            // Coordinator, finalize + clean exit (§11.4). Disabled once EXITED (child reaped).
            reaped = wait_for_exit(&mut session.child), if !exited => {
                exited = true;
                wiring.announce_exit(&reaped);
                let report = exited_report(&reaped);
                last_report = Some(report.clone());
                last_exit = Some(reaped);
                if connected {
                    if conn.status_update(id.clone(), report).await.is_err() {
                        on_conn_lost!();
                    }
                    // else stay in the loop → EXITED-linger until `FinalizeExited` (§11.4).
                } else {
                    // §15/§11.4: the child ran to completion during a Coordinator outage — with no
                    // Coordinator to deliver a `FinalizeExited`, there is nothing to linger for →
                    // finalize (unlink the runtime files) + clean exit.
                    finalize_session(session, true).await;
                    return SessionOutcome::HeadlessExited;
                }
            }
            // The daemon's PTY pump failed with the child STILL ALIVE (M7): the pump is dead, so
            // the session is frozen + input-dead (the hub serves the stale grid) until someone
            // Kills it. The finalizer fires this signal ONLY on a genuine pump-wedged `Err` (the
            // pty_io Ok/Err taxonomy AIDEV-NOTE owns which errors are pump-wedged vs child-gone);
            // the child-gone signals are the pump's clean `Ok`/EOF path and never need a forced
            // teardown. Run the §4.5 teardown promptly — treated exactly like a `Terminate`:
            // SIGTERM the child's group, wait `kill_grace`, SIGKILL, reap for the authoritative
            // status, report EXITED, then either linger (connected, §11.4) or — headless —
            // self-finalize + clean exit (see the headless branch below). `announce_exit` flips
            // the exit-info watch, which unparks the daemon's finalizer to publish the terminal
            // grid + code (§6.2). Gated `!exited`: a signal arriving after the child already
            // exited (natural exit / operator Terminate / a prior firing) finds the arm disabled
            // — a no-op. The recv resolving EITHER way (fired `Ok`, OR the sender dropped when the
            // pump ended `Ok`, i.e. normal EOF) clears the receiver so the arm never spins.
            failed = async {
                match wiring.producer_failed.as_mut() {
                    Some(rx) => rx.await.is_ok(),
                    None => false,
                }
            }, if !exited && wiring.producer_failed.is_some() => {
                // AIDEV-NOTE(M7): this `= None` is load-bearing for the DROPPED-sender case — do
                // NOT remove. A tokio oneshot receiver PANICS when polled after it has completed
                // ("called after complete"), and the `async` block above only borrows the receiver
                // (`as_mut()`), never consuming it — so without this line the next loop iteration
                // re-polls the already-resolved receiver and the task panics. The FIRED case is
                // additionally covered by the arm's `!exited` precondition (a fire sets
                // `exited = true`, so the branch won't re-enter); but a DROPPED sender leaves
                // `exited` false, so `= None` is the ONLY thing that disables the arm there. That
                // dropped-case protection IS pinned: `a_dropped_producer_failed_sender_never_
                // triggers_a_teardown` drops the sender — with this line removed, the next poll
                // panics ("called after complete"), which the test observes (the panicking task
                // both drives EXITED and finishes the handle, failing its no-teardown asserts).
                wiring.producer_failed = None; // resolved (fired or dropped) — disable the arm
                if failed {
                    tracing::warn!(
                        instance = %id,
                        "PTY producer failed with the child still alive; running the §4.5 teardown"
                    );
                    let outcome = teardown::terminate(&mut session, kill_grace).await;
                    exited = true;
                    wiring.announce_exit(&outcome);
                    let report = exited_report(&outcome);
                    last_report = Some(report.clone());
                    last_exit = Some(outcome);
                    if connected {
                        if conn.status_update(id.clone(), report).await.is_err() {
                            on_conn_lost!();
                        }
                        // else stay in the loop → EXITED-linger until `FinalizeExited` (§11.4).
                    } else {
                        // AIDEV-NOTE(M7): producer-failure-while-headless follows the SAME policy
                        // as natural-exit-while-headless (checklist line 116, the arm above).
                        // §11.4's EXITED-linger is COORDINATOR-directed — the Coordinator owns the
                        // linger timer and issues `FinalizeExited`; with no Coordinator there is
                        // nobody to issue it, so the host self-finalizes (unlink the files) + exits
                        // cleanly. This is deliberate, not a gap: the spec has no
                        // exit-while-headless retention clause, so retaining an EXITED session
                        // across an outage (to re-offer it on reconnect) would be a SEPARATE design
                        // change, not this debt. The child ran to a (forced) completion; the caller
                        // exits cleanly.
                        finalize_session(session, true).await;
                        return SessionOutcome::HeadlessExited;
                    }
                }
            }
            // A Coordinator control push (or a dropped connection) — connected only.
            control = conn.next_control(), if connected => {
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
                    // A clean EOF or a transport/protocol error — the Coordinator went away.
                    Ok(None) | Err(_) => {
                        on_conn_lost!();
                    }
                }
            }
        }
    }
}
