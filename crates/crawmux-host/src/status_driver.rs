//! The async **status driver** (M7 line 115): the run-loop the whole M6 seam
//! (lines 106–111) was built for.
//!
//! One task per instance. It owns the [`InstanceStatusEngine`] and is its sole
//! caller: it drains the line-106 listener's `HookEvent` channel, arms one sleep
//! per engine deadline (settle / STARTING / WORKING-stall — all state-derived, so
//! a stale wake is a no-op poll), learns of the child's exit from the session
//! loop, and forwards every change-driven [`StatusEmission`] to the session loop,
//! which owns the `CoordinatorConn` and maps emissions onto
//! `HostToCoord::StatusUpdate` frames (§9.1).
//!
//! **Why emissions go through a channel instead of the driver writing to the
//! Coordinator itself:** the `CoordinatorConn` is a single stateful connection
//! owned by `session::run_session` (reconnect/backoff, control pushes, the
//! EXITED/linger lifecycle). Two writers would interleave frames; instead the
//! session loop gains one more select arm.
//!
//! **EXITED never flows through this driver (§4.5/HIGH-r8).** The session loop
//! reaps the child and sends the authoritative `EXITED` (+ exit code/reason)
//! itself. The driver is *told* about the exit (the `child_exited` watch) so it
//! can flip the engine terminal — from then on every late hook event is ignored
//! and every deadline accessor returns `None` — and the engine's own `(EXITED,
//! exited, None)` emission is deliberately **swallowed** here: the coded
//! `EXITED` has already been sent, so forwarding would only re-emit a redundant
//! terminal update (the Coordinator registry preserves an existing exit code
//! when a later update carries `None`, so this is about keeping `EXITED`
//! single-sourced per §4.5, not about clobbering — and the registry DOES
//! overwrite `status_summary`/`stall_hint` unconditionally, so a redundant
//! frame is not even guaranteed content-neutral). (The session loop
//! additionally stops forwarding emissions once it has reported `EXITED` —
//! defense in depth.)
//!
//! **Lifecycle.** The driver returns when `shutdown` resolves or when the
//! emission receiver is gone (the session is being torn down). A closed event
//! channel (the listener ended) does NOT end the driver: a pending settle window
//! must still mature into its withheld `IDLE`.
//!
//! **§13.** The driver logs nothing about event contents (the §8.6 drop
//! diagnostics live in `Attribution::admit`; the engine logs its own
//! diagnostics); it only moves values between the already-§13-audited seams.
//!
//! [`InstanceStatusEngine`]: crate::status_engine::InstanceStatusEngine
//! [`StatusEmission`]: crate::status_engine::StatusEmission

#![cfg(unix)]

use std::future::Future;
use std::time::Instant;

use tokio::sync::{mpsc, watch};

use crawmux_core::hook::HookEvent;

use crate::status_engine::{InstanceStatusEngine, StatusEmission};
use crate::viewer_hub::Exit;

/// Convert an engine deadline (`std::time::Instant`) into a tokio sleep target.
fn tokio_deadline(at: Instant) -> tokio::time::Instant {
    tokio::time::Instant::from_std(at)
}

/// Drive one instance's status engine until `shutdown` resolves (or the
/// emission receiver is dropped). See the module docs for the seam contract.
///
/// * `events` — the line-106 listener's decoded `HookEvent`s (the driver is the
///   channel's sole consumer; the engine gates them through §8.6 admission).
/// * `child_exited` — flipped to `Some(exit)` by the session loop once the
///   child is reaped (the loop itself reports the authoritative coded
///   `EXITED`; the payload is for the daemon's finalizer — the driver only
///   cares that it exists).
/// * `emissions` — change-driven wire triples for the session loop to forward
///   as `StatusUpdate`s (the initial `STARTING`/`UNKNOWN` emission included).
pub async fn drive_status(
    mut engine: InstanceStatusEngine,
    mut events: mpsc::Receiver<HookEvent>,
    mut child_exited: watch::Receiver<Option<Exit>>,
    emissions: mpsc::Sender<StatusEmission>,
    shutdown: impl Future<Output = ()>,
) {
    tokio::pin!(shutdown);

    // The initial STARTING/UNKNOWN (or degraded-posture) emission —
    // shutdown-prompt like every later send (symmetry; a fresh channel always
    // has capacity, so this is hygiene rather than a live hazard).
    if let Some(e) = engine.pending_emission() {
        tokio::select! {
            () = &mut shutdown => return,
            sent = emissions.send(e) => {
                if sent.is_err() {
                    return;
                }
            }
        }
    }
    // A session that was already reaped before the driver started (a fast-exit
    // child) must not wait for a watch edge.
    let mut exited = child_exited.borrow_and_update().is_some();
    if exited {
        // Terminal flip; the emission is deliberately swallowed (module docs).
        let _ = engine.on_process_exited();
    }
    let mut events_open = true;

    loop {
        // Deadlines are re-read every iteration: every accessor is
        // state-derived (never a stale Some), and any `on_*` call may cancel,
        // restart, or create a window.
        let settle_at = engine.settle_deadline();
        let starting_at = engine.starting_deadline();
        let stall_at = engine.stall_deadline();

        let forward = tokio::select! {
            // Biased + ordered ON PURPOSE: shutdown first; then the exit flag
            // and any QUEUED events BEFORE the deadline arms — an event that
            // arrived (in real time) before a window elapsed must cancel it,
            // even when the driver resumes an iteration late (e.g. after a
            // blocked emission send) and finds both arms ready. An unbiased
            // poll could fire the elapsed settle sleep ahead of the queued
            // canceling event and emit exactly the false IDLE the §8.2 window
            // exists to withhold. Hook events are low-rate, so events-before-
            // timers cannot starve the deadline arms (deadlines are re-read
            // every iteration).
            biased;

            () = &mut shutdown => return,

            // The session loop reaped the child: flip the engine terminal and
            // swallow its code-less EXITED emission (module docs).
            changed = child_exited.changed(), if !exited => {
                match changed {
                    Ok(()) => {
                        if child_exited.borrow_and_update().is_some() {
                            exited = true;
                            let _ = engine.on_process_exited();
                        }
                        None
                    }
                    // The sender is gone: the session loop has ended; nothing
                    // can consume emissions much longer, but a pending settle
                    // may still matter until `shutdown` — keep running without
                    // this arm.
                    Err(_) => {
                        exited = true;
                        None
                    }
                }
            }

            // A decoded hook event (already peer-cred-gated at accept, §9.4).
            maybe_ev = events.recv(), if events_open => {
                match maybe_ev {
                    Some(ev) => engine.on_event(&ev, Instant::now()),
                    None => {
                        // Listener ended; deadlines may still mature.
                        events_open = false;
                        None
                    }
                }
            }

            // The §8.2 settle window: the withheld IDLE emit.
            () = tokio::time::sleep_until(tokio_deadline(settle_at.unwrap_or_else(Instant::now))),
                if settle_at.is_some() =>
            {
                engine.on_settle_elapsed(Instant::now())
            }

            // The §8.1 STARTING->UNKNOWN flip (+ hooks-not-firing diagnostic).
            () = tokio::time::sleep_until(tokio_deadline(starting_at.unwrap_or_else(Instant::now))),
                if starting_at.is_some() =>
            {
                engine.on_starting_elapsed(Instant::now())
            }

            // The §8.2 WORKING-stall backstop.
            () = tokio::time::sleep_until(tokio_deadline(stall_at.unwrap_or_else(Instant::now))),
                if stall_at.is_some() =>
            {
                engine.on_stall_elapsed(Instant::now())
            }
        };

        if let Some(e) = forward {
            // Stay shutdown-prompt even while the emission channel is full.
            tokio::select! {
                () = &mut shutdown => return,
                sent = emissions.send(e) => {
                    if sent.is_err() {
                        // The session loop is gone; nothing left to report to.
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use crawmux_core::hook::StatusToken;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{Status, StatusSummary};
    use crawmux_core::wire::StallHint;

    use crate::status_engine::EngineParams;

    const TOKEN: &str = "the-live-spawn-token";
    const UUID: &str = "11111111-2222-3333-4444-555555555555";

    // Small real-time windows: every M6 window is an injectable Duration, which
    // is exactly what makes the driver testable without tokio test-util. The
    // assertions use generous receive timeouts so scheduler jitter cannot flake.
    const SETTLE: Duration = Duration::from_millis(40);
    const STARTING: Duration = Duration::from_millis(60);
    const STALL: Duration = Duration::from_millis(80);
    const RECV: Duration = Duration::from_secs(5);

    fn id() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    /// Arm ONLY the window(s) a test exercises: the shared 60/80ms
    /// STARTING/stall deadlines otherwise race every other test's timeline on
    /// a loaded machine (a demonstrated flake, not a hypothetical).
    fn engine_with(starting: Option<Duration>, stall: Option<Duration>) -> InstanceStatusEngine {
        InstanceStatusEngine::new(EngineParams {
            instance: id(),
            status_token: Some(StatusToken::new(TOKEN)),
            expected_session_id: Some(UUID.to_string()),
            settle: SETTLE,
            starting_timeout: starting,
            spawned_at: Instant::now(),
            working_stall: stall,
        })
    }

    /// The no-timer default: only the settle window (armed by a turn end) can
    /// ever fire.
    fn engine() -> InstanceStatusEngine {
        engine_with(None, None)
    }

    fn event(name: &str) -> HookEvent {
        HookEvent {
            instance_id: id(),
            token: StatusToken::new(TOKEN),
            session_id: Some(UUID.to_string()),
            event_name: name.to_string(),
            subtype: None,
            detail: None,
            ts: 0,
            tool_name: None,
        }
    }

    struct Harness {
        events: mpsc::Sender<HookEvent>,
        exited: watch::Sender<Option<Exit>>,
        emissions: mpsc::Receiver<StatusEmission>,
        stop: Option<tokio::sync::oneshot::Sender<()>>,
        task: tokio::task::JoinHandle<()>,
    }

    fn spawn_driver(engine: InstanceStatusEngine) -> Harness {
        let (events_tx, events_rx) = mpsc::channel(16);
        let (exited_tx, exited_rx) = watch::channel(None);
        let (emissions_tx, emissions_rx) = mpsc::channel(16);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(drive_status(
            engine,
            events_rx,
            exited_rx,
            emissions_tx,
            async move {
                let _ = stop_rx.await;
            },
        ));
        Harness {
            events: events_tx,
            exited: exited_tx,
            emissions: emissions_rx,
            stop: Some(stop_tx),
            task,
        }
    }

    async fn recv(h: &mut Harness) -> StatusEmission {
        tokio::time::timeout(RECV, h.emissions.recv())
            .await
            .expect("an emission within the deadline")
            .expect("the driver is still running")
    }

    /// Assert nothing is emitted for `quiet` (used to prove suppression).
    async fn assert_quiet(h: &mut Harness, quiet: Duration) {
        let r = tokio::time::timeout(quiet, h.emissions.recv()).await;
        assert!(r.is_err(), "expected silence, got {r:?}");
    }

    async fn stop(mut h: Harness) {
        if let Some(s) = h.stop.take() {
            let _ = s.send(());
        }
        tokio::time::timeout(RECV, h.task).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn forwards_the_initial_emission_and_event_driven_changes() {
        let mut h = spawn_driver(engine());
        assert_eq!(recv(&mut h).await.status, Status::Starting);

        h.events.send(event("SessionStart")).await.unwrap();
        assert_eq!(recv(&mut h).await.status, Status::Idle);

        h.events.send(event("UserPromptSubmit")).await.unwrap();
        assert_eq!(recv(&mut h).await.status, Status::Working);

        // A no-change event is deduped by the engine: nothing arrives.
        h.events.send(event("PreToolUse")).await.unwrap();
        assert_quiet(&mut h, Duration::from_millis(30)).await;
        stop(h).await;
    }

    #[tokio::test]
    async fn the_settle_window_matures_into_the_withheld_idle_by_itself() {
        let mut h = spawn_driver(engine());
        let _ = recv(&mut h).await; // Starting
        h.events.send(event("UserPromptSubmit")).await.unwrap();
        let _ = recv(&mut h).await; // Working

        // Stop is wire-invisible (provisional WORKING) — then the driver's own
        // settle sleep must produce the IDLE with no further input.
        h.events.send(event("Stop")).await.unwrap();
        let e = recv(&mut h).await;
        assert_eq!(e.status, Status::Idle);
        assert_eq!(e.summary, StatusSummary::Idle);
        stop(h).await;
    }

    #[tokio::test]
    async fn a_pending_settle_matures_even_after_the_event_channel_closes() {
        let mut h = spawn_driver(engine());
        let _ = recv(&mut h).await;
        h.events.send(event("UserPromptSubmit")).await.unwrap();
        let _ = recv(&mut h).await;
        h.events.send(event("Stop")).await.unwrap();

        // The listener goes away (drop the sender) BEFORE the window matures.
        let Harness {
            events,
            exited,
            mut emissions,
            stop: stop_tx,
            task,
        } = h;
        drop(events);
        let e = tokio::time::timeout(RECV, emissions.recv())
            .await
            .expect("deadline")
            .expect("running");
        assert_eq!(e.status, Status::Idle, "settle survived the closed channel");

        drop(exited);
        if let Some(s) = stop_tx {
            let _ = s.send(());
        }
        tokio::time::timeout(RECV, task).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn the_starting_deadline_fires_the_hooks_silent_diagnostic() {
        let mut h = spawn_driver(engine_with(Some(STARTING), None));
        let _ = recv(&mut h).await; // Starting

        // No events at all: the driver's own STARTING sleep must produce the
        // degraded diagnostic.
        let e = recv(&mut h).await;
        assert_eq!(e.status, Status::Unknown);
        assert_eq!(e.summary, StatusSummary::HooksDegraded);
        assert_eq!(e.stall_hint, Some(StallHint::Degraded));
        stop(h).await;
    }

    #[tokio::test]
    async fn the_stall_backstop_fires_and_recovers() {
        let mut h = spawn_driver(engine_with(None, Some(STALL)));
        let _ = recv(&mut h).await;
        h.events.send(event("UserPromptSubmit")).await.unwrap();
        let _ = recv(&mut h).await; // Working

        // Quiet past the stall window: the driver's own sleep fires it.
        let e = recv(&mut h).await;
        assert_eq!(e.summary, StatusSummary::Stalled);
        assert_eq!(e.stall_hint, Some(StallHint::Stalled));

        // Activity recovers it visibly.
        h.events.send(event("PostToolUse")).await.unwrap();
        let e = recv(&mut h).await;
        assert_eq!(e.summary, StatusSummary::Working);
        assert_eq!(e.stall_hint, None);
        stop(h).await;
    }

    #[tokio::test]
    async fn the_child_exit_signal_is_terminal_and_its_emission_is_swallowed() {
        let mut h = spawn_driver(engine());
        let _ = recv(&mut h).await;
        h.events.send(event("UserPromptSubmit")).await.unwrap();
        let _ = recv(&mut h).await;

        // The session loop reaped the child (and reports the coded EXITED
        // itself): the driver must NOT forward the engine's code-less EXITED.
        h.exited.send(Some(Exit { code: Some(0) })).unwrap();
        assert_quiet(&mut h, Duration::from_millis(50)).await;

        // Late hook events after the exit change nothing.
        h.events.send(event("SessionStart")).await.unwrap();
        h.events.send(event("Notification")).await.unwrap();
        assert_quiet(&mut h, Duration::from_millis(50)).await;
        stop(h).await;
    }

    #[tokio::test]
    async fn a_child_already_exited_at_start_is_terminal_from_the_first_iteration() {
        let (events_tx, events_rx) = mpsc::channel(16);
        let (exited_tx, exited_rx) = watch::channel(Some(Exit { code: Some(0) })); // reaped before start
        let (emissions_tx, mut emissions_rx) = mpsc::channel(16);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(drive_status(
            engine_with(Some(STARTING), None),
            events_rx,
            exited_rx,
            emissions_tx,
            async move {
                let _ = stop_rx.await;
            },
        ));

        // The initial posture emission still arrives (the session loop gates
        // forwarding after its own EXITED report)…
        let first = tokio::time::timeout(RECV, emissions_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.status, Status::Starting);
        // …but nothing else: no STARTING flip (the engine is terminal), no
        // hook-driven states.
        events_tx.send(event("SessionStart")).await.unwrap();
        let r =
            tokio::time::timeout(STARTING + Duration::from_millis(60), emissions_rx.recv()).await;
        assert!(r.is_err(), "terminal engine must stay silent, got {r:?}");

        let _ = stop_tx.send(());
        tokio::time::timeout(RECV, task).await.unwrap().unwrap();
        drop(events_tx);
        drop(exited_tx);
    }

    #[tokio::test]
    async fn a_dropped_emission_receiver_ends_the_driver() {
        let (events_tx, events_rx) = mpsc::channel(16);
        let (_exited_tx, exited_rx) = watch::channel(None);
        let (emissions_tx, emissions_rx) = mpsc::channel(16);
        let task = tokio::spawn(drive_status(
            engine(),
            events_rx,
            exited_rx,
            emissions_tx,
            std::future::pending::<()>(),
        ));
        drop(emissions_rx);
        // The next send attempt (the initial emission) fails -> the driver ends
        // even though shutdown never resolves.
        tokio::time::timeout(RECV, task).await.unwrap().unwrap();
        drop(events_tx);
    }

    #[tokio::test]
    async fn shutdown_ends_the_driver_promptly() {
        let h = spawn_driver(engine());
        stop(h).await;
    }

    /// W14: the two disable guards (`events_open`, the watch-Err `exited`
    /// flip) keep the loop from hot-spinning once both channels are gone. The
    /// shutdown future is polled once per iteration, so its poll count bounds
    /// the loop rate.
    #[tokio::test]
    async fn closed_channels_do_not_hot_spin_the_driver() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let polls = Arc::new(AtomicUsize::new(0));
        let (events_tx, events_rx) = mpsc::channel::<HookEvent>(16);
        let (exited_tx, exited_rx) = watch::channel(None);
        let (emissions_tx, mut emissions_rx) = mpsc::channel(16);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let counted = {
            let polls = polls.clone();
            let mut stop_rx = stop_rx;
            std::future::poll_fn(move |cx| {
                polls.fetch_add(1, Ordering::Relaxed);
                std::pin::Pin::new(&mut stop_rx).poll(cx).map(|_| ())
            })
        };
        let task = tokio::spawn(drive_status(
            engine(),
            events_rx,
            exited_rx,
            emissions_tx,
            counted,
        ));
        let _ = emissions_rx.recv().await; // the initial Starting emission

        // Close BOTH inputs, then let the driver idle in real time.
        drop(events_tx);
        drop(exited_tx);
        tokio::time::sleep(Duration::from_millis(100)).await;

        let n = polls.load(Ordering::Relaxed);
        assert!(n < 50, "the driver hot-spun: {n} shutdown polls in 100ms");

        let _ = stop_tx.send(());
        tokio::time::timeout(RECV, task).await.unwrap().unwrap();
    }
}
