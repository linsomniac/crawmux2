//! The **per-instance daemon runtime assembly** (M7 line 115, slice 15a-3):
//! everything a launched session runs concurrently, composed around
//! [`run_session`] as the single terminal authority.
//!
//! [`run_instance`] wires, per the seams built at M5–M7:
//!
//! ```text
//!   PTY master ──▶ producer (PtyIo + VtEngine) ──▶ ScreenWatch ──▶ ViewerHub ──▶ viewers
//!        ▲                                                            │
//!        └── PtyCommand/ResizeWatch  ◀──── HubControl ◀───────────────┘
//!
//!   status socket ──▶ serve_status ──▶ HookEvent mpsc ──▶ drive_status ──▶ emissions
//!                                                              ▲               │
//!                                            exit-info watch ──┘               ▼
//!   child reap ──▶ run_session (heartbeat/control/linger) ◀── emissions arm ──▶ Coordinator
//! ```
//!
//! **Threading (why the backend gets its own OS thread).** The runtime-default
//! VT backend is `libghostty-vt`, whose handle is a `NonNull` FFI object with a
//! thread-affine Zig allocator/callbacks — it is `!Send`, and moving it between
//! threads is unsound, not merely disallowed. A multi-thread tokio runtime may
//! migrate a task across worker threads at any await point, so the sole backend
//! owner (the PTY pump + the final-grid publish) runs on a **dedicated OS thread
//! with its own current-thread runtime**, where the backend never migrates.
//! Everything else (hub / status listener / driver / session loop) runs on the
//! caller's runtime and bridges to that thread over `Send` channels only; the
//! backend type never appears in [`run_instance`]'s own future (it is built by a
//! `Send` factory closure ON the dedicated thread), so `run_instance` stays
//! spawnable on any runtime.
//!
//! **Lifecycle.** `run_session`'s return is THE terminal event (`FinalizeExited`
//! / shutdown / permanent disconnect): the runtime then cancels every sibling
//! task (`JoinSet::shutdown`) and signals the backend thread to wind down (the
//! `done` watch) before joining it. The producer finishing FIRST is *not*
//! terminal: the child exiting ends the pump at master EOF while `run_session`
//! reaps, reports the coded `EXITED`, and lingers (§11.4) — the hub keeps
//! serving the final grid read-only (§6.2). The **finalizer** (on the backend
//! thread) pairs the pump's final backend with the reap's exit info and
//! publishes the terminal [`ScreenState`] through a clone of the screen watch
//! (grid + code atomic).
//!
//! **The producer `Err` path** (outbound overflow / write error): the backend is
//! lost with the pump, so the finalizer synthesizes the terminal state from the
//! watch's LAST value instead — the AIDEV-NOTE(M7 15a-3) obligation in
//! `producer.rs`, honored here. The pump error is logged the instant it happens
//! (before the reap wait). Crucially, a pump `Err` can leave the CHILD STILL ALIVE
//! (a frozen, input-dead session), so the finalizer also **fires a producer-failed
//! signal** into `run_session` (before parking on the reap): the loop treats it
//! like a `Terminate` and runs the §4.5 teardown promptly, whose reap is what then
//! unparks this finalizer to publish. The `Ok`/EOF path drops the signal without
//! firing, so a normal child exit never triggers a teardown.
//!
//! **Ordering at startup.** The engine's `spawned_at`/posture is fixed before
//! any task runs, and the hub is not started until the backend thread has
//! constructed the backend and handed back the screen reader (its initial
//! snapshot already on the watch), so the STARTING deadline measures from the
//! spawn and the hub never sees a placeholder grid.
//!
//! [`run_session`]: crate::session::run_session

#![cfg(unix)]

use std::future::Future;
use std::io;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crawmux_core::config::Config;
use crawmux_core::ids::InstanceId;
use crawmux_vt::VtBackend;

use crate::coord_client::CoordinatorConn;
use crate::input_encoder::EncodeOptions;
use crate::producer::{control_channel, produce_screen, publish_final, screen_channel};
use crate::pty_io::{PtyIo, ResizeWatch};
use crate::session::{run_session, SessionConfig, SessionOutcome, SessionWiring};
use crate::status_driver::drive_status;
use crate::status_engine::{EngineParams, InstanceStatusEngine};
use crate::status_listener::serve_status;
use crate::supervisor::RunningSession;
use crate::viewer_hub::{Exit, HubCommand, ScreenState, ViewerHub};

/// Bounded channel sizes. The hub input buffer matches the M5 test convention;
/// hook events burst (async reporters) so their buffer is deeper — the listener
/// send is deadline-bounded, so a wedged driver degrades to dropped frames at
/// the listener, never an unbounded queue.
const HUB_INPUT_BUFFER: usize = 64;
const HOOK_EVENT_BUFFER: usize = 256;
const EMISSION_BUFFER: usize = 64;

/// The screen watch's reader half (what the hub consumes).
type ScreenReader = watch::Receiver<Arc<ScreenState>>;

/// A watch-backed shutdown signal for the sibling tasks + the backend thread
/// (resolves when [`run_instance`]'s terminal event fires or the sender drops).
async fn shutdown_signal(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

/// Fire the producer-failed signal iff the pump ended with an `Err` (§4.5): on `Err`
/// (child potentially still alive — pty_io Ok/Err taxonomy) `send` tells `run_session`
/// to run the teardown; on `Ok` (master EOF — the child already exited) the sender is
/// DROPPED so `run_session`'s recv resolves to a dropped-sender `Err` and disables its
/// arm without a teardown. Factored out so the fire-vs-drop decision is unit-pinnable
/// (a normal EOF must NEVER be signalled as a failure).
fn signal_producer_failed(tx: oneshot::Sender<()>, pump_errored: bool) {
    if pump_errored {
        // Best-effort: if run_session already returned (daemon teardown), its receiver
        // is gone and this is a silent no-op.
        let _ = tx.send(());
    }
    // Else: drop `tx` (return) — the Ok/EOF path never signals a teardown.
}

/// Errors assembling the runtime (before it serves).
#[derive(Debug)]
pub enum RuntimeError {
    /// The PTY master or a listener was already taken from the
    /// [`RunningSession`] — `run_instance` owns that split and is single-use.
    SessionAlreadySplit,
    /// The dedicated backend thread died before handing back the screen reader
    /// (a panic constructing the backend / the PTY pump).
    BackendThreadDied,
    /// Converting a listener / the master / the backend into the runtime failed
    /// (also carries a backend-construction failure surfaced from its thread).
    Io(io::Error),
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SessionAlreadySplit => write!(f, "the session's I/O handles were already taken"),
            Self::BackendThreadDied => write!(f, "the backend thread died during startup"),
            Self::Io(e) => write!(f, "runtime assembly I/O: {e}"),
        }
    }
}

impl std::error::Error for RuntimeError {}

impl From<io::Error> for RuntimeError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Run one launched instance to its terminal [`SessionOutcome`]. `make_backend`
/// constructs the (cap-resolved, correctly-sized) VT backend ON the dedicated
/// backend thread — it is a `Send` factory precisely so the `!Send` backend
/// never crosses a thread boundary (see the module docs). `config` is the §14
/// config the windows/caps come from; `spawned_at` is the launch instant (the
/// STARTING-deadline base).
pub async fn run_instance<B, F>(
    conn: CoordinatorConn,
    mut session: RunningSession,
    make_backend: F,
    config: Config,
    encode_opts: EncodeOptions,
    spawned_at: Instant,
    shutdown: impl Future<Output = ()>,
) -> Result<SessionOutcome, RuntimeError>
where
    B: VtBackend + 'static,
    F: FnOnce() -> io::Result<B> + Send + 'static,
{
    // --- split the session's I/O handles from its lifecycle -----------------
    let master = session
        .take_master()
        .ok_or(RuntimeError::SessionAlreadySplit)?;
    let instance_listener = session
        .take_instance_listener()
        .ok_or(RuntimeError::SessionAlreadySplit)?;
    let status_listener = session.take_status_listener();

    let instance_id = session.instance_id.clone();
    let engine = InstanceStatusEngine::new(EngineParams {
        instance: instance_id.clone(),
        status_token: session.status_token.clone(),
        expected_session_id: session.expected_session_id.clone(),
        settle: config.pending_idle_settle(),
        starting_timeout: config.starting_timeout_claude(),
        spawned_at,
        working_stall: config.working_stall(),
    });

    // --- channels (all Send; they bridge to the dedicated backend thread) ----
    let (hub_control, input_rx, resize_rx) = control_channel(HUB_INPUT_BUFFER);
    let (hook_tx, hook_rx) = mpsc::channel(HOOK_EVENT_BUFFER);
    let (emissions_tx, emissions_rx) = mpsc::channel(EMISSION_BUFFER);
    let (exit_tx, exit_rx) = watch::channel(None::<Exit>);
    let (done_tx, done_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = oneshot::channel::<Result<ScreenReader, RuntimeError>>();
    // The producer-failed signal (§4.5): the pump finalizer fires this if `produce_screen`
    // returns Err while the child is still alive, so `run_session` runs the teardown promptly
    // instead of the session freezing (see the finalizer + `SessionWiring::producer_failed`).
    let (producer_failed_tx, producer_failed_rx) = oneshot::channel::<()>();

    // --- the backend + PTY pump + the §6.2 finalizer, on a dedicated thread --
    let backend_thread = std::thread::Builder::new()
        .name(format!("crawmux-pty-{instance_id}"))
        .spawn({
            let instance_id = instance_id.clone();
            let exit_rx = exit_rx.clone();
            let done_rx = done_rx.clone();
            move || {
                backend_thread_main(BackendThread {
                    master,
                    make_backend,
                    input_rx,
                    resize_rx,
                    exit_rx,
                    done_rx,
                    encode_opts,
                    instance_id,
                    ready_tx,
                    producer_failed_tx,
                });
            }
        })
        .map_err(RuntimeError::Io)?;

    // The hub cannot start until the backend exists (its initial snapshot must
    // be on the watch first). A construction failure surfaces here.
    let screen_rx = match ready_rx.await {
        Ok(Ok(rx)) => rx,
        Ok(Err(e)) => {
            let _ = backend_thread.join();
            return Err(e);
        }
        Err(_) => {
            let _ = backend_thread.join();
            return Err(RuntimeError::BackendThreadDied);
        }
    };

    // --- async listeners (caller's runtime) ----------------------------------
    instance_listener.set_nonblocking(true)?;
    let instance_listener = tokio::net::UnixListener::from_std(instance_listener)?;
    let status_listener = match status_listener {
        Some(l) => {
            l.set_nonblocking(true)?;
            Some(tokio::net::UnixListener::from_std(l)?)
        }
        None => None,
    };

    let mut tasks = JoinSet::new();

    // The viewer fan-out (§6/§7): accept loop + per-viewer tasks.
    let hub = Arc::new(ViewerHub::new(
        config.clone(),
        screen_rx,
        hub_control,
        std::process::id(),
    ));
    {
        let hub = Arc::clone(&hub);
        let stop = shutdown_signal(done_rx.clone());
        tasks.spawn(async move { hub.serve(instance_listener, stop).await });
    }

    // The §9.4 STATUS listener (Claude only). A generic spawn has no status
    // socket: dropping `hook_tx` closes the driver's event channel immediately
    // (the driver keeps servicing deadlines regardless).
    if let Some(listener) = status_listener {
        let stop = shutdown_signal(done_rx.clone());
        tasks.spawn(async move { serve_status(listener, hook_tx, stop).await });
    } else {
        drop(hook_tx);
    }

    // The M6 status seam's run-loop.
    {
        let stop = shutdown_signal(done_rx.clone());
        tasks.spawn(drive_status(engine, hook_rx, exit_rx, emissions_tx, stop));
    }

    // The terminal authority: heartbeat/control/linger/reap (§4.2/§11.4).
    let outcome = run_session(
        conn,
        session,
        SessionConfig {
            heartbeat: config.heartbeat(),
            kill_grace: config.kill_grace(),
        },
        SessionWiring {
            emissions: Some(emissions_rx),
            exit_info: Some(exit_tx),
            producer_failed: Some(producer_failed_rx),
        },
        shutdown,
    )
    .await;

    // Terminal: stop every sibling task, then wind the backend thread down (the
    // `done` watch releases its pump-vs-shutdown select) and join it.
    let _ = done_tx.send(true);
    tasks.shutdown().await;
    let _ = tokio::task::spawn_blocking(move || backend_thread.join()).await;
    Ok(outcome)
}

/// The owned inputs of the dedicated backend thread (grouped to keep the thread
/// entry point under the argument-count lint without a scatter of positionals).
struct BackendThread<F> {
    master: OwnedFd,
    make_backend: F,
    input_rx: mpsc::Receiver<HubCommand>,
    resize_rx: ResizeWatch,
    exit_rx: watch::Receiver<Option<Exit>>,
    done_rx: watch::Receiver<bool>,
    encode_opts: EncodeOptions,
    instance_id: InstanceId,
    ready_tx: oneshot::Sender<Result<ScreenReader, RuntimeError>>,
    /// Fired by the finalizer if `produce_screen` returns Err with the child still
    /// alive — wired into `run_session`'s producer-failed arm (§4.5 teardown).
    producer_failed_tx: oneshot::Sender<()>,
}

/// The dedicated backend thread's body: build a current-thread runtime,
/// construct the `!Send` backend HERE (so it never migrates), hand the screen
/// reader back to the assembly, then run the PTY pump + the §6.2 finalizer,
/// racing the daemon-teardown signal.
fn backend_thread_main<B, F>(t: BackendThread<F>)
where
    B: VtBackend + 'static,
    F: FnOnce() -> io::Result<B>,
{
    let BackendThread {
        master,
        make_backend,
        input_rx,
        resize_rx,
        mut exit_rx,
        done_rx,
        encode_opts,
        instance_id,
        ready_tx,
        producer_failed_tx,
    } = t;

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            let _ = ready_tx.send(Err(RuntimeError::Io(e)));
            return;
        }
    };

    rt.block_on(async move {
        let mut backend = match make_backend() {
            Ok(b) => b,
            Err(e) => {
                let _ = ready_tx.send(Err(RuntimeError::Io(e)));
                return;
            }
        };
        // The initial snapshot goes on the watch before the reader is handed
        // back, so the hub's first observation is the real (blank) grid.
        let (screen_tx, screen_rx) = screen_channel(&mut backend);
        let final_tx = screen_tx.clone();
        let io = match PtyIo::new(master, backend) {
            Ok(io) => io,
            Err(e) => {
                let _ = ready_tx.send(Err(RuntimeError::Io(e)));
                return;
            }
        };
        if ready_tx.send(Ok(screen_rx)).is_err() {
            return; // the assembly aborted before we were ready — nothing to do
        }

        // The pump + finalizer, racing the daemon-teardown signal so a SIGTERM
        // with a still-live child (§5.5) drops the pump promptly.
        let pump = async move {
            let result = produce_screen(io, input_rx, resize_rx, screen_tx, encode_opts).await;
            // Log a pump error the INSTANT it happens (before the reap wait), so
            // a failure with a still-live child is not silent until it exits.
            if let Err(e) = &result {
                tracing::warn!(instance = %instance_id, error = %e, "PTY pump ended with an error");
            }
            // AIDEV-NOTE(M7): a pump `Err` means the child is potentially STILL ALIVE
            // (the pty_io Ok/Err taxonomy AIDEV-NOTE has the full table; `Err` is
            // pump-wedged, not child-gone). The pump is now dead, so without
            // intervention the session would be frozen + input-dead (the hub serves the
            // stale grid) and this finalizer would park below on the reap wait until an
            // operator Kills it. So we FIRE the producer-failed signal NOW (before
            // parking): `run_session`'s select treats it like a `Terminate` and runs the
            // §4.5 teardown, whose reap flips the exit-info watch and unparks the loop
            // below to publish the terminal ScreenState. Ordering is safe: we signal
            // BEFORE parking, and the teardown we trigger is exactly what produces the
            // reap we then park on. On the `Ok` path we do NOT fire (the drop disables
            // run_session's arm), so normal EOF never triggers a teardown. This honors
            // pty_io's "run errors -> Supervisor tears the session down" contract.
            signal_producer_failed(producer_failed_tx, result.is_err());
            // Wait for the authoritative reap info, then publish the terminal
            // ScreenState exactly once (grid + code atomic, §6.2).
            let exit = loop {
                if let Some(exit) = *exit_rx.borrow_and_update() {
                    break Some(exit);
                }
                if exit_rx.changed().await.is_err() {
                    break None; // run_session gone without reaping (daemon teardown)
                }
            };
            match (result, exit) {
                (Ok(mut outcome), Some(exit)) => {
                    publish_final(&final_tx, &mut outcome.backend, exit)
                }
                (Err(_), Some(exit)) => {
                    // The backend died with the pump: synthesize the terminal
                    // state from the last published grid (producer.rs contract).
                    let last = final_tx.borrow().clone();
                    final_tx.send_replace(Arc::new(ScreenState {
                        snapshot: Arc::clone(&last.snapshot),
                        bell: last.bell,
                        exited: Some(exit),
                    }));
                }
                (_, None) => {} // daemon teardown: nothing to publish
            }
        };

        tokio::select! {
            () = pump => {}
            () = shutdown_signal(done_rx) => {}
        }
    });
}

#[cfg(test)]
mod tests {
    use super::signal_producer_failed;
    use tokio::sync::oneshot;

    // MUTATION PIN for the finalizer's fire-vs-drop decision (§4.5). The pump's Ok/EOF
    // path (child already exited) must NEVER be signalled as a producer failure — only a
    // pump `Err` (child potentially still alive) fires the teardown. The full end-to-end
    // trigger lives in tests/host_runtime.rs; this pins the pure decision so a regression
    // that fires on Ok (or drops on Err) is caught even where the pump only EOFs post-reap.

    #[tokio::test]
    async fn a_pump_error_fires_the_producer_failed_signal() {
        let (tx, rx) = oneshot::channel::<()>();
        signal_producer_failed(tx, true); // pump_errored = true
        assert!(rx.await.is_ok(), "an Err pump must fire the signal");
    }

    #[tokio::test]
    async fn a_clean_pump_eof_drops_the_signal_without_firing() {
        let (tx, rx) = oneshot::channel::<()>();
        signal_producer_failed(tx, false); // pump_errored = false → Ok/EOF path
                                           // The sender was dropped WITHOUT sending: recv resolves to a dropped-sender Err,
                                           // which run_session treats as "no failure" (disable the arm). Fire-on-Ok mutation
                                           // would make this an Ok and fail the pin.
        assert!(
            rx.await.is_err(),
            "a clean EOF must NOT fire — the sender is dropped"
        );
    }
}
