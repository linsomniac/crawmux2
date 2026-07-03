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
//! **Lifecycle.** `run_session`'s return is THE terminal event (`FinalizeExited`
//! / shutdown / permanent disconnect): the runtime then cancels every sibling
//! task (`JoinSet::shutdown` — aborting the producer mid-pump is fine, the
//! daemon is exiting). The producer finishing FIRST is *not* terminal: the
//! child exiting ends the pump at master EOF while `run_session` reaps, reports
//! the coded `EXITED`, and lingers (§11.4) — the hub keeps serving the final
//! grid read-only (§6.2). The **finalizer** task pairs the pump's final backend
//! with the reap's exit info and publishes the terminal [`ScreenState`] through
//! a clone of the screen watch (grid + code atomic).
//!
//! **The producer `Err` path** (outbound overflow / write error): the backend
//! is lost with the pump, so the finalizer synthesizes the terminal state from
//! the watch's LAST value instead — the AIDEV-NOTE(M7 15a-3) obligation in
//! `producer.rs`, honored here.
//!
//! **Ordering at startup.** The engine's `spawned_at`/posture and the screen
//! watch's initial snapshot are taken before any task runs, so the STARTING
//! deadline measures from (just after) the spawn and the hub never sees a
//! placeholder grid.
//!
//! [`run_session`]: crate::session::run_session

#![cfg(unix)]

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

use crawmux_core::config::Config;
use crawmux_vt::VtBackend;

use crate::coord_client::CoordinatorConn;
use crate::input_encoder::EncodeOptions;
use crate::producer::{control_channel, produce_screen, publish_final, screen_channel};
use crate::pty_io::PtyIo;
use crate::session::{run_session, SessionConfig, SessionOutcome, SessionWiring};
use crate::status_driver::drive_status;
use crate::status_engine::{EngineParams, InstanceStatusEngine};
use crate::status_listener::serve_status;
use crate::supervisor::RunningSession;
use crate::viewer_hub::{Exit, ScreenState, ViewerHub};

/// Bounded channel sizes. The hub input buffer matches the M5 test convention;
/// hook events burst (async reporters) so their buffer is deeper — the listener
/// send is deadline-bounded, so a wedged driver degrades to dropped frames at
/// the listener, never an unbounded queue.
const HUB_INPUT_BUFFER: usize = 64;
const HOOK_EVENT_BUFFER: usize = 256;
const EMISSION_BUFFER: usize = 64;

/// A watch-backed shutdown signal for the sibling tasks (resolves when
/// [`run_instance`]'s terminal event fires or the sender is dropped).
fn shutdown_signal(mut rx: watch::Receiver<bool>) -> impl Future<Output = ()> {
    async move {
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

/// Errors assembling the runtime (before it runs).
#[derive(Debug)]
pub enum RuntimeError {
    /// The PTY master or the instance listener was already taken from the
    /// [`RunningSession`] — `run_instance` owns that split and is single-use.
    SessionAlreadySplit,
    /// Converting a listener / the master into the async runtime failed.
    Io(io::Error),
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SessionAlreadySplit => write!(f, "the session's I/O handles were already taken"),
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

/// Run one launched instance to its terminal [`SessionOutcome`]. `backend` must
/// be constructed at the session's (cap-resolved) initial size; `config` is the
/// §14 config the windows/caps are read from; `spawned_at` is the launch
/// instant (the STARTING-deadline base).
pub async fn run_instance<B: VtBackend + Send + 'static>(
    conn: CoordinatorConn,
    mut session: RunningSession,
    mut backend: B,
    config: Config,
    encode_opts: EncodeOptions,
    spawned_at: Instant,
    shutdown: impl Future<Output = ()>,
) -> Result<SessionOutcome, RuntimeError> {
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

    // --- channels ------------------------------------------------------------
    let (screen_tx, screen_rx) = screen_channel(&mut backend);
    let final_tx = screen_tx.clone();
    let (hub_control, input_rx, resize_rx) = control_channel(HUB_INPUT_BUFFER);
    let (hook_tx, hook_rx) = mpsc::channel(HOOK_EVENT_BUFFER);
    let (emissions_tx, emissions_rx) = mpsc::channel(EMISSION_BUFFER);
    let (exit_tx, exit_rx) = watch::channel(None::<Exit>);
    let (done_tx, done_rx) = watch::channel(false);

    // --- async listeners ------------------------------------------------------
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
        tasks.spawn(drive_status(
            engine,
            hook_rx,
            exit_rx.clone(),
            emissions_tx,
            stop,
        ));
    }

    // The PTY pump + the finalizer pairing (§6.2 atomicity; see module docs).
    {
        let io = PtyIo::new(master, backend)?;
        let mut exit_rx = exit_rx;
        tasks.spawn(async move {
            let result = produce_screen(io, input_rx, resize_rx, screen_tx, encode_opts).await;
            // Master EOF (or a pump error): wait for the authoritative reap
            // info, then publish the terminal ScreenState exactly once.
            let exit = loop {
                if let Some(exit) = *exit_rx.borrow_and_update() {
                    break exit;
                }
                if exit_rx.changed().await.is_err() {
                    // run_session is gone without reaping (daemon teardown) —
                    // nothing to publish; the hub is being shut down too.
                    return;
                }
            };
            match result {
                Ok(mut outcome) => publish_final(&final_tx, &mut outcome.backend, exit),
                Err(e) => {
                    // The backend died with the pump: synthesize from the last
                    // published grid (the producer.rs AIDEV-NOTE contract).
                    tracing::warn!(instance = %instance_id, error = %e,
                        "PTY pump ended with an error; publishing the last grid as final");
                    let last = final_tx.borrow().clone();
                    final_tx.send_replace(Arc::new(ScreenState {
                        snapshot: Arc::clone(&last.snapshot),
                        bell: last.bell,
                        exited: Some(exit),
                    }));
                }
            }
        });
    }

    // The terminal authority: heartbeat/control/linger/reap (§4.2/§11.4).
    let outcome = run_session(
        conn,
        session,
        SessionConfig {
            heartbeat: config.heartbeat(),
        },
        SessionWiring {
            emissions: Some(emissions_rx),
            exit_info: Some(exit_tx),
        },
        shutdown,
    )
    .await;

    // Terminal: stop every sibling (aborts a still-pumping producer — the
    // daemon is exiting; a lingering session only reaches here via
    // FinalizeExited/shutdown, after the finalizer already published).
    let _ = done_tx.send(true);
    tasks.shutdown().await;
    Ok(outcome)
}
