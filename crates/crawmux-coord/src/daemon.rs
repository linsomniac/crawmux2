//! The detached-daemon bootstrap (spec §5.3/§5.4 / §4.5): double-fork into an
//! independent daemon, then — *in the daemon, after the fork* — build the tokio
//! runtime, bind `coord.sock`, and run the accept loop.
//!
//! The election (the `coord.lock` flock held for the serve lifetime, the two-phase
//! `starting`→`ready` marker, `--replace`/`--replace --force`) and the §13 runtime-dir
//! creation/validation are **M4 line 75**; line 70 binds `coord.sock` with the plain
//! §13 safe-bind and assumes the runtime dir already exists, structured so the election
//! slots in around this bind.

use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::UnixListener;

use crawmux_core::config::Config;
use crawmux_core::daemonize::{daemonize, DaemonHandle, Daemonized, Readiness};
use crawmux_core::socket::safe_bind;

use crate::context::CoordContext;
use crate::serve::serve_accept_loop;

/// What [`detach_and_serve`] returns in the **original launcher**. The daemon process
/// never returns this — it runs the accept loop and then `exit`s.
pub enum DetachOutcome {
    /// The launcher's view of the daemon's startup: [`Readiness::Ready`] carries the
    /// bound `coord.sock` path bytes (so the launcher/clients learn where to connect),
    /// or a `Failed`/`Died`/`Timeout` outcome.
    Launcher(Readiness),
}

/// Detach into an independent daemon (§5.4) and serve `coord.sock` until shutdown.
///
/// In the original process this returns [`DetachOutcome::Launcher`] once the daemon has
/// signaled readiness (bounded by `readiness_timeout` if set). In the daemon it builds
/// the runtime and runs the accept loop until SIGTERM/SIGINT (or `max_lifetime`, a
/// test/operational safety net) and then `exit`s — it never returns here.
///
/// # Safety
/// Must be called while the process is **single-threaded** (no tokio runtime, no
/// spawned threads): it forks. Only the post-fork daemon builds the runtime. See
/// [`crawmux_core::daemonize`].
#[allow(unsafe_code)] // the §5.4/§4.5 detach is the unsafe double-fork; single-threaded contract above.
pub unsafe fn detach_and_serve(
    config: Config,
    readiness_timeout: Option<Duration>,
    max_lifetime: Option<Duration>,
) -> std::io::Result<DetachOutcome> {
    // SAFETY: the caller guarantees a single-threaded process; the daemon builds its
    // runtime only after `daemonize` returns the `Daemon` arm.
    match unsafe { daemonize(readiness_timeout) }? {
        Daemonized::Launcher(readiness) => Ok(DetachOutcome::Launcher(readiness)),
        Daemonized::Daemon(handle) => run_daemon(config, handle, max_lifetime),
    }
}

/// The detached daemon's main: bind `coord.sock`, build the runtime, signal readiness,
/// and run the accept loop. Diverges (always `exit`s).
fn run_daemon(config: Config, handle: DaemonHandle, max_lifetime: Option<Duration>) -> ! {
    let runtime_dir = config.resolve_runtime_dir();
    let sock_path = runtime_dir.join("coord.sock");

    // AIDEV-NOTE(M4 line 75): the election acquires `coord.lock` (flock, two-phase
    // marker) and creates/validates the runtime dir (§13) AROUND this bind. Line 70
    // assumes the dir exists and binds the published socket directly.
    let std_listener = match safe_bind(&sock_path) {
        Ok(listener) => listener,
        Err(e) => {
            let _ = handle.signal_error(&format!("bind {}: {e}", sock_path.display()));
            std::process::exit(1);
        }
    };
    if let Err(e) = std_listener.set_nonblocking(true) {
        let _ = handle.signal_error(&format!("set_nonblocking: {e}"));
        let _ = std::fs::remove_file(&sock_path);
        std::process::exit(1);
    }

    // Build the multi-threaded runtime IN THE DAEMON — post-fork (§4.5 fork-before-runtime).
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(e) => {
            let _ = handle.signal_error(&format!("build runtime: {e}"));
            let _ = std::fs::remove_file(&sock_path);
            std::process::exit(1);
        }
    };

    let code = runtime.block_on(async move {
        let listener = match UnixListener::from_std(std_listener) {
            Ok(listener) => listener,
            Err(e) => {
                let _ = handle.signal_error(&format!("UnixListener::from_std: {e}"));
                let _ = std::fs::remove_file(&sock_path);
                return 1;
            }
        };
        // Arm the SIGTERM/SIGINT shutdown handlers BEFORE signaling readiness, so a
        // launcher that learns the socket path and immediately signals the daemon (e.g.
        // `--replace --force`, §5.4) hits the handler — a clean unlink — not the default
        // disposition (ungraceful terminate, stale socket). Installing eagerly here
        // (not lazily on first poll) closes that startup-time race.
        let shutdown = install_shutdown(max_lifetime);

        // Signal readiness with the bound socket path; the launcher unblocks here.
        if let Err(e) = handle.signal_ready(sock_path.as_os_str().as_bytes()) {
            // The launcher is already gone — nothing will connect. Clean up + exit.
            tracing::warn!(error = %e, "Coordinator failed to signal readiness");
            let _ = std::fs::remove_file(&sock_path);
            return 1;
        }
        let ctx = Arc::new(CoordContext::new(config));
        serve_accept_loop(listener, ctx, shutdown).await;
        // Best-effort: unlink our socket so a subsequent serve safe-binds without a
        // stale node (the election's drain/replace, line 75, makes this authoritative).
        let _ = std::fs::remove_file(&sock_path);
        0
    });

    std::process::exit(code);
}

/// Install the shutdown signal handlers **now** (synchronously) and return the future
/// that resolves when the accept loop should stop: on SIGTERM or SIGINT, or after
/// `max_lifetime` if set (a test/operational safety net so a daemon whose operator went
/// away still self-reaps; the M4-line-75 `coordinator_idle_shutdown` is the real
/// idle-exit policy).
///
/// The `tokio::signal::unix::signal` registration happens at call time, so the caller
/// can arm the handlers *before* publishing readiness and avoid a SIGTERM-during-startup
/// race. If registration fails (pathological), fall back to the lifetime cap only.
fn install_shutdown(
    max_lifetime: Option<Duration>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    use tokio::signal::unix::{signal, SignalKind};
    match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(mut term), Ok(mut intr)) => Box::pin(async move {
            tokio::select! {
                _ = term.recv() => {}
                _ = intr.recv() => {}
                () = optional_sleep(max_lifetime) => {}
            }
        }),
        // Signal-handler install failed (pathological) — fall back to the lifetime cap
        // (or run until externally killed).
        _ => Box::pin(optional_sleep(max_lifetime)),
    }
}

/// Sleep for `d` if set, else never resolve.
async fn optional_sleep(d: Option<Duration>) {
    match d {
        Some(d) => tokio::time::sleep(d).await,
        None => std::future::pending::<()>().await,
    }
}
