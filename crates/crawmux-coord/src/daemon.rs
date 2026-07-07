//! The detached-daemon bootstrap (spec §5.3/§5.4 / §4.5): double-fork into an
//! independent daemon, then — *in the daemon, after the fork* — create/validate the
//! 0700 runtime dir (§13), win the `coord.lock` election (§5.4), bind `coord.sock`,
//! build the tokio runtime, and run the accept loop.
//!
//! ## Startup ordering (§5.4 / §13, all pre-`tokio` and single-threaded)
//! 1. **Runtime dir** — `fsval::ensure_dir` creates it `mkdir(0700)` umask-independently
//!    and validates the anchor chain (the §13 piece the line-70 skeleton deferred here).
//! 2. **Election** — `election::acquire` takes the exclusive `coord.lock` `flock` (held
//!    for the serve lifetime), writes the two-phase `starting` marker, and applies the
//!    `--replace`/`--replace --force` takeover policy on contention.
//! 3. **Safe-bind** — `safe_bind` binds a temp `coord.sock` and atomically `rename`s it
//!    over the published name (replacing any stale node).
//! 4. **Store + restart-load** — the winner opens the durable Store (§12), reads the
//!    persisted dashboard to seed the Registry (§5.5 restart-load), and hands the `!Sync`
//!    connection to its dedicated owner thread. (Still pre-`tokio`: `Store::open`
//!    `ensure_dir`s the 0700 state dir, umask-global.) A Store failure degrades to
//!    in-memory-only.
//! 5. **Runtime + accept** — only the surviving daemon builds the runtime; it seeds the
//!    Registry, arms the SIGTERM/SIGINT + idle-shutdown triggers, flips the lock marker to
//!    `ready`, signals readiness, and serves until shutdown — then unlinks the socket and
//!    releases the `flock`.

use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::UnixListener;

use crawmux_core::config::Config;
use crawmux_core::daemonize::{daemonize, DaemonHandle, Daemonized, Readiness};
use crawmux_core::fsval;
use crawmux_core::logging::init_file_logging;
use crawmux_core::socket::safe_bind;

use crate::context::CoordContext;
use crate::election::{self, ReplaceMode};
use crate::rowmap;
use crate::serve::serve_accept_loop;
use crate::store::Store;
use crate::store_task::spawn_store_owner;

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
/// signaled readiness (bounded by `readiness_timeout` if set). In the daemon it wins the
/// election, builds the runtime, and runs the accept loop until SIGTERM/SIGINT (or, for
/// an auto-started Coordinator, the `coordinator_idle_shutdown` timeout — §5.3/§14; or
/// `max_lifetime`, a test/operational safety net) and then `exit`s — it never returns.
///
/// - `replace_mode` — the §5.4 takeover policy (`--replace` / `--replace --force`).
/// - `autostarted` — `true` when spawned on demand by `run`/`ui`; only an auto-started
///   Coordinator honors `coordinator_idle_shutdown` (an explicit `crawmux serve` runs
///   until signalled).
///
/// # Safety
/// Must be called while the process is **single-threaded** (no tokio runtime, no
/// spawned threads): it forks. Only the post-fork daemon builds the runtime. See
/// [`crawmux_core::daemonize`].
#[allow(unsafe_code)] // the §5.4/§4.5 detach is the unsafe double-fork; single-threaded contract above.
pub unsafe fn detach_and_serve(
    config: Config,
    replace_mode: ReplaceMode,
    autostarted: bool,
    readiness_timeout: Option<Duration>,
    max_lifetime: Option<Duration>,
) -> std::io::Result<DetachOutcome> {
    // SAFETY: the caller guarantees a single-threaded process; the daemon builds its
    // runtime only after `daemonize` returns the `Daemon` arm.
    match unsafe { daemonize(readiness_timeout) }? {
        Daemonized::Launcher(readiness) => Ok(DetachOutcome::Launcher(readiness)),
        Daemonized::Daemon(handle) => {
            run_daemon(config, replace_mode, autostarted, handle, max_lifetime)
        }
    }
}

/// The detached daemon's main: validate the runtime dir, win the election, bind
/// `coord.sock`, build the runtime, signal readiness, and run the accept loop. Diverges
/// (always `exit`s).
fn run_daemon(
    config: Config,
    replace_mode: ReplaceMode,
    autostarted: bool,
    handle: DaemonHandle,
    max_lifetime: Option<Duration>,
) -> ! {
    let runtime_dir = config.resolve_runtime_dir();

    // 1) §13: create (0700, umask-independent) + validate the runtime dir BEFORE any
    //    socket/lock work. `ensure_dir` manipulates the process umask, which is only safe
    //    here on the single-threaded, pre-`tokio` startup path.
    if let Err(e) = fsval::ensure_dir(&runtime_dir) {
        let _ = handle.signal_error(&format!("runtime dir {}: {e}", runtime_dir.display()));
        std::process::exit(1);
    }

    let lock_path = runtime_dir.join("coord.lock");
    let sock_path = runtime_dir.join("coord.sock");

    // 2) §5.4 election: take the exclusive `coord.lock` flock (held for the serve
    //    lifetime), writing the two-phase `starting` marker; apply the replace policy on
    //    contention with a live owner.
    let mut coord_lock = match election::acquire(&lock_path, replace_mode, config.kill_grace()) {
        Ok(lock) => lock,
        Err(e) => {
            let _ = handle.signal_error(&format!("election: {e}"));
            std::process::exit(1);
        }
    };

    // 3) §5.4/§13 safe-bind: a temp socket atomically `rename`d over `coord.sock`,
    //    replacing any stale node a prior owner left behind.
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

    // 4) §12 durable store (the winner only): open it, load the dashboard to seed the
    //    Registry, then hand it to its dedicated owner thread — the `!Sync` SQLite
    //    connection is confined to that one thread and never shared as `&Store` (the
    //    AIDEV-NOTE on `Store`). This is still **pre-`tokio`/single-threaded**: `Store::open`
    //    `ensure_dir`s the 0700 state dir, whose umask manipulation is process-global, and
    //    must precede both the owner thread and the runtime's worker threads. A Store
    //    failure **degrades to in-memory-only** (a logged error) — it never fails the whole
    //    Coordinator, so the operator can still run sessions.
    let state_dir = config.state_dir();
    let (store_handle, store_owner, seed_rows, seed_notes) = match Store::open(&state_dir) {
        Ok(store) => {
            let rows = store.load_dashboard().unwrap_or_else(|e| {
                tracing::error!(error = %e, "coordinator dashboard load failed; starting with an empty registry");
                Vec::new()
            });
            // Operator notes live in their own table (§12); load them alongside the dashboard
            // so the restart-seed can re-attach each to its record (matched by key).
            let notes = store.load_notes().unwrap_or_else(|e| {
                tracing::error!(error = %e, "coordinator notes load failed; starting without persisted notes");
                Vec::new()
            });
            // `spawn_store_owner` consumes the Store; `rows`/`notes` were already read above, so
            // a spawn failure still seeds the Registry (it just disables future writes).
            match spawn_store_owner(store) {
                Ok((h, join)) => (Some(h), Some(join), rows, notes),
                Err(e) => {
                    tracing::error!(error = %e, "coordinator store owner thread failed to spawn; persistence disabled");
                    (None, None, rows, notes)
                }
            }
        }
        Err(e) => {
            tracing::error!(error = %e, path = %state_dir.display(), "coordinator store open failed; persistence disabled");
            (None, None, Vec::new(), Vec::new())
        }
    };
    // Keep the owner thread's handle alive for the serve lifetime (dropping it only
    // detaches; the thread ends when every `StoreHandle` is dropped / the process exits).
    let _store_owner = store_owner;

    // §16 / checklist line 29: install the per-process 0600 file subscriber NOW — deliberately
    // after steps 1–4 and before the runtime. Two orderings are load-bearing: (a) it must follow
    // ALL the umask-manipulating `ensure_dir` calls (step 1's runtime dir + `Store::open`'s state
    // dir), because `tracing_appender`'s non-blocking writer spawns a worker thread — installing it
    // earlier would break the single-threaded-umask invariant those steps rely on; (b) it must
    // follow `Store::open`, which is what creates the state dir, so `logs/` beneath it exists (a
    // cold `crawmux serve` has no state dir yet). It captures the steady-state serve diagnostics —
    // the restart-load summary below, reconcile/disconnect errors in the accept loop — in a 0600
    // log instead of the /dev/null stdio `daemonize` leaves; fatal startup errors above are already
    // surfaced to the launcher via `signal_error`. Held for the daemon's life; role "coord", no
    // host/instance id (a per-user singleton). A logging-init failure is itself unloggable, so the
    // daemon proceeds without.
    let log_dir = config.state_dir().join("logs");
    let _log_guard = init_file_logging(&log_dir, "coord", "-", None, &config.log_filter).ok();

    // 5) Build the multi-threaded runtime IN THE DAEMON — post-fork (§4.5 fork-before-runtime).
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
        let ctx = Arc::new(match store_handle {
            Some(h) => CoordContext::with_store(config, h),
            None => CoordContext::new(config),
        });
        // §12/§5.5 restart-load: seed the Registry from the persisted dashboard rows. Every
        // row is seeded awaiting-reconnect (re-establishable + restart grace); a lingering
        // row is simply seeded EXITED. Corrupt/finalized rows are skipped.
        // Map the durable dashboard rows + notes into typed seeds (notes attached by key, §12);
        // the same helper backs the §18 restart-reload test so they cannot drift.
        let (persisted, skipped) = rowmap::seeds_from_persistence(seed_rows, seed_notes);
        let seeded = ctx.seed_persisted(persisted);
        if seeded > 0 || skipped > 0 {
            tracing::info!(
                seeded,
                skipped,
                "restart-load seeded the Registry from persistence"
            );
        }
        // Arm the SIGTERM/SIGINT + idle-shutdown triggers BEFORE signaling readiness, so
        // a launcher that learns the socket path and immediately signals the daemon (e.g.
        // `--replace --force`, §5.4) hits the handler — a clean unlink — not the default
        // disposition (ungraceful terminate, stale socket). Installing eagerly here (not
        // lazily on first poll) closes that startup-time race.
        let idle = ctx.config().coordinator_idle_shutdown();
        let shutdown = build_shutdown(Arc::clone(&ctx), autostarted, idle, max_lifetime);

        // §5.4: only NOW — bound and about to accept — flip the marker to `ready`, so a
        // connectable `coord.sock` implies an accepting listener. A failed write (e.g.
        // disk-full / I/O error) leaves the marker truncated, so this is FATAL: a serving
        // Coordinator with an unreadable marker could not be identified by a later
        // `--replace --force` and would be un-replaceable (the FEAS-6 escape hatch). Fail
        // startup instead — unlink the socket + release the flock (on `coord_lock` drop)
        // so a replacement can cleanly take over.
        if let Err(e) = coord_lock.mark_ready() {
            let _ = handle.signal_error(&format!("mark coord.lock ready: {e}"));
            let _ = std::fs::remove_file(&sock_path);
            return 1;
        }

        // Signal readiness with the bound socket path; the launcher unblocks here.
        if let Err(e) = handle.signal_ready(sock_path.as_os_str().as_bytes()) {
            // The launcher is already gone — nothing will connect. Clean up + exit.
            tracing::warn!(error = %e, "Coordinator failed to signal readiness");
            let _ = std::fs::remove_file(&sock_path);
            return 1;
        }
        // §5.5 periodic background tasks: the liveness tick recomputes Live/Stale every
        // `heartbeat`; the Reconciler scans `$RT/*.json` for dead-host orphans at startup
        // (the first interval tick fires immediately) and every `reconciler` interval. Both
        // are idempotent and detached — abandoned on the process `exit` at shutdown.
        spawn_liveness_tick(Arc::clone(&ctx));
        spawn_reconciler(Arc::clone(&ctx), runtime_dir);
        spawn_dashboard_tick(Arc::clone(&ctx));
        serve_accept_loop(listener, ctx, shutdown).await;
        // Unlink our socket BEFORE releasing the flock, so a replacement that is polling
        // for the freed lock binds a fresh socket rather than racing our stale one.
        let _ = std::fs::remove_file(&sock_path);
        drop(coord_lock); // release the election flock (the single-Coordinator gate, §5.4)
        0
    });

    std::process::exit(code);
}

/// Spawn the §5.5 **liveness tick**: every `heartbeat`, recompute each record's Live/Stale
/// (an awaiting-reconnect record stales after the restart grace; a live one after
/// `missed_heartbeat_threshold × heartbeat`). Liveness ≠ status — the tick never touches
/// `status`. Detached: it loops until the process `exit`s at shutdown.
fn spawn_liveness_tick(ctx: Arc<CoordContext>) {
    let heartbeat = ctx.config().heartbeat();
    let hb_ms = u64::try_from(heartbeat.as_millis()).unwrap_or(u64::MAX);
    let missed = ctx.config().missed_heartbeat_threshold;
    let grace_ms = u64::try_from(ctx.config().restart_grace().as_millis()).unwrap_or(u64::MAX);
    // Guard a pathological zero `heartbeat` from busy-looping the tick.
    let period = heartbeat.max(Duration::from_millis(100));
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let now = ctx.now_ms();
            let started = ctx.started_at_ms();
            if let Ok(mut reg) = ctx.registry().lock() {
                reg.recompute_liveness(now, hb_ms, missed, grace_ms, started);
            }
        }
    });
}

/// Spawn the §9.2 **dashboard tick**: every
/// [`DASHBOARD_TICK`](crate::dashboard::DASHBOARD_TICK), diff the Registry projection against
/// the dashboard fan-out baseline and broadcast coalesced `InstanceAdded`/`InstanceUpdated`/
/// `InstanceRemoved` deltas to every subscribed viewer (each row's `attention_reason` is the
/// §8.4 AttentionModel's derivation). A burst of changes to one instance between ticks
/// collapses to one update; `last_activity_at`-only churn is rate-limited
/// ([`LAST_ACTIVITY_REFRESH_MS`](crate::dashboard::LAST_ACTIVITY_REFRESH_MS)). A no-op while no
/// viewer is subscribed. Detached: it loops until the process `exit`s at shutdown.
fn spawn_dashboard_tick(ctx: Arc<CoordContext>) {
    let refresh_min_ms = crate::dashboard::LAST_ACTIVITY_REFRESH_MS;
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(crate::dashboard::DASHBOARD_TICK);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let now = ctx.now_ms();
            ctx.dashboard_broadcast(now, refresh_min_ms);
        }
    });
}

/// Spawn the §5.2/§4.5 **Reconciler**: a dead-host scan of `$RT/*.json` at startup (the
/// first interval tick fires immediately) and every `reconciler` interval thereafter. It
/// runs under `coord.lock` by construction — only the elected daemon reaches here. Detached:
/// it loops until the process `exit`s at shutdown.
fn spawn_reconciler(ctx: Arc<CoordContext>, runtime_dir: std::path::PathBuf) {
    // Guard a pathological zero `reconciler` interval from busy-looping the scan.
    let period = ctx.config().reconciler().max(Duration::from_secs(1));
    let grace = ctx.config().kill_grace();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(period);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await; // fires immediately on the first tick → the startup pass
            crate::reconcile::reconcile_pass(&ctx, &runtime_dir, grace).await;
            // The EXITED linger-timer sweep (§11.4, line 121) rides the same cadence:
            // finalize any EXITED instance past its configured linger. Runs AFTER the
            // reconcile pass so a just-reconciled dead-host instance starts its linger
            // from this tick, not before it exists.
            crate::handlers::finalize_expired_lingers(&ctx);
        }
    });
}

/// Build the shutdown trigger: resolves on SIGTERM or SIGINT, on the idle-shutdown
/// timeout (auto-started Coordinator only, §5.3/§14), or after `max_lifetime` (a
/// test/operational safety net so a daemon whose operator went away still self-reaps).
///
/// The `tokio::signal::unix::signal` registration happens at call time, so the caller
/// can arm the handlers *before* publishing readiness and avoid a SIGTERM-during-startup
/// race. If registration fails (pathological), fall back to the idle/lifetime triggers.
fn build_shutdown(
    ctx: Arc<CoordContext>,
    autostarted: bool,
    idle: Option<Duration>,
    max_lifetime: Option<Duration>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    use tokio::signal::unix::{signal, SignalKind};
    // Idle-shutdown applies only to an auto-started Coordinator with a configured timeout
    // (§5.3/§14); an explicit `crawmux serve` runs until signalled.
    let idle = if autostarted { idle } else { None };
    match (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) {
        (Ok(mut term), Ok(mut intr)) => Box::pin(async move {
            tokio::select! {
                _ = term.recv() => tracing::info!("Coordinator received SIGTERM"),
                _ = intr.recv() => tracing::info!("Coordinator received SIGINT"),
                () = idle_watchdog(ctx, idle) => {
                    tracing::info!("Coordinator idle-shutdown timeout reached; exiting")
                }
                () = optional_sleep(max_lifetime) => {}
            }
        }),
        // Signal-handler install failed (pathological) — fall back to the idle/lifetime
        // triggers (or run until externally killed).
        _ => Box::pin(async move {
            tokio::select! {
                () = idle_watchdog(ctx, idle) => {}
                () = optional_sleep(max_lifetime) => {}
            }
        }),
    }
}

/// Resolve once the Coordinator has been continuously idle (§5.3/§14) for `idle` — or
/// never, when `idle` is `None`. Polls [`CoordContext::is_idle`] and tracks the start of
/// the current idle run; any activity resets it.
/// The configured `coordinator_idle_shutdown` is honored as a **lower bound**: the
/// watchdog samples idle on a poll, and the idle run is measured from the first poll that
/// observes idle (not the exact instant the last connection dropped), so actual self-exit
/// happens in roughly `[idle, idle + ~2·poll]`. `poll` is a tenth of `idle` clamped to
/// `[25ms, 2s]` — so a short timeout is honored closely, while a long one polls at most
/// every 2s (a 1-hour setting wakes ~1800×, each a cheap atomic load + brief lock, not the
/// ~144k wakeups a fixed 25ms poll would cost).
async fn idle_watchdog(ctx: Arc<CoordContext>, idle: Option<Duration>) {
    let idle = match idle {
        Some(d) => d,
        None => return std::future::pending::<()>().await,
    };
    let poll = (idle / 10)
        .max(Duration::from_millis(25))
        .min(Duration::from_secs(2));
    let mut idle_since: Option<Instant> = None;
    loop {
        tokio::time::sleep(poll).await;
        if ctx.is_idle() {
            let since = *idle_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= idle {
                return;
            }
        } else {
            idle_since = None;
        }
    }
}

/// Sleep for `d` if set, else never resolve.
async fn optional_sleep(d: Option<Duration>) {
    match d {
        Some(d) => tokio::time::sleep(d).await,
        None => std::future::pending::<()>().await,
    }
}
