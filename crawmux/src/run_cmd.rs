//! `crawmux run` (M7 lines 115 + 118): the operator-facing launch flow —
//! **ensure-Coordinator → fork the host daemon → ReserveId/bind/spawn/register →
//! controller attach (with the mandatory initial §6.4 `Resize`)**.
//!
//! Grammar: `crawmux run [opts] [--] <cmd…>` (clap [`RunArgs`]) — the §4.4 flag
//! set `--name`/`--description`/`--cwd`/`--size`/`--no-attach`/`--runtime-dir`/
//! `--host-label`/`--no-coordinator-autostart` (line 118), then the program +
//! args (after `--`, or bare with the docker-style `trailing_var_arg`); with no
//! `<cmd…>` the §14 default program (`claude`) runs. The OTHER subcommands' full
//! clap surface (`attach`/`ui`/`ls`/`kill`/`serve`/`init`/`diag`) is line 119.
//!
//! **Ordering is load-bearing (the daemonize safety contract):** everything up
//! to and including the fork runs **single-threaded** — config load, the
//! ensure-Coordinator autostart (itself a fork), the runtime/state dir
//! validation, the *blocking* §8.3 hook-delivery decision (a cold merge-probe
//! cache spawns `claude`, deliberately off the async path), and only THEN
//! `daemonize()`. The tokio runtime is built exclusively in the post-fork
//! daemon (and a separate one in the launcher for the attach client).

#![cfg(unix)]

use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use crawmux_coord::daemon::{detach_and_serve, DetachOutcome};
use crawmux_coord::election::ReplaceMode;
use crawmux_core::config::{Config, Size};
use crawmux_core::daemonize::{daemonize, DaemonHandle, Daemonized, Readiness};
use crawmux_core::host_identity::HostIdentity;
use crawmux_core::logging::init_file_logging;
use crawmux_core::wire::AttachEndpoint;
use crawmux_core::{fsval, sanitize};
use crawmux_host::coord_client::CoordinatorConn;
use crawmux_host::hook_delivery::{decide, HookDeliveryPlan};
use crawmux_host::hook_install::BundlePaths;
use crawmux_host::hook_probe::{cache_path, ProbeParams, DEFAULT_PROBE_TIMEOUT};
use crawmux_host::host_runtime::run_instance;
use crawmux_host::input_encoder::EncodeOptions;
use crawmux_host::launch::{resolve_size, ProgramKind};
use crawmux_host::session::SessionOutcome;
use crawmux_host::supervisor::{launch, LaunchSpec};
use crawmux_proto::CodecId;
use crawmux_viewer::app::run_attach;

/// How long the launcher waits for a daemon's readiness record (the Coordinator
/// autostart and the host daemon each get this budget).
const READINESS_TIMEOUT: Duration = Duration::from_secs(20);

/// Reserve-id collision resampling bound (ids are 40-bit random, so >1 retry is
/// already extraordinary; not a §14 knob).
const RESERVE_MAX_ATTEMPTS: u32 = 16;

/// `crawmux run [opts] [--] <cmd…>` — the §4.4 flag set (line 118). Parsed by
/// clap (the full CLI surface + the other subcommands' flags are line 119).
#[derive(clap::Parser, Debug)]
#[command(name = "crawmux run", about = "Launch a session under a Coordinator")]
pub struct RunArgs {
    /// Don't attach a controller viewer after launch; print the instance id.
    #[arg(long)]
    no_attach: bool,
    /// Explicit session name (default: `<program>-<id>`, §11.3).
    #[arg(long)]
    name: Option<String>,
    /// Operator description for the session.
    #[arg(long)]
    description: Option<String>,
    /// The child's working directory (default: the current directory, §4.4).
    #[arg(long)]
    cwd: Option<PathBuf>,
    /// Grid size `COLSxROWS` (e.g. `120x40`); clamped to the §14 caps.
    #[arg(long, value_parser = parse_size, value_name = "COLSxROWS")]
    size: Option<Size>,
    /// Runtime root override (§13-validated).
    #[arg(long = "runtime-dir")]
    runtime_dir: Option<PathBuf>,
    /// Display-only host label override.
    #[arg(long = "host-label")]
    host_label: Option<String>,
    /// Fail before spawning if no Coordinator is reachable — do NOT auto-start
    /// one (§15).
    #[arg(long = "no-coordinator-autostart")]
    no_coordinator_autostart: bool,
    /// The program + args to run (after `--`); default: the §14 program.
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "cmd"
    )]
    command: Vec<OsString>,
}

/// Parse a `COLSxROWS` grid size (a clap `value_parser`).
fn parse_size(s: &str) -> Result<Size, String> {
    let (w, h) = s
        .split_once(['x', 'X'])
        .ok_or_else(|| format!("expected COLSxROWS (e.g. 120x40), got {s:?}"))?;
    let cols: u16 = w
        .trim()
        .parse()
        .map_err(|_| format!("bad column count {:?}", w.trim()))?;
    let rows: u16 = h
        .trim()
        .parse()
        .map_err(|_| format!("bad row count {:?}", h.trim()))?;
    if cols == 0 || rows == 0 {
        return Err("columns and rows must both be > 0".into());
    }
    Ok(Size { cols, rows })
}

/// Per-spawn options threaded (post-fork) into [`daemon_main`] — the §4.4 flags
/// that shape the LaunchSpec / grid rather than the pre-fork Coordinator/dir setup.
struct SpawnOptions {
    name: Option<String>,
    description: Option<String>,
    cwd: Option<PathBuf>,
    size: Option<Size>,
}

/// Make sure a Coordinator is reachable at `$RT/coord.sock`, auto-starting one
/// (§5.4) when it is not — unless `no_autostart` (§15: then a cold start fails
/// before spawning). Single-threaded contract: called before any runtime.
fn ensure_coordinator(config: &Config, no_autostart: bool) -> Result<(), String> {
    let sock = config.resolve_runtime_dir().join("coord.sock");
    if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
        return Ok(());
    }
    if no_autostart {
        return Err(format!(
            "no Coordinator is reachable at {} and --no-coordinator-autostart is set \
             (start one with `crawmux serve`, or drop the flag to auto-start, §15)",
            sock.display()
        ));
    }
    // SAFETY: still single-threaded (the contract of cmd_run's ordering).
    let outcome = unsafe {
        detach_and_serve(
            config.clone(),
            ReplaceMode::None,
            true, // autostarted → honors coordinator_idle_shutdown (§5.3)
            Some(READINESS_TIMEOUT),
            None,
        )
    }
    .map_err(|e| format!("coordinator autostart failed: {e}"))?;
    let DetachOutcome::Launcher(readiness) = outcome;
    if let Readiness::Ready(_) = readiness {
        return Ok(());
    }
    // We did NOT bring the Coordinator up ourselves: we lost the §5.4 election to
    // a concurrent `run` (Failed), or our own spawn died/timed out. §5.4 says
    // clients then **poll-connect with bounded backoff** — a concurrent winner's
    // `coord.sock` may be milliseconds from accepting (it binds only after the
    // flock + marker + rename), so a single re-check races it.
    //
    // AIDEV-TODO(M7 line 119): §5.4 further specifies treating a post-connect
    // Hello/ReserveId timeout like connect-refused and RE-ENTERING the election,
    // plus the FEAS-6 `serve --replace --force` hint for a wedged-but-alive
    // Coordinator — deferred with the rest of the wedged-coordinator messaging.
    if poll_connect(&sock, config) {
        return Ok(());
    }
    Err(match readiness {
        Readiness::Failed(msg) => format!(
            "no Coordinator became reachable at {}: {msg}\n\
             (try `crawmux serve` manually to see the full error)",
            sock.display()
        ),
        Readiness::Died => format!(
            "the auto-started Coordinator died before becoming ready and none is reachable at {} \
             (try `crawmux serve` manually to see the full error)",
            sock.display()
        ),
        Readiness::Timeout | Readiness::Ready(_) => format!(
            "no Coordinator became reachable at {} within {READINESS_TIMEOUT:?}",
            sock.display()
        ),
    })
}

/// §5.4 poll-connect with bounded backoff: try to connect up to
/// `election_attempt_cap` times, spaced by `election_poll_backoff`. Blocking
/// (single-threaded, pre-`tokio` — the [`cmd_run`] ordering contract).
fn poll_connect(sock: &Path, config: &Config) -> bool {
    let backoff = config.election_poll_backoff();
    for attempt in 0..config.election_attempt_cap {
        if attempt > 0 {
            std::thread::sleep(backoff);
        }
        if std::os::unix::net::UnixStream::connect(sock).is_ok() {
            return true;
        }
    }
    false
}

/// The blocking §8.3 hook-delivery decision for a recognized `claude` launch
/// (a cold merge-probe cache spawns `claude` — deliberately pre-fork,
/// pre-tokio). `None` for a generic program.
fn hook_plan(config: &Config, program: &OsStr, args_empty: bool) -> Option<HookDeliveryPlan> {
    let argv0 = program.to_string_lossy().to_string();
    let kind = ProgramKind::detect(&[argv0], &config.program);
    if kind != ProgramKind::Claude {
        return None;
    }
    let crawmux_abs = std::env::current_exe().ok()?;
    let bundle = BundlePaths::resolve();
    let mut settings_paths: Vec<_> = bundle.iter().map(|b| b.settings.clone()).collect();
    // §8.3: the cache key covers the resolved USER + PROJECT settings. Append the
    // project layer (operator cwd) so a project-settings edit invalidates a cached
    // verdict; `settings_fingerprint` tolerates absent files via typed sentinels.
    if let Ok(cwd) = std::env::current_dir() {
        settings_paths.push(cwd.join(".claude/settings.json"));
        settings_paths.push(cwd.join(".claude/settings.local.json"));
    }
    let work_base = config.resolve_runtime_dir();
    let params = ProbeParams {
        claude_bin: Path::new(program),
        work_base: &work_base,
        timeout: DEFAULT_PROBE_TIMEOUT,
    };
    let _ = args_empty; // recognition is argv0-based; injection re-checks argv in launch
    Some(decide(
        &crawmux_abs,
        &params,
        &settings_paths,
        cache_path().as_deref(),
        bundle.as_ref(),
    ))
}

/// `crawmux run` — see the module docs. Returns the process exit code.
pub fn cmd_run(rest: &[OsString]) -> i32 {
    use clap::Parser;
    // clap wants an argv[0]; synthesize one so usage reads "crawmux run".
    let argv = std::iter::once(OsString::from("crawmux run")).chain(rest.iter().cloned());
    let args = match RunArgs::try_parse_from(argv) {
        Ok(a) => a,
        // clap already rendered the usage/help/version message; honor its code
        // (2 for a parse error, 0 for --help/--version).
        Err(e) => {
            let _ = e.print();
            return e.exit_code();
        }
    };

    let mut config = match Config::load(None) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("crawmux run: config: {e}");
            return 1;
        }
    };
    // §4.4 overrides that belong to Config (before any dir/socket work reads them).
    if let Some(rd) = &args.runtime_dir {
        config.runtime_dir = Some(rd.clone());
    }
    if let Some(hl) = &args.host_label {
        config.host_label = Some(hl.clone());
    }

    // §13: the runtime + state dirs are created/validated before anything binds
    // or persists under them (single-threaded — `ensure_dir` touches the umask).
    let runtime_dir = config.resolve_runtime_dir();
    if let Err(e) = fsval::ensure_dir(&runtime_dir) {
        eprintln!("crawmux run: runtime dir {}: {e}", runtime_dir.display());
        return 1;
    }
    let state_dir = config.state_dir();
    if let Err(e) = fsval::ensure_dir(&state_dir) {
        eprintln!("crawmux run: state dir {}: {e}", state_dir.display());
        return 1;
    }

    if let Err(e) = ensure_coordinator(&config, args.no_coordinator_autostart) {
        eprintln!("crawmux run: {e}");
        return 1;
    }

    // The child command: given, or the §14 default program.
    let (program, child_args) = match args.command.split_first() {
        Some((p, rest)) => (p.clone(), rest.to_vec()),
        None => (OsString::from(config.program.clone()), Vec::new()),
    };

    // The blocking hook-delivery decision (pre-fork on purpose; see module docs).
    let plan = hook_plan(&config, &program, child_args.is_empty());

    let opts = SpawnOptions {
        name: args.name,
        description: args.description,
        cwd: args.cwd,
        size: args.size,
    };

    // SAFETY: single-threaded up to here (config/dirs/autostart/probe are all
    // synchronous; no runtime, no threads). Only the daemon builds a runtime.
    match unsafe { daemonize(Some(READINESS_TIMEOUT)) } {
        Err(e) => {
            eprintln!("crawmux run: daemonize: {e}");
            1
        }
        Ok(Daemonized::Launcher(readiness)) => launcher_side(&config, args.no_attach, readiness),
        Ok(Daemonized::Daemon(handle)) => {
            daemon_main(config, handle, program, child_args, plan, opts) // -> !
        }
    }
}

/// The launcher after the fork: wait for readiness, then attach (or print).
fn launcher_side(config: &Config, no_attach: bool, readiness: Readiness) -> i32 {
    // §4.5: the daemon's own error goes to its per-process log (stdio is
    // /dev/null once detached), so a startup failure points the operator at it.
    let log_hint = format!(
        "(see the daemon log under {}/logs/)",
        config.state_dir().display()
    );
    let payload = match readiness {
        Readiness::Ready(p) => p,
        Readiness::Failed(msg) => {
            eprintln!("crawmux run: launch failed: {msg} {log_hint}");
            return 1;
        }
        Readiness::Died => {
            eprintln!("crawmux run: the session daemon died before becoming ready {log_hint}");
            return 1;
        }
        Readiness::Timeout => {
            eprintln!("crawmux run: the session daemon did not become ready in time {log_hint}");
            return 1;
        }
    };
    // Payload = "<instance_id>\n<attach socket path>" (bytes; the path may be
    // any OS bytes but is UTF-8 in practice — it is host-generated).
    let text = String::from_utf8_lossy(&payload);
    let mut lines = text.lines();
    let (Some(id), Some(path)) = (lines.next(), lines.next()) else {
        eprintln!("crawmux run: malformed readiness payload");
        return 1;
    };

    if no_attach {
        println!("{id}");
        return 0;
    }

    // The controller attach (§11.2): the attach loop sends the mandatory
    // initial §6.4 Resize on grant. A fresh (small) runtime — the launcher
    // never had one.
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("crawmux run: attach runtime: {e}");
            return 1;
        }
    };
    let endpoint = AttachEndpoint::LocalSocket(path.to_string());
    match rt.block_on(run_attach(config, &endpoint, false)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("crawmux run: attach: {e}");
            1
        }
    }
}

/// The post-fork session daemon: launch, signal readiness, run to the terminal
/// outcome. Diverges (always exits).
fn daemon_main(
    config: Config,
    handle: DaemonHandle,
    program: OsString,
    child_args: Vec<OsString>,
    plan: Option<HookDeliveryPlan>,
    opts: SpawnOptions,
) -> ! {
    // `signal_ready`/`signal_error` consume the handle (they close the pipe),
    // so it lives in an Option and every exit path takes it at most once.
    let mut handle = Some(handle);
    macro_rules! die {
        ($($msg:tt)*) => {{
            if let Some(h) = handle.take() {
                let _ = h.signal_error(&format!($($msg)*));
            }
            std::process::exit(1);
        }};
    }

    let identity = match HostIdentity::load_or_create(
        &config.state_dir(),
        config.host_label.as_deref().filter(|l| !l.is_empty()),
    ) {
        Ok(i) => i,
        Err(e) => die!("host identity: {e}"),
    };

    // §16 / checklist line 29: install the per-process 0600 file subscriber so the
    // detached daemon's diagnostics — the §8.3 chosen-path log, the D29 backend
    // fallback warning, launch/runtime/disconnect errors — land in a log instead
    // of /dev/null (daemonize redirected stdio). Held for the daemon's life. A
    // logging-init failure is itself unloggable here; the daemon proceeds without.
    let log_dir = config.state_dir().join("logs");
    let _log_guard = init_file_logging(
        &log_dir,
        "host",
        &identity.host_id.to_string(),
        None,
        &config.log_filter,
    )
    .ok();

    // §4.4 cwd: `--cwd` if given, else the OPERATOR's cwd captured POST-fork. The
    // latter relies on `daemonize` NOT chdir'ing (it does not — a `chdir("/")`
    // there, the classic daemon(3) step, would silently break §4.4; see its docs).
    // On a (rare) unreadable cwd we WARN and fall back to "/" rather than fail
    // silently. (An invalid `--cwd` surfaces at spawn as a launch error.)
    let cwd = match opts.cwd {
        Some(c) => c.to_string_lossy().into_owned(),
        None => match std::env::current_dir() {
            Ok(d) => d.to_string_lossy().to_string(),
            Err(e) => {
                tracing::warn!(error = %e, "cannot read the launch cwd; the child will run in /");
                "/".to_string()
            }
        },
    };
    // §4.4: `--size` (clamped to the §14 caps) else the default_size.
    let size = resolve_size(opts.size, &config);
    // §11.3 name: an explicit `--name` is registered verbatim (name_is_default =
    // false); otherwise the sanitized program basename, to which `launch` appends
    // `-<instance_id>` (name_is_default) once the id is reserved.
    let (name, name_is_default) = match opts.name {
        Some(n) => (sanitize::sanitize_to_printable(&n, 64), false),
        None => {
            let basename = Path::new(&program)
                .file_name()
                .map(|b| b.to_string_lossy().to_string())
                .unwrap_or_else(|| "session".into());
            (sanitize::sanitize_to_printable(&basename, 48), true)
        }
    };
    let description = opts
        .description
        .map(|d| sanitize::sanitize_to_printable(&d, 256))
        .unwrap_or_default();

    let spec = LaunchSpec {
        runtime_dir: config.resolve_runtime_dir(),
        host_id: identity.host_id,
        host_label: identity.host_label.clone(),
        program: program.clone(),
        args: child_args,
        cwd,
        name,
        name_is_default,
        description,
        size,
        persist_argv: config.persist_argv,
        claude_program: config.program.clone(),
        reserve_max_attempts: RESERVE_MAX_ATTEMPTS,
        kill_grace: config.kill_grace(),
        hook_delivery: plan,
        suppress_session_id: false, // first launch injects `--session-id`; the §4.5 relaunch flips this
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => die!("runtime: {e}"),
    };

    let code = rt.block_on(async move {
        // Arm SIGTERM/SIGINT EAGERLY — before connect/launch/signal_ready — so a
        // signal during startup triggers a clean shutdown rather than a
        // default-disposition kill after the launcher was told "ready" (mirrors
        // crawmux-coord's build_shutdown). A registration failure (pathological)
        // degrades to no-signal shutdown rather than a panic.
        let shutdown: std::pin::Pin<Box<dyn std::future::Future<Output = ()>>> = {
            use tokio::signal::unix::{signal, SignalKind};
            match (
                signal(SignalKind::terminate()),
                signal(SignalKind::interrupt()),
            ) {
                (Ok(mut term), Ok(mut intr)) => Box::pin(async move {
                    tokio::select! {
                        _ = term.recv() => {}
                        _ = intr.recv() => {}
                    }
                }),
                _ => {
                    tracing::warn!(
                        "could not install SIGTERM/SIGINT handlers; \
                        the daemon will run until the session finalizes"
                    );
                    Box::pin(std::future::pending::<()>())
                }
            }
        };

        let coord_sock = config.resolve_runtime_dir().join("coord.sock");
        let mut conn =
            match CoordinatorConn::connect(&coord_sock, CodecId::Postcard, config.hello_deadline())
                .await
            {
                Ok(c) => c,
                Err(e) => die!("coordinator connect: {e}"),
            };

        // §4.5/§8.6: launch, then — for a recognized claude we injected a crawmux-GENERATED
        // `--session-id` into — watch a bounded window for a fast startup rejection (a non-zero
        // exit). On one, relaunch ONCE WITHOUT `--session-id` (token-only hooks-degraded) rather
        // than hard-fail the claude path. `session_reject_window_ms = 0` disables the probe (no
        // relaunch, no added latency). Readiness is signalled AFTER this settles, so the launcher
        // attaches to the FINAL session (a fresh id on the relaunch is invisible to it).
        let mut spec = spec;
        // The §8.1 STARTING-clock base — stamped per attempt (first thing in the loop) so a
        // relaunch measures from ITS own spawn, not the (discarded) rejected one.
        let mut spawned_at;
        let session = loop {
            spawned_at = Instant::now();
            let mut session = match launch(&spec, &mut conn).await {
                Ok(s) => s,
                Err(e) => die!("launch: {e}"),
            };
            if !spec.suppress_session_id && session.expected_session_id.is_some() {
                if let Some(window) = config.session_reject_window() {
                    if let Some(code) = detect_startup_rejection(&mut session, window).await {
                        tracing::warn!(
                            exit_code = code,
                            "claude exited immediately with a crawmux-generated --session-id \
                             (suspected §8.6 rejection); relaunching once WITHOUT --session-id \
                             (token-only hooks-degraded, §4.5)"
                        );
                        teardown_rejected_launch(session, &mut conn, code).await;
                        spec.suppress_session_id = true;
                        // The Deregister ends this per-instance HOST_COORD connection, so the
                        // relaunch needs a fresh one to reserve its (new) id.
                        conn = match CoordinatorConn::connect(
                            &coord_sock,
                            CodecId::Postcard,
                            config.hello_deadline(),
                        )
                        .await
                        {
                            Ok(c) => c,
                            Err(e) => die!("coordinator reconnect for the §4.5 relaunch: {e}"),
                        };
                        continue;
                    }
                }
            }
            break session;
        };

        // Ready: the launcher learns the id + attach endpoint and can attach.
        let payload = format!("{}\n{}", session.instance_id, session.attach_path.display());
        if let Some(h) = handle.take() {
            if h.signal_ready(payload.as_bytes()).is_err() {
                // The launcher is gone (e.g. Ctrl-C'd) — the daemon carries
                // on; the operator can `crawmux attach` later.
                tracing::debug!("readiness pipe closed before ready");
            }
        }

        let outcome = run_with_backend(conn, session, &config, size, spawned_at, shutdown).await;
        match outcome {
            // A clean end — including §15 headless survival (the child ran to completion through a
            // Coordinator outage; the host kept serving it and finalized locally).
            Ok(
                SessionOutcome::Finalized
                | SessionOutcome::Shutdown
                | SessionOutcome::HeadlessExited,
            ) => 0,
            Err(e) => {
                tracing::error!(error = %e, "runtime assembly failed");
                1
            }
        }
    });
    std::process::exit(code);
}

/// §4.5/§8.6: poll for a **fast startup exit** of the just-launched child within `window`.
/// Returns `Some(exit_code)` if it exits **non-zero** (a suspected rejection of the crawmux-
/// generated `--session-id`), or `None` if it is still running at the deadline (the normal
/// case) or exits cleanly (not a rejection). `try_wait` reaps the child, so a real exit leaves
/// no zombie; a child that merely blocks on a full PTY-master buffer reads as "still running"
/// and is unblocked once `run_instance` starts draining the master.
async fn detect_startup_rejection(
    session: &mut crawmux_host::supervisor::RunningSession,
    window: std::time::Duration,
) -> Option<i32> {
    // `checked_add` so even a pathological window cannot panic on the `Instant` add (a `None`
    // deadline then disables the probe rather than overflowing). The window is also clamped in
    // `Config::session_reject_window`.
    let deadline = Instant::now().checked_add(window);
    loop {
        // Check the deadline BEFORE observing the child, so an exit seen at/after the window is
        // NOT counted as a rejection — the window strictly bounds detection.
        if deadline.is_none_or(|d| Instant::now() >= d) {
            return None;
        }
        match session.child.try_wait() {
            Ok(Some(status)) if status.success() => return None,
            Ok(Some(status)) => return Some(status.code().unwrap_or(-1)),
            Ok(None) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            Err(_) => return None, // cannot determine → do not relaunch
        }
    }
}

/// Tear down the rejected first launch before the §4.5 relaunch: `Deregister` the instance from
/// the Coordinator, then finalize its on-disk state (unlink descriptor/sockets, close fds) — the
/// same best-effort pattern a normal session-end uses (`run_session` shutdown). The direct child
/// is already reaped (by [`detect_startup_rejection`]'s `try_wait`); we deliberately do **not**
/// re-`killpg` its `child_pgid` — per `session.rs`'s §13 policy, re-signalling a *reaped* child's
/// group could hit a **reused** process group (and a `--session-id`-rejecting claude exits during
/// arg-parse with no group members anyway).
///
/// This is best-effort, exactly like a normal session-end Deregister (`run_session` shutdown):
/// an `Ok` means the frame was flushed to the socket, and with ordered AF_UNIX delivery the
/// Coordinator consumes it (removing the record) ahead of this connection's close. The residual
/// rare edge — a write error, or the Coordinator dying between the write and consuming it — leaves
/// the record to the Coordinator's host-gone/liveness handling (`apply_host_gone` marks it
/// EXITED-lingering); the same limitation the established best-effort Deregister carries, on a
/// path that never fires with a fresh UUID anyway.
async fn teardown_rejected_launch(
    session: crawmux_host::supervisor::RunningSession,
    conn: &mut CoordinatorConn,
    exit_code: i32,
) {
    let id = session.instance_id.clone();
    if let Err(e) = conn
        .deregister(
            id,
            Some(exit_code),
            "crawmux-generated --session-id rejected; relaunching without it".into(),
        )
        .await
    {
        tracing::warn!(error = %e, "could not Deregister the rejected launch; left to the Coordinator host-gone/liveness handling");
    }
    crawmux_host::teardown::finalize(session);
}

/// Run the instance with the §14-selected VT backend. Each arm hands
/// [`run_instance`] a **factory** (not a constructed backend): the backend is
/// built on `run_instance`'s dedicated backend thread, so the `!Send`
/// `libghostty-vt` backend never crosses a thread boundary (see
/// `host_runtime`). GhosttyVt is the runtime default (D29); when this build
/// lacks the `ghostty-vt` Cargo feature it falls back to Alacritty (the
/// documented degraded-preview backend) with a warning. A feature-ON ghostty
/// **init** failure is a hard launch error (surfaced, not silently degraded —
/// the operator opted into the real backend).
async fn run_with_backend(
    conn: CoordinatorConn,
    session: crawmux_host::supervisor::RunningSession,
    config: &Config,
    size: Size,
    spawned_at: Instant,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<SessionOutcome, crawmux_host::host_runtime::RuntimeError> {
    use crawmux_core::config::VtBackend as Kind;
    // `size` is the SAME resolved (cap-clamped) grid the LaunchSpec used, so the
    // backend and the PTY winsize agree (esp. under `--size`).
    let glyphs = config.max_glyph_bytes;
    let opts = EncodeOptions::default();
    let cfg = config.clone();

    match config.vt_backend {
        #[cfg(feature = "ghostty-vt")]
        Kind::GhosttyVt => {
            run_instance(
                conn,
                session,
                move || {
                    crawmux_vt::GhosttyBackend::new(size.cols, size.rows, glyphs)
                        .map_err(|e| std::io::Error::other(e.to_string()))
                },
                cfg,
                opts,
                spawned_at,
                shutdown,
            )
            .await
        }
        #[cfg(not(feature = "ghostty-vt"))]
        Kind::GhosttyVt => {
            tracing::warn!("built without the ghostty-vt feature; using alacritty (degraded, D29)");
            run_instance(
                conn,
                session,
                move || {
                    Ok(crawmux_vt::AlacrittyBackend::new(
                        size.cols, size.rows, glyphs,
                    ))
                },
                cfg,
                opts,
                spawned_at,
                shutdown,
            )
            .await
        }
        Kind::Alacritty => {
            run_instance(
                conn,
                session,
                move || {
                    Ok(crawmux_vt::AlacrittyBackend::new(
                        size.cols, size.rows, glyphs,
                    ))
                },
                cfg,
                opts,
                spawned_at,
                shutdown,
            )
            .await
        }
        Kind::Vt100 => {
            run_instance(
                conn,
                session,
                move || Ok(crawmux_vt::Vt100Backend::new(size.cols, size.rows, glyphs)),
                cfg,
                opts,
                spawned_at,
                shutdown,
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    /// Parse `run` args the way `cmd_run` does (synthetic argv[0]).
    fn parse(v: &[&str]) -> Result<RunArgs, clap::Error> {
        let argv =
            std::iter::once(OsString::from("crawmux run")).chain(v.iter().map(OsString::from));
        RunArgs::try_parse_from(argv)
    }

    fn os(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    #[test]
    fn empty_args_run_the_default_program() {
        let a = parse(&[]).unwrap();
        assert!(!a.no_attach && a.name.is_none() && a.command.is_empty());
    }

    #[test]
    fn flags_and_trailing_command() {
        let a = parse(&[
            "--no-attach",
            "--name",
            "web",
            "--",
            "claude",
            "--dangerously",
        ])
        .unwrap();
        assert!(a.no_attach);
        assert_eq!(a.name.as_deref(), Some("web"));
        // Everything after `--` is the child's, including a `--flag`.
        assert_eq!(a.command, os(&["claude", "--dangerously"]));
    }

    #[test]
    fn a_bare_command_with_child_flags_needs_no_separator() {
        // trailing_var_arg + allow_hyphen_values: the first positional starts the
        // command and its `-`-flags ride along, so `run claude --foo` works without
        // an explicit `--` (the docker-style convention).
        let a = parse(&["claude", "--dangerously-skip-permissions"]).unwrap();
        assert_eq!(a.command, os(&["claude", "--dangerously-skip-permissions"]));
    }

    #[test]
    fn the_full_flag_set_parses() {
        let a = parse(&[
            "--description",
            "a session",
            "--cwd",
            "/tmp/work",
            "--size",
            "120x40",
            "--runtime-dir",
            "/run/rt",
            "--host-label",
            "laptop",
            "--no-coordinator-autostart",
            "--",
            "sleep",
            "1",
        ])
        .unwrap();
        assert_eq!(a.description.as_deref(), Some("a session"));
        assert_eq!(a.cwd, Some(PathBuf::from("/tmp/work")));
        assert_eq!(
            a.size,
            Some(Size {
                cols: 120,
                rows: 40
            })
        );
        assert_eq!(a.runtime_dir, Some(PathBuf::from("/run/rt")));
        assert_eq!(a.host_label.as_deref(), Some("laptop"));
        assert!(a.no_coordinator_autostart);
        assert_eq!(a.command, os(&["sleep", "1"]));
    }

    #[test]
    fn a_bad_flag_value_is_a_usage_error() {
        // A malformed flag VALUE is a clap usage error (exit 2). (A leading
        // unknown `--flag` before any program is instead taken as the command,
        // per trailing_var_arg — the docker-style behavior above.)
        let e = parse(&["--size", "not-a-size"]).unwrap_err();
        assert_eq!(e.exit_code(), 2);
    }

    #[test]
    fn a_bad_size_is_rejected() {
        assert!(parse(&["--size", "wide"]).is_err());
        assert!(parse(&["--size", "0x40"]).is_err());
        assert!(parse(&["--size", "80x0"]).is_err());
        assert_eq!(
            parse_size("100x30").unwrap(),
            Size {
                cols: 100,
                rows: 30
            }
        );
    }
}
