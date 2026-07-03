//! `crawmux run` (M7 line 115, slice 15a-4): the operator-facing launch flow —
//! **ensure-Coordinator → fork the host daemon → ReserveId/bind/spawn/register →
//! controller attach (with the mandatory initial §6.4 `Resize`)**; `--no-attach`
//! skips the attach and prints the instance id.
//!
//! Minimal surface on purpose: this slice wires the FLOW; the full §4.4 flag set
//! (`--name`/`--cwd`/`--size`/`--no-coordinator-autostart`/…) is checklist line
//! 117 and the full clap CLI is line 118. Arguments: `crawmux run [--no-attach]
//! [--] <cmd…>`; with no `<cmd…>` the §14 default program (`claude`) runs.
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
use std::path::Path;
use std::time::{Duration, Instant};

use crawmux_coord::daemon::{detach_and_serve, DetachOutcome};
use crawmux_coord::election::ReplaceMode;
use crawmux_core::config::Config;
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

/// Parsed `run` arguments (the line-115 minimal set).
struct RunArgs {
    no_attach: bool,
    /// `argv[0]` + args of the child; empty → the §14 default program.
    command: Vec<OsString>,
}

fn parse_args(rest: &[OsString]) -> Result<RunArgs, String> {
    let mut no_attach = false;
    let mut command = Vec::new();
    let mut iter = rest.iter();
    for a in iter.by_ref() {
        if a == "--no-attach" {
            no_attach = true;
        } else if a == "--" {
            command.extend(iter.cloned());
            break;
        } else if a.to_string_lossy().starts_with('-') {
            return Err(format!(
                "unknown flag {:?} (the full flag set is a later milestone step; \
                 supported here: --no-attach, -- <cmd...>)",
                a
            ));
        } else {
            // First non-flag token starts the command.
            command.push(a.clone());
            command.extend(iter.cloned());
            break;
        }
    }
    Ok(RunArgs { no_attach, command })
}

/// Make sure a Coordinator is reachable at `$RT/coord.sock`, auto-starting one
/// (§5.4) when it is not. Single-threaded contract: called before any runtime.
fn ensure_coordinator(config: &Config) -> Result<(), String> {
    let sock = config.resolve_runtime_dir().join("coord.sock");
    if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
        return Ok(());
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
    // AIDEV-TODO(M7 lines 117/118): §5.4 further specifies treating a post-connect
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
    let args = match parse_args(rest) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("crawmux run: {e}");
            return 2;
        }
    };

    let config = match Config::load(None) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("crawmux run: config: {e}");
            return 1;
        }
    };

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

    if let Err(e) = ensure_coordinator(&config) {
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

    // SAFETY: single-threaded up to here (config/dirs/autostart/probe are all
    // synchronous; no runtime, no threads). Only the daemon builds a runtime.
    match unsafe { daemonize(Some(READINESS_TIMEOUT)) } {
        Err(e) => {
            eprintln!("crawmux run: daemonize: {e}");
            1
        }
        Ok(Daemonized::Launcher(readiness)) => launcher_side(&config, args.no_attach, readiness),
        Ok(Daemonized::Daemon(handle)) => {
            daemon_main(config, handle, program, child_args, plan) // -> !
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

    // §4.4: the child inherits the OPERATOR's cwd, captured here POST-fork. This
    // relies on `daemonize` NOT chdir'ing (it does not — a `chdir("/")` there,
    // the classic daemon(3) step, would silently break §4.4; see its docs). On a
    // (rare) unreadable cwd we WARN and fall back to "/" rather than fail silently.
    let cwd = match std::env::current_dir() {
        Ok(d) => d.to_string_lossy().to_string(),
        Err(e) => {
            tracing::warn!(error = %e, "cannot read the launch cwd; the child will run in /");
            "/".to_string()
        }
    };
    let size = resolve_size(None, &config);
    // §11.3 default name: the sanitized program basename; `launch` appends
    // `-<instance_id>` (via `name_is_default`) once the id is reserved, so cap the
    // basename modestly to keep `<program>-<id>` tidy. (`--name` is line 117's
    // full-flags step, which will pass an explicit name + `name_is_default: false`.)
    let basename = Path::new(&program)
        .file_name()
        .map(|b| b.to_string_lossy().to_string())
        .unwrap_or_else(|| "session".into());
    let name = sanitize::sanitize_to_printable(&basename, 48);

    let spec = LaunchSpec {
        runtime_dir: config.resolve_runtime_dir(),
        host_id: identity.host_id,
        host_label: identity.host_label.clone(),
        program: program.clone(),
        args: child_args,
        cwd,
        name,
        // §11.3: unnamed launch → the default `<program>-<id>` (launch appends the id).
        name_is_default: true,
        description: String::new(),
        size,
        persist_argv: config.persist_argv,
        claude_program: config.program.clone(),
        reserve_max_attempts: RESERVE_MAX_ATTEMPTS,
        kill_grace: config.kill_grace(),
        hook_delivery: plan,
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

        let spawned_at = Instant::now();
        let session = match launch(&spec, &mut conn).await {
            Ok(s) => s,
            Err(e) => die!("launch: {e}"),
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

        let outcome = run_with_backend(conn, session, &config, spawned_at, shutdown).await;
        match outcome {
            Ok(SessionOutcome::Finalized | SessionOutcome::Shutdown) => 0,
            Ok(SessionOutcome::Disconnected(e)) => {
                tracing::warn!(error = %e, "coordinator connection permanently lost");
                1
            }
            Err(e) => {
                tracing::error!(error = %e, "runtime assembly failed");
                1
            }
        }
    });
    std::process::exit(code);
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
    spawned_at: Instant,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<SessionOutcome, crawmux_host::host_runtime::RuntimeError> {
    use crawmux_core::config::VtBackend as Kind;
    let size = resolve_size(None, config);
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

    fn argv(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    #[test]
    fn empty_args_run_the_default_program() {
        let a = parse_args(&argv(&[])).unwrap();
        assert!(!a.no_attach);
        assert!(
            a.command.is_empty(),
            "empty command → the §14 default program"
        );
    }

    #[test]
    fn the_no_attach_flag_is_parsed() {
        let a = parse_args(&argv(&["--no-attach"])).unwrap();
        assert!(a.no_attach);
        assert!(a.command.is_empty());
    }

    #[test]
    fn no_attach_then_double_dash_then_command() {
        let a = parse_args(&argv(&["--no-attach", "--", "claude", "--dangerously"])).unwrap();
        assert!(a.no_attach);
        // Everything after `--` is the child's, including a `--flag`.
        assert_eq!(a.command, argv(&["claude", "--dangerously"]));
    }

    #[test]
    fn a_bare_command_starts_at_the_first_non_flag() {
        // The first non-flag token and everything after it is the command — a
        // later `--verbose` belongs to the child, not to crawmux.
        let a = parse_args(&argv(&["sleep", "60", "--verbose"])).unwrap();
        assert!(!a.no_attach);
        assert_eq!(a.command, argv(&["sleep", "60", "--verbose"]));
    }

    #[test]
    fn double_dash_first_passes_flags_through_to_the_child() {
        let a = parse_args(&argv(&["--", "--no-attach"])).unwrap();
        assert!(!a.no_attach, "after `--`, --no-attach is the CHILD's arg");
        assert_eq!(a.command, argv(&["--no-attach"]));
    }

    #[test]
    fn an_unknown_leading_flag_is_a_usage_error() {
        assert!(parse_args(&argv(&["--bogus"])).is_err());
    }
}
