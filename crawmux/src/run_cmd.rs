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
    match readiness {
        Readiness::Ready(_) => Ok(()),
        // A concurrent `run` may have won the §5.4 election first — that IS a
        // running Coordinator. Re-check before failing.
        Readiness::Failed(msg) => {
            if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
                Ok(())
            } else {
                Err(format!(
                    "the Coordinator could not start: {msg}\n\
                     (try `crawmux serve` manually to see the full error)"
                ))
            }
        }
        Readiness::Died => Err("the auto-started Coordinator died before becoming ready \
             (try `crawmux serve` manually to see the full error)"
            .into()),
        Readiness::Timeout => Err(format!(
            "the auto-started Coordinator did not become ready within {READINESS_TIMEOUT:?}"
        )),
    }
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
    let settings_paths: Vec<_> = bundle.iter().map(|b| b.settings.clone()).collect();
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
    let payload = match readiness {
        Readiness::Ready(p) => p,
        Readiness::Failed(msg) => {
            eprintln!("crawmux run: launch failed: {msg}");
            return 1;
        }
        Readiness::Died => {
            eprintln!("crawmux run: the session daemon died before becoming ready");
            return 1;
        }
        Readiness::Timeout => {
            eprintln!("crawmux run: the session daemon did not become ready in time");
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

    let cwd = std::env::current_dir()
        .unwrap_or_else(|_| "/".into())
        .to_string_lossy()
        .to_string();
    let size = resolve_size(None, &config);
    // Default name for the line-115 minimal surface: the sanitized program
    // basename (line 116 owns `<program>-<id>` + resolution).
    let basename = Path::new(&program)
        .file_name()
        .map(|b| b.to_string_lossy().to_string())
        .unwrap_or_else(|| "session".into());
    let name = sanitize::sanitize_to_printable(&basename, 64);

    let spec = LaunchSpec {
        runtime_dir: config.resolve_runtime_dir(),
        host_id: identity.host_id,
        host_label: identity.host_label.clone(),
        program: program.clone(),
        args: child_args,
        cwd,
        name,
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

        // The daemon runs until SIGTERM/SIGINT (or the session finalizes).
        let shutdown = async {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
            let mut int = signal(SignalKind::interrupt()).expect("SIGINT handler");
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
        };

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
