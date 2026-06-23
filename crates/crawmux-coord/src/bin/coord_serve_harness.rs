//! A single-threaded harness that drives [`crawmux_coord::detach_and_serve`] for the
//! M4 line-70 integration test. A fresh process `main()` is single-threaded, so the
//! `unsafe` double-fork inside `detach_and_serve` is sound here (unlike the
//! multi-threaded `cargo test` process). The launcher prints the readiness outcome
//! (incl. the bound `coord.sock` path) to stdout, then exits — the detached daemon
//! keeps serving independently (§5.3), and the test connects to it.
//!
//! Env knobs:
//! - `HARNESS_RT` — the runtime dir to bind `coord.sock` in (a secure 0700 dir, set by
//!   the test).
//! - `HARNESS_TIMEOUT_MS` — the launcher's readiness deadline (optional).
//! - `HARNESS_MAX_SECS` — the daemon's self-exit safety net (default 30s) so a daemon
//!   the test fails to SIGTERM still self-reaps.
//! - `HARNESS_REPLACE` — `none` (default) | `replace` | `force`: the §5.4 election
//!   takeover policy (`--replace` / `--replace --force`).
//! - `HARNESS_AUTOSTARTED` — `1` to mark the Coordinator auto-started (so it honors
//!   `coordinator_idle_shutdown`); default `0` (explicit `serve`).
//! - `HARNESS_IDLE_SECS` — set `coordinator_idle_shutdown` (idle self-exit) in seconds.

#[cfg(unix)]
fn main() {
    use std::path::PathBuf;
    use std::time::Duration;

    use crawmux_coord::{detach_and_serve, DetachOutcome, ReplaceMode};
    use crawmux_core::config::Config;
    use crawmux_core::daemonize::Readiness;

    let runtime_dir = std::env::var_os("HARNESS_RT").map(PathBuf::from);
    let coordinator_idle_shutdown_secs = std::env::var("HARNESS_IDLE_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok());
    // A small kill grace keeps the wedged-owner replace/force election test fast.
    let kill_grace_secs = std::env::var("HARNESS_KILL_GRACE_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(Config::default().kill_grace_secs);
    let config = Config {
        runtime_dir,
        coordinator_idle_shutdown_secs,
        kill_grace_secs,
        ..Config::default()
    };

    let readiness_timeout = std::env::var("HARNESS_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_millis);
    let max_lifetime = std::env::var("HARNESS_MAX_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map_or(Some(Duration::from_secs(30)), |s| {
            Some(Duration::from_secs(s))
        });

    let replace_mode = match std::env::var("HARNESS_REPLACE").as_deref() {
        Ok("replace") => ReplaceMode::Replace,
        Ok("force") => ReplaceMode::Force,
        _ => ReplaceMode::None,
    };
    let autostarted = std::env::var("HARNESS_AUTOSTARTED").as_deref() == Ok("1");

    // SAFETY: this binary's `main` is single-threaded (no runtime/threads built yet).
    let outcome = unsafe {
        detach_and_serve(
            config,
            replace_mode,
            autostarted,
            readiness_timeout,
            max_lifetime,
        )
    }
    .expect("detach_and_serve");

    match outcome {
        DetachOutcome::Launcher(readiness) => {
            // SAFETY: argless getters.
            let lpid = unsafe { libc::getpid() };
            let lsid = unsafe { libc::getsid(0) };
            let tail = match readiness {
                Readiness::Ready(p) => format!("READY sock={}", String::from_utf8_lossy(&p)),
                Readiness::Failed(m) => format!("FAILED {m}"),
                Readiness::Died => "DIED".to_string(),
                Readiness::Timeout => "TIMEOUT".to_string(),
            };
            // The daemon already redirected ITS stdout to /dev/null; this is the
            // launcher's stdout, captured by the test.
            println!("LAUNCHER lpid={lpid} lsid={lsid} {tail}");
        }
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("coord_serve_harness is unix-only");
    std::process::exit(2);
}
