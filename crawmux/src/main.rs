//! `crawmux` — the multi-call CLI binary dispatching the subcommands
//! `serve`/`run`/`attach`/`ui`/`ls`/`kill`/`hook-report`/`init`/`diag`
//! (impl-guide §2/ID1; spec §11).
//!
//! The full clap CLI lands at M7. The `hook-report` fast path is built at M6
//! (line 102): Claude invokes `crawmux hook-report --source <mode>` on every
//! status hook, so it must be a real, bounded, always-exit-0 entry point now —
//! it is dispatched here directly, ahead of the (still-pending) clap surface, and
//! never loads config (env-only, §13).

#[cfg(unix)]
mod admin;
#[cfg(unix)]
mod cli;
#[cfg(unix)]
mod run_cmd;

#[cfg(unix)]
fn main() {
    let mut args = std::env::args_os();
    let _argv0 = args.next();
    let first = args.next();
    let sub = first.as_deref().map(|s| s.to_string_lossy().into_owned());
    let rest: Vec<std::ffi::OsString> = args.collect();

    match sub.as_deref() {
        Some("hook-report") => std::process::exit(dispatch_hook_report(&rest)),
        // `crawmux run` (M7 line 115). NB: run_cmd forks (daemonize) — it must be
        // reached on this single-threaded path, before any runtime exists.
        Some("run") => std::process::exit(run_cmd::cmd_run(&rest)),
        // §11.3 resolution + read/act subcommands (M7 line 117).
        Some("attach") => std::process::exit(cli::cmd_attach(&rest)),
        Some("kill") => std::process::exit(cli::cmd_kill(&rest)),
        Some("ls") => std::process::exit(cli::cmd_ls(&rest)),
        Some("ui") => std::process::exit(cli::cmd_ui(&rest)),
        // The Coordinator + hook-bundle admin commands (M7 line 119). NB: `serve`
        // forks a detached daemon — like `run`, it must be reached on this
        // single-threaded path before any runtime exists.
        Some("serve") => std::process::exit(admin::cmd_serve(&rest)),
        Some("init") => std::process::exit(admin::cmd_init(&rest)),
        Some("diag") => std::process::exit(cli::cmd_diag(&rest)),
        // The optional top-level clap surface (`crawmux --help`) is line 119's polish.
        _ => {
            eprintln!("crawmux: not yet implemented (build phase in progress)");
            std::process::exit(2);
        }
    }
}

/// `crawmux hook-report` — the §8.3/§9.4 status reporter. **Always returns 0**
/// (the §18 fire-and-forget invariant): the whole dispatch is wrapped in
/// `catch_unwind` so even a main-thread panic exits 0, never 2.
#[cfg(unix)]
fn dispatch_hook_report(rest: &[std::ffi::OsString]) -> i32 {
    use crawmux_host::hook_report::{
        injected_marker_present, run, Env, Source, DEADLINE, MAX_HOOK_STDIN_BYTES,
    };

    std::panic::catch_unwind(|| {
        let source = Source::parse_args(rest);
        let env = Env::from_process_env();
        let marker = injected_marker_present();
        let ts_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        run(
            source,
            env,
            marker,
            std::io::stdin(),
            MAX_HOOK_STDIN_BYTES,
            DEADLINE,
            ts_ms,
        )
    })
    .unwrap_or(0)
}

#[cfg(not(unix))]
fn main() {
    eprintln!("crawmux: not yet implemented (build phase in progress)");
    std::process::exit(2);
}
