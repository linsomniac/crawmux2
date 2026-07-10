//! `crawmux` — the multi-call CLI binary dispatching the subcommands
//! `serve`/`run`/`attach`/`ui`/`ls`/`kill`/`hook-report`/`init`/`diag`
//! (impl-guide §2/ID1; spec §11).
//!
//! This top level is a small hand-rolled multiplexer over `argv[1]`; every
//! user-facing subcommand's option surface is then a `clap` `Parser`, so each of
//! `run`/`serve`/`init`/`attach`/`kill`/`ls`/`ui`/`diag` carries its own real
//! `--help` and shares clap's usage-error exit code (2). The multiplexer (not a
//! unified top-level `clap` parser) is deliberate: it keeps the two load-bearing
//! invariants trivial — the `hook-report` fast path (below) stays ahead of ALL
//! clap machinery, and `run`/`serve` reach their fork on this single-threaded
//! path before any runtime exists. The `hook-report` fast path (§8.3/§9.4):
//! Claude invokes `crawmux hook-report --source <mode>` on every status hook, so
//! it is a real, bounded, always-exit-0 entry point dispatched here directly and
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
        // No/unknown subcommand → usage. Per-command help lives on each
        // subcommand (`crawmux <cmd> --help`, all clap-backed); this top-level
        // usage is the hand-rolled index.
        Some("--version" | "-V" | "version") => {
            println!("crawmux {}", env!("CARGO_PKG_VERSION"));
            std::process::exit(0);
        }
        Some("--help" | "-h" | "help") => {
            print!("{USAGE}");
            std::process::exit(0);
        }
        None => {
            print!("{USAGE}");
            std::process::exit(2);
        }
        Some(other) => {
            eprintln!("crawmux: unknown command {other:?}\n\n{USAGE}");
            std::process::exit(2);
        }
    }
}

/// Top-level usage. Every user-facing subcommand also takes its own `--help`;
/// the internal `hook-report` is the exception (it is the always-exit-0 §18 fast
/// path — it accepts any args and prints nothing).
#[cfg(unix)]
const USAGE: &str = "\
crawmux — coordinate many terminal sessions

Usage: crawmux <command> [options]

Commands:
  run [opts] [--] <cmd...>   Launch a session under a Coordinator (§4.4)
  attach <name|id> [--steal] Attach a controller viewer to a session
  ls [--json] [--history <id>]  List sessions / one session's status history
  kill <name|id> [--grace <s>] [--force]  Terminate a running session
  ui                         Open the interactive dashboard
  serve [--replace [--force]]  Run the Coordinator (detached)
  init [--check | --uninstall]  Install/verify/remove the Claude hook bundle
  diag                       Dump Coordinator diagnostics as JSON
  hook-report --source <m>   (internal) the Claude status-hook reporter

Options:
  -h, --help                 Show this help
  -V, --version              Show the crawmux version

Options for each command are shown above; every user-facing command takes `--help` for full detail
(hook-report is internal: it accepts any args and always exits 0).
";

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
    eprintln!("crawmux: unsupported platform (crawmux runs on Unix only)");
    std::process::exit(2);
}
