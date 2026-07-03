//! `crawmux serve` + `crawmux init` (M7 line 119): the two no-wire-change admin
//! subcommands — start the Coordinator, and install/verify/remove the global
//! Claude hook bundle. Both are synchronous, pre-runtime work (serve forks a
//! detached daemon exactly like the `run` auto-start; init is plain file ops).

#![cfg(unix)]

use std::ffi::OsString;
use std::time::Duration;

use clap::Parser;

use crawmux_coord::daemon::{detach_and_serve, DetachOutcome};
use crawmux_coord::election::ReplaceMode;
use crawmux_core::config::Config;
use crawmux_core::daemonize::Readiness;
use crawmux_host::hook_install::{
    self, BundlePaths, BundleState, InstallOutcome, UninstallOutcome,
};

/// How long to wait for the detached Coordinator's readiness record.
const READINESS_TIMEOUT: Duration = Duration::from_secs(20);

/// Parse a subcommand's args via clap (synthetic `argv[0]` = the command name);
/// on error clap has already printed usage/help, so return its exit code.
fn parse<T: Parser>(name: &'static str, rest: &[OsString]) -> Result<T, i32> {
    let argv = std::iter::once(OsString::from(name)).chain(rest.iter().cloned());
    T::try_parse_from(argv).map_err(|e| {
        let _ = e.print();
        e.exit_code()
    })
}

/// `crawmux serve [--replace [--force]]` — run the Coordinator (§11.1). Detaches
/// a double-forked daemon (§5.4) exactly like the `run`/`ui` auto-start, but with
/// `autostarted = false` (no idle shutdown — an explicit serve runs until
/// signalled) and the operator's takeover policy.
#[derive(Parser, Debug)]
#[command(name = "crawmux serve", about = "Run the Coordinator (detached)")]
struct ServeArgs {
    /// Take over a drained/exited older Coordinator (§5.4).
    #[arg(long)]
    replace: bool,
    /// With `--replace`: forcibly take over a **wedged-but-alive** Coordinator
    /// (`SIGTERM`→grace→`SIGKILL` the validated owner, §5.4). Requires `--replace`
    /// (the spec grammar is `--replace --force`).
    #[arg(long, requires = "replace")]
    force: bool,
}

pub fn cmd_serve(rest: &[OsString]) -> i32 {
    let args = match parse::<ServeArgs>("crawmux serve", rest) {
        Ok(a) => a,
        Err(code) => return code,
    };
    let config = match Config::load(None) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("crawmux serve: config: {e}");
            return 1;
        }
    };
    let mode = if args.force {
        ReplaceMode::Force
    } else if args.replace {
        ReplaceMode::Replace
    } else {
        ReplaceMode::None
    };
    let sock = config.resolve_runtime_dir().join("coord.sock");

    // SAFETY: single-threaded — no runtime/threads exist in this process yet
    // (only the post-fork daemon builds one). detach_and_serve validates the
    // runtime dir itself before binding.
    let outcome = match unsafe {
        detach_and_serve(config.clone(), mode, false, Some(READINESS_TIMEOUT), None)
    } {
        Ok(o) => o,
        Err(e) => {
            eprintln!("crawmux serve: {e}");
            return 1;
        }
    };
    let DetachOutcome::Launcher(readiness) = outcome;
    match readiness {
        Readiness::Ready(_) => {
            println!("Coordinator listening at {}", sock.display());
            0
        }
        Readiness::Failed(msg) => {
            eprintln!("crawmux serve: {msg}");
            if mode == ReplaceMode::None {
                eprintln!(
                    "(a drained owner: `crawmux serve --replace`; a wedged-but-alive one: \
                     `crawmux serve --replace --force`)"
                );
            }
            1
        }
        Readiness::Died => {
            eprintln!(
                "crawmux serve: the Coordinator died during startup \
                 (see the daemon log under {}/logs/)",
                config.state_dir().display()
            );
            1
        }
        Readiness::Timeout => {
            eprintln!(
                "crawmux serve: the Coordinator did not become ready within {READINESS_TIMEOUT:?}"
            );
            1
        }
    }
}

/// `crawmux init [--check | --uninstall]` — the §8.3 global Claude hook bundle
/// (exec-form hooks in `settings.json` + a `.crawmux-hooks.json` marker recording
/// the binary path + its content hash for drift detection). Plain `init`
/// installs/refreshes; `--check` reports the bundle state; `--uninstall` removes
/// it. Operates on the resolved `$CLAUDE_CONFIG_DIR` (else `$HOME/.claude`).
#[derive(Parser, Debug)]
#[command(
    name = "crawmux init",
    about = "Install/verify/remove the global Claude hook bundle"
)]
struct InitArgs {
    /// Report the bundle state (health/drift/security) without changing anything.
    #[arg(long)]
    check: bool,
    /// Remove crawmux's hooks and the marker.
    #[arg(long, conflicts_with = "check")]
    uninstall: bool,
}

pub fn cmd_init(rest: &[OsString]) -> i32 {
    let args = match parse::<InitArgs>("crawmux init", rest) {
        Ok(a) => a,
        Err(code) => return code,
    };
    let Some(paths) = BundlePaths::resolve() else {
        eprintln!(
            "crawmux init: cannot resolve the Claude config dir \
             (set $CLAUDE_CONFIG_DIR or $HOME)"
        );
        return 1;
    };

    if args.check {
        return init_check(&paths);
    }
    if args.uninstall {
        return match hook_install::uninstall(&paths) {
            Ok(UninstallOutcome::Removed) => {
                println!("hook bundle: removed");
                0
            }
            Ok(UninstallOutcome::NotInstalled) => {
                println!("hook bundle: nothing to remove");
                0
            }
            Err(e) => {
                eprintln!("crawmux init: uninstall failed: {e}");
                1
            }
        };
    }

    // Plain `init`: install/refresh, recording THIS binary's path + hash.
    let crawmux_abs = match std::env::current_exe() {
        Ok(p) => p,
        Err(e) => {
            eprintln!("crawmux init: cannot locate the crawmux binary: {e}");
            return 1;
        }
    };
    match hook_install::install(&crawmux_abs, &paths) {
        Ok(InstallOutcome::Installed) => {
            println!("hook bundle: installed at {}", paths.settings.display());
            0
        }
        Ok(InstallOutcome::Updated) => {
            println!("hook bundle: updated at {}", paths.settings.display());
            0
        }
        Ok(InstallOutcome::AlreadyCurrent) => {
            println!("hook bundle: already up to date");
            0
        }
        Err(e) => {
            eprintln!("crawmux init: install failed: {e}");
            1
        }
    }
}

/// `init --check`: print the bundle state and exit 0 iff it is healthy or simply
/// absent (a problem state — drift/insecure/broken — exits 1 so scripts notice).
fn init_check(paths: &BundlePaths) -> i32 {
    match hook_install::check(paths) {
        BundleState::Healthy => {
            println!("hook bundle: healthy ({})", paths.settings.display());
            0
        }
        BundleState::NotInstalled => {
            println!("hook bundle: not installed (run `crawmux init` to install)");
            0
        }
        BundleState::DriftedBinary => {
            eprintln!(
                "hook bundle: DRIFTED — the recorded crawmux binary changed or is missing; \
                 run `crawmux init` to refresh"
            );
            1
        }
        BundleState::MissingHooks => {
            eprintln!(
                "hook bundle: BROKEN — the marker exists but settings.json no longer carries \
                 crawmux's hooks; run `crawmux init`"
            );
            1
        }
        BundleState::Insecure => {
            eprintln!(
                "hook bundle: INSECURE — {} or its directory is group/other-writable (§13); \
                 fix the permissions before trusting it",
                paths.settings.display()
            );
            1
        }
        BundleState::Malformed => {
            eprintln!("hook bundle: settings.json or the marker is unreadable/unparseable");
            1
        }
    }
}
