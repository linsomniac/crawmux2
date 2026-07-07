//! Session teardown + finalize (spec §4.5 / §11.4).
//!
//! The authoritative `EXITED` + exit code come from **`wait()`-reaping the direct
//! child**, not from PTY-master EOF (the child may briefly outlive its tty). The
//! lifecycle has two stages:
//!
//! 1. **Stop + reap** — [`reap_exited`] (the child ended on its own; PtyIo saw
//!    master EOF) or [`terminate`] (operator `kill` / Coordinator `Terminate`).
//!    Both reap the direct child for the real status and return an [`ExitOutcome`],
//!    but **leave the runtime files in place**: an EXITED instance lingers,
//!    read-only attachable (the final grid + instance socket), until the operator
//!    dismisses it (§11.4).
//! 2. **Finalize** — [`finalize`] unlinks the descriptor + sockets, on dismissal
//!    (`FinalizeExited`, wired at M4) or host shutdown.
//!
//! Every reap is **time-bounded** (§4.5 "wait with a timeout"): a child wedged in
//! uninterruptible sleep cannot survive `SIGKILL` forever, but might briefly, so a
//! reap never hangs teardown — it falls back to an [`ExitReason::Other`] outcome.

#![cfg(unix)]

use std::process::{Child, ExitStatus};
use std::time::Duration;

use crawmux_core::wire::ExitReason;
use nix::sys::signal::Signal;

use crate::supervisor::RunningSession;

/// How often the bounded reap polls `try_wait`.
const POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Upper bound on the post-`SIGKILL` reap (§4.5). `SIGKILL` is uncatchable, so this
/// only elapses for a child stuck in uninterruptible (D-state) sleep; we then return
/// an [`ExitReason::Other`] outcome rather than hang teardown forever.
const FORCE_REAP_TIMEOUT: Duration = Duration::from_secs(5);

/// The terminal outcome of a session (§4.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitOutcome {
    /// The process exit code (`WEXITSTATUS`) if it exited normally; `None` if it was
    /// terminated by a signal or could not be reaped.
    pub exit_code: Option<i32>,
    /// The sanitized exit reason. `None` for a clean exit-0 (the success case needs
    /// no reason); otherwise a closed [`ExitReason`] variant.
    pub exit_reason: Option<ExitReason>,
}

impl ExitOutcome {
    /// The outcome when a child could not be reaped within the bound (it was killed,
    /// but its status is unavailable — e.g. it sat in uninterruptible sleep).
    fn unreapable() -> Self {
        Self {
            exit_code: None,
            exit_reason: Some(ExitReason::Other),
        }
    }
}

/// Map a reaped child's wait status to an [`ExitOutcome`] (§4.5). A `SIGKILL` we sent
/// and a crash both surface as [`ExitReason::Signal`] — the variant set is a closed,
/// sanitized enum, and the exit code (when present) carries the detail.
#[must_use]
pub fn classify_exit(status: ExitStatus) -> ExitOutcome {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(0), _) => ExitOutcome {
            exit_code: Some(0),
            exit_reason: None,
        },
        (Some(code), _) => ExitOutcome {
            exit_code: Some(code),
            exit_reason: Some(ExitReason::NonzeroExit),
        },
        (None, Some(_signal)) => ExitOutcome {
            exit_code: None,
            exit_reason: Some(ExitReason::Signal),
        },
        // Neither a normal exit nor a termination signal (should not occur for a
        // reaped child); classify defensively.
        (None, None) => ExitOutcome {
            exit_code: None,
            exit_reason: Some(ExitReason::Other),
        },
    }
}

/// Reap a session that ended on its own (PtyIo saw master EOF). Reaps the direct
/// child for the authoritative status. PTY EOF is only a *trigger* — the child may
/// briefly outlive its tty, and could even close its tty yet keep running, so this
/// waits at most `natural_grace` and then **escalates to a forced [`terminate`]**
/// rather than spinning forever. Leaves the runtime files in place (see [`finalize`]).
pub async fn reap_exited(session: &mut RunningSession, natural_grace: Duration) -> ExitOutcome {
    if let Ok(Some(status)) = reap(&mut session.child, natural_grace).await {
        return classify_exit(status); // exited on its own — the normal case
    }
    // It closed its tty but kept running (or a reap error) → force it down.
    terminate(session, Duration::ZERO).await
}

/// Tear a running session down (§4.5): `SIGTERM` the child's process group, wait up
/// to `grace`, and if it has not exited `SIGKILL` the group; then reap the direct
/// child for the authoritative status. Both reaps are time-bounded so teardown
/// always completes. Leaves the runtime files in place (see [`finalize`]).
pub async fn terminate(session: &mut RunningSession, grace: Duration) -> ExitOutcome {
    terminate_group(&mut session.child, session.child_pgid, grace).await
}

/// The lower-level §4.5 process-group teardown behind [`terminate`], over a bare
/// `(child, pgid)` rather than a full [`RunningSession`]: `SIGTERM` the group, wait up to
/// `grace`, then `SIGKILL` the group if it survives; reap the direct `child` for the
/// authoritative status. Both reaps are time-bounded so it always completes. Used where the
/// `RunningSession` is not yet assembled — the launch Register-rejection teardown (§5.2),
/// which has only the just-spawned child + its pgid.
pub async fn terminate_group(child: &mut Child, pgid: u32, grace: Duration) -> ExitOutcome {
    signal_group(pgid, Signal::SIGTERM);

    if let Ok(Some(status)) = reap(child, grace).await {
        return classify_exit(status); // exited within the grace window
    }

    // Still alive (or the grace reap errored) → force-kill the group (SIGKILL is
    // uncatchable) and reap within a bound.
    signal_group(pgid, Signal::SIGKILL);
    match reap(child, FORCE_REAP_TIMEOUT).await {
        Ok(Some(status)) => classify_exit(status),
        _ => ExitOutcome::unreapable(), // D-state / reap error: bounded, never hangs
    }
}

/// Unlink the instance's runtime files — the descriptor, the instance socket, and
/// the status socket (Claude only). Called when the operator dismisses the EXITED
/// instance (`FinalizeExited`, M4) or on host shutdown; until then the instance
/// lingers read-only attachable (§11.4). Consumes the session so its fds close.
pub fn finalize(session: RunningSession) {
    let _ = std::fs::remove_file(&session.descriptor_path);
    let _ = std::fs::remove_file(&session.attach_path);
    if let Some(status_path) = &session.status_path {
        let _ = std::fs::remove_file(status_path);
    }
}

/// Signal a whole process group (best-effort — the group may already be gone).
fn signal_group(pgid: u32, sig: Signal) {
    use nix::sys::signal::killpg;
    use nix::unistd::Pid;
    let _ = killpg(Pid::from_raw(pgid as i32), sig);
}

/// Poll-reap the direct child within `within`. `Ok(Some(status))` = reaped;
/// `Ok(None)` = not reaped before the deadline (still running); `Err` = `try_wait`
/// failed (e.g. the child was already reaped elsewhere — not expected). The status
/// always comes from a real `wait()`; we never fabricate one (§4.5).
async fn reap(child: &mut Child, within: Duration) -> std::io::Result<Option<ExitStatus>> {
    let poll = async {
        loop {
            match child.try_wait() {
                Ok(Some(status)) => return Ok(status),
                Ok(None) => tokio::time::sleep(POLL_INTERVAL).await,
                Err(e) => return Err(e),
            }
        }
    };
    match tokio::time::timeout(within, poll).await {
        Ok(Ok(status)) => Ok(Some(status)),
        Ok(Err(e)) => Err(e),
        Err(_elapsed) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::FakeCoordinatorClient;
    use crate::supervisor::{launch, LaunchSpec, RunningSession};
    use crawmux_core::config::Size;
    use crawmux_core::wire::HostId;
    use std::ffi::OsString;
    use std::os::unix::process::ExitStatusExt;
    use std::path::Path;
    use std::time::Instant;

    fn spec(runtime_dir: &Path, program: &str, args: &[&str]) -> LaunchSpec {
        LaunchSpec {
            runtime_dir: runtime_dir.to_path_buf(),
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            program: program.into(),
            args: args.iter().map(OsString::from).collect(),
            cwd: "/tmp".into(),
            name: "session".into(),
            name_is_default: false,
            description: String::new(),
            size: Size { cols: 80, rows: 24 },
            persist_argv: false,
            claude_program: "claude".into(),
            reserve_max_attempts: 16,
            kill_grace: Duration::from_secs(5),
            hook_delivery: None,
            suppress_session_id: false,
        }
    }

    async fn launch_sh(
        dir: &Path,
        script: &str,
        client: &mut FakeCoordinatorClient,
    ) -> RunningSession {
        launch(&spec(dir, "sh", &["-c", script]), client)
            .await
            .unwrap()
    }

    /// Poll until `path` exists or the deadline passes.
    async fn wait_for_file(path: &Path, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if path.exists() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    }

    /// Read a pid written into `path`, waiting for the file to appear + be non-empty.
    async fn read_pid(path: &Path) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok(s) = std::fs::read_to_string(path) {
                if let Ok(pid) = s.trim().parse::<i32>() {
                    return pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no pid written to {path:?}");
    }

    fn pid_alive(pid: i32) -> bool {
        use nix::sys::signal::kill;
        use nix::unistd::Pid;
        kill(Pid::from_raw(pid), None).is_ok()
    }

    /// Whether `pid` has terminated — gone entirely (reaped by init, the normal case)
    /// OR a zombie (state `Z`). Reading the zombie state means the check does not
    /// depend on WHO reaps the orphan: in a container where the test process is the
    /// subreaper, the killed grandchild lingers as a zombie that `kill(pid,0)` still
    /// reports as alive, so a plain ESRCH poll would false-fail.
    fn pid_terminated(pid: i32) -> bool {
        if !pid_alive(pid) {
            return true; // gone (reaped)
        }
        if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            // The state char is the field after the last ')'.
            if stat
                .rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                == Some("Z")
            {
                return true; // a zombie — dead, just not yet reaped
            }
        }
        false
    }

    async fn wait_until_terminated(pid: i32, within: Duration) -> bool {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if pid_terminated(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    #[tokio::test]
    async fn group_teardown_kills_a_grandchild_in_the_group() {
        // §18 DoD: SIGTERM->grace->SIGKILL on the child's group must reach a GRANDCHILD
        // in that group, not just the direct child. To genuinely exercise the SIGKILL
        // ESCALATION (not just the initial SIGTERM), BOTH the direct child (sh) and the
        // grandchild ignore TERM, so only the post-grace group SIGKILL can stop them.
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        let pid_marker = dir.path().join("gc.pid");
        let ready_marker = dir.path().join("gc.ready");
        // sh ignores TERM and backgrounds a grandchild SUBSHELL that also ignores TERM
        // and signals readiness AFTER installing its trap; sh records the subshell pid.
        let script = format!(
            "trap '' TERM; ( trap '' TERM; echo r > '{}'; sleep 300 ) & echo $! > '{}'; wait",
            ready_marker.display(),
            pid_marker.display()
        );
        let mut session = launch_sh(dir.path(), &script, &mut client).await;

        assert!(
            wait_for_file(&ready_marker, Duration::from_secs(5)).await,
            "grandchild did not install its TERM trap"
        );
        let gc = read_pid(&pid_marker).await;
        assert!(pid_alive(gc), "grandchild must be alive before teardown");
        // The grandchild really is in the direct child's process group (so a group
        // signal — not an accident — is what must reach it).
        let gc_pgid = nix::unistd::getpgid(Some(nix::unistd::Pid::from_raw(gc)))
            .expect("getpgid(grandchild)")
            .as_raw() as u32;
        assert_eq!(
            gc_pgid, session.child_pgid,
            "grandchild must be in the child's process group"
        );

        // Both ignore SIGTERM, so terminate must wait the grace then SIGKILL the group.
        let start = Instant::now();
        terminate(&mut session, Duration::from_millis(300)).await;
        assert!(
            start.elapsed() >= Duration::from_millis(250),
            "must escalate to SIGKILL after the grace (both ignore SIGTERM)"
        );
        assert!(
            wait_until_terminated(gc, Duration::from_secs(5)).await,
            "the group SIGKILL must reach the grandchild too"
        );
        finalize(session);
    }

    #[test]
    fn classify_exit_maps_status_to_reason() {
        assert_eq!(
            classify_exit(ExitStatus::from_raw(0)),
            ExitOutcome {
                exit_code: Some(0),
                exit_reason: None
            }
        );
        assert_eq!(
            classify_exit(ExitStatus::from_raw(3 << 8)),
            ExitOutcome {
                exit_code: Some(3),
                exit_reason: Some(ExitReason::NonzeroExit)
            }
        );
        assert_eq!(
            classify_exit(ExitStatus::from_raw(9)),
            ExitOutcome {
                exit_code: None,
                exit_reason: Some(ExitReason::Signal)
            }
        );
    }

    #[tokio::test]
    async fn terminate_reaps_but_leaves_files_until_finalize() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        let mut session = launch(&spec(dir.path(), "sleep", &["120"]), &mut client)
            .await
            .unwrap();
        let descriptor = session.descriptor_path.clone();
        let socket = session.attach_path.clone();

        // `sleep` terminates on SIGTERM, so it exits within the grace window.
        let outcome = terminate(&mut session, Duration::from_secs(5)).await;
        assert_eq!(outcome.exit_reason, Some(ExitReason::Signal));
        // EXITED instances linger read-only attachable (§11.4) — NOT unlinked yet.
        assert!(
            descriptor.exists() && socket.exists(),
            "runtime files must linger until finalize"
        );

        finalize(session);
        assert!(
            !descriptor.exists() && !socket.exists(),
            "finalize unlinks the runtime files"
        );
    }

    #[tokio::test]
    async fn terminate_escalates_to_sigkill_when_sigterm_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        let marker = dir.path().join("trap-ready");
        // The shell ITSELF ignores SIGTERM and signals (via the marker) once the trap
        // is installed — so the test never races the still-starting shell.
        let script = format!(
            "trap '' TERM; echo ready > '{}'; while :; do sleep 1; done",
            marker.display()
        );
        let mut session = launch_sh(dir.path(), &script, &mut client).await;
        assert!(
            wait_for_file(&marker, Duration::from_secs(5)).await,
            "shell did not install its TERM trap"
        );

        let grace = Duration::from_millis(300);
        let start = Instant::now();
        let outcome = terminate(&mut session, grace).await;
        // It survived SIGTERM, so terminate must have waited (essentially) the full
        // grace before the SIGKILL that actually ended it.
        assert!(
            start.elapsed() >= Duration::from_millis(290),
            "must wait the grace window before escalating to SIGKILL"
        );
        assert_eq!(outcome.exit_reason, Some(ExitReason::Signal));
        finalize(session);
    }

    #[tokio::test]
    async fn reap_exited_classifies_a_natural_exit() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        let mut session = launch_sh(dir.path(), "exit 7", &mut client).await;
        let descriptor = session.descriptor_path.clone();

        let outcome = reap_exited(&mut session, Duration::from_secs(2)).await;
        assert_eq!(outcome.exit_code, Some(7));
        assert_eq!(outcome.exit_reason, Some(ExitReason::NonzeroExit));
        assert!(descriptor.exists(), "lingers until finalize");
        finalize(session);
        assert!(!descriptor.exists());
    }

    #[tokio::test]
    async fn reap_exited_forces_down_a_child_that_outlives_its_tty() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        // Closes its tty fds (would make PtyIo see EOF) but keeps running — reap_exited
        // must bound the wait and force it down, not spin forever.
        let mut session = launch_sh(dir.path(), "exec 0<&- 1>&- 2>&-; sleep 30", &mut client).await;

        let start = Instant::now();
        let outcome = reap_exited(&mut session, Duration::from_millis(200)).await;
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "reap_exited must be bounded, not wait out the child's own sleep"
        );
        assert_eq!(outcome.exit_reason, Some(ExitReason::Signal));
        finalize(session);
    }
}
