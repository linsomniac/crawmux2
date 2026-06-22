//! M2 PTY de-risking spike (spec §19 M2 / checklist line 54): verify the raw-`nix`
//! async-signal-safe spawn primitive ([`crawmux_host::pty::spawn_pty_child`]) gives
//! the process semantics the Supervisor needs.
//!
//! These are **integration** tests (so `CARGO_BIN_EXE_pty_probe` is available) and
//! they exercise the *production* spawn path — whose `pre_exec` is async-signal-safe
//! — so running them from the multithreaded test harness is safe (which is the whole
//! point of the AS-safe design, [[impl-decisions]] ID9; cf. the rejected
//! `portable-pty` whose `pre_exec` allocates).

#![cfg(unix)]

use std::ffi::OsString;
use std::io::Read;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::Path;
use std::process::{Child, ExitStatus};
use std::time::{Duration, Instant};

use nix::sys::signal::{killpg, Signal};
use nix::unistd::{getpgid, getsid, Pid};

use crawmux_host::pty::{spawn_pty_child, PtyChild};

/// Kills the child's process group + reaps it, even if a test panics first.
struct Guard {
    pgid: Pid,
    child: Option<Child>,
}

impl Guard {
    fn new(pid: i32, child: Child) -> Self {
        Self {
            pgid: Pid::from_raw(pid),
            child: Some(child),
        }
    }
    /// Signal the whole group, then reap with a bounded wait — escalating to
    /// `SIGKILL` if the child does not exit within the grace period (so a stuck
    /// child can never hang the test).
    fn terminate_and_wait(&mut self, sig: Signal) -> ExitStatus {
        let mut child = self.child.take().expect("child");
        let _ = killpg(self.pgid, sig);
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                return status;
            }
            if Instant::now() >= deadline {
                let _ = killpg(self.pgid, Signal::SIGKILL);
                return child.wait().expect("wait");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = killpg(self.pgid, Signal::SIGKILL);
            let _ = c.wait();
        }
    }
}

/// Read from the master until `needle` appears or the deadline passes (always
/// honored — reads are non-blocking). `O_NONBLOCK` is a property of the open *file
/// description*, so we set it on the master and **restore** it before returning
/// (reading happens through a `dup`'d owned `File` that closes on the way out).
fn read_until(master: &OwnedFd, needle: &[u8], timeout: Duration) -> Vec<u8> {
    use nix::fcntl::{fcntl, FcntlArg, OFlag};
    let mraw = master.as_raw_fd();
    let orig = OFlag::from_bits_truncate(fcntl(mraw, FcntlArg::F_GETFL).expect("F_GETFL"));
    fcntl(mraw, FcntlArg::F_SETFL(orig | OFlag::O_NONBLOCK)).expect("set O_NONBLOCK");
    let deadline = Instant::now() + timeout;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 512];
    {
        let mut file = std::fs::File::from(master.try_clone().expect("dup master"));
        while Instant::now() < deadline {
            match file.read(&mut chunk) {
                Ok(0) => break, // EOF: slave closed (child exited)
                Ok(n) => {
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(needle.len()).any(|w| w == needle) {
                        break;
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    }
    let _ = fcntl(mraw, FcntlArg::F_SETFL(orig));
    buf
}

#[test]
fn child_satisfies_all_pty_invariants_from_inside() {
    // The probe checks isatty(0), session/group leadership, and that the slave is
    // the controlling terminal with the child as the foreground group — all from
    // INSIDE the child (authoritative) — and prints PTY_OK / PTY_FAIL.
    let probe = OsString::from(env!("CARGO_BIN_EXE_pty_probe"));
    let PtyChild { master, child } =
        spawn_pty_child(&probe, &[], Path::new("/tmp"), 80, 24, &[], &[]).expect("spawn probe");
    let mut guard = Guard::new(child.id() as i32, child);

    // Read the whole result line (through the newline) so we never sample a partial
    // "PTY_" prefix before "OK"/"FAIL" is written.
    let out = read_until(&master, b"\n", Duration::from_secs(5));
    let text = String::from_utf8_lossy(&out);
    guard.terminate_and_wait(Signal::SIGKILL); // probe likely already exited

    assert!(
        text.contains("PTY_OK"),
        "all in-child PTY invariants hold: {text}"
    );
}

#[test]
fn child_group_is_isolated_and_killpg_terminates_it() {
    let sleep = OsString::from("sleep");
    let PtyChild { master: _m, child } = spawn_pty_child(
        &sleep,
        &[OsString::from("30")],
        Path::new("/tmp"),
        80,
        24,
        &[],
        &[],
    )
    .expect("spawn sleep");
    let pid = child.id() as i32;
    let child_pid = Pid::from_raw(pid);
    let mut guard = Guard::new(pid, child);

    // The child is its own session + group leader, distinct from the host's.
    assert_eq!(
        getsid(Some(child_pid)).expect("getsid"),
        child_pid,
        "child is a session leader"
    );
    let child_pgid = getpgid(Some(child_pid)).expect("getpgid");
    assert_eq!(child_pgid, child_pid, "child leads its own group");
    assert_ne!(
        child_pgid,
        getpgid(None).expect("host pgid"),
        "child's group is isolated from the host's"
    );

    // killpg(child group) terminates the child; the host (this process) survives.
    let status = guard.terminate_and_wait(Signal::SIGTERM);
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        status.signal(),
        Some(Signal::SIGTERM as i32),
        "child was killed by the group SIGTERM"
    );
}

#[test]
fn child_runs_in_the_requested_cwd() {
    // `pwd -P` prints the child's *physical* working directory — proving
    // `current_dir` placed it there (independent of any inherited $PWD).
    let dir = tempfile::tempdir().unwrap();
    let canonical = std::fs::canonicalize(dir.path()).unwrap();
    let pwd = OsString::from("pwd");
    let PtyChild { master, child } =
        spawn_pty_child(&pwd, &[OsString::from("-P")], &canonical, 80, 24, &[], &[])
            .expect("spawn pwd");
    let mut guard = Guard::new(child.id() as i32, child);
    let out = read_until(&master, b"\n", Duration::from_secs(5));
    guard.terminate_and_wait(Signal::SIGKILL);
    let printed = String::from_utf8_lossy(&out);
    assert_eq!(
        printed.trim(),
        canonical.to_string_lossy(),
        "child should run in the requested cwd"
    );
}

#[test]
fn exec_failure_is_reported_as_err_not_a_silent_spawn() {
    // The raw spawn preserves Rust's CLOEXEC exec-error pipe (unlike portable-pty's
    // close_random_fds), so a missing program is an Err, never a "successful spawn
    // then instant exit".
    let bogus = OsString::from("/nonexistent/crawmux-no-such-program");
    let err = spawn_pty_child(&bogus, &[], Path::new("/tmp"), 80, 24, &[], &[])
        .expect_err("spawning a nonexistent program must fail");
    let _ = err;
}

#[test]
fn bare_name_not_on_path_is_resolved_to_err_before_fork() {
    let bogus = OsString::from("crawmux-definitely-not-on-path-xyz");
    assert!(spawn_pty_child(&bogus, &[], Path::new("/tmp"), 80, 24, &[], &[]).is_err());
}
