//! M7 line-115 (slice 15a-4) CLI smoke test: the REAL `crawmux run --no-attach`
//! binary end to end — ensure-Coordinator (auto-start election, a real detached
//! daemon), fork the host daemon, ReserveId/bind/spawn/register a REAL child,
//! readiness → the instance id on stdout — against an isolated runtime/state
//! root, then a clean SIGTERM teardown.
//!
//! Anchors under a validated `$XDG_RUNTIME_DIR` (the §13 walk refuses 1777
//! roots); SKIPs when absent/insecure. The auto-started Coordinator is given a
//! 1-second idle shutdown so nothing outlives the test.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_crawmux");

struct RtGuard {
    path: PathBuf,
}

impl RtGuard {
    fn new(tag: &str) -> Option<Self> {
        let base = std::env::var_os("XDG_RUNTIME_DIR")?;
        let base = PathBuf::from(base);
        let meta = std::fs::metadata(&base).ok()?;
        if meta.permissions().mode() & 0o077 != 0 {
            return None;
        }
        let path = base.join(format!("crawmux-cli-{tag}-{}", std::process::id()));
        std::fs::create_dir(&path).ok()?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).ok()?;
        Some(Self { path })
    }
}

impl Drop for RtGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

macro_rules! rt_or_skip {
    ($tag:expr) => {
        match RtGuard::new($tag) {
            Some(r) => r,
            None => {
                eprintln!("skip: no secure $XDG_RUNTIME_DIR for the run CLI test");
                return;
            }
        }
    };
}

fn pid_alive(pid: i32) -> bool {
    unsafe { libc::kill(pid, 0) == 0 }
}

/// A panic backstop: SIGKILLs the real detached processes (host daemon, child,
/// auto-started Coordinator) on drop, so a failing assertion mid-test cannot
/// leak them past the run. The graceful-teardown assertions still run on the
/// happy path — by then these kills are ESRCH no-ops.
#[derive(Default)]
struct ProcGuard(Vec<i32>);

impl ProcGuard {
    fn track(&mut self, pid: i32) {
        if pid > 0 {
            self.0.push(pid);
        }
    }
}

impl Drop for ProcGuard {
    fn drop(&mut self) {
        for &pid in &self.0 {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
    }
}

fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("condition not met within the timeout: {what}");
}

/// `crawmux run` with a fully controlled environment rooted under `rt`.
fn run_cmd(rt: &Path, state: &Path, args: &[&str]) -> std::process::Output {
    Command::new(BIN)
        .arg("run")
        .args(args)
        .env_clear()
        // PATH: the child program (`sleep`) resolves pre-fork via execvp rules.
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CRAWMUX_RUNTIME_DIR", rt)
        .env("XDG_STATE_HOME", state)
        .env("HOME", state)
        // The auto-started Coordinator must not outlive the test.
        .env("CRAWMUX_COORDINATOR_IDLE_SHUTDOWN_SECS", "1")
        .output()
        .expect("spawn crawmux run")
}

#[test]
fn run_no_attach_launches_a_real_session_end_to_end() {
    let rt = rt_or_skip!("e2e");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    let out = run_cmd(&rt.path, &state, &["--no-attach", "--", "sleep", "60"]);
    assert!(
        out.status.success(),
        "run --no-attach must exit 0; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );

    // stdout = the instance id (a parseable 8-char Crockford id).
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    crawmux_core::ids::InstanceId::parse(&id)
        .unwrap_or_else(|e| panic!("stdout must be the instance id, got {id:?}: {e:?}"));

    // Record the real processes into the panic backstop BEFORE the assertions
    // that could fail, so a mid-test panic never leaks the detached daemon/child/
    // coordinator.
    let mut guard = ProcGuard::default();
    let desc_path = rt.path.join(format!("{id}.json"));
    let desc = crawmux_core::descriptor::read(&desc_path).expect("descriptor readable");
    let host_pid = desc.host_pid as i32;
    let child_pid = desc.child_pid.expect("child recorded") as i32;
    guard.track(host_pid);
    guard.track(child_pid);
    if let Ok(txt) = std::fs::read_to_string(rt.path.join("coord.lock")) {
        if let Ok(m) = serde_json::from_str::<serde_json::Value>(&txt) {
            if let Some(p) = m["pid"].as_u64() {
                guard.track(p as i32);
            }
        }
    }

    // The flow really ran: the Coordinator socket, the instance's attach socket,
    // and both processes are live.
    assert!(rt.path.join("coord.sock").exists(), "coordinator is up");
    assert!(
        rt.path.join(format!("{id}.sock")).exists(),
        "the attach socket is bound"
    );
    assert!(pid_alive(host_pid), "the host daemon is running");
    assert!(pid_alive(child_pid), "the child is running");

    // A clean SIGTERM: the daemon Deregisters and exits (SessionOutcome::
    // Shutdown); the still-running child is the daemon's documented §5.5
    // leave-running policy — reap it explicitly.
    unsafe {
        libc::kill(host_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(host_pid), "the host daemon exits on SIGTERM");
    unsafe {
        libc::kill(child_pid, libc::SIGKILL);
    }

    // Tear the auto-started Coordinator down deterministically: read its pid
    // from the coord.lock marker and SIGTERM it. (Waiting for the 1s idle
    // shutdown sounds simpler, but any connect-poll to observe it would itself
    // reset the idle timer.)
    let marker: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(rt.path.join("coord.lock")).expect("lock marker"),
    )
    .expect("marker json");
    let coord_pid = marker["pid"].as_u64().expect("marker pid") as i32;
    unsafe {
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}

#[test]
fn an_unknown_flag_is_a_usage_error() {
    let rt = rt_or_skip!("flag");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();

    let out = run_cmd(&rt.path, &state, &["--bogus"]);
    assert_eq!(out.status.code(), Some(2), "usage errors exit 2");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("unknown flag"),
        "actionable message"
    );
}
