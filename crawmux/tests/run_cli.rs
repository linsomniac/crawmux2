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

/// Any `crawmux` subcommand with a fully controlled environment rooted under `rt`.
fn bin(rt: &Path, state: &Path, args: &[&str]) -> std::process::Output {
    Command::new(BIN)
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
        .expect("spawn crawmux")
}

/// `crawmux run …` (the common launch entry).
fn run_cmd(rt: &Path, state: &Path, args: &[&str]) -> std::process::Output {
    let mut full = vec!["run"];
    full.extend_from_slice(args);
    bin(rt, state, &full)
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
fn a_bad_flag_value_is_a_usage_error() {
    let rt = rt_or_skip!("flag");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();

    // clap rejects a malformed --size value before anything is spawned (exit 2).
    let out = run_cmd(
        &rt.path,
        &state,
        &["--size", "not-a-size", "--", "sleep", "1"],
    );
    assert_eq!(out.status.code(), Some(2), "usage errors exit 2");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("COLSxROWS")
            || String::from_utf8_lossy(&out.stderr).contains("not-a-size"),
        "actionable message: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn ls_and_kill_resolve_a_running_instance() {
    let rt = rt_or_skip!("cli");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // Launch a real session (auto-starts the Coordinator).
    let out = run_cmd(&rt.path, &state, &["--no-attach", "--", "sleep", "60"]);
    assert!(
        out.status.success(),
        "run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();

    // Panic backstop for the real detached processes.
    let mut guard = ProcGuard::default();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    let host_pid = desc.host_pid as i32;
    let child_pid = desc.child_pid.expect("child") as i32;
    guard.track(host_pid);
    guard.track(child_pid);
    if let Ok(txt) = std::fs::read_to_string(rt.path.join("coord.lock")) {
        if let Ok(m) = serde_json::from_str::<serde_json::Value>(&txt) {
            if let Some(p) = m["pid"].as_u64() {
                guard.track(p as i32);
            }
        }
    }

    // `ls` lists the instance with the §11.3 default name `sleep-<id>` (slice A).
    let expect_name = format!("sleep-{id}");
    let ls = bin(&rt.path, &state, &["ls"]);
    assert!(
        ls.status.success(),
        "ls: {}",
        String::from_utf8_lossy(&ls.stderr)
    );
    let ls_out = String::from_utf8_lossy(&ls.stdout);
    assert!(ls_out.contains(&id), "ls lists the id:\n{ls_out}");
    assert!(
        ls_out.contains(&expect_name),
        "ls shows the <program>-<id> name:\n{ls_out}"
    );

    // `ls --json` carries the full row; the name is the default, program `sleep`.
    let lsj = bin(&rt.path, &state, &["ls", "--json"]);
    assert!(lsj.status.success());
    let v: serde_json::Value = serde_json::from_slice(&lsj.stdout).expect("json array");
    let mine = v
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["instance_id"] == serde_json::json!(id))
        .expect("row present");
    assert_eq!(mine["name"], serde_json::json!(expect_name));
    assert_eq!(mine["program"], serde_json::json!("sleep"));

    // `ls --history <id>` resolves + fetches history over its own fresh connection
    // (the two-connection Query pattern — same as kill). Just require it succeeds.
    let hist = bin(&rt.path, &state, &["ls", "--history", &id]);
    assert!(
        hist.status.success(),
        "ls --history: {}",
        String::from_utf8_lossy(&hist.stderr)
    );

    // A bogus selector fails to resolve (exit 1, actionable).
    let miss = bin(&rt.path, &state, &["kill", "no-such-thing"]);
    assert_eq!(miss.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&miss.stderr).contains("no instance matches"),
        "actionable not-found: {}",
        String::from_utf8_lossy(&miss.stderr)
    );

    // `kill <unique id-prefix>` resolves + terminates; the child is reaped.
    let kill = bin(&rt.path, &state, &["kill", &id[..4]]);
    assert!(
        kill.status.success(),
        "kill: {}",
        String::from_utf8_lossy(&kill.stderr)
    );
    wait_until(|| !pid_alive(child_pid), "the child is reaped after kill");

    // The host daemon lingers (EXITED, §11.4); the guard SIGKILLs host + coord on drop.
}

#[test]
fn run_name_flag_and_no_coordinator_autostart() {
    let rt = rt_or_skip!("rflags");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // §15: --no-coordinator-autostart with NO Coordinator fails BEFORE spawning.
    let cold = run_cmd(
        &rt.path,
        &state,
        &[
            "--no-coordinator-autostart",
            "--no-attach",
            "--",
            "sleep",
            "60",
        ],
    );
    assert_eq!(cold.status.code(), Some(1), "cold start fails");
    assert!(
        String::from_utf8_lossy(&cold.stderr).contains("no Coordinator is reachable"),
        "actionable: {}",
        String::from_utf8_lossy(&cold.stderr)
    );
    assert!(
        !rt.path.join("coord.sock").exists(),
        "nothing was autostarted"
    );

    // --name overrides the §11.3 default `<program>-<id>` (registered verbatim).
    let out = run_cmd(
        &rt.path,
        &state,
        &["--name", "mybuild", "--no-attach", "--", "sleep", "60"],
    );
    assert!(
        out.status.success(),
        "run --name: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();

    let mut guard = ProcGuard::default();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    guard.track(desc.host_pid as i32);
    guard.track(desc.child_pid.expect("child") as i32);
    if let Ok(txt) = std::fs::read_to_string(rt.path.join("coord.lock")) {
        if let Ok(m) = serde_json::from_str::<serde_json::Value>(&txt) {
            if let Some(p) = m["pid"].as_u64() {
                guard.track(p as i32);
            }
        }
    }

    let ls = bin(&rt.path, &state, &["ls", "--json"]);
    let v: serde_json::Value = serde_json::from_slice(&ls.stdout).expect("json");
    let mine = v
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["instance_id"] == serde_json::json!(id))
        .expect("row present");
    assert_eq!(
        mine["name"],
        serde_json::json!("mybuild"),
        "--name is the exact registered name (no -<id> suffix)"
    );
}

#[test]
fn serve_starts_a_coordinator_and_rejects_a_second() {
    let rt = rt_or_skip!("serve");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // `crawmux serve` starts the detached Coordinator.
    let out = bin(&rt.path, &state, &["serve"]);
    assert!(
        out.status.success(),
        "serve: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("listening"),
        "serve announces the socket: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(rt.path.join("coord.sock").exists(), "coord.sock bound");

    // Backstop: SIGKILL the detached Coordinator on any panic.
    let marker: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(rt.path.join("coord.lock")).expect("lock marker"),
    )
    .expect("marker json");
    let coord_pid = marker["pid"].as_u64().expect("marker pid") as i32;
    let mut guard = ProcGuard::default();
    guard.track(coord_pid);

    // A second `serve` (no --replace) fails — the flock is held.
    let second = bin(&rt.path, &state, &["serve"]);
    assert_eq!(
        second.status.code(),
        Some(1),
        "a second serve is rejected; stderr: {}",
        String::from_utf8_lossy(&second.stderr)
    );

    // Clean teardown.
    unsafe {
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}

#[test]
fn serve_force_requires_replace() {
    let rt = rt_or_skip!("srvf");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    // `--force` without `--replace` is a usage error (the spec grammar is
    // `--replace --force`); clap rejects it before anything is spawned.
    let out = bin(&rt.path, &state, &["serve", "--force"]);
    assert_eq!(out.status.code(), Some(2), "serve --force alone → exit 2");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--replace"),
        "actionable: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !rt.path.join("coord.sock").exists(),
        "nothing was spawned on the usage error"
    );
}

#[test]
fn init_installs_checks_and_uninstalls_the_hook_bundle() {
    let rt = rt_or_skip!("init");
    // A fresh 0700 Claude config dir (install refuses a group/other-writable one).
    let cfg = rt.path.join("claude");
    std::fs::create_dir(&cfg).unwrap();
    std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o700)).unwrap();

    let init = |args: &[&str]| {
        Command::new(BIN)
            .arg("init")
            .args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("CLAUDE_CONFIG_DIR", &cfg)
            .output()
            .expect("spawn crawmux init")
    };

    // Plain `init` installs the settings hooks + the marker (recording THIS
    // binary's path + content hash).
    let out = init(&[]);
    assert!(
        out.status.success(),
        "init: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(cfg.join("settings.json").exists(), "settings.json written");
    assert!(cfg.join(".crawmux-hooks.json").exists(), "marker written");

    // `--check` → healthy (the recorded binary hash matches this binary).
    let chk = init(&["--check"]);
    assert!(
        chk.status.success(),
        "check healthy: {}",
        String::from_utf8_lossy(&chk.stderr)
    );
    assert!(String::from_utf8_lossy(&chk.stdout).contains("healthy"));

    // `--uninstall` removes the hooks + marker.
    let un = init(&["--uninstall"]);
    assert!(un.status.success());
    assert!(String::from_utf8_lossy(&un.stdout).contains("removed"));
    assert!(!cfg.join(".crawmux-hooks.json").exists(), "marker removed");

    // `--check` after uninstall → not installed (still exit 0, informational).
    let chk2 = init(&["--check"]);
    assert!(chk2.status.success());
    assert!(String::from_utf8_lossy(&chk2.stdout).contains("not installed"));

    // `--check` + `--uninstall` are mutually exclusive (clap conflict → exit 2).
    let bad = init(&["--check", "--uninstall"]);
    assert_eq!(bad.status.code(), Some(2));
}

#[test]
fn diag_dumps_the_coordinator_state_as_json() {
    let rt = rt_or_skip!("diag");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // Launch a session (auto-starts the Coordinator + registers an instance).
    let out = run_cmd(&rt.path, &state, &["--no-attach", "--", "sleep", "60"]);
    assert!(
        out.status.success(),
        "run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();

    let mut guard = ProcGuard::default();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    let host_pid = desc.host_pid as i32;
    guard.track(host_pid);
    guard.track(desc.child_pid.expect("child") as i32);
    let marker: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(rt.path.join("coord.lock")).expect("lock marker"),
    )
    .expect("marker json");
    let coord_pid = marker["pid"].as_u64().expect("marker pid") as i32;
    guard.track(coord_pid);

    // `crawmux diag` dumps the Coordinator state as JSON.
    let diag = bin(&rt.path, &state, &["diag"]);
    assert!(
        diag.status.success(),
        "diag: {}",
        String::from_utf8_lossy(&diag.stderr)
    );
    // §13: the diag JSON must never carry a secret-bearing field.
    let raw = String::from_utf8_lossy(&diag.stdout);
    for forbidden in ["argv", "token", "session_id", "session-id", "detail"] {
        assert!(
            !raw.contains(forbidden),
            "diag JSON leaked a {forbidden:?} field:\n{raw}"
        );
    }
    let v: serde_json::Value = serde_json::from_slice(&diag.stdout).expect("diag json");
    assert_eq!(
        v["coordinator"]["pid"].as_u64(),
        Some(coord_pid as u64),
        "diag reports the coordinator pid"
    );
    assert_eq!(
        v["coordinator"]["lock"]["state"],
        serde_json::json!("ready")
    );
    let has_instance = v["instances"]
        .as_array()
        .expect("instances array")
        .iter()
        .any(|r| r["instance_id"] == serde_json::json!(id));
    assert!(has_instance, "diag lists the running instance:\n{v:#}");

    // `diag` takes no arguments.
    let bad = bin(&rt.path, &state, &["diag", "--nope"]);
    assert_eq!(bad.status.code(), Some(2));

    // Teardown: SIGTERM the host + coordinator; SIGKILL the child.
    unsafe {
        libc::kill(host_pid, libc::SIGTERM);
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}
