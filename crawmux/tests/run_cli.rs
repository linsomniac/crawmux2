//! Real-binary `crawmux` CLI integration tests (M7 lines 115/117/118/119/120/122):
//! the whole subcommand surface end to end against an isolated runtime/state
//! root — `run` (fork → ReserveId → bind/spawn/register a REAL child → readiness),
//! `ls`/`kill` (§11.3 resolution), the `run` flag set, `serve`/`init`/`diag`, and
//! the two **§17 / line-120 scalability gates** (both #[ignore]'d): (i)
//! `scale_stub_ptys_...` — ≥50 stub PTYs → bounded crawmux overhead + a responsive
//! dashboard; (ii) `scale_real_claude_...` — the PAID ≥10-real-`claude` gate
//! (status churn correct, dashboard responsive, no hook backlog).
//!
//! Anchors under a validated `$XDG_RUNTIME_DIR` (the §13 walk refuses 1777
//! roots); SKIPs when absent/insecure. Auto-started Coordinators get a 1-second
//! idle shutdown so nothing outlives a test.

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

/// A process's resident set size (kB) from `/proc/<pid>/status`.
fn proc_rss_kb(pid: i32) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    s.lines().find_map(|l| {
        l.strip_prefix("VmRSS:")
            .and_then(|r| r.trim().trim_end_matches("kB").trim().parse().ok())
    })
}

/// A process's open-FD count from `/proc/<pid>/fd`.
fn proc_fd_count(pid: i32) -> Option<usize> {
    Some(std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count())
}

/// A process's cumulative CPU (utime + stime, in clock ticks) from
/// `/proc/<pid>/stat`. The `(comm)` field can contain spaces/parens, so the numeric
/// fields are taken AFTER the last `)`: there they start at `state` (field 3), so
/// utime (field 14) / stime (field 15) are indices 11 / 12.
fn proc_cpu_ticks(pid: i32) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after = s.rsplit_once(')')?.1;
    let f: Vec<&str> = after.split_whitespace().collect();
    let utime: u64 = f.get(11)?.parse().ok()?;
    let stime: u64 = f.get(12)?.parse().ok()?;
    Some(utime + stime)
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

/// A `crawmux` subcommand builder with a fully controlled environment rooted under
/// `rt` (env_clear'd, so no `CRAWMUX_*` test var leaks into the child's config).
fn crawmux_cmd(rt: &Path, state: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(BIN);
    c.args(args)
        .env_clear()
        // PATH: the child program (`sleep`) resolves pre-fork via execvp rules.
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CRAWMUX_RUNTIME_DIR", rt)
        .env("XDG_STATE_HOME", state)
        .env("HOME", state)
        // The auto-started Coordinator must not outlive the test.
        .env("CRAWMUX_COORDINATOR_IDLE_SHUTDOWN_SECS", "1");
    c
}

/// Any `crawmux` subcommand, run to completion.
fn bin(rt: &Path, state: &Path, args: &[&str]) -> std::process::Output {
    crawmux_cmd(rt, state, args)
        .output()
        .expect("spawn crawmux")
}

/// Like [`bin`], but bounds the call by a wall-clock deadline: a hung command (a
/// wedged Coordinator that accepts the connection but never answers `Query`) is
/// KILLED and the test fails loudly rather than hanging. The scale gates poll `ls`
/// through this so an unresponsive dashboard FAILS the gate instead of stalling it.
fn bin_deadline(
    rt: &Path,
    state: &Path,
    args: &[&str],
    deadline: Duration,
) -> std::process::Output {
    use std::process::Stdio;
    let mut child = crawmux_cmd(rt, state, args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn crawmux");
    let start = Instant::now();
    loop {
        if child.try_wait().expect("try_wait").is_some() {
            return child.wait_with_output().expect("wait_with_output");
        }
        if start.elapsed() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "`crawmux {}` exceeded the {deadline:?} responsiveness deadline \
                 (wedged coordinator?)",
                args.join(" ")
            );
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The Coordinator's pid from `$rt/coord.lock` (present once a run auto-started it).
fn read_coord_pid(rt: &Path) -> Option<i32> {
    let txt = std::fs::read_to_string(rt.join("coord.lock")).ok()?;
    let m: serde_json::Value = serde_json::from_str(&txt).ok()?;
    Some(m["pid"].as_u64()? as i32)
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
fn a_rejected_generated_session_id_relaunches_once_without_it() {
    // §4.5/§8.6: a stub named `claude` (so it is recognized for `--session-id` injection)
    // that EXITS NON-ZERO whenever it is passed `--session-id` (simulating a future-version
    // rejection of a crawmux-GENERATED id) and runs (`exec sleep`) otherwise. The host must
    // detect the fast startup rejection, relaunch ONCE WITHOUT `--session-id` (token-only
    // hooks-degraded), and end with a RUNNING session — not hard-fail the claude path.
    let rt = rt_or_skip!("relaunch");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    let stub_dir = rt.path.join("stub");
    std::fs::create_dir(&stub_dir).unwrap();
    let log = stub_dir.join("invocations.log");
    let claude = stub_dir.join("claude"); // basename `claude` → recognized for injection
                                          // The stub must answer crawmux's pre-launch probes FAST (`--version`; the `-p`
                                          // non-interactive hook merge-probe) — otherwise they hang and the auto-started
                                          // Coordinator idle-exits. Only INTERACTIVE launches are logged: the first (with the
                                          // generated `--session-id`) exits non-zero to simulate a rejection; the relaunch (no
                                          // `--session-id`) runs.
    let script = format!(
        "#!/bin/sh\n\
         case \" $* \" in\n\
         *' --version '*) echo 'claude 0.0.0-stub'; exit 0 ;;\n\
         *' -p '*) exit 0 ;;\n\
         esac\n\
         printf '%s\\n' \"$*\" >> '{log}'\n\
         case \" $* \" in\n\
         *' --session-id '*) exit 1 ;;\n\
         esac\n\
         exec sleep 600\n",
        log = log.display()
    );
    std::fs::write(&claude, script).unwrap();
    std::fs::set_permissions(&claude, std::fs::Permissions::from_mode(0o755)).unwrap();

    // A generous coordinator idle-shutdown (the harness default of 1s can expire during the
    // recognized-claude hook-plan setup + the relaunch, before the daemon connects); the
    // Coordinator is torn down explicitly at the end.
    let out = crawmux_cmd(
        &rt.path,
        &state,
        &["run", "--no-attach", "--", &claude.to_string_lossy()],
    )
    .env("CRAWMUX_COORDINATOR_IDLE_SHUTDOWN_SECS", "30")
    .output()
    .expect("spawn crawmux run");
    assert!(
        out.status.success(),
        "run must succeed via the relaunch, not hard-fail; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    crawmux_core::ids::InstanceId::parse(&id)
        .unwrap_or_else(|e| panic!("stdout must be the relaunched instance id, got {id:?}: {e:?}"));

    // Guard the detached processes before the (fallible) assertions.
    let mut guard = ProcGuard::default();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    guard.track(desc.host_pid as i32);
    if let Some(cp) = desc.child_pid {
        guard.track(cp as i32);
    }
    if let Some(p) = read_coord_pid(&rt.path) {
        guard.track(p);
    }

    // The relaunch (2nd stub) logs its argv shortly after spawn — poll for both lines.
    wait_until(
        || {
            std::fs::read_to_string(&log)
                .map(|s| s.lines().count() >= 2)
                .unwrap_or(false)
        },
        "the stub logged both the rejected launch and the relaunch",
    );
    let logged = std::fs::read_to_string(&log).expect("stub log");
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "exactly two invocations expected (reject + one relaunch), got:\n{logged}"
    );
    assert!(
        lines[0].contains("--session-id"),
        "the first launch injects --session-id: {:?}",
        lines[0]
    );
    assert!(
        !lines[1].contains("--session-id"),
        "the relaunch drops --session-id (token-only hooks-degraded): {:?}",
        lines[1]
    );

    // The relaunched session is genuinely running.
    let child_pid = desc.child_pid.expect("relaunched child recorded") as i32;
    assert!(
        pid_alive(child_pid),
        "the relaunched (no-session-id) child runs"
    );

    // Teardown: SIGTERM the host, reap the child, SIGTERM the Coordinator.
    unsafe { libc::kill(desc.host_pid as i32, libc::SIGTERM) };
    wait_until(|| !pid_alive(desc.host_pid as i32), "host exits on SIGTERM");
    unsafe { libc::kill(child_pid, libc::SIGKILL) };
    if let Some(coord_pid) = read_coord_pid(&rt.path) {
        unsafe { libc::kill(coord_pid, libc::SIGTERM) };
        wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
    }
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

// The §17 / checklist-line-120(i) scalability gate: ≥50 *stub* PTY sessions,
// asserting the crawmux OVERHEAD (RSS/FD, EXCLUDING the managed children) is
// bounded and the dashboard stays responsive. Labeled overhead-only — NOT the
// real-Claude proof (that is line 120(ii)). #[ignore]'d: heavy (N host daemons +
// N children + the Coordinator), run deliberately with `--ignored`; the count is
// $CRAWMUX_SCALE_N (default 50).
//
// The ceilings are DEBUG-build figures (a release daemon is smaller; the §17
// ~30 MB budget is the release target): FDs are a small constant (PTY master +
// instance socket + coord conn + log + stdio + the two tokio runtimes' epoll/
// eventfd), so a low ceiling catches an fd leak build-independently; RSS is a
// generous regression backstop.
// Measured at N=50 (debug): FD max 17, RSS max ~19 MB. Ceilings sit ~1.4×/~2×
// above to absorb env/tokio variance while still catching an FD leak or an RSS
// regression (the §17 release target is ~30 MB; debug already beats it).
const SCALE_FD_CEILING: usize = 24;
const SCALE_RSS_CEILING_KB: u64 = 40_000; // 40 MB (debug backstop; ~30 MB release, §17)
                                          // Near-zero IDLE CPU (§17: "a 5 s heartbeat, no busy-polling"). Over a 1.5 s idle
                                          // window a heartbeating daemon accrues ~0 clock ticks; a busy-poll regression would
                                          // burn ~150 (100 Hz × 1.5 s ≈ one core). The ceiling cleanly separates the two.
const SCALE_IDLE_WINDOW: Duration = Duration::from_millis(1500);
const SCALE_IDLE_CPU_TICKS: u64 = 15;

#[test]
#[ignore = "heavy scale gate (§17 / line 120(i)); run with `--ignored` (CRAWMUX_SCALE_N=50)"]
fn scale_stub_ptys_within_crawmux_overhead_budget() {
    let rt = rt_or_skip!("scale");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    let n: usize = std::env::var("CRAWMUX_SCALE_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);

    let mut guard = ProcGuard::default();
    let mut host_pids = Vec::with_capacity(n);
    let mut coord_pid: Option<i32> = None;
    for i in 0..n {
        let out = run_cmd(&rt.path, &state, &["--no-attach", "--", "sleep", "600"]);
        assert!(
            out.status.success(),
            "run #{i} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json")))
            .unwrap_or_else(|e| panic!("descriptor #{i} ({id}): {e}"));
        let host_pid = desc.host_pid as i32;
        guard.track(host_pid);
        guard.track(desc.child_pid.expect("child") as i32);
        host_pids.push(host_pid);
        // Track the auto-started Coordinator the moment it exists (after run #0), so a
        // failure later in the loop can't leak it past the ProcGuard backstop.
        if coord_pid.is_none() {
            if let Some(p) = read_coord_pid(&rt.path) {
                coord_pid = Some(p);
                guard.track(p);
            }
        }
    }
    let coord_pid = coord_pid.expect("coordinator pid from coord.lock");

    // Dashboard responsive: a deadline-bounded `ls --json` lists all N (retry briefly
    // while the last registrations settle; a wedged coord FAILS via the deadline).
    let mut listed = 0usize;
    for _ in 0..40 {
        let ls = bin_deadline(&rt.path, &state, &["ls", "--json"], Duration::from_secs(5));
        if ls.status.success() {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&ls.stdout) {
                listed = v.as_array().map_or(0, Vec::len);
                if listed >= n {
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(listed, n, "the dashboard lists all {n} instances");

    // Per-host-daemon crawmux overhead (EXCLUDING the sleep children).
    let (mut total_rss, mut max_rss, mut max_fd) = (0u64, 0u64, 0usize);
    for &pid in &host_pids {
        let fds = proc_fd_count(pid).unwrap_or(usize::MAX);
        assert!(
            fds <= SCALE_FD_CEILING,
            "host daemon {pid}: {fds} FDs exceeds the {SCALE_FD_CEILING} constant-FD budget"
        );
        let rss = proc_rss_kb(pid).unwrap_or(u64::MAX);
        assert!(
            rss <= SCALE_RSS_CEILING_KB,
            "host daemon {pid}: RSS {rss} kB exceeds the {SCALE_RSS_CEILING_KB} kB budget"
        );
        total_rss += rss;
        max_rss = max_rss.max(rss);
        max_fd = max_fd.max(fds);
    }
    // Near-zero IDLE CPU (§17: no busy-polling). Sample each host daemon's CPU ticks
    // across an idle window; a heartbeating daemon accrues ~0, a busy-poll ~a core.
    // Fail-closed: the t0 read must succeed (daemon alive); a dead daemon at t1 →
    // sentinel MAX → a huge delta → the assert trips (never a vacuous pass).
    let cpu0: Vec<u64> = host_pids
        .iter()
        .map(|&p| proc_cpu_ticks(p).expect("cpu ticks @ t0"))
        .collect();
    std::thread::sleep(SCALE_IDLE_WINDOW);
    let mut max_cpu = 0u64;
    for (&pid, &c0) in host_pids.iter().zip(&cpu0) {
        let delta = proc_cpu_ticks(pid).unwrap_or(u64::MAX).saturating_sub(c0);
        assert!(
            delta <= SCALE_IDLE_CPU_TICKS,
            "host daemon {pid}: {delta} CPU ticks over {SCALE_IDLE_WINDOW:?} idle \
             exceeds the {SCALE_IDLE_CPU_TICKS}-tick budget (busy-polling?)"
        );
        max_cpu = max_cpu.max(delta);
    }
    eprintln!(
        "SCALE GATE (overhead-only, §17 line 120(i)): {n} stub PTYs; per-instance crawmux \
         RSS avg {} kB / max {max_rss} kB; FD max {max_fd} (ceiling {SCALE_FD_CEILING}); \
         idle CPU max {max_cpu} ticks/{SCALE_IDLE_WINDOW:?} (ceiling {SCALE_IDLE_CPU_TICKS})",
        total_rss / n as u64
    );

    // Teardown: SIGTERM the host daemons + Coordinator; the guard SIGKILLs any
    // stragglers (incl. the sleep children).
    for &pid in &host_pids {
        unsafe {
            libc::kill(pid, libc::SIGTERM);
        }
    }
    unsafe {
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}

// The §17 / checklist-line-120(ii) REQUIRED real-`claude` scale gate: ≥N (default
// 10) concurrent REAL claude sessions each running one trivial turn, asserting the
// status pipeline churns correctly under real hook/VT load (no session stuck at
// UNKNOWN/STARTING; all reach a turn-complete IDLE/EXITED) and the dashboard stays
// responsive. This is the representative "many sessions" validation (the stub gate
// above only measures overhead).
//
// **PAID** — spends real API tokens. Double-guarded: #[ignore]'d AND requires
// PAID_CLAUDE_GATE=1, so it never runs by accident. N = $CLAUDE_SCALE_N
// (default 10). Uses the REAL environment (inherited, for claude's auth) with an
// isolated CRAWMUX_RUNTIME_DIR/XDG_STATE_HOME; runs claude in the repo root (a
// trusted dir, so no interactive trust prompt blocks a session).
#[test]
#[ignore = "PAID real-claude scale gate (§17 / line 120(ii)); set PAID_CLAUDE_GATE=1"]
fn scale_real_claude_status_churns_under_load() {
    if std::env::var("PAID_CLAUDE_GATE").as_deref() != Ok("1") {
        eprintln!("skip: PAID gate — set PAID_CLAUDE_GATE=1 to run (spends API tokens)");
        return;
    }
    let claude = which_claude();
    let Some(claude) = claude else {
        eprintln!("skip: no `claude` binary found");
        return;
    };
    let rt = rt_or_skip!("rclaude");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    let n: usize = std::env::var("CLAUDE_SCALE_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    // A trusted cwd (the repo root) avoids claude's first-run trust prompt.
    let trusted_cwd = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf();
    const PROMPT: &str = "Reply with the single word OK and nothing else.";

    // Launch a real claude session (inherit the real env for auth; isolate only
    // the crawmux runtime/state). `crawmux run` returns after readiness — the turn
    // runs asynchronously in the detached daemon.
    let launch = |cwd_str: &str| {
        Command::new(BIN)
            .args([
                "run",
                "--no-attach",
                "--cwd",
                cwd_str,
                "--",
                &claude,
                PROMPT,
            ])
            .env("CRAWMUX_RUNTIME_DIR", &rt.path)
            .env("XDG_STATE_HOME", &state)
            .env("CRAWMUX_COORDINATOR_IDLE_SHUTDOWN_SECS", "600")
            .output()
            .expect("spawn crawmux run claude")
    };

    let cwd_str = trusted_cwd.to_string_lossy().into_owned();
    let mut guard = ProcGuard::default();
    let mut ids = Vec::with_capacity(n);
    let mut coord_tracked = false;
    for i in 0..n {
        let out = launch(&cwd_str);
        assert!(
            out.status.success(),
            "run claude #{i}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        // The descriptor is written before readiness, so a successful `run` always
        // has one — but track it MANDATORILY (not best-effort): a missing descriptor
        // must fail loudly, and we kill the just-launched (untracked, PAID) session
        // first so it can't leak.
        let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json")))
            .unwrap_or_else(|e| {
                let _ = bin(&rt.path, &state, &["kill", "--force", &id]);
                panic!("descriptor #{i} ({id}): {e}");
            });
        guard.track(desc.host_pid as i32);
        if let Some(c) = desc.child_pid {
            guard.track(c as i32);
        }
        // Track the auto-started Coordinator as soon as it exists, so a failure later
        // in the loop can't leak it (or its paid children).
        if !coord_tracked {
            if let Some(p) = read_coord_pid(&rt.path) {
                guard.track(p);
                coord_tracked = true;
            }
        }
        ids.push(id);
    }

    // Poll `ls --json` until every session churns to a turn-complete state, tracking
    // dashboard responsiveness. Real turns take seconds; 10 concurrent under a
    // trivial prompt settle well within the budget.
    let deadline = Instant::now() + Duration::from_secs(240);
    let mut worst_ls = Duration::ZERO;
    let mut saw_working = false;
    let statuses = |out: &[u8]| -> std::collections::HashMap<String, String> {
        serde_json::from_slice::<serde_json::Value>(out)
            .ok()
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|r| {
                Some((
                    r["instance_id"].as_str()?.to_string(),
                    r["status"].as_str()?.to_string(),
                ))
            })
            .collect()
    };
    loop {
        // A hung/backlogged coordinator FAILS via the 5 s deadline (kill + panic)
        // rather than stalling the poll; `worst_ls` still reports the real latency.
        let t0 = Instant::now();
        let ls = bin_deadline(&rt.path, &state, &["ls", "--json"], Duration::from_secs(5));
        worst_ls = worst_ls.max(t0.elapsed());
        assert!(
            ls.status.success(),
            "ls: {}",
            String::from_utf8_lossy(&ls.stderr)
        );
        let map = statuses(&ls.stdout);
        assert_eq!(map.len(), n, "dashboard lists all {n} sessions");
        if map.values().any(|s| s == "working") {
            saw_working = true;
        }
        let done = ids
            .iter()
            .all(|id| matches!(map.get(id).map(String::as_str), Some("idle" | "exited")));
        if done {
            // No session degraded to UNKNOWN (hooks delivered) or stuck STARTING.
            for id in &ids {
                let st = map.get(id).map(String::as_str).unwrap_or("<missing>");
                assert!(
                    matches!(st, "idle" | "exited"),
                    "session {id} ended at {st:?}, not a turn-complete state"
                );
            }
            eprintln!(
                "REAL-CLAUDE SCALE GATE (§17 line 120(ii)): {n} sessions churned \
                 STARTING→{}→turn-complete; worst ls {worst_ls:?}; no UNKNOWN/backlog",
                if saw_working {
                    "WORKING"
                } else {
                    "(working unobserved between polls)"
                }
            );
            break;
        }
        if Instant::now() >= deadline {
            let summary: Vec<_> = ids
                .iter()
                .map(|id| {
                    format!(
                        "{}={}",
                        &id[..4],
                        map.get(id).map(String::as_str).unwrap_or("?")
                    )
                })
                .collect();
            panic!("timed out waiting for status churn; statuses: {summary:?}");
        }
        std::thread::sleep(Duration::from_millis(300));
    }

    // Teardown: kill the sessions (they idle after the turn) + the Coordinator.
    drop(guard); // SIGKILLs all tracked pids
}

/// Resolve the `claude` binary (PATH lookup) for the paid gate.
fn which_claude() -> Option<String> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join("claude"))
        .find(|p| p.is_file())
        .map(|p| p.to_string_lossy().into_owned())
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

#[test]
fn kill_grace_uses_the_override_not_the_config_grace() {
    // Prove `kill --grace <s>` sends the KillGraced OVERRIDE, not a plain Kill (which
    // would use the config default): a child whose group IGNORES SIGTERM only dies on
    // the post-grace SIGKILL, so the grace duration is OBSERVABLE. With the Coordinator
    // config kill_grace = 30 s, `kill --grace 1` must reap the child in ~1 s — a plain
    // Kill would have waited ~30 s.
    let rt = rt_or_skip!("killg");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // The child's group ignores SIGTERM (the killed inner `sleep` just restarts), so it
    // survives to the post-grace SIGKILL. The Coordinator gets a 30 s config grace.
    let out = Command::new(BIN)
        .args([
            "run",
            "--no-attach",
            "--",
            "sh",
            "-c",
            "trap '' TERM; while :; do sleep 1; done",
        ])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CRAWMUX_RUNTIME_DIR", &rt.path)
        .env("XDG_STATE_HOME", &state)
        .env("HOME", &state)
        .env("CRAWMUX_KILL_GRACE_SECS", "30")
        .output()
        .expect("spawn crawmux run");
    assert!(
        out.status.success(),
        "run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    let host_pid = desc.host_pid as i32;
    let child_pid = desc.child_pid.expect("child") as i32;
    let mut guard = ProcGuard::default();
    guard.track(host_pid);
    guard.track(child_pid);
    let coord_pid = read_coord_pid(&rt.path).expect("coord pid");
    guard.track(coord_pid);

    // `kill --grace 1 <id>` → exit 0; the child is reaped on the 1 s OVERRIDE grace.
    let k = bin(&rt.path, &state, &["kill", "--grace", "1", &id]);
    assert!(
        k.status.success(),
        "kill --grace exit {:?}: {}",
        k.status.code(),
        String::from_utf8_lossy(&k.stderr)
    );
    let start = Instant::now();
    wait_until(
        || !pid_alive(child_pid),
        "the child is reaped after the 1 s override grace",
    );
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(12),
        "kill --grace 1 escalated on the 1 s override (reaped in {elapsed:?}); a plain \
         Kill would have waited the 30 s config grace — so the CLI sent KillGraced"
    );

    unsafe {
        libc::kill(host_pid, libc::SIGTERM);
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}

#[test]
fn a_wedged_coordinator_query_yields_an_actionable_error_not_a_hang() {
    // A Coordinator that COMPLETES the Hello handshake but then never answers the
    // one-shot Query is WEDGED — the §11.3 `query_timeout` guard must return an
    // actionable error within the bound, NEVER hang. (The unreachable + handshake-stall
    // cases are already bounded by connect()'s hello_deadline.)
    let rt = rt_or_skip!("wedged");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    let sock = rt.path.join("coord.sock");

    // A stub Coordinator: accept ONE connection, complete the Hello handshake (read the
    // 11-byte prelude, write a framed accept HelloAck), then go SILENT — reading to EOF
    // so it exits promptly when the client drops after its query_timeout fires.
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let stub = std::thread::spawn(move || {
        use std::io::{Read, Write};
        let Ok((mut s, _)) = listener.accept() else {
            return;
        };
        let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
        if s.read_exact(&mut prelude).is_err() {
            return;
        }
        let hello = crawmux_proto::hello::Hello::decode(&prelude).expect("hello prelude");
        let ack = crawmux_proto::hello::respond_to_hello(
            &hello,
            crawmux_proto::hello::PeerRole::Coordinator,
            std::process::id(),
            Some(0),
            &[crawmux_proto::ChannelId::ViewerCoord],
            &[crawmux_proto::CodecId::Postcard],
        );
        let body = ack.encode().expect("encode HelloAck");
        let len = (body.len() as u32).to_be_bytes();
        // Length-delimited frame: 4-byte big-endian length + the postcard body.
        if s.write_all(&len)
            .and_then(|()| s.write_all(&body))
            .and_then(|()| s.flush())
            .is_err()
        {
            return;
        }
        // Never answer the Query. Read to EOF so we return once the client drops.
        let mut buf = [0u8; 256];
        loop {
            match s.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    });

    // `ls` connects (handshake OK), sends Query, waits query_timeout=1 s → actionable.
    let out = Command::new(BIN)
        .args(["ls"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CRAWMUX_RUNTIME_DIR", &rt.path)
        .env("XDG_STATE_HOME", &state)
        .env("HOME", &state)
        .env("CRAWMUX_HELLO_DEADLINE_SECS", "5")
        .env("CRAWMUX_QUERY_TIMEOUT_SECS", "1")
        .output()
        .expect("spawn crawmux ls");

    assert_eq!(
        out.status.code(),
        Some(1),
        "a wedged query is a runtime error (exit 1), not a hang or success"
    );
    let err = String::from_utf8_lossy(&out.stderr).to_lowercase();
    assert!(
        err.contains("wedged") || err.contains("did not answer"),
        "the error names the wedged Coordinator: {err}"
    );

    stub.join()
        .expect("the stub thread joins (client dropped after query_timeout)");
    let _ = std::fs::remove_file(&sock);
}

#[test]
fn diag_never_leaks_argv_even_with_persist_argv_on() {
    // §13 / line 122: `crawmux diag` must never carry argv VALUES — even when
    // persist_argv is ON (which stores the full argv in the descriptor). The diag JSON
    // is built from the redaction-safe registry rows, so the argv never reaches it.
    let rt = rt_or_skip!("diagpa");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // Launch with persist_argv=true + a distinctive marker argument. The child is
    // long-lived (`sh` execs `sleep 600`) but the marker rides in the spawned argv.
    const MARKER: &str = "SUPERSECRETMARKER";
    let out = Command::new(BIN)
        .args([
            "run",
            "--no-attach",
            "--",
            "sh",
            "-c",
            "exec sleep 600",
            MARKER,
        ])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("CRAWMUX_RUNTIME_DIR", &rt.path)
        .env("XDG_STATE_HOME", &state)
        .env("HOME", &state)
        .env("CRAWMUX_PERSIST_ARGV", "true")
        .env("CRAWMUX_COORDINATOR_IDLE_SHUTDOWN_SECS", "1")
        .output()
        .expect("spawn crawmux run");
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    assert!(
        out.status.success() && !id.is_empty(),
        "run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mut guard = ProcGuard::default();
    if let Ok(desc) = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))) {
        guard.track(desc.host_pid as i32);
        if let Some(c) = desc.child_pid {
            guard.track(c as i32);
        }
    }
    let coord_pid = read_coord_pid(&rt.path);
    if let Some(p) = coord_pid {
        guard.track(p);
    }

    // The descriptor DID persist the full argv (persist_argv on) — the marker is there.
    let desc_raw = std::fs::read_to_string(rt.path.join(format!("{id}.json"))).unwrap_or_default();
    assert!(
        desc_raw.contains(MARKER),
        "persist_argv=true stores the full argv in the descriptor (control)"
    );

    // But `diag` must NOT carry it (nor any argv/token field).
    let diag = bin(&rt.path, &state, &["diag"]);
    assert!(
        diag.status.success(),
        "diag: {}",
        String::from_utf8_lossy(&diag.stderr)
    );
    let raw = String::from_utf8_lossy(&diag.stdout);
    assert!(
        !raw.contains(MARKER),
        "diag JSON leaked the argv marker under persist_argv=true:\n{raw}"
    );
    for forbidden in ["argv", "token", "session_id", "session-id", "detail"] {
        assert!(
            !raw.contains(forbidden),
            "diag JSON leaked {forbidden:?} under persist_argv=true"
        );
    }

    if let Some(p) = coord_pid {
        unsafe {
            libc::kill(p, libc::SIGTERM);
        }
        wait_until(|| !pid_alive(p), "the Coordinator exits on SIGTERM");
    }
}

#[test]
fn serve_replace_force_takes_over_a_live_coordinator() {
    // `serve --replace --force` (§5.4): forcibly take over a LIVE Coordinator —
    // SIGTERM→grace→SIGKILL the old owner, then a fresh one binds. Proves the positive
    // replace-mode path (the invalid `serve --force` alone is covered separately).
    let rt = rt_or_skip!("srvr");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut guard = ProcGuard::default();

    // Coordinator A.
    let a = bin(&rt.path, &state, &["serve"]);
    assert!(
        a.status.success(),
        "serve A: {}",
        String::from_utf8_lossy(&a.stderr)
    );
    let a_pid = read_coord_pid(&rt.path).expect("A pid");
    guard.track(a_pid);

    // `serve --replace --force` forcibly takes over the live A.
    let b = bin(&rt.path, &state, &["serve", "--replace", "--force"]);
    assert!(
        b.status.success(),
        "serve --replace --force: {}",
        String::from_utf8_lossy(&b.stderr)
    );
    wait_until(|| !pid_alive(a_pid), "A is killed by the force takeover");
    let b_pid = read_coord_pid(&rt.path).expect("B pid");
    guard.track(b_pid);
    assert_ne!(b_pid, a_pid, "a fresh Coordinator (B) holds the lock");
    assert!(pid_alive(b_pid), "B is serving");

    unsafe {
        libc::kill(b_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(b_pid), "B exits on SIGTERM");
}

#[test]
fn attach_and_ui_subcommands_are_wired() {
    // Real-binary smoke of the interactive subcommands' NON-TTY surface: resolution +
    // argument handling (the full TUI render/input loop is covered by the M5 attach/
    // dashboard tests). `attach` resolves via the Coordinator BEFORE any terminal work.
    let rt = rt_or_skip!("aui");
    let state = rt.path.join("state");
    std::fs::create_dir(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();

    // A real session (so there is a Coordinator to resolve against).
    let out = run_cmd(&rt.path, &state, &["--no-attach", "--", "sleep", "600"]);
    assert!(
        out.status.success(),
        "run: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let desc = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))).expect("desc");
    let host_pid = desc.host_pid as i32;
    let mut guard = ProcGuard::default();
    guard.track(host_pid);
    guard.track(desc.child_pid.expect("child") as i32);
    let coord_pid = read_coord_pid(&rt.path).expect("coord pid");
    guard.track(coord_pid);

    // `attach <unknown>` → resolved via the Coordinator, fails cleanly (exit 1) with an
    // actionable message — no terminal is touched.
    let bad = bin(&rt.path, &state, &["attach", "no-such-instance"]);
    assert_eq!(
        bad.status.code(),
        Some(1),
        "attach of an unknown selector is a runtime error: {}",
        String::from_utf8_lossy(&bad.stderr)
    );
    assert!(
        String::from_utf8_lossy(&bad.stderr).contains("no instance matches"),
        "actionable attach error: {}",
        String::from_utf8_lossy(&bad.stderr)
    );

    // `--steal` is accepted (a flag, not the selector) — still the resolution error.
    let steal = bin(&rt.path, &state, &["attach", "--steal", "no-such-instance"]);
    assert_eq!(
        steal.status.code(),
        Some(1),
        "attach --steal parses the flag"
    );

    // `ui` takes no positional args (usage error, exit 2) — no TTY needed to reject.
    let ui_bad = bin(&rt.path, &state, &["ui", "extra"]);
    assert_eq!(
        ui_bad.status.code(),
        Some(2),
        "ui rejects extra args: {}",
        String::from_utf8_lossy(&ui_bad.stderr)
    );

    unsafe {
        libc::kill(host_pid, libc::SIGTERM);
        libc::kill(coord_pid, libc::SIGTERM);
    }
    wait_until(|| !pid_alive(coord_pid), "the Coordinator exits on SIGTERM");
}

/// Run `crawmux <args>` with a cleared env — enough for the clap parse layer,
/// which runs BEFORE any config load or socket work, so `--help`/unknown-flag
/// exits never touch a Coordinator (no runtime dir needed).
fn parse_only(args: &[&str]) -> std::process::Output {
    Command::new(BIN)
        .args(args)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .output()
        .expect("spawn crawmux")
}

#[test]
fn every_subcommand_has_help_that_exits_zero_mentioning_its_flags() {
    // M7 debt-A: `attach`/`kill`/`ls`/`ui`/`diag` are clap-backed like
    // `run`/`serve`/`init`, so each carries a real `--help` (exit 0) whose usage
    // names the command and its flags. `--help` is parsed before any config /
    // Coordinator work, so no runtime is needed.
    let cases: &[(&str, &[&str])] = &[
        ("attach", &["--steal", "name|id"]),
        ("kill", &["--grace", "--force", "name|id"]),
        ("ls", &["--json", "--history"]),
        ("ui", &["Usage"]),
        ("diag", &["Usage"]),
        ("run", &["--name"]),
        ("serve", &["--replace"]),
        ("init", &["--check"]),
    ];
    for (cmd, needles) in cases {
        let out = parse_only(&[cmd, "--help"]);
        assert_eq!(
            out.status.code(),
            Some(0),
            "`crawmux {cmd} --help` must exit 0; stderr:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        // clap prints help to stdout.
        let help = String::from_utf8_lossy(&out.stdout);
        assert!(
            help.contains(&format!("crawmux {cmd}")),
            "`{cmd} --help` names the command:\n{help}"
        );
        for needle in *needles {
            assert!(
                help.contains(needle),
                "`{cmd} --help` mentions {needle:?}:\n{help}"
            );
        }
        // `-h` is the short alias — also exit 0.
        assert_eq!(
            parse_only(&[cmd, "-h"]).status.code(),
            Some(0),
            "`crawmux {cmd} -h` must exit 0"
        );
    }
}

#[test]
fn every_subcommand_rejects_an_unknown_flag_with_exit_two() {
    // The flip side of `--help`: an unknown flag is a clap usage error (exit 2),
    // parsed before any Coordinator work — so no runtime is needed and nothing is
    // spawned. Covers the newly clap-backed read/act commands plus serve/init.
    // (`run` is EXCLUDED on purpose: its `trailing_var_arg` command positional
    // takes a leading `--flag` as the program to run, not a usage error — that
    // docker-style behavior is pinned by run_cmd.rs's own parser tests.)
    for cmd in ["attach", "kill", "ls", "ui", "diag", "serve", "init"] {
        let out = parse_only(&[cmd, "--definitely-not-a-flag"]);
        assert_eq!(
            out.status.code(),
            Some(2),
            "`crawmux {cmd} --definitely-not-a-flag` must be a usage error (exit 2); stderr:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
