//! Real-binary `crawmux` CLI integration tests (M7 lines 115/117/118/119/120):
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
    }
    let coord_pid = {
        let m: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(rt.path.join("coord.lock")).expect("lock marker"),
        )
        .expect("marker json");
        m["pid"].as_u64().expect("coord pid") as i32
    };
    guard.track(coord_pid);

    // Dashboard responsive: `ls --json` lists all N (retry briefly while the last
    // registrations settle).
    let mut listed = 0usize;
    for _ in 0..40 {
        let ls = bin(&rt.path, &state, &["ls", "--json"]);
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
    eprintln!(
        "SCALE GATE (overhead-only, §17 line 120(i)): {n} stub PTYs; per-instance crawmux \
         RSS avg {} kB / max {max_rss} kB; FD max {max_fd} (ceiling {SCALE_FD_CEILING})",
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
    for i in 0..n {
        let out = launch(&cwd_str);
        assert!(
            out.status.success(),
            "run claude #{i}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if let Ok(desc) = crawmux_core::descriptor::read(&rt.path.join(format!("{id}.json"))) {
            guard.track(desc.host_pid as i32);
            if let Some(c) = desc.child_pid {
                guard.track(c as i32);
            }
        }
        ids.push(id);
    }
    if let Ok(txt) = std::fs::read_to_string(rt.path.join("coord.lock")) {
        if let Ok(m) = serde_json::from_str::<serde_json::Value>(&txt) {
            if let Some(p) = m["pid"].as_u64() {
                guard.track(p as i32);
            }
        }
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
        let t0 = Instant::now();
        let ls = bin(&rt.path, &state, &["ls", "--json"]);
        let elapsed = t0.elapsed();
        worst_ls = worst_ls.max(elapsed);
        assert!(
            elapsed < Duration::from_secs(5),
            "dashboard unresponsive: ls took {elapsed:?} (hook/fan-out backlog?)"
        );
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
