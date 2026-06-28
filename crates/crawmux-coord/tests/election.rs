//! M4 line-75/76 integration tests: the **Coordinator election** (§5.4), the
//! **auto-started idle-shutdown** (§5.3/§14), and the **startup Reconciler** (§5.2/§4.5),
//! driven through the `coord_serve_harness` (a detached daemon) and the
//! `coord_lock_holder` (a wedged-but-alive lock owner).
//!
//! Proven here:
//! - a second **plain** `serve` against a live Coordinator loses the election and
//!   reports an actionable "already running" error (the single-Coordinator gate);
//! - the `coord.lock` carries a **0600 `ready` marker** recording the daemon's pid (the
//!   two-phase marker — a connectable socket implies an accepting listener);
//! - `--replace` **gracefully drains** a responsive Coordinator (SIGTERM → it exits →
//!   release) and takes over;
//! - `--replace` **times out** against a *wedged* owner (one that ignores SIGTERM) with
//!   an error pointing to `--force`, and `--replace --force` then **SIGKILLs** it and
//!   takes over;
//! - an **auto-started** Coordinator with `coordinator_idle_shutdown` self-exits once
//!   idle, but **not while a connection is held**;
//! - the **startup Reconciler** of a real daemon reaps a dead-host's orphaned child and
//!   unlinks the stale descriptor (line 76 — the §13-guarded cross-instance cleanup wired
//!   into the daemon runtime).
//!
//! (The fuller §18 concurrency/persistence matrix — winner-dies-mid-bind re-election,
//! reservation dedup under load, the kill-9-orphan→EXITED-via-the-running-daemon DoD, and
//! Coordinator restart-reload — is the M4 line-81 DoD.)

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt; // `process_group` for the orphan child
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crawmux_proto::hello::{Hello, HelloAck};
use crawmux_proto::{ChannelId, CodecId};

// ---------- secure runtime dir (mirrors tests/serve.rs) ----------

struct RtGuard {
    root: PathBuf,
}
impl RtGuard {
    fn new(tag: &str) -> Option<Self> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        crawmux_core::fsval::validate_dir(&base).ok()?;
        let root = base.join(format!("crawmux-elect-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).ok()?;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).ok()?;
        Some(Self { root })
    }
    fn path(&self) -> &Path {
        &self.root
    }
}
impl Drop for RtGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

macro_rules! rt_or_skip {
    ($tag:expr) => {
        match RtGuard::new($tag) {
            Some(r) => r,
            None => {
                eprintln!("skip: no secure $XDG_RUNTIME_DIR for the election integration test");
                return;
            }
        }
    };
}

// ---------- process helpers ----------

/// SIGKILLs a detached daemon on drop, so a failing assertion never leaks a serving
/// daemon (belt-and-braces with the harness self-exit). ESRCH (already gone) is fine.
struct DaemonGuard(i32);
impl Drop for DaemonGuard {
    fn drop(&mut self) {
        // SAFETY: killing a pid owned by this same uid.
        unsafe { libc::kill(self.0, libc::SIGKILL) };
    }
}

/// The launcher's view of one `coord_serve_harness` run.
enum Launch {
    Ready { sock: PathBuf },
    Failed { message: String },
    Other(String),
}

/// Run the harness against `rt` with extra env, returning the launcher's outcome.
fn run_harness(rt: &Path, env: &[(&str, &str)]) -> Launch {
    let exe = env!("CARGO_BIN_EXE_coord_serve_harness");
    let mut cmd = Command::new(exe);
    cmd.env("HARNESS_RT", rt).env("HARNESS_MAX_SECS", "25"); // a leaked daemon self-reaps
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("run coord_serve_harness");
    assert!(
        out.status.success(),
        "harness exited {:?}; stderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    if let Some((_, rest)) = stdout.split_once("READY sock=") {
        Launch::Ready {
            sock: PathBuf::from(rest.trim()),
        }
    } else if let Some((_, rest)) = stdout.split_once("FAILED ") {
        Launch::Failed {
            message: rest.trim().to_string(),
        }
    } else {
        Launch::Other(stdout)
    }
}

/// Read the single "HOLDER pid=N" line the holder prints (then leave it running, holding
/// the lock).
fn read_holder_pid(child: &mut Child) -> i32 {
    let mut stdout = child.stdout.take().expect("holder stdout");
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        match stdout.read(&mut byte) {
            Ok(0) => break,
            Ok(_) => {
                if byte[0] == b'\n' {
                    break;
                }
                buf.push(byte[0]);
            }
            Err(_) => break,
        }
    }
    let line = String::from_utf8_lossy(&buf).into_owned();
    line.split_once("pid=")
        .and_then(|(_, r)| r.trim().parse::<i32>().ok())
        .unwrap_or_else(|| panic!("holder pid line: {line:?}"))
}

/// Start the wedged lock-holder (ignores SIGTERM); returns its child handle + pid.
/// `extra` adds env (e.g. `HOLDER_SKIP_READY`).
fn run_holder(rt: &Path, hold_secs: u64, extra: &[(&str, &str)]) -> (Child, i32) {
    let exe = env!("CARGO_BIN_EXE_coord_lock_holder");
    let mut cmd = Command::new(exe);
    cmd.env("HOLDER_RT", rt)
        .env("HOLDER_HOLD_SECS", hold_secs.to_string())
        .stdout(Stdio::piped());
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().expect("spawn coord_lock_holder");
    let pid = read_holder_pid(&mut child);
    (child, pid)
}

/// Connect as a host, complete the handshake, and return the open stream + the
/// Coordinator daemon's pid (from the `HelloAck`). A read timeout guards a wedged daemon.
fn connect_host(sock: &Path) -> (UnixStream, i32) {
    let mut stream = UnixStream::connect(sock).expect("connect coord.sock");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(&Hello::new(ChannelId::HostCoord, CodecId::Postcard).encode())
        .expect("write Hello");
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).expect("read HelloAck len");
    let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
    stream.read_exact(&mut body).expect("read HelloAck body");
    let ack = HelloAck::decode(&body).expect("decode HelloAck");
    assert!(ack.ok, "host Hello must be accepted");
    (stream, i32::try_from(ack.peer_pid).expect("pid fits i32"))
}

fn daemon_pid(sock: &Path) -> i32 {
    let (_stream, pid) = connect_host(sock);
    pid // the transient connection closes as `_stream` drops
}

fn pid_is_alive(pid: i32) -> bool {
    // SAFETY: signal 0 only probes existence/permission, sends nothing.
    unsafe { libc::kill(pid, 0) == 0 }
}

/// Poll until `pid` is gone (reaped by init), or fail after `within`.
fn assert_pid_gone(pid: i32, within: Duration) {
    let deadline = Instant::now() + within;
    while pid_is_alive(pid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(!pid_is_alive(pid), "pid {pid} should be gone");
}

fn wait_until_gone(path: &Path, within: Duration) {
    let deadline = Instant::now() + within;
    while path.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
}

// ---------- tests ----------

#[test]
fn a_second_plain_serve_loses_to_a_live_coordinator() {
    let rt = rt_or_skip!("contend");
    let sock = match run_harness(rt.path(), &[("HARNESS_REPLACE", "none")]) {
        Launch::Ready { sock } => sock,
        other => panic!("first serve must be READY: {}", describe(&other)),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);

    // A second plain `serve` must NOT start a split-brain Coordinator — it loses the
    // flock and reports an actionable "already running" error.
    match run_harness(rt.path(), &[("HARNESS_REPLACE", "none")]) {
        Launch::Failed { message } => {
            assert!(
                message.contains("already running"),
                "expected an already-running error, got: {message}"
            );
        }
        other => panic!("second serve must FAIL: {}", describe(&other)),
    }

    // The original Coordinator is untouched and still the same process.
    assert!(sock.exists(), "the original coord.sock must remain");
    assert_eq!(
        daemon_pid(&sock),
        dpid,
        "the original daemon must be unchanged"
    );
}

#[test]
fn the_coord_lock_has_a_0600_ready_marker_recording_the_daemon_pid() {
    let rt = rt_or_skip!("marker");
    let sock = match run_harness(rt.path(), &[("HARNESS_REPLACE", "none")]) {
        Launch::Ready { sock } => sock,
        other => panic!("serve must be READY: {}", describe(&other)),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);

    let lock_path = rt.path().join("coord.lock");
    let mode = std::fs::metadata(&lock_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "coord.lock must be owner-only");

    // The marker is a small JSON `{pid,start_time,boot_id,state}` — assert it is `ready`
    // (a connectable socket implies an accepting listener, §5.4) and names the daemon.
    let marker = std::fs::read_to_string(&lock_path).unwrap();
    assert!(
        marker.contains("\"ready\""),
        "marker must be in the ready phase: {marker}"
    );
    assert!(
        marker.contains(&format!("\"pid\":{dpid}")),
        "marker must record the daemon pid {dpid}: {marker}"
    );
}

#[test]
fn replace_gracefully_drains_a_responsive_coordinator_and_takes_over() {
    let rt = rt_or_skip!("replace");
    let sock = match run_harness(rt.path(), &[("HARNESS_REPLACE", "none")]) {
        Launch::Ready { sock } => sock,
        other => panic!("first serve must be READY: {}", describe(&other)),
    };
    let dpid_a = daemon_pid(&sock);

    // `--replace` SIGTERMs the responsive Coordinator (its handler drains + unlinks +
    // exits → releases the flock) and takes over with a NEW process.
    let sock_b = match run_harness(rt.path(), &[("HARNESS_REPLACE", "replace")]) {
        Launch::Ready { sock } => sock,
        other => panic!(
            "--replace must take over and be READY: {}",
            describe(&other)
        ),
    };
    let dpid_b = daemon_pid(&sock_b);
    let _guard = DaemonGuard(dpid_b);

    assert_ne!(
        dpid_a, dpid_b,
        "the replacement must be a different process"
    );
    assert_pid_gone(dpid_a, Duration::from_secs(5)); // the drained original exited
    assert!(sock_b.exists(), "the replacement must be serving");
}

#[test]
fn replace_times_out_on_a_wedged_owner_then_force_kills_it() {
    let rt = rt_or_skip!("wedge");
    // A wedged-but-alive owner: holds the flock with a valid marker, ignores SIGTERM.
    let (mut holder, holder_pid) = run_holder(rt.path(), 25, &[]);
    assert!(pid_is_alive(holder_pid), "holder must be running");

    // `--replace` (graceful) SIGTERMs the wedged owner; it does not drain, so the
    // election times out with an actionable "use --force" error. A small kill grace
    // keeps the test fast.
    match run_harness(
        rt.path(),
        &[
            ("HARNESS_REPLACE", "replace"),
            ("HARNESS_KILL_GRACE_SECS", "1"),
        ],
    ) {
        Launch::Failed { message } => assert!(
            message.contains("--force") || message.contains("did not drain"),
            "graceful --replace on a wedged owner must point to --force: {message}"
        ),
        other => panic!(
            "--replace must FAIL against a wedged owner: {}",
            describe(&other)
        ),
    }
    assert!(
        pid_is_alive(holder_pid),
        "the wedged owner survives a graceful --replace (it ignores SIGTERM)"
    );

    // `--replace --force` escalates to SIGKILL and takes over.
    let sock = match run_harness(
        rt.path(),
        &[
            ("HARNESS_REPLACE", "force"),
            ("HARNESS_KILL_GRACE_SECS", "1"),
        ],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!("--force must take over: {}", describe(&other)),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);
    // Reap the wedged owner (a direct child → a zombie until reaped, so it cannot be
    // probed with `kill(pid, 0)`) and confirm the force-replace ended it with SIGKILL.
    use std::os::unix::process::ExitStatusExt;
    let status = holder.wait().expect("reap the killed holder");
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "the force-replace must SIGKILL the wedged owner (got {status:?})"
    );
}

#[test]
fn an_auto_started_coordinator_idle_shuts_down_but_not_while_connected() {
    let rt = rt_or_skip!("idle");
    // Auto-started with a 2s idle timeout; a generous max-lifetime so the OBSERVED exit
    // is the idle path, not the safety net.
    let sock = match run_harness(
        rt.path(),
        &[
            ("HARNESS_AUTOSTARTED", "1"),
            ("HARNESS_IDLE_SECS", "2"),
            ("HARNESS_MAX_SECS", "60"),
        ],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!("idle serve must be READY: {}", describe(&other)),
    };
    // Hold a connection open across more than the idle window: the Coordinator must NOT
    // self-exit while a peer is connected (operator decision: "no instances AND no
    // viewers"). Getting the pid from this connection also keeps it alive.
    let (held, dpid) = connect_host(&sock);
    let _guard = DaemonGuard(dpid);
    std::thread::sleep(Duration::from_secs(4));
    assert!(
        sock.exists() && pid_is_alive(dpid),
        "must stay up while a connection is held"
    );

    // Drop the connection → idle → self-exit (unlinking its socket) within the idle
    // window plus a poll.
    drop(held);
    wait_until_gone(&sock, Duration::from_secs(10));
    assert!(
        !sock.exists(),
        "an idle auto-started Coordinator must self-exit and unlink its socket"
    );
    assert_pid_gone(dpid, Duration::from_secs(3));
}

#[test]
fn an_explicit_serve_never_idle_exits_even_with_a_timeout_configured() {
    let rt = rt_or_skip!("explicit-idle");
    // An EXPLICIT serve (no HARNESS_AUTOSTARTED) with an idle timeout configured must NOT
    // self-exit when idle (§5.3/§14: only an auto-started Coordinator honors the timeout).
    let sock = match run_harness(
        rt.path(),
        &[("HARNESS_IDLE_SECS", "1"), ("HARNESS_MAX_SECS", "30")],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!("explicit serve must be READY: {}", describe(&other)),
    };
    let dpid = daemon_pid(&sock); // a transient connection — then it is genuinely idle
    let _guard = DaemonGuard(dpid);
    // Well past the idle window with no connection held: it must still be serving.
    std::thread::sleep(Duration::from_secs(4));
    assert!(
        sock.exists() && pid_is_alive(dpid),
        "an explicit `crawmux serve` must not idle-exit"
    );
}

#[test]
fn force_replaces_a_starting_phase_wedged_owner() {
    let rt = rt_or_skip!("starting-wedge");
    // A wedged owner that holds the flock with ONLY the `starting` marker (never bound /
    // mark_ready) and ignores SIGTERM — the §5.4 two-phase case `--replace --force` must
    // still validate its pid and SIGKILL it.
    let (mut holder, holder_pid) = run_holder(rt.path(), 25, &[("HOLDER_SKIP_READY", "1")]);
    assert!(pid_is_alive(holder_pid), "starting-phase holder must run");

    let sock = match run_harness(
        rt.path(),
        &[
            ("HARNESS_REPLACE", "force"),
            ("HARNESS_KILL_GRACE_SECS", "1"),
        ],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!(
            "--force must take over a starting-phase wedged owner: {}",
            describe(&other)
        ),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);
    use std::os::unix::process::ExitStatusExt;
    let status = holder
        .wait()
        .expect("reap the killed starting-phase holder");
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "force must SIGKILL a starting-phase wedged owner (got {status:?})"
    );
}

#[test]
fn a_plain_serve_reclaims_after_the_winner_dies_mid_bind() {
    // §18 re-election: a winner that dies WHILE BINDING (holds the flock with only the
    // `starting` marker, never reaching `ready`) releases the flock on death (the kernel drops
    // the `flock` when the fd closes at process exit). A fresh PLAIN `serve` — no `--replace` —
    // must then reclaim the free flock and become ready, rather than mistaking the stale
    // `starting` marker for a live Coordinator (the dead-owner complement of
    // `a_second_plain_serve_loses_to_a_live_coordinator`).
    let rt = rt_or_skip!("reclaim-mid-bind");

    // A starting-phase holder wins the flock + writes only the `starting` marker; then we
    // SIGKILL it (an ungraceful mid-bind death) so the flock auto-releases with a stale marker.
    let (mut holder, holder_pid) = run_holder(rt.path(), 25, &[("HOLDER_SKIP_READY", "1")]);
    assert!(pid_is_alive(holder_pid), "starting-phase holder must run");
    // SAFETY: SIGKILL the holder child we spawned (uncatchable → no graceful unlink).
    assert_eq!(
        unsafe { libc::kill(holder_pid, libc::SIGKILL) },
        0,
        "SIGKILL of the mid-bind holder must succeed"
    );
    // Confirm the holder actually died BY SIGKILL (so the test exercises the claimed ungraceful
    // death, not an unrelated early exit). `wait` reaps it, releasing the flock.
    use std::os::unix::process::ExitStatusExt;
    let status = holder.wait().expect("reap the killed mid-bind holder");
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "the mid-bind holder must die by SIGKILL (got {status:?})"
    );
    // The stale `starting` marker is still on disk (no graceful unlink), but the flock is free.
    assert!(
        rt.path().join("coord.lock").exists(),
        "the stale lock marker remains after the ungraceful death"
    );

    // A plain serve (no --replace) reclaims the now-free flock and becomes ready. Isolate its
    // durable Store under the rt root (XDG_STATE_HOME) so the test never writes to the real
    // ~/.local/state/crawmux; RtGuard cleans it up.
    let sock = match run_harness(
        rt.path(),
        &[
            ("HARNESS_REPLACE", "none"),
            ("XDG_STATE_HOME", rt.path().to_str().unwrap()),
        ],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!(
            "a plain serve must reclaim a free flock after the winner died mid-bind: {}",
            describe(&other)
        ),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);
    assert!(pid_is_alive(dpid), "the reclaiming Coordinator is live");
    assert_ne!(dpid, holder_pid, "a fresh process won the re-election");
}

fn describe(l: &Launch) -> String {
    match l {
        Launch::Ready { sock } => format!("READY({})", sock.display()),
        Launch::Failed { message } => format!("FAILED({message})"),
        Launch::Other(s) => format!("OTHER({s})"),
    }
}

// ---------- line 76: the startup Reconciler in a real daemon ----------

/// A live orphan child in **its own process group** (`process_group(0)` → pgid == pid, the
/// `setsid`-leader invariant a real launch has — no PTY/`unsafe`). Stands in for an
/// instance's child that outlived its kill-9'd host. Killed + reaped on drop.
struct Orphan {
    child: Child,
    pid: u32,
    start_time: crawmux_core::process::StartTime,
}
impl Orphan {
    fn spawn() -> Self {
        let child = Command::new("sleep")
            .arg("300")
            .process_group(0)
            .spawn()
            .expect("spawn orphan sleep");
        let pid = child.id();
        let start_time = crawmux_core::process::start_time(pid).expect("orphan start_time");
        Self {
            child,
            pid,
            start_time,
        }
    }
}
impl Drop for Orphan {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Write a `$RT/<id>.json` descriptor recording a **dead** host (`host_pid = u32::MAX` →
/// `start_time` NotFound → dead) at the current boot, with `orphan` as the live child.
fn write_dead_host_descriptor(rt: &Path, id: &crawmux_core::ids::InstanceId, orphan: &Orphan) {
    use crawmux_core::descriptor::{self, Descriptor};
    let wrong_start: crawmux_core::process::StartTime = serde_json::from_str("1").unwrap();
    let current_boot = crawmux_core::process::boot_id().unwrap();
    let mut desc = Descriptor::new_host_phase(
        u32::MAX,
        wrong_start,
        current_boot,
        crawmux_core::wire::HostId::generate(),
        id.clone(),
        &["claude".to_string()],
        "/p".into(),
        false,
    );
    desc.set_child(orphan.pid, orphan.pid, orphan.start_time);
    descriptor::write_new(&rt.join(format!("{id}.json")), &desc).unwrap();
}

#[test]
fn the_startup_reconciler_reaps_a_dead_host_orphan() {
    let rt = rt_or_skip!("recon");
    // A live orphan + a dead-host descriptor pointing at it (a kill-9'd host's leftover).
    let mut orphan = Orphan::spawn();
    let id = crawmux_core::ids::InstanceId::generate();
    write_dead_host_descriptor(rt.path(), &id, &orphan);
    let desc_path = rt.path().join(format!("{id}.json"));
    assert!(
        desc_path.exists(),
        "the descriptor must exist before the daemon starts"
    );

    // Spawn the real daemon. Its startup Reconciler pass (the first reconciler tick fires
    // immediately) must reap the orphan + unlink the stale descriptor. Isolate the durable
    // Store under the rt root (XDG_STATE_HOME) and use a short kill grace so the reap (which
    // polls the not-yet-reaped zombie for the grace) is fast.
    let sock = match run_harness(
        rt.path(),
        &[
            ("HARNESS_KILL_GRACE_SECS", "1"),
            ("XDG_STATE_HOME", rt.path().to_str().unwrap()),
        ],
    ) {
        Launch::Ready { sock } => sock,
        other => panic!("daemon must be READY: {}", describe(&other)),
    };
    let dpid = daemon_pid(&sock);
    let _guard = DaemonGuard(dpid);

    // The startup Reconciler unlinks the dead-host descriptor within a few seconds.
    wait_until_gone(&desc_path, Duration::from_secs(10));
    assert!(
        !desc_path.exists(),
        "the startup Reconciler must unlink the dead-host descriptor"
    );
    // And it signalled the orphan's group (sleep dies on SIGTERM) — reap the zombie + confirm.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut reaped = false;
    while Instant::now() < deadline {
        if matches!(orphan.child.try_wait(), Ok(Some(_))) {
            reaped = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        reaped,
        "the startup Reconciler must terminate the dead-host's orphaned child"
    );
}
