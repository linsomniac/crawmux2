//! M7 line-115 (slice 15a-3) integration test: [`run_instance`] — the full
//! per-instance daemon runtime — against a genuine in-process Coordinator and a
//! **real spawned child**, including the complete M6 status seam end to end
//! (a REAL STATUS frame on the real socket → listener → attribution → engine →
//! driver → the session loop's emissions arm → a Coordinator `StatusUpdate`).
//!
//! Anchors under a validated `$XDG_RUNTIME_DIR` like the sibling `run_session`
//! test (the §13 `safe_bind` walk refuses the 1777 system tempdir); SKIPs if
//! absent/insecure.

#![cfg(unix)]

use std::ffi::OsString;
use std::io::Write as _;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crawmux_coord::{serve_accept_loop, CoordContext};
use crawmux_core::config::{Config, Size};
use crawmux_core::hook::HookEvent;
use crawmux_core::status::{Status, StatusSummary};
use crawmux_core::wire::host_coord::CoordToHost;
use crawmux_core::wire::HostId;
use crawmux_host::coord_client::CoordinatorConn;
use crawmux_host::host_runtime::run_instance;
use crawmux_host::input_encoder::EncodeOptions;
use crawmux_host::session::SessionOutcome;
use crawmux_host::supervisor::{launch, LaunchSpec, RunningSession};
use crawmux_proto::status::encode_status_frame;
use crawmux_proto::CodecId;
use crawmux_vt::Vt100Backend;
use tokio::net::UnixListener;

/// A fresh 0700 dir under a validated `$XDG_RUNTIME_DIR`, or `None` to skip.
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
        let path = base.join(format!("crawmux-hrt-{tag}-{}", std::process::id()));
        std::fs::create_dir(&path).ok()?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).ok()?;
        Some(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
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
                eprintln!("skip: no secure $XDG_RUNTIME_DIR for the host_runtime test");
                return;
            }
        }
    };
}

fn spawn_coord(sock: &Path) -> Arc<CoordContext> {
    let listener = UnixListener::bind(sock).expect("bind coord.sock");
    let ctx = Arc::new(CoordContext::new(Config::default()));
    let ctx_for_loop = Arc::clone(&ctx);
    tokio::spawn(async move {
        serve_accept_loop(listener, ctx_for_loop, std::future::pending::<()>()).await;
    });
    ctx
}

async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met within the timeout: {what}");
}

fn spec(rt: &Path, host_id: HostId, program: &str, args: &[&str]) -> LaunchSpec {
    LaunchSpec {
        runtime_dir: rt.to_path_buf(),
        host_id,
        host_label: "laptop".into(),
        program: program.into(),
        args: args.iter().map(OsString::from).collect(),
        cwd: "/tmp".into(),
        name: "build".into(),
        name_is_default: false,
        description: "the session".into(),
        size: Size { cols: 80, rows: 24 },
        persist_argv: false,
        claude_program: "claude".into(),
        reserve_max_attempts: 16,
        kill_grace: Duration::from_secs(5),
        hook_delivery: None,
        suppress_session_id: false,
    }
}

/// A §14 config with a fast heartbeat and SHORT status windows so the test's
/// settle transitions land quickly (all windows are injectable by design).
fn fast_config() -> Config {
    Config {
        heartbeat_secs: 1,
        pending_idle_settle_ms: 50,
        // Disable the timers this test does not exercise, per the M6 test
        // discipline (no cross-window contamination).
        starting_timeout_claude_secs: 0,
        working_stall_secs: 0,
        ..Config::default()
    }
}

async fn launch_session(
    rt: &Path,
    sock: &Path,
    host_id: HostId,
    program: &str,
    args: &[&str],
) -> (CoordinatorConn, RunningSession) {
    let mut conn = CoordinatorConn::connect(sock, CodecId::Postcard, Duration::from_secs(5))
        .await
        .expect("connect");
    let session = launch(&spec(rt, host_id, program, args), &mut conn)
        .await
        .expect("launch");
    (conn, session)
}

fn backend() -> Vt100Backend {
    Vt100Backend::new(80, 24, 64)
}

/// A backend whose every `feed_bytes` returns more than the PTY pump's
/// `OUTBOUND_HARD_CAP` (16 MiB) so the FIRST byte of child output drives the pump
/// to its outbound-overflow `Err` — the pathological "child not draining" case
/// (§13) — while the child is still alive. Everything else delegates to a real
/// [`Vt100Backend`] so the initial-seed `snapshot()` and the trait contract are
/// genuine (only the response flood is synthetic).
struct FloodBackend(Vt100Backend);
impl crawmux_vt::VtBackend for FloodBackend {
    fn feed_bytes(&mut self, _bytes: &[u8]) -> Vec<u8> {
        vec![0u8; (16 << 20) + 1] // > OUTBOUND_HARD_CAP → the pump's overflow Err
    }
    fn resize(&mut self, cols: u16, rows: u16) {
        self.0.resize(cols, rows);
    }
    fn snapshot(&mut self) -> crawmux_core::screen::ScreenSnapshot {
        self.0.snapshot()
    }
    fn mode_flags(&self) -> crawmux_vt::ModeFlags {
        self.0.mode_flags()
    }
    fn bells(&self) -> u64 {
        self.0.bells()
    }
    fn diff(
        &mut self,
        baseline: &crawmux_core::screen::ScreenSnapshot,
    ) -> crawmux_core::screen::ScreenDelta {
        self.0.diff(baseline)
    }
}

/// Write one real STATUS frame to the instance's status socket, exactly as the
/// `hook-report` producer would (§9.4: connect → one frame → close).
fn send_hook_frame(status_path: &Path, ev: &HookEvent) {
    let mut conn = std::os::unix::net::UnixStream::connect(status_path).expect("connect status");
    let frame = encode_status_frame(ev).expect("encode");
    conn.write_all(&frame).expect("write frame");
    // Drop closes the connection — the listener reads to EOF.
}

#[tokio::test]
async fn a_generic_child_flows_unknown_status_and_finalizes() {
    let rt = rt_or_skip!("gen");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();

    let handle = tokio::spawn(run_instance(
        conn,
        session,
        || Ok(backend()),
        fast_config(),
        EncodeOptions::default(),
        Instant::now(),
        std::future::pending::<()>(),
    ));

    // The driver's INITIAL emission travels the whole seam: a generic (no hook
    // status) posture is an immediate plain UNKNOWN with its summary (§8.1/§8.5).
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry().lock().unwrap().get(&k).is_some_and(|r| {
                r.status == Status::Unknown && r.status_summary == Some(StatusSummary::Unknown)
            })
        },
        "the initial UNKNOWN emission reaches the Coordinator",
    )
    .await;

    // Operator Kill → Terminate → §4.5 teardown → EXITED (via run_session).
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(
        host_conn,
        CoordToHost::Terminate {
            instance_id: id.clone(),
            grace_ms: 5000,
            force: false,
        },
    ));
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited)
        },
        "Terminate drives EXITED",
    )
    .await;

    // Dismiss → FinalizeExited → run_instance returns Finalized (all sibling
    // tasks shut down; the join completes promptly).
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("run_instance ends after finalize")
        .expect("joins")
        .expect("assembles");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
}

#[tokio::test]
async fn a_real_hook_frame_drives_status_through_the_entire_seam() {
    let rt = rt_or_skip!("hook");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // A fake `claude`: recognized by basename → gets the status socket, the
    // per-spawn token, and the injected --session-id (which it ignores).
    let fake_claude = rt.path().join("claude");
    std::fs::write(&fake_claude, "#!/bin/sh\nsleep 60\n").unwrap();
    std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o700)).unwrap();

    let (conn, session) = launch_session(
        rt.path(),
        &sock,
        host_id,
        fake_claude.to_str().unwrap(),
        &[],
    )
    .await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let status_path = session
        .status_path
        .clone()
        .expect("claude gets a status socket");
    let token = session.status_token.clone().expect("per-spawn token");
    let uuid = session
        .expected_session_id
        .clone()
        .expect("injected --session-id");

    let handle = tokio::spawn(run_instance(
        conn,
        session,
        || Ok(backend()),
        fast_config(),
        EncodeOptions::default(),
        Instant::now(),
        std::future::pending::<()>(),
    ));

    // Normal posture: the initial emission is STARTING.
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Starting)
        },
        "the initial STARTING emission reaches the Coordinator",
    )
    .await;

    let event = |name: &str| HookEvent {
        instance_id: id.clone(),
        token: token.clone(),
        session_id: Some(uuid.clone()),
        event_name: name.into(),
        subtype: None,
        detail: None,
        ts: 0,
        tool_name: None,
    };

    // A REAL SessionStart frame on the REAL socket: listener → §8.6 admission
    // → §8.2 classification → precedence model → §8.4 projection → driver →
    // the session loop's emissions arm → StatusUpdate → the registry.
    send_hook_frame(&status_path, &event("SessionStart"));
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry().lock().unwrap().get(&k).is_some_and(|r| {
                r.status == Status::Idle && r.status_summary == Some(StatusSummary::Idle)
            })
        },
        "SessionStart drives IDLE end to end",
    )
    .await;

    // UserPromptSubmit → WORKING.
    send_hook_frame(&status_path, &event("UserPromptSubmit"));
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Working)
        },
        "UserPromptSubmit drives WORKING end to end",
    )
    .await;

    // Stop → the settle window (50ms here) matures into the withheld IDLE with
    // NO further input — the driver's own deadline sleep, end to end.
    send_hook_frame(&status_path, &event("Stop"));
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Idle)
        },
        "the settle window matures into IDLE end to end",
    )
    .await;

    // A WRONG-token frame changes nothing (§8.6 drop, end to end).
    let mut wrong = event("UserPromptSubmit");
    wrong.token = crawmux_core::hook::StatusToken::new("not-the-live-token");
    send_hook_frame(&status_path, &wrong);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        ctx.registry().lock().unwrap().get(&key).unwrap().status,
        Status::Idle,
        "a wrong-token frame is dropped by the §8.6 gate"
    );

    // Terminate → EXITED (the reap flips the exit-info watch; the engine goes
    // terminal; the finalizer publishes the final grid) → Finalize ends it.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(
        host_conn,
        CoordToHost::Terminate {
            instance_id: id.clone(),
            grace_ms: 5000,
            force: false,
        },
    ));
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited)
        },
        "Terminate drives EXITED",
    )
    .await;

    // A LATE hook frame after the reap changes nothing (the driver flipped the
    // engine terminal off the exit-info watch).
    send_hook_frame(&status_path, &event("UserPromptSubmit"));
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        ctx.registry().lock().unwrap().get(&key).unwrap().status,
        Status::Exited,
        "no post-exit resurrection through the whole seam"
    );

    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("run_instance ends after finalize")
        .expect("joins")
        .expect("assembles");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
}

#[tokio::test]
async fn shutdown_ends_the_runtime_cleanly() {
    let rt = rt_or_skip!("shut");
    let sock = rt.path().join("coord.sock");
    let _ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let child_pid = session.child.id() as i32;

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(run_instance(
        conn,
        session,
        || Ok(backend()),
        fast_config(),
        EncodeOptions::default(),
        Instant::now(),
        async move {
            let _ = stop_rx.await;
        },
    ));

    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = stop_tx.send(());
    let outcome = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("run_instance ends on shutdown")
        .expect("joins")
        .expect("assembles");
    assert!(matches!(outcome, SessionOutcome::Shutdown), "{outcome:?}");

    // The still-running child is left to the daemon's policy (§5.5) — reap it
    // here so the test leaves no stray process.
    unsafe {
        libc::kill(child_pid, libc::SIGKILL);
    }
}

fn pid_alive(pid: i32) -> bool {
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    kill(Pid::from_raw(pid), None).is_ok()
}

#[tokio::test]
async fn a_pump_failure_with_a_live_child_tears_the_session_down() {
    // Debt D end to end: a REAL PTY pump overflow ([`FloodBackend`]) with the child STILL
    // ALIVE must not freeze the session (stale grid, input-dead) until an operator Kills it.
    // The finalizer fires the producer-failed signal, `run_session` runs the §4.5 teardown
    // (SIGTERM the child's group → grace → SIGKILL → reap), reports EXITED, and lingers;
    // Dismiss then unlinks the files and ends `run_instance`.
    let rt = rt_or_skip!("pumpfail");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // The child emits ONE byte (drives the flood backend to overflow on the first feed) then
    // sleeps — so it is provably still alive when the pump errors. `sleep` reaps on SIGTERM.
    let (conn, session) = launch_session(
        rt.path(),
        &sock,
        host_id,
        "sh",
        &["-c", "printf x; sleep 60"],
    )
    .await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let child_pid = session.child.id() as i32;
    let descriptor = session.descriptor_path.clone();
    let attach = session.attach_path.clone();

    let handle = tokio::spawn(run_instance(
        conn,
        session,
        || Ok(FloodBackend(backend())),
        fast_config(),
        EncodeOptions::default(),
        Instant::now(),
        std::future::pending::<()>(),
    ));

    // The pump overflows on the child's first output byte → producer-failed → §4.5 teardown.
    // Its observable effect: the child is reaped (SIGTERM within the grace) and EXITED lands.
    wait_until(
        || !pid_alive(child_pid),
        "the producer-failed teardown reaps the still-live child",
    )
    .await;
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited)
        },
        "the producer-failed teardown drives EXITED (not a frozen session)",
    )
    .await;
    // The instance lingers (§11.4): its files are still present until Dismiss.
    assert!(
        descriptor.exists() && attach.exists(),
        "the EXITED instance lingers with its files until finalize"
    );

    // Dismiss → FinalizeExited → the files are unlinked and `run_instance` returns.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("run_instance ends after finalize")
        .expect("joins")
        .expect("assembles");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
    assert!(
        !descriptor.exists() && !attach.exists(),
        "finalize unlinked the runtime files"
    );
}
