//! M4 line-80 (slice 2) integration test: the host **steady-state `run_session` loop** driven
//! against a genuine in-process Coordinator (`serve_accept_loop`) + a **real spawned child**.
//!
//! Proves the live reactions: an operator `Terminate` runs the §4.5 teardown and reports
//! `EXITED`; a natural child exit reports `EXITED` with its code; `FinalizeExited` unlinks the
//! runtime files and ends the session; an `ApplyMetadata` edit is adopted and survives a
//! reconnect; a shutdown signal cleanly `Deregister`s. `crawmux-coord` is a unix-gated
//! dev-dependency only.
//!
//! `supervisor::launch` binds the instance socket via the §13 `safe_bind` ancestor walk, so —
//! like the coord on-disk tests — these anchor under a validated `$XDG_RUNTIME_DIR` (the system
//! tempdir is 1777 and fails the walk) and SKIP if it is absent or insecure.

#![cfg(unix)]

use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crawmux_coord::{serve_accept_loop, CoordContext};
use crawmux_core::config::{Config, Size};
use crawmux_core::status::{Status, StatusSummary};
use crawmux_core::wire::host_coord::CoordToHost;
use crawmux_core::wire::HostId;
use crawmux_host::coord_client::CoordinatorConn;
use crawmux_host::session::{run_session, SessionConfig, SessionOutcome, SessionWiring};
use crawmux_host::status_engine::StatusEmission;
use crawmux_host::supervisor::{launch, LaunchSpec, RunningSession};
use crawmux_host::viewer_hub::Exit;
use crawmux_proto::CodecId;
use tokio::net::UnixListener;
use tokio::sync::{mpsc, watch};

/// A unique 0700 runtime dir under a *validated* `$XDG_RUNTIME_DIR`; removed on drop.
struct RtGuard {
    root: PathBuf,
}
impl RtGuard {
    fn new(tag: &str) -> Option<Self> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        crawmux_core::fsval::validate_dir(&base).ok()?;
        let root = base.join(format!("crawmux-rs-{tag}-{}", std::process::id()));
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
                eprintln!("skip: no secure $XDG_RUNTIME_DIR for the run_session test");
                return;
            }
        }
    };
}

/// Bind a Coordinator accept loop on `sock`; return the shared context for inspection/pushes.
fn spawn_coord(sock: &Path) -> Arc<CoordContext> {
    let listener = UnixListener::bind(sock).expect("bind coord.sock");
    let ctx = Arc::new(CoordContext::new(Config::default()));
    let ctx_for_loop = Arc::clone(&ctx);
    tokio::spawn(async move {
        serve_accept_loop(listener, ctx_for_loop, std::future::pending::<()>()).await;
    });
    ctx
}

/// A Coordinator running on its **own thread + runtime**, so [`shutdown`](Self::shutdown) can
/// drop that runtime — aborting its per-connection tasks and **closing the host's connection**
/// (which a same-runtime detached task cannot be made to do from a test). This simulates a
/// Coordinator process death, the trigger for the host's reconnect.
struct SpawnedCoord {
    ctx: Arc<CoordContext>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl SpawnedCoord {
    fn spawn(sock: &Path) -> Self {
        let std_listener = std::os::unix::net::UnixListener::bind(sock).expect("bind coord.sock");
        std_listener.set_nonblocking(true).unwrap();
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let ctx_for_loop = Arc::clone(&ctx);
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = UnixListener::from_std(std_listener).unwrap();
                serve_accept_loop(listener, ctx_for_loop, async {
                    let _ = rx.await;
                })
                .await;
            });
            // `rt` drops here → its connection tasks abort → the host's connection closes.
        });
        Self {
            ctx,
            shutdown: Some(tx),
            thread: Some(thread),
        }
    }

    fn shutdown(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for SpawnedCoord {
    fn drop(&mut self) {
        self.shutdown();
    }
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

fn fast_config() -> SessionConfig {
    SessionConfig {
        heartbeat: Duration::from_millis(100),
        kill_grace: Duration::from_secs(5),
    }
}

fn pid_alive(pid: i32) -> bool {
    use nix::sys::signal::kill;
    use nix::unistd::Pid;
    kill(Pid::from_raw(pid), None).is_ok()
}

/// Launch a real child + connect a real client against a fresh Coordinator on `sock`.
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

#[tokio::test]
async fn an_operator_terminate_reaps_the_child_then_finalize_ends_the_session() {
    let rt = rt_or_skip!("term");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let child_pid = session.child.id() as i32;
    let descriptor = session.descriptor_path.clone();
    let attach = session.attach_path.clone();
    let initial_last_seen = ctx.registry().lock().unwrap().get(&key).unwrap().last_seen;

    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        std::future::pending::<()>(),
    ));

    // Heartbeats flow: last_seen advances past the register stamp.
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || c.registry().lock().unwrap().get(&k).unwrap().last_seen > initial_last_seen,
        "heartbeats advance last_seen",
    )
    .await;

    // Operator Kill → Terminate push → §4.5 teardown → EXITED (the child is reaped).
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
        "Terminate drives the record to EXITED",
    )
    .await;
    wait_until(
        || !pid_alive(child_pid),
        "the child is reaped by the teardown",
    )
    .await;
    assert!(
        !handle.is_finished(),
        "the session lingers after EXITED (§11.4)"
    );
    assert!(
        descriptor.exists() && attach.exists(),
        "files linger until finalize"
    );

    // Operator Dismiss → FinalizeExited push → unlink + the session ends.
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = handle.await.expect("run_session joins");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
    assert!(
        !descriptor.exists() && !attach.exists(),
        "finalize unlinks the runtime files"
    );
}

#[tokio::test]
async fn a_natural_child_exit_reports_exited_with_its_code_then_finalizes() {
    let rt = rt_or_skip!("exit");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // A child that exits 7 on its own.
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sh", &["-c", "exit 7"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();

    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        std::future::pending::<()>(),
    ));

    // The host reaps the natural exit and reports EXITED + code 7.
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited && r.exit_code == Some(7))
        },
        "a natural exit reports EXITED with the exit code",
    )
    .await;
    assert!(!handle.is_finished(), "an EXITED instance lingers (§11.4)");

    // FinalizeExited ends it.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = handle.await.expect("join");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
}

#[tokio::test]
async fn an_apply_metadata_edit_is_adopted_and_survives_a_reconnect() {
    let rt = rt_or_skip!("meta");
    let sock = rt.path().join("coord.sock");
    // Coordinator #1 runs on its own thread so we can drop it (closing the host's connection).
    let mut coord1 = SpawnedCoord::spawn(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let child_pid = session.child.id() as i32;

    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        std::future::pending::<()>(),
    ));

    // Push an operator rename, then a Terminate. Pushes are processed in order, so once the
    // record reads EXITED (the Terminate landed) the rename was already adopted.
    let host_conn = coord1
        .ctx
        .registry()
        .lock()
        .unwrap()
        .owner_conn(&key)
        .unwrap();
    assert!(coord1.ctx.push_to_host(
        host_conn,
        CoordToHost::ApplyMetadata {
            instance_id: id.clone(),
            name: Some("renamed".into()),
            description: None,
        },
    ));
    assert!(coord1.ctx.push_to_host(
        host_conn,
        CoordToHost::Terminate {
            instance_id: id.clone(),
            grace_ms: 0,
            force: true,
        },
    ));
    let (c, k) = (Arc::clone(&coord1.ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited)
        },
        "the Terminate barrier (rename adopted before it) lands EXITED",
    )
    .await;
    wait_until(|| !pid_alive(child_pid), "the child is reaped").await;

    // Kill Coordinator #1 (drop its runtime → close the host's connection), then bring up a
    // fresh #2 on the same path. The session detects the EOF, reconnects, re-Registers with the
    // ADOPTED name, and re-asserts EXITED — proving the rename was adopted (not the host's
    // original "build").
    coord1.shutdown();
    std::fs::remove_file(&sock).unwrap();
    let ctx2 = spawn_coord(&sock);
    let (c, k) = (Arc::clone(&ctx2), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.name() == "renamed" && r.status == Status::Exited)
        },
        "the reconnect re-Registers the adopted name + re-asserts EXITED",
    )
    .await;

    // Tidy up the lingering session.
    let host_conn2 = ctx2.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx2.push_to_host(host_conn2, CoordToHost::FinalizeExited { instance_id: id }));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
}

#[tokio::test]
async fn a_shutdown_signal_deregisters_and_returns() {
    let rt = rt_or_skip!("shutdown");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let child_pid = session.child.id() as i32;
    let child_pgid = session.child_pgid;

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        async move {
            let _ = rx.await;
        },
    ));

    // The instance is registered (running).
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || c.registry().lock().unwrap().get(&k).is_some(),
        "registered",
    )
    .await;

    // Fire the shutdown → run_session sends a clean Deregister and returns Shutdown.
    tx.send(()).unwrap();
    let outcome = handle.await.expect("join");
    assert!(matches!(outcome, SessionOutcome::Shutdown), "{outcome:?}");
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || c.registry().lock().unwrap().get(&k).is_none(),
        "Deregister removes the record",
    )
    .await;

    // Shutdown leaves the child to the daemon (M7 policy); kill AND reap the orphan so the test
    // leaves no zombie (run_session dropped the `Child` handle, so we reap the raw pid).
    if pid_alive(child_pid) {
        use nix::sys::signal::{killpg, Signal};
        use nix::sys::wait::waitpid;
        use nix::unistd::Pid;
        let _ = killpg(Pid::from_raw(child_pgid as i32), Signal::SIGKILL);
        // `SIGKILL` is prompt, so this blocking reap returns quickly (the test process is the
        // child's parent — no one else reaps it).
        let _ = waitpid(Pid::from_raw(child_pid), None);
    }
}

#[tokio::test]
async fn a_shutdown_while_exited_finalizes_the_lingering_files() {
    let rt = rt_or_skip!("shut-exit");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // A child that exits immediately → the instance becomes EXITED-lingering.
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sh", &["-c", "exit 0"]).await;
    let key = (host_id, session.instance_id.clone());
    let descriptor = session.descriptor_path.clone();
    let attach = session.attach_path.clone();

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        async move {
            let _ = rx.await;
        },
    ));

    // Wait until the natural exit is reported (the instance is now lingering, files present).
    let (c, k) = (Arc::clone(&ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.status == Status::Exited)
        },
        "the instance reaches EXITED-lingering",
    )
    .await;
    assert!(
        descriptor.exists() && attach.exists(),
        "files linger before shutdown"
    );

    // Shutting down a host whose instance is EXITED-lingering finalizes it (§5.5/§11.4).
    tx.send(()).unwrap();
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Shutdown
    ));
    assert!(
        !descriptor.exists() && !attach.exists(),
        "a shutdown while EXITED unlinks the lingering files"
    );
}

/// Await a watch value satisfying `pred`, bounded so a regression fails fast.
async fn watch_becomes<T: Clone + Send + Sync + 'static>(
    rx: &mut watch::Receiver<T>,
    pred: impl Fn(&T) -> bool,
    what: &str,
) {
    tokio::time::timeout(Duration::from_secs(10), rx.wait_for(|v| pred(v)))
        .await
        .unwrap_or_else(|_| panic!("watch never satisfied: {what}"))
        .expect("watch sender lives");
}

// --- 15a-5 regression pins: announce_exit actually flips the exit-info watch ---
// (a no-op announce_exit body previously survived every suite — the finalizer's
// downstream publish was unasserted). These pin BOTH reap call sites.

#[tokio::test]
async fn a_natural_exit_announces_the_reap_on_the_exit_info_watch() {
    let rt = rt_or_skip!("xnat");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sh", &["-c", "exit 5"]).await;
    let id = session.instance_id.clone();

    let (exit_tx, mut exit_rx) = watch::channel(None::<Exit>);
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: None,
            exit_info: Some(exit_tx),
            producer_failed: None,
        },
        std::future::pending::<()>(),
    ));

    // The child-exit reap arm calls announce_exit → the watch flips to the code.
    watch_becomes(
        &mut exit_rx,
        |v| *v == Some(Exit { code: Some(5) }),
        "natural reap announced with its code",
    )
    .await;

    let host_conn = ctx
        .registry()
        .lock()
        .unwrap()
        .owner_conn(&(host_id, id.clone()))
        .unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
}

#[tokio::test]
async fn an_operator_terminate_announces_the_reap_on_the_exit_info_watch() {
    let rt = rt_or_skip!("xterm");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();

    let (exit_tx, mut exit_rx) = watch::channel(None::<Exit>);
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: None,
            exit_info: Some(exit_tx),
            producer_failed: None,
        },
        std::future::pending::<()>(),
    ));

    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(
        host_conn,
        CoordToHost::Terminate {
            instance_id: id.clone(),
            grace_ms: 0,
            force: true,
        },
    ));

    // The Terminate teardown reaps the child → announce_exit flips the watch
    // (a SIGKILL death has no code, so we only require the announcement).
    watch_becomes(
        &mut exit_rx,
        |v| v.is_some(),
        "operator-Terminate reap announced",
    )
    .await;

    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
}

/// 15a-5 regression pin (MAJOR-B): after a Coordinator restart the host re-asserts
/// its last **non-EXITED** status. The re-`Register` defaults the fresh record to
/// `Starting`; without the `last_report` replay a live `WORKING` would be masked
/// until the next change (the engine is change-driven).
#[tokio::test]
async fn a_reconnect_reasserts_the_last_non_exited_status() {
    let rt = rt_or_skip!("reassert");
    let sock = rt.path().join("coord.sock");
    let mut coord1 = SpawnedCoord::spawn(&sock);
    let host_id = HostId::generate();
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let child_pid = session.child.id() as i32;

    // Feed one WORKING emission through the seam (no live driver in this test).
    let (em_tx, em_rx) = mpsc::channel(8);
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: Some(em_rx),
            exit_info: None,
            producer_failed: None,
        },
        std::future::pending::<()>(),
    ));
    em_tx
        .send(StatusEmission {
            status: Status::Working,
            summary: StatusSummary::Working,
            stall_hint: None,
        })
        .await
        .expect("emission accepted");

    let (c, k) = (Arc::clone(&coord1.ctx), key.clone());
    watch_registry(
        &c,
        &k,
        |r| r.status == Status::Working,
        "WORKING recorded on #1",
    )
    .await;

    // Kill Coordinator #1, bring up #2 on the same path. The reconnect re-Registers
    // (fresh record → Starting) and MUST re-assert WORKING.
    coord1.shutdown();
    std::fs::remove_file(&sock).unwrap();
    let ctx2 = spawn_coord(&sock);
    let (c, k) = (Arc::clone(&ctx2), key.clone());
    watch_registry(
        &c,
        &k,
        |r| r.status == Status::Working,
        "reconnect re-asserts WORKING (not the fresh-Register Starting)",
    )
    .await;

    // Tidy: kill the child, then finalize.
    let host_conn2 = ctx2.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx2.push_to_host(
        host_conn2,
        CoordToHost::Terminate {
            instance_id: key.1.clone(),
            grace_ms: 0,
            force: true,
        },
    ));
    wait_until(|| !pid_alive(child_pid), "child reaped").await;
    let host_conn2 = ctx2.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx2.push_to_host(
        host_conn2,
        CoordToHost::FinalizeExited { instance_id: key.1 }
    ));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
    drop(em_tx);
}

#[tokio::test]
async fn a_running_child_survives_a_permanent_coordinator_outage_and_exits_cleanly() {
    // §15 headless survival (line 116): a Coordinator that goes down PERMANENTLY must NOT stop a
    // running instance. `run_session` keeps serving (does not return) and retries reconnect on a
    // timer; it ends only when the CHILD exits, finalizing locally (§11.4: no Coordinator ⇒ no
    // EXITED-linger to keep) → `HeadlessExited`.
    let rt = rt_or_skip!("headless");
    let sock = rt.path().join("coord.sock");
    let mut coord = SpawnedCoord::spawn(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let child_pid = session.child.id() as i32;
    let descriptor = session.descriptor_path.clone();
    let attach = session.attach_path.clone();

    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring::default(),
        std::future::pending::<()>(),
    ));

    // The session is up: heartbeats reach the Coordinator before the outage.
    let init = coord
        .ctx
        .registry()
        .lock()
        .unwrap()
        .get(&key)
        .unwrap()
        .last_seen;
    let (c, k) = (Arc::clone(&coord.ctx), key.clone());
    wait_until(
        move || {
            c.registry()
                .lock()
                .unwrap()
                .get(&k)
                .is_some_and(|r| r.last_seen > init)
        },
        "heartbeats flow before the outage",
    )
    .await;

    // The Coordinator dies PERMANENTLY (no replacement comes up on the socket).
    coord.shutdown();

    // §15: the host does NOT stop — it survives headless while the child keeps running.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !handle.is_finished(),
        "the host must survive a permanent Coordinator outage (§15) while the child runs"
    );
    assert!(
        pid_alive(child_pid),
        "the child keeps running through the outage"
    );
    assert!(
        descriptor.exists() && attach.exists(),
        "the runtime files are kept while the host serves the child"
    );

    // The child exits → the host finalizes locally + ends cleanly (§11.4, no Coordinator).
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(child_pid),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("run_session ends promptly once the child exits")
        .expect("run_session joins");
    assert!(
        matches!(outcome, SessionOutcome::HeadlessExited),
        "{outcome:?}"
    );
    assert!(
        !descriptor.exists() && !attach.exists(),
        "finalize unlinked the runtime files (§11.4)"
    );
}

// --- Debt D: the producer-failed arm (§4.5 teardown for a pump Err with a live child) ---
// These drive the arm at the `run_session` seam via a directly-injected
// `producer_failed` oneshot (the daemon's finalizer fires the real one on a pump Err —
// see `tests/host_runtime.rs` for the full end-to-end overflow trigger). Firing it while
// the child is still alive must run the SAME §4.5 teardown a `Terminate` does.

#[tokio::test]
async fn a_producer_failed_signal_tears_the_session_down_like_a_terminate() {
    let rt = rt_or_skip!("pfail");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // A live child that ignores SIGTERM-less exit: a plain sleep reaps within the grace.
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let child_pid = session.child.id() as i32;
    let descriptor = session.descriptor_path.clone();
    let attach = session.attach_path.clone();

    let (pfail_tx, pfail_rx) = tokio::sync::oneshot::channel::<()>();
    let (exit_tx, mut exit_rx) = watch::channel(None::<Exit>);
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: None,
            exit_info: Some(exit_tx),
            producer_failed: Some(pfail_rx),
        },
        std::future::pending::<()>(),
    ));

    // The session is up (registered) before we simulate the pump failure.
    watch_registry(
        &ctx,
        &key,
        |r| r.status != Status::Exited,
        "registered running",
    )
    .await;

    // The daemon's finalizer fired the producer-failed signal (pump Err, child alive).
    pfail_tx.send(()).expect("run_session is receiving");

    // The §4.5 teardown runs: the child is reaped (SIGTERM within the grace) and EXITED is
    // reported — exactly the operator-Terminate outcome, from an internal trigger.
    wait_until(
        || !pid_alive(child_pid),
        "the producer-failed teardown reaps the child",
    )
    .await;
    watch_registry(
        &ctx,
        &key,
        |r| r.status == Status::Exited,
        "producer-failed drives EXITED",
    )
    .await;
    // The reap flipped the exit-info watch (what unparks the daemon's finalizer to publish
    // the terminal grid + code, §6.2).
    watch_becomes(
        &mut exit_rx,
        |v| v.is_some(),
        "producer-failed reap announced on the exit watch",
    )
    .await;
    assert!(
        !handle.is_finished(),
        "the session lingers after the producer-failed EXITED (§11.4)"
    );
    assert!(
        descriptor.exists() && attach.exists(),
        "files linger until finalize"
    );

    // Dismiss → the lingering instance finalizes and the session ends, unlinking the files.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    let outcome = handle.await.expect("run_session joins");
    assert!(matches!(outcome, SessionOutcome::Finalized), "{outcome:?}");
    assert!(
        !descriptor.exists() && !attach.exists(),
        "finalize unlinked the files"
    );
}

#[tokio::test]
async fn a_producer_failed_signal_after_the_child_already_exited_is_a_no_op() {
    // The interaction the finalizer's ordering must tolerate: the child ALREADY exited (its
    // reap is done / in flight) when the producer-failed signal arrives. The arm is gated
    // `!exited`, so the late signal must NOT double-teardown, panic, or change the outcome.
    let rt = rt_or_skip!("pfail-late");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    // A child that exits 7 on its own → the natural-exit arm reaps it first.
    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sh", &["-c", "exit 7"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();

    let (pfail_tx, pfail_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: None,
            exit_info: None,
            producer_failed: Some(pfail_rx),
        },
        std::future::pending::<()>(),
    ));

    // Wait for the natural exit to be reported (the child is reaped; `exited` is set).
    watch_registry(
        &ctx,
        &key,
        |r| r.status == Status::Exited && r.exit_code == Some(7),
        "the natural exit reaches EXITED first",
    )
    .await;

    // NOW fire the producer-failed signal. The arm is disabled (`exited`), so this is inert:
    // no panic, no re-teardown, and the instance stays lingering with its original code 7.
    pfail_tx
        .send(())
        .expect("run_session still runs (lingering)");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !handle.is_finished(),
        "a late producer-failed signal must not end the session"
    );
    assert_eq!(
        ctx.registry().lock().unwrap().get(&key).unwrap().exit_code,
        Some(7),
        "the late signal did not overwrite the natural exit code"
    );

    // Finalize as usual — the outcome is unchanged by the ignored late signal.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
}

#[tokio::test]
async fn a_dropped_producer_failed_sender_never_triggers_a_teardown() {
    // Pins the SELECT ARM's handling of the Ok/EOF path's outcome: when the `produce_screen`-Ok
    // path drops the sender WITHOUT firing (host_runtime.rs), `run_session`'s recv resolves to a
    // dropped-sender Err, which the arm must treat as "no failure" — disable itself and NOT tear
    // the child down. Here we drop the injected sender directly (the arm's input), so this pins
    // the arm's inert-on-dropped-sender behavior. It does NOT cover the finalizer's fire-on-Ok
    // decision (this test never runs the finalizer) — that mutation (Ok path calling `send(())`)
    // is caught by the host_runtime unit test `a_clean_pump_eof_drops_the_signal_without_firing`.
    let rt = rt_or_skip!("pfail-drop");
    let sock = rt.path().join("coord.sock");
    let ctx = spawn_coord(&sock);
    let host_id = HostId::generate();

    let (conn, session) = launch_session(rt.path(), &sock, host_id, "sleep", &["60"]).await;
    let key = (host_id, session.instance_id.clone());
    let id = session.instance_id.clone();
    let child_pid = session.child.id() as i32;

    let (pfail_tx, pfail_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(run_session(
        conn,
        session,
        fast_config(),
        SessionWiring {
            emissions: None,
            exit_info: None,
            producer_failed: Some(pfail_rx),
        },
        std::future::pending::<()>(),
    ));

    watch_registry(
        &ctx,
        &key,
        |r| r.status != Status::Exited,
        "registered running",
    )
    .await;

    // The Ok/EOF path: the sender is DROPPED, never fired. The recv resolves Err → the arm is
    // disabled, and the child keeps running (no teardown).
    drop(pfail_tx);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        pid_alive(child_pid),
        "a dropped (never-fired) signal must not reap the child"
    );
    assert_ne!(
        ctx.registry().lock().unwrap().get(&key).unwrap().status,
        Status::Exited,
        "a dropped producer-failed sender must not drive EXITED",
    );
    assert!(
        !handle.is_finished(),
        "the session keeps running past a dropped signal"
    );

    // Tidy: really tear it down + finalize so the test leaves no stray process.
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(
        host_conn,
        CoordToHost::Terminate {
            instance_id: id.clone(),
            grace_ms: 0,
            force: true
        },
    ));
    wait_until(
        || !pid_alive(child_pid),
        "the tidy Terminate reaps the child",
    )
    .await;
    let host_conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();
    assert!(ctx.push_to_host(host_conn, CoordToHost::FinalizeExited { instance_id: id }));
    assert!(matches!(
        handle.await.expect("join"),
        SessionOutcome::Finalized
    ));
}

/// A registry-polling `wait_until` specialized to one record.
async fn watch_registry(
    ctx: &Arc<CoordContext>,
    key: &(HostId, crawmux_core::ids::InstanceId),
    pred: impl Fn(&crawmux_coord::registry::InstanceRecord) -> bool + Copy,
    what: &str,
) {
    let (c, k) = (Arc::clone(ctx), key.clone());
    wait_until(
        move || c.registry().lock().unwrap().get(&k).is_some_and(pred),
        what,
    )
    .await;
}
