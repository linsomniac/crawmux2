//! M4 line-80 integration test: the **real `CoordinatorConn`** driven against a genuine
//! in-process Coordinator (`crawmux_coord::serve_accept_loop`) over a real `coord.sock`.
//!
//! This proves the live path — the `HOST_COORD` `Hello` handshake, the
//! reserve→register→heartbeat→status→deregister protocol, an operator push delivered
//! through the Coordinator to [`CoordinatorConn::next_control`], and the
//! reconnect-with-backoff re-establishing the record against a restarted Coordinator —
//! end to end, not against a hand-rolled fake. `crawmux-coord` is a **dev-dependency**
//! only; the runtime graph stays `host → {core, vt, proto}`.

#![cfg(unix)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crawmux_coord::{serve_accept_loop, CoordContext};
use crawmux_core::config::Config;
use crawmux_core::ids::InstanceId;
use crawmux_core::status::Status;
use crawmux_core::wire::host_coord::CoordToHost;
use crawmux_core::wire::{ArgvRepr, AttachEndpoint, ExitReason, HostId};
use crawmux_host::coord_client::{CoordinatorConn, HostControl, StatusReport};
use crawmux_host::coordinator::{
    CoordinatorClient, CoordinatorError, Registration, ReserveOutcome,
};
use crawmux_proto::CodecId;
use tokio::net::UnixListener;

/// Bind a Coordinator accept loop on `sock` with a fresh in-memory context and run it on a
/// detached task (aborted when the test's runtime drops). Returns the shared context so the
/// test can inspect the registry + inject operator pushes.
fn spawn_coord(sock: &Path) -> Arc<CoordContext> {
    let listener = UnixListener::bind(sock).expect("bind coord.sock");
    let ctx = Arc::new(CoordContext::new(Config::default()));
    let ctx_for_loop = Arc::clone(&ctx);
    // A never-resolving shutdown — the loop runs until the test runtime drops it.
    tokio::spawn(async move {
        serve_accept_loop(listener, ctx_for_loop, std::future::pending::<()>()).await;
    });
    ctx
}

/// Poll `cond` until it holds or the deadline passes (a write-only `HostToCoord` is applied
/// asynchronously on the Coordinator, so an assertion on the registry must wait for it).
async fn wait_until(mut cond: impl FnMut() -> bool, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not met within the timeout: {what}");
}

fn registration(host_id: HostId, instance_id: InstanceId) -> Registration {
    Registration {
        host_id,
        host_label: "laptop".into(),
        instance_id,
        name: "build".into(),
        description: "the build session".into(),
        host_pid: std::process::id(),
        program: "claude".into(),
        argv_repr: ArgvRepr::Redacted {
            program_basename: "claude".into(),
            argc: 1,
        },
        cwd: "/home/u/proj".into(),
        started_at: 1_700_000_000_000,
        attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
    }
}

#[tokio::test]
async fn the_real_client_drives_the_full_protocol_against_a_live_coordinator() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("coord.sock");
    let ctx = spawn_coord(&sock);

    let mut conn = CoordinatorConn::connect(&sock, CodecId::Postcard, Duration::from_secs(5))
        .await
        .expect("connect + HOST_COORD handshake");

    let host_id = HostId::generate();
    let id = InstanceId::parse("ABCDEFGH").unwrap();
    let key = (host_id, id.clone());

    // ReserveId → Accepted.
    assert_eq!(
        conn.reserve_id(host_id, id.clone()).await.unwrap(),
        ReserveOutcome::Accepted
    );
    // Register → Ok; the Coordinator now holds the (Starting) record.
    conn.register(registration(host_id, id.clone()))
        .await
        .expect("register");
    {
        let reg = ctx.registry().lock().unwrap();
        let rec = reg.get(&key).expect("registered");
        assert_eq!(rec.name(), "build");
        assert_eq!(rec.status, Status::Starting);
    }

    // Heartbeat (write-only) is accepted.
    conn.send_heartbeat(id.clone(), 1_700_000_000_500)
        .await
        .expect("heartbeat");

    // An operator metadata edit pushed by the Coordinator reaches `next_control`.
    let host_conn = ctx
        .registry()
        .lock()
        .unwrap()
        .owner_conn(&key)
        .expect("owning conn");
    assert!(ctx.push_to_host(
        host_conn,
        CoordToHost::ApplyMetadata {
            instance_id: id.clone(),
            name: Some("renamed".into()),
            description: None,
        },
    ));
    let control = conn
        .next_control()
        .await
        .expect("next_control")
        .expect("a push");
    assert_eq!(
        control,
        HostControl::ApplyMetadata {
            name: Some("renamed".into()),
            description: None,
        }
    );

    // StatusUpdate(EXITED) (write-only) reaches the record with its exit fields.
    conn.status_update(
        id.clone(),
        StatusReport {
            status: Status::Exited,
            status_summary: None,
            stall_hint: None,
            exit_code: Some(0),
            exit_reason: Some(ExitReason::NonzeroExit),
            activity_at: 1_700_000_000_600,
        },
    )
    .await
    .expect("status_update");
    let ctx_for_status = Arc::clone(&ctx);
    let key_for_status = key.clone();
    wait_until(
        move || {
            ctx_for_status
                .registry()
                .lock()
                .unwrap()
                .get(&key_for_status)
                .is_some_and(|r| r.status == Status::Exited && r.exit_code == Some(0))
        },
        "status reaches EXITED with exit_code",
    )
    .await;

    // Deregister (write-only) removes the record.
    conn.deregister(id.clone(), Some(0), "done".into())
        .await
        .expect("deregister");
    let ctx_for_dereg = Arc::clone(&ctx);
    wait_until(
        move || ctx_for_dereg.registry().lock().unwrap().get(&key).is_none(),
        "deregister removes the record",
    )
    .await;
}

#[tokio::test]
async fn the_client_reconnects_and_re_registers_after_a_coordinator_restart() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("coord.sock");

    // Coordinator #1.
    let ctx1 = spawn_coord(&sock);
    let mut conn = CoordinatorConn::connect(&sock, CodecId::Postcard, Duration::from_secs(5))
        .await
        .expect("connect #1");
    let host_id = HostId::generate();
    let id = InstanceId::parse("ABCDEFGH").unwrap();
    let key = (host_id, id.clone());
    conn.reserve_id(host_id, id.clone()).await.unwrap();
    conn.register(registration(host_id, id.clone()))
        .await
        .expect("register #1");
    assert!(ctx1.registry().lock().unwrap().get(&key).is_some());

    // "Restart" the Coordinator: rebind a fresh, empty Coordinator on the same path. The
    // host's stale connection to #1 is abandoned; the re-dial reaches #2. (The host emits the
    // *same* `Register` frame whether the Coordinator records it fresh, as here, or
    // re-establishes a persisted/awaiting-reconnect record — the COMP-r7 re-establish branch
    // is Coordinator-side and covered by the coord crate's own tests.)
    std::fs::remove_file(&sock).unwrap();
    let ctx2 = spawn_coord(&sock);
    assert!(
        ctx2.registry().lock().unwrap().get(&key).is_none(),
        "the restarted Coordinator starts empty"
    );

    // The host reconnects with backoff and re-establishes the record — without ever
    // marking its instance dead.
    conn.reconnect().await.expect("reconnect + re-register");
    let ctx2_for_wait = Arc::clone(&ctx2);
    wait_until(
        move || ctx2_for_wait.registry().lock().unwrap().get(&key).is_some(),
        "the instance is re-established on the restarted Coordinator",
    )
    .await;

    // The reconnected connection is live: a heartbeat + status update flow to Coordinator #2.
    conn.send_heartbeat(id.clone(), 1_700_000_001_000)
        .await
        .expect("heartbeat after reconnect");
}

#[tokio::test]
async fn reconnect_surfaces_a_protocol_fault_immediately_without_burning_the_budget() {
    // A deterministic local fault during the re-Register (here an over-cap re-Register frame)
    // is terminal — `reconnect` must surface it at once, NOT retry it 50× with backoff (~4
    // min). The dial + handshake succeed against a live Coordinator; only the over-cap
    // re-Register fails (→ Protocol), so this isolates the terminal-vs-retry classification.
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("coord.sock");
    let _ctx = spawn_coord(&sock);

    let mut conn = CoordinatorConn::connect(&sock, CodecId::Postcard, Duration::from_secs(5))
        .await
        .expect("connect");
    let host_id = HostId::generate();
    let id = InstanceId::parse("ABCDEFGH").unwrap();
    conn.reserve_id(host_id, id.clone()).await.unwrap();
    conn.register(registration(host_id, id.clone()))
        .await
        .expect("register");

    // Make the retained registration's re-Register frame deterministically over-cap.
    conn.adopt_metadata(Some("x".repeat(5 * 1024 * 1024)), None);

    let start = tokio::time::Instant::now();
    let err = conn.reconnect().await.unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "a Protocol fault must be terminal, not retried 50× with backoff"
    );
    assert!(
        matches!(err, CoordinatorError::Protocol(_)),
        "an over-cap re-Register must surface as a terminal Protocol error: {err:?}"
    );
}
