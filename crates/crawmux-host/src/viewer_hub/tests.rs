//! ViewerHub slice-1 integration tests (M5 line 86): the real accept loop + `Hello`
//! handshake + controller/observer arbitration + handoff, driven over real AF_UNIX
//! socket pairs (the pure arbitration unit tests live in [`super::registry`]).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::oneshot;
use tokio_util::bytes::Bytes;
use tokio_util::codec::Framed;

use crawmux_core::config::{Config, Size};
use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
use crawmux_proto::hello::{Hello, HelloAck, PeerRole};
use crawmux_proto::{ChannelId, CodecId};

use super::ViewerHub;

const SIZE: Size = Size { cols: 80, rows: 24 };

/// A short read deadline so an assertion that "nothing arrives" returns promptly.
const QUIET: Duration = Duration::from_millis(200);

fn frame_cap() -> usize {
    Config::default().derived_max_frame_bytes()
}

/// A running ViewerHub bound to a private socket, plus a shutdown handle.
struct Harness {
    _dir: tempfile::TempDir,
    path: PathBuf,
    hub: Arc<ViewerHub>,
    shutdown: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl Harness {
    fn start(config: Config) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.sock");
        let std_listener = crate::socket::safe_bind(&path).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let hub = Arc::new(ViewerHub::new(config, SIZE, std::process::id()));
        let hub_for_task = Arc::clone(&hub);
        let (tx, rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            hub_for_task
                .serve(listener, async {
                    let _ = rx.await;
                })
                .await;
        });
        Self {
            _dir: dir,
            path,
            hub,
            shutdown: Some(tx),
            join,
        }
    }

    fn default_start() -> Self {
        Self::start(Config::default())
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        tokio::time::timeout(Duration::from_secs(2), self.join)
            .await
            .expect("accept loop must stop on shutdown")
            .expect("accept loop task joined");
    }
}

/// The viewer half of the `VIEWER_HOST` channel: complete the `Hello` handshake, then
/// exchange `ViewerToHost`/`HostToViewer` frames.
struct TestViewer {
    framed: Framed<UnixStream, tokio_util::codec::LengthDelimitedCodec>,
    codec: CodecId,
}

impl TestViewer {
    async fn connect(path: &Path) -> Self {
        let codec = CodecId::Postcard;
        let mut stream = UnixStream::connect(path).await.unwrap();
        // Raw 11-byte Hello prelude, then switch to length-delimited framing.
        stream
            .write_all(&Hello::new(ChannelId::ViewerHost, codec).encode())
            .await
            .unwrap();
        let mut framed = Framed::new(stream, length_delimited(frame_cap()));
        let ack_frame = framed
            .next()
            .await
            .expect("a HelloAck frame")
            .expect("a readable HelloAck frame");
        let ack = HelloAck::decode(&ack_frame).expect("decode HelloAck");
        assert!(ack.ok, "the host must accept a VIEWER_HOST Hello");
        assert_eq!(ack.peer_role, PeerRole::Host);
        assert_eq!(ack.peer_pid, std::process::id());
        Self { framed, codec }
    }

    /// Connect but leave the framing in place for a caller that wants to send a
    /// non-`Hello`-acked raw first frame.
    async fn send(&mut self, msg: &ViewerToHost) {
        let bytes = encode_body(msg, self.codec).unwrap();
        self.framed.send(Bytes::from(bytes)).await.unwrap();
    }

    async fn attach(&mut self, role: Role, steal: bool) {
        self.send(&ViewerToHost::Attach {
            role,
            steal,
            viewer_cols: 80,
            viewer_rows: 24,
        })
        .await;
    }

    async fn recv(&mut self) -> HostToViewer {
        let frame = self
            .framed
            .next()
            .await
            .expect("a host frame")
            .expect("a readable host frame");
        decode_body::<HostToViewer>(&frame, self.codec).expect("decode HostToViewer")
    }

    /// `Some(msg)` if a frame arrives within `QUIET`; `None` on a quiet timeout **or** a
    /// clean EOF (the host dropped us).
    async fn recv_quiet(&mut self) -> Option<HostToViewer> {
        match tokio::time::timeout(QUIET, self.framed.next()).await {
            Ok(Some(Ok(frame))) => Some(decode_body::<HostToViewer>(&frame, self.codec).unwrap()),
            _ => None,
        }
    }

    /// Assert the host closed the connection (clean EOF), not just stayed quiet.
    async fn assert_closed(&mut self) {
        let next = tokio::time::timeout(Duration::from_secs(1), self.framed.next())
            .await
            .expect("the host must close, not hang");
        assert!(next.is_none(), "expected a clean EOF, got {next:?}");
    }
}

#[tokio::test]
async fn the_first_controller_request_is_granted_control() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    match v.recv().await {
        HostToViewer::Attached {
            granted_role,
            reason,
            cols,
            rows,
            seq,
        } => {
            assert_eq!(granted_role, Role::Controller);
            assert_eq!(reason, None);
            assert_eq!((cols, rows), (SIZE.cols, SIZE.rows));
            assert_eq!(seq, 0);
        }
        other => panic!("expected Attached, got {other:?}"),
    }
    assert_eq!(h.hub.viewer_count(), 1);
    h.stop().await;
}

#[tokio::test]
async fn a_second_controller_request_is_downgraded_to_observer_with_a_reason() {
    let h = Harness::default_start();
    let mut a = TestViewer::connect(&h.path).await;
    a.attach(Role::Controller, false).await;
    assert!(matches!(
        a.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));

    let mut b = TestViewer::connect(&h.path).await;
    b.attach(Role::Controller, false).await;
    match b.recv().await {
        HostToViewer::Attached {
            granted_role,
            reason,
            ..
        } => {
            assert_eq!(granted_role, Role::Observer);
            assert!(
                reason.is_some(),
                "a downgrade must carry an explanatory reason"
            );
        }
        other => panic!("expected Attached(observer), got {other:?}"),
    }
    assert_eq!(h.hub.viewer_count(), 2);
    // The incumbent controller is undisturbed (no ControllerChanged).
    assert_eq!(a.recv_quiet().await, None);
    h.stop().await;
}

#[tokio::test]
async fn steal_transfers_control_and_notifies_the_prior_controller() {
    let h = Harness::default_start();
    let mut a = TestViewer::connect(&h.path).await;
    a.attach(Role::Controller, false).await;
    assert!(matches!(
        a.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));

    let mut b = TestViewer::connect(&h.path).await;
    b.attach(Role::Controller, true).await;
    assert!(matches!(
        b.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));

    // The prior controller is told it is now an observer, carrying the unchanged size.
    match a.recv().await {
        HostToViewer::ControllerChanged {
            you_are_now,
            cols,
            rows,
        } => {
            assert_eq!(you_are_now, Role::Observer);
            assert_eq!((cols, rows), (SIZE.cols, SIZE.rows));
        }
        other => panic!("expected ControllerChanged(observer), got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn controller_detach_hands_off_to_the_longest_attached_observer() {
    let h = Harness::default_start();
    let mut ctrl = TestViewer::connect(&h.path).await;
    ctrl.attach(Role::Controller, false).await;
    assert!(matches!(ctrl.recv().await, HostToViewer::Attached { .. }));

    // Two observers, in tenure order.
    let mut obs1 = TestViewer::connect(&h.path).await;
    obs1.attach(Role::Controller, false).await; // downgraded — attached first
    assert!(matches!(
        obs1.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Observer,
            ..
        }
    ));
    let mut obs2 = TestViewer::connect(&h.path).await;
    obs2.attach(Role::Controller, false).await; // downgraded — attached second
    assert!(matches!(
        obs2.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Observer,
            ..
        }
    ));

    // The controller detaches cleanly.
    ctrl.send(&ViewerToHost::Detach).await;

    // The longest-attached observer (obs1) is promoted; obs2 is untouched.
    match obs1.recv().await {
        HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            cols,
            rows,
        } => assert_eq!((cols, rows), (SIZE.cols, SIZE.rows)),
        other => panic!("expected ControllerChanged(controller), got {other:?}"),
    }
    assert_eq!(obs2.recv_quiet().await, None, "obs2 must not be promoted");
    h.stop().await;
}

#[tokio::test]
async fn a_controller_disconnect_also_triggers_handoff() {
    // Handoff must fire on an abrupt disconnect, not only on a clean Detach.
    let h = Harness::default_start();
    let mut ctrl = TestViewer::connect(&h.path).await;
    ctrl.attach(Role::Controller, false).await;
    assert!(matches!(ctrl.recv().await, HostToViewer::Attached { .. }));

    let mut obs = TestViewer::connect(&h.path).await;
    obs.attach(Role::Controller, false).await;
    assert!(matches!(
        obs.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Observer,
            ..
        }
    ));

    // Drop the controller's socket abruptly.
    drop(ctrl);

    match obs.recv().await {
        HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            ..
        } => {}
        other => panic!("expected promotion on disconnect, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn two_sequential_role_changes_reach_one_viewer_in_order() {
    // A demote (steal) then a re-promote (the stealer leaves) — with the viewer observing
    // each transition before the next — must both reach the viewer, in order, over its
    // single watch-backed control channel. This proves the watch delivers consecutive
    // role changes reliably (the old mpsc path could drop one); it deliberately does NOT
    // assert anything about a flip the viewer never observed (those coalesce to the latest
    // role by design, §6.4).
    let h = Harness::default_start();
    let mut a = TestViewer::connect(&h.path).await;
    a.attach(Role::Controller, false).await;
    assert!(matches!(
        a.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));

    // B steals control → A is demoted to observer.
    let mut b = TestViewer::connect(&h.path).await;
    b.attach(Role::Controller, true).await;
    assert!(matches!(
        b.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));
    assert!(matches!(
        a.recv().await,
        HostToViewer::ControllerChanged {
            you_are_now: Role::Observer,
            ..
        }
    ));

    // B leaves → A (the longest-attached observer, tenure 0) is promoted back.
    b.send(&ViewerToHost::Detach).await;
    assert!(matches!(
        a.recv().await,
        HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            ..
        }
    ));
    h.stop().await;
}

#[tokio::test]
async fn a_first_frame_that_is_not_attach_is_dropped() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    // A protocol violation: the first post-Hello frame must be Attach.
    v.send(&ViewerToHost::Resize {
        cols: 100,
        rows: 40,
    })
    .await;
    v.assert_closed().await;
    assert_eq!(
        h.hub.viewer_count(),
        0,
        "a rejected handshake registers no viewer"
    );
    h.stop().await;
}

#[tokio::test]
async fn a_viewer_that_closes_before_attach_registers_nothing() {
    let h = Harness::default_start();
    let v = TestViewer::connect(&h.path).await;
    drop(v); // close right after the HelloAck, before Attach
             // The hub must clean up; nothing is registered.
    tokio::time::sleep(QUIET).await;
    assert_eq!(h.hub.viewer_count(), 0);
    h.stop().await;
}

#[tokio::test]
async fn a_silent_peer_is_dropped_at_the_hello_deadline() {
    // A zero-second hello deadline makes the silent-peer drop fast while exercising the
    // real `read_hello_within` deadline path (§9).
    let cfg = Config {
        hello_deadline_secs: 0,
        ..Config::default()
    };
    let h = Harness::start(cfg);
    // Connect but never send the Hello prelude.
    let mut stream = UnixStream::connect(&h.path).await.unwrap();
    // The host times out and drops us: a read sees EOF, not a HelloAck.
    let mut buf = [0u8; 1];
    let n = tokio::time::timeout(
        Duration::from_secs(1),
        tokio::io::AsyncReadExt::read(&mut stream, &mut buf),
    )
    .await
    .expect("the host must drop a silent peer, not hang")
    .expect("read");
    assert_eq!(n, 0, "the host closed the connection (EOF)");
    h.stop().await;
}

#[tokio::test]
async fn the_accept_loop_serves_sequential_viewers_then_shuts_down() {
    // The loop keeps serving after a viewer detaches, and stops cleanly on shutdown.
    let h = Harness::default_start();
    {
        let mut v = TestViewer::connect(&h.path).await;
        v.attach(Role::Controller, false).await;
        assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
        v.send(&ViewerToHost::Detach).await;
    }
    // A second viewer is served by the still-running loop and again gets control (the
    // first one freed it).
    let mut v2 = TestViewer::connect(&h.path).await;
    v2.attach(Role::Controller, false).await;
    assert!(matches!(
        v2.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));
    h.stop().await;
}
