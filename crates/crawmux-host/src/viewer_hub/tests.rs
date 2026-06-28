//! ViewerHub integration tests (M5 lines 86–87): the real accept loop + `Hello`
//! handshake + controller/observer arbitration + handoff, and the per-viewer
//! snapshot/delta fan-out (initial snapshot, deltas, dimension-change + dirty-fraction
//! snapshot resync, `RequestSnapshot` baseline reset, staggered per-viewer baselines,
//! burst coalescing, the final-grid-on-producer-close drain, and the write-deadline
//! disconnect), driven over real AF_UNIX socket pairs against a test-driven grid
//! producer (the pure arbitration unit tests live in [`super::registry`]).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{oneshot, watch};
use tokio_util::bytes::Bytes;
use tokio_util::codec::Framed;

use crawmux_core::config::{Config, Size};
use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
use crawmux_core::screen::ScreenSnapshot;
use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
use crawmux_proto::hello::{Hello, HelloAck, PeerRole};
use crawmux_proto::{ChannelId, CodecId};
use crawmux_vt::neutral::apply_delta;

use super::ViewerHub;

const SIZE: Size = Size { cols: 80, rows: 24 };

/// A short read deadline so an assertion that "nothing arrives" returns promptly.
const QUIET: Duration = Duration::from_millis(200);

fn frame_cap() -> usize {
    Config::default().derived_max_frame_bytes()
}

/// A blank `cols`×`rows` grid snapshot (the producer seeds the watch with one of these
/// at the launch size).
fn blank_snapshot(cols: u16, rows: u16, seq: u64) -> ScreenSnapshot {
    ScreenSnapshot {
        cols,
        rows,
        cells: vec![Cell::blank(); cols as usize * rows as usize],
        cursor: Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        },
        default_fg: Rgb::new(0, 0, 0),
        default_bg: Rgb::new(0, 0, 0),
        cursor_color: Rgb::new(0, 0, 0),
        title: None,
        seq,
    }
}

/// A blank grid with a single cell carrying `glyph` — a minimal, localized change so the
/// resulting delta is a small `PutCells`.
fn snapshot_with_cell(cols: u16, rows: u16, idx: usize, glyph: &str, seq: u64) -> ScreenSnapshot {
    let mut s = blank_snapshot(cols, rows, seq);
    s.cells[idx] = Cell {
        glyph: glyph.into(),
        ..Cell::blank()
    };
    s
}

/// A grid with **every** cell carrying `glyph` — a near-total change whose delta would
/// repaint the whole grid (it triggers the dirty-fraction snapshot resync).
fn filled_snapshot(cols: u16, rows: u16, glyph: &str, seq: u64) -> ScreenSnapshot {
    let mut s = blank_snapshot(cols, rows, seq);
    for cell in &mut s.cells {
        *cell = Cell {
            glyph: glyph.into(),
            ..Cell::blank()
        };
    }
    s
}

/// A running ViewerHub bound to a private socket, plus the grid producer + a shutdown
/// handle.
struct Harness {
    _dir: tempfile::TempDir,
    path: PathBuf,
    hub: Arc<ViewerHub>,
    /// The grid producer: publish a fresh snapshot to fan it out to every viewer.
    /// `None` once [`Harness::close_producer`] drops it (the program exited).
    screen_tx: Option<watch::Sender<Arc<ScreenSnapshot>>>,
    shutdown: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<()>,
}

impl Harness {
    fn start(config: Config) -> Self {
        Self::start_with_seed(config, blank_snapshot(SIZE.cols, SIZE.rows, 0))
    }

    fn start_with_seed(config: Config, seed: ScreenSnapshot) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.sock");
        let std_listener = crate::socket::safe_bind(&path).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let (screen_tx, screen_rx) = watch::channel(Arc::new(seed));
        let hub = Arc::new(ViewerHub::new(config, screen_rx, std::process::id()));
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
            screen_tx: Some(screen_tx),
            shutdown: Some(tx),
            join,
        }
    }

    fn default_start() -> Self {
        Self::start(Config::default())
    }

    /// Publish a new grid to all attached viewers.
    fn publish(&self, snap: ScreenSnapshot) {
        self.screen_tx
            .as_ref()
            .expect("producer is still live")
            .send(Arc::new(snap))
            .unwrap();
    }

    /// Drop the grid producer (the program exited) — receivers see the channel close.
    fn close_producer(&mut self) {
        self.screen_tx = None;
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

    /// Receive the next **control** frame, skipping screen frames (`Snapshot`/`Delta`).
    /// The arbitration/handoff tests assert on role-change frames regardless of the
    /// screen fan-out interleaved with them.
    async fn recv_control(&mut self) -> HostToViewer {
        loop {
            match self.recv().await {
                HostToViewer::Snapshot(_) | HostToViewer::Delta(_) => continue,
                other => return other,
            }
        }
    }

    /// `Some(control frame)` if a non-screen frame arrives within `QUIET`, else `None` —
    /// screen frames are skipped (so "no role change happened" ignores the fan-out).
    async fn recv_control_quiet(&mut self) -> Option<HostToViewer> {
        let deadline = tokio::time::Instant::now() + QUIET;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.framed.next()).await {
                Ok(Some(Ok(frame))) => {
                    match decode_body::<HostToViewer>(&frame, self.codec).unwrap() {
                        HostToViewer::Snapshot(_) | HostToViewer::Delta(_) => continue,
                        other => return Some(other),
                    }
                }
                _ => return None,
            }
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
    assert_eq!(a.recv_control_quiet().await, None);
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
    match a.recv_control().await {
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
    match obs1.recv_control().await {
        HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            cols,
            rows,
        } => assert_eq!((cols, rows), (SIZE.cols, SIZE.rows)),
        other => panic!("expected ControllerChanged(controller), got {other:?}"),
    }
    assert_eq!(
        obs2.recv_control_quiet().await,
        None,
        "obs2 must not be promoted"
    );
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

    match obs.recv_control().await {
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
        a.recv_control().await,
        HostToViewer::ControllerChanged {
            you_are_now: Role::Observer,
            ..
        }
    ));

    // B leaves → A (the longest-attached observer, tenure 0) is promoted back.
    b.send(&ViewerToHost::Detach).await;
    assert!(matches!(
        a.recv_control().await,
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

// ---- 5a-2: per-viewer snapshot/delta fan-out (M5 line 87) ----

#[tokio::test]
async fn attach_delivers_the_initial_snapshot_then_a_delta_with_per_connection_seq() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;

    // Attached carries seq 0; the initial full snapshot follows at seq 1 (§7.4).
    assert!(matches!(
        v.recv().await,
        HostToViewer::Attached { seq: 0, .. }
    ));
    match v.recv().await {
        HostToViewer::Snapshot(s) => {
            assert_eq!((s.cols, s.rows), (SIZE.cols, SIZE.rows));
            assert_eq!(s.seq, 1, "first screen frame is seq 1");
        }
        other => panic!("expected the initial Snapshot, got {other:?}"),
    }
    // Quiet until the grid actually changes — no spurious deltas.
    assert_eq!(v.recv_quiet().await, None);

    // Publish a one-cell change; the viewer receives a delta (seq 2) that reconstructs it
    // against the seed baseline.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 5, "X", 7));
    match v.recv().await {
        HostToViewer::Delta(d) => {
            assert_eq!(d.seq, 2, "the per-connection seq advances by one per frame");
            assert!(
                !d.ops.is_empty(),
                "the changed cell must produce a PutCells op"
            );
            let mut recon = blank_snapshot(SIZE.cols, SIZE.rows, 0);
            apply_delta(&mut recon, &d);
            let expected = snapshot_with_cell(SIZE.cols, SIZE.rows, 5, "X", 7);
            assert_eq!(
                recon.cells, expected.cells,
                "the delta must reconstruct the grid"
            );
        }
        other => panic!("expected a Delta, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn a_dimension_change_resends_a_full_snapshot_not_a_delta() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial

    // A resized grid must come over as a fresh Snapshot carrying the new dims (§7.4).
    h.publish(blank_snapshot(100, 30, 9));
    match v.recv().await {
        HostToViewer::Snapshot(s) => assert_eq!((s.cols, s.rows), (100, 30)),
        other => panic!("a resize must be a fresh Snapshot, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn request_snapshot_replies_with_a_fresh_snapshot_that_resets_the_baseline() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial (seq 1)

    // Advance the grid so the baseline is no longer the seed, and consume the delta.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 1, "A", 5));
    assert!(matches!(v.recv().await, HostToViewer::Delta(_)));

    // RequestSnapshot replies with a fresh snapshot of the *current* grid (seq 3) and
    // resets the baseline to it.
    v.send(&ViewerToHost::RequestSnapshot {
        last_seen_seq: Some(2),
    })
    .await;
    let snap = match v.recv().await {
        HostToViewer::Snapshot(s) => {
            assert_eq!((s.cols, s.rows), (SIZE.cols, SIZE.rows));
            assert_eq!(s.seq, 3, "a fresh snapshot advances the per-connection seq");
            s
        }
        other => panic!("RequestSnapshot must reply with a Snapshot, got {other:?}"),
    };

    // A subsequent change must produce a delta that applies to the *requested snapshot*
    // baseline (not the pre-request one) — proving the reset.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 2, "B", 7));
    match v.recv().await {
        HostToViewer::Delta(d) => {
            let mut recon = snap;
            apply_delta(&mut recon, &d);
            let expected = snapshot_with_cell(SIZE.cols, SIZE.rows, 2, "B", 7);
            assert_eq!(
                recon.cells, expected.cells,
                "the delta must apply to the snapshot baseline"
            );
        }
        other => panic!("expected a Delta after the snapshot, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn a_near_full_change_resyncs_with_a_snapshot_not_an_oversized_delta() {
    // The default dirty-fraction is 0.5; repainting every cell exceeds it, so the host
    // resyncs with a snapshot rather than a delta that re-sends the whole grid (§7.4).
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial

    h.publish(filled_snapshot(SIZE.cols, SIZE.rows, "#", 11));
    match v.recv().await {
        HostToViewer::Snapshot(s) => assert_eq!((s.cols, s.rows), (SIZE.cols, SIZE.rows)),
        other => panic!("a near-full change must resync with a Snapshot, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn each_attached_viewer_diffs_against_its_own_staggered_baseline() {
    // A and B attach at *different* points in the grid history, so their baselines differ.
    // A change after both are attached must reconstruct correctly from each viewer's own
    // baseline — proving the per-viewer (not shared) baseline.
    let h = Harness::default_start();

    // A attaches at the blank seed.
    let mut a = TestViewer::connect(&h.path).await;
    a.attach(Role::Controller, false).await;
    assert!(matches!(a.recv().await, HostToViewer::Attached { .. }));
    let a_baseline = match a.recv().await {
        HostToViewer::Snapshot(s) => s,
        other => panic!("expected A's initial Snapshot, got {other:?}"),
    };

    // Grid advances to change 1; A consumes it (A's baseline is now change 1).
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 1, "1", 5));
    let mut a_recon = a_baseline;
    match a.recv().await {
        HostToViewer::Delta(d) => apply_delta(&mut a_recon, &d),
        other => panic!("expected A's delta to change 1, got {other:?}"),
    }

    // B attaches *now* — its initial snapshot IS change 1 (a different baseline than A's
    // original seed).
    let mut b = TestViewer::connect(&h.path).await;
    b.attach(Role::Observer, false).await;
    assert!(matches!(b.recv().await, HostToViewer::Attached { .. }));
    let mut b_recon = match b.recv().await {
        HostToViewer::Snapshot(s) => {
            assert_eq!(
                s.cells, a_recon.cells,
                "B's initial snapshot is the current grid"
            );
            s
        }
        other => panic!("expected B's initial Snapshot, got {other:?}"),
    };

    // Change 2 fans out to both; each reconstructs it from its own baseline.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 2, "2", 9));
    let expected = snapshot_with_cell(SIZE.cols, SIZE.rows, 2, "2", 9);
    match a.recv().await {
        HostToViewer::Delta(d) => apply_delta(&mut a_recon, &d),
        other => panic!("expected A's delta to change 2, got {other:?}"),
    }
    match b.recv().await {
        HostToViewer::Delta(d) => apply_delta(&mut b_recon, &d),
        other => panic!("expected B's delta to change 2, got {other:?}"),
    }
    assert_eq!(
        a_recon.cells, expected.cells,
        "A reconstructs from its own baseline"
    );
    assert_eq!(
        b_recon.cells, expected.cells,
        "B reconstructs from its own baseline"
    );
    h.stop().await;
}

#[tokio::test]
async fn the_write_deadline_disconnects_a_stalled_write() {
    use super::{send_frame, SendError};
    // A tiny in-memory pipe whose reader never drains: a frame larger than the 64-byte
    // buffer cannot flush, so the bounded send must elapse into a Timeout (§7.4) rather
    // than pinning the frame forever.
    let (_client, server) = tokio::io::duplex(64);
    let mut framed = Framed::new(server, length_delimited(frame_cap()));
    let big = HostToViewer::Snapshot(filled_snapshot(20, 10, "X", 1));
    let err = send_frame(
        &mut framed,
        &big,
        CodecId::Postcard,
        Duration::from_millis(50),
    )
    .await
    .expect_err("a stalled write must not succeed");
    assert!(
        matches!(err, SendError::Timeout),
        "expected Timeout, got {err:?}"
    );
}

/// A max-size grid with a 48-byte glyph in every cell (~3.5 MB encoded — comfortably
/// under the ~5.1 MB derived frame ceiling, yet larger than any realistic AF_UNIX socket
/// buffer), so the initial-snapshot write to a non-reading viewer reliably stalls. (The
/// `duplex(64)` unit test `the_write_deadline_disconnects_a_stalled_write` is the
/// system-independent deadline proof; this is the integration-path companion.)
fn huge_snapshot() -> ScreenSnapshot {
    let glyph = "X".repeat(48);
    let mut s = blank_snapshot(400, 160, 0);
    for cell in &mut s.cells {
        cell.glyph = glyph.clone();
    }
    s
}

#[tokio::test]
async fn the_final_grid_reaches_a_viewer_when_the_producer_closes() {
    // A producer that publishes a final grid then drops must not strand that last update:
    // the close path drains the retained value once before disabling the tick (§7.4).
    //
    // AIDEV-NOTE: determinism depends on the current-thread runtime (default for
    // `#[tokio::test]`) AND the absence of an `.await`/`yield` between `publish()` and
    // `close_producer()` below — that pairing guarantees the viewer task first observes a
    // *closed* watch with an unseen value (the `has_changed() == Err` drain path). Adding
    // `flavor = "multi_thread"` or an await between them would let it sometimes take the
    // `Ok(true)` path instead, no longer exclusively guarding the close-drain fix.
    let mut h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial

    // Publish the program's final screen, then drop the producer in the same breath (no
    // await between, so the viewer first observes a *closed* channel with an unseen value).
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 3, "F", 13));
    h.close_producer();

    // The viewer still receives the final grid.
    match v.recv().await {
        HostToViewer::Delta(d) => {
            let mut recon = blank_snapshot(SIZE.cols, SIZE.rows, 0);
            apply_delta(&mut recon, &d);
            let expected = snapshot_with_cell(SIZE.cols, SIZE.rows, 3, "F", 13);
            assert_eq!(
                recon.cells, expected.cells,
                "the final grid must reach the viewer"
            );
        }
        other => panic!("expected the final delta, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn rapid_publishes_coalesce_to_one_frame_carrying_the_final_grid() {
    // Several publishes with no await between them collapse to a single frame with the
    // latest grid: the watch keeps only the latest value, so the viewer task (which can
    // tick only when the test awaits, on the current-thread runtime) sees just the last
    // one — "at most one pending frame per viewer" (§7.4).
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial

    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "1", 1));
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "2", 2));
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "3", 3));

    match v.recv().await {
        HostToViewer::Delta(d) => {
            let mut recon = blank_snapshot(SIZE.cols, SIZE.rows, 0);
            apply_delta(&mut recon, &d);
            let expected = snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "3", 3);
            assert_eq!(
                recon.cells, expected.cells,
                "the coalesced frame is the latest grid"
            );
        }
        other => panic!("expected one coalesced Delta, got {other:?}"),
    }
    assert_eq!(
        v.recv_quiet().await,
        None,
        "no further frames — the publishes coalesced"
    );
    h.stop().await;
}

#[tokio::test]
async fn a_no_op_publish_sends_no_frame_and_does_not_advance_seq() {
    let h = Harness::default_start();
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_))); // initial, seq 1

    // Republish a byte-identical grid (only the placeholder seq differs) — no visible
    // change, so no frame is sent.
    h.publish(blank_snapshot(SIZE.cols, SIZE.rows, 99));
    assert_eq!(v.recv_quiet().await, None, "a no-op publish sends no frame");

    // The next real change is the first frame since the snapshot, so it is seq 2 (not 3) —
    // proving the no-op did not consume a seq.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "X", 7));
    match v.recv().await {
        HostToViewer::Delta(d) => assert_eq!(d.seq, 2, "seq advances only on a sent frame"),
        other => panic!("expected a Delta, got {other:?}"),
    }
    h.stop().await;
}

#[tokio::test]
async fn a_stalled_viewer_is_disconnected_at_the_configured_write_deadline() {
    // The production path (not just the `send_frame` unit): a viewer that never reads
    // stalls the host's initial-snapshot write; once the configured (1s-floored) deadline
    // elapses, the host disconnects it and the roster drops back to empty (§7.4).
    let cfg = Config {
        per_viewer_write_deadline_secs: 1,
        ..Config::default()
    };
    let h = Harness::start_with_seed(cfg, huge_snapshot());
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;

    // We deliberately never read, so there is no recv() sync point: poll for registration
    // (the host registers under the lock before sending the stalling snapshot).
    poll_until(
        Duration::from_secs(2),
        "the viewer never registered",
        || h.hub.viewer_count() == 1,
    )
    .await;
    // The ~2 MB initial snapshot cannot drain, so the write stalls and the host
    // disconnects us once the deadline elapses; the roster drops back to empty.
    poll_until(
        Duration::from_secs(6),
        "the host did not disconnect the stalled viewer",
        || h.hub.viewer_count() == 0,
    )
    .await;
    drop(v);
    h.stop().await;
}

/// Poll `cond` every 25ms until it holds or `budget` elapses (then panic with `msg`).
async fn poll_until(budget: Duration, msg: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + budget;
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "{msg}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
