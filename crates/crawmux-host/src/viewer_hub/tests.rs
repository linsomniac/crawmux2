//! ViewerHub integration tests (M5 lines 86–88): the real accept loop + `Hello`
//! handshake + controller/observer arbitration + handoff, the per-viewer snapshot/delta
//! fan-out (initial snapshot, deltas, dimension-change + dirty-fraction snapshot resync,
//! `RequestSnapshot` baseline reset, staggered per-viewer baselines, burst coalescing,
//! the final-grid-on-producer-close drain, the write-deadline disconnect), and the event
//! surface (`Bell`, `Exited` + read-only-on-exit, `RequestNewWindow`→`Denied`, controller
//! `Resize` clamp + forward), driven over real AF_UNIX socket pairs against a test-driven
//! grid producer (the pure arbitration unit tests live in [`super::registry`]).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::bytes::Bytes;
use tokio_util::codec::Framed;

use crawmux_core::config::{Config, Size};
use crawmux_core::grid::{Cell, CellAttrs, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
use crawmux_core::screen::{ScreenSnapshot, MAX_TITLE_BYTES};
use crawmux_core::wire::viewer_host::{DeniedReason, HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
use crawmux_proto::hello::{Hello, HelloAck, PeerRole};
use crawmux_proto::{ChannelId, CodecId};
use crawmux_vt::neutral::apply_delta;

use super::{Exit, HubCommand, HubControl, ScreenState, ViewerHub};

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

/// A genuine **worst-case** `ScreenSnapshot` for `cfg`: exactly `max_cells` cells
/// (the default 400×160 == 64 000) each carrying a `max_glyph_bytes` glyph + RGB fg/bg +
/// *every* rendition attribute, plus a `MAX_TITLE_BYTES` title — the heaviest grid a
/// validated config admits. Used to prove the derived `max_frame_length` budget (§7.3,
/// `max_cells × (max_glyph_bytes + overhead) + header + title`) is **not** under-budgeted
/// and that such a frame fans out to many viewers within the frame ceiling. `fill` (a
/// printable-ASCII byte) distinguishes successive worst-case grids so a republish is a
/// real change, not a no-op.
fn worst_case_snapshot(cfg: &Config, fill: u8, seq: u64) -> ScreenSnapshot {
    assert!(fill.is_ascii_graphic(), "fill must be printable ASCII");
    let cols = cfg.max_cols;
    let rows = cfg.max_rows;
    assert!(
        cols as usize * rows as usize <= cfg.max_cells as usize,
        "the worst-case grid must respect the area cap"
    );
    // A `max_glyph_bytes`-long single-scalar-per-byte glyph: the per-cell glyph budget at
    // its cap (the host's `cap_glyph` would keep a glyph exactly this long).
    let glyph = String::from_utf8(vec![fill; cfg.max_glyph_bytes]).expect("ascii glyph");
    let cell = Cell {
        glyph,
        fg: Color::Rgb(Rgb::new(0xAB, 0xCD, 0xEF)),
        bg: Color::Rgb(Rgb::new(0x12, 0x34, 0x56)),
        attrs: CellAttrs::all(),
        width: CellWidth::Single,
    };
    ScreenSnapshot {
        cols,
        rows,
        cells: vec![cell; cols as usize * rows as usize],
        cursor: Cursor {
            row: rows.saturating_sub(1),
            col: cols.saturating_sub(1),
            shape: CursorShape::Block,
            visible: true,
        },
        default_fg: Rgb::new(0xFF, 0xFF, 0xFF),
        default_bg: Rgb::new(0, 0, 0),
        cursor_color: Rgb::new(0x80, 0x80, 0x80),
        title: Some("t".repeat(MAX_TITLE_BYTES)),
        seq,
    }
}

/// A running ViewerHub bound to a private socket, plus the grid producer + a shutdown
/// handle.
struct Harness {
    _dir: tempfile::TempDir,
    path: PathBuf,
    hub: Arc<ViewerHub>,
    /// The grid producer: publish a fresh `ScreenState` to fan it out to every viewer.
    /// `None` once [`Harness::close_producer`] drops it (the program exited).
    screen_tx: Option<watch::Sender<Arc<ScreenState>>>,
    /// The hub→producer byte-input receiver (Key/Paste).
    control_rx: mpsc::Receiver<HubCommand>,
    /// The hub→producer out-of-band resize watch (§6.4, latest-wins).
    resize_rx: tokio::sync::watch::Receiver<Option<(u16, u16)>>,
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

        let (screen_tx, screen_rx) = watch::channel(Arc::new(ScreenState {
            snapshot: Arc::new(seed),
            bell: 0,
            exited: None,
        }));
        let (control_tx, control_rx) = mpsc::channel(64);
        let (resize_tx, resize_rx) = tokio::sync::watch::channel(None);
        let hub = Arc::new(ViewerHub::new(
            config,
            screen_rx,
            HubControl {
                input: control_tx,
                resize: resize_tx,
            },
            std::process::id(),
        ));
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
            control_rx,
            resize_rx,
            shutdown: Some(tx),
            join,
        }
    }

    fn default_start() -> Self {
        Self::start(Config::default())
    }

    fn tx(&self) -> &watch::Sender<Arc<ScreenState>> {
        self.screen_tx.as_ref().expect("producer is still live")
    }

    /// Publish a new grid, preserving the current bell counter + exit state.
    fn publish(&self, snap: ScreenSnapshot) {
        let cur = self.tx().borrow().clone();
        self.tx()
            .send(Arc::new(ScreenState {
                snapshot: Arc::new(snap),
                bell: cur.bell,
                exited: cur.exited,
            }))
            .unwrap();
    }

    /// Ring the terminal bell on the current grid (increment the bell counter).
    fn publish_bell(&self) {
        let cur = self.tx().borrow().clone();
        self.tx()
            .send(Arc::new(ScreenState {
                snapshot: cur.snapshot.clone(),
                bell: cur.bell + 1,
                exited: cur.exited,
            }))
            .unwrap();
    }

    /// Publish the current grid but with `bell` sourced from a REAL backend's
    /// monotonic ring count — used to drive the hub off a genuine `feed_bytes`
    /// BEL rather than a synthetic increment (ties the §9.3 source to the hub).
    fn publish_bell_from_backend(&self, backend: &impl crawmux_vt::VtBackend) {
        let cur = self.tx().borrow().clone();
        self.tx()
            .send(Arc::new(ScreenState {
                snapshot: cur.snapshot.clone(),
                bell: backend.bells(),
                exited: cur.exited,
            }))
            .unwrap();
    }

    /// Mark the program exited on the current grid (the grid becomes final).
    fn publish_exit(&self, code: Option<i32>) {
        let cur = self.tx().borrow().clone();
        self.tx()
            .send(Arc::new(ScreenState {
                snapshot: cur.snapshot.clone(),
                bell: cur.bell,
                exited: Some(Exit { code }),
            }))
            .unwrap();
    }

    /// Drop the grid producer (the program exited) — receivers see the channel close.
    fn close_producer(&mut self) {
        self.screen_tx = None;
    }

    /// The next hub→producer control message within `QUIET`, if any.
    async fn next_command(&mut self) -> Option<HubCommand> {
        tokio::time::timeout(QUIET, self.control_rx.recv())
            .await
            .ok()
            .flatten()
    }

    /// The next out-of-band resize within `QUIET`, if any (latest-wins watch).
    async fn next_resize(&mut self) -> Option<(u16, u16)> {
        match tokio::time::timeout(QUIET, self.resize_rx.changed()).await {
            Ok(Ok(())) => *self.resize_rx.borrow_and_update(),
            _ => None,
        }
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

    /// Collect up to `n` frames (each within `QUIET`), returning what arrived — for
    /// asserting an **unordered** set of frames (e.g. a `Snapshot` + a `Bell` that may
    /// arrive in either order depending on tick vs inbound scheduling).
    async fn recv_set(&mut self, n: usize) -> Vec<HostToViewer> {
        let mut out = Vec::new();
        for _ in 0..n {
            match self.recv_quiet().await {
                Some(f) => out.push(f),
                None => break,
            }
        }
        out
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

#[tokio::test]
async fn a_gate_rejection_drops_the_viewer_before_handshake_and_the_loop_continues() {
    // §13/§18 call-site wiring proof (mirrors the coord + status_listener gate-seam tests):
    // a same-uid unit test can never make `reject_foreign_peer` itself fail, so inject a gate
    // that REJECTS the first connection and accepts the rest, and prove (a) a rejected viewer
    // gets NO HelloAck (catches the "gate deleted / Err ignored" regression) and (b) the loop
    // continues for a later viewer. The real cross-uid rejection against a second OS uid is the
    // dedicated §13/§18 gate (`crawmux-proto/tests/cross_uid_gate.rs`).
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ABCDEFGH.sock");
    let std_listener = crate::socket::safe_bind(&path).unwrap();
    std_listener.set_nonblocking(true).unwrap();
    let listener = UnixListener::from_std(std_listener).unwrap();

    let (_screen_tx, screen_rx) = watch::channel(Arc::new(ScreenState {
        snapshot: Arc::new(blank_snapshot(SIZE.cols, SIZE.rows, 0)),
        bell: 0,
        exited: None,
    }));
    let (control_tx, _control_rx) = mpsc::channel(64);
    let (resize_tx, _resize_rx) = tokio::sync::watch::channel(None);
    let hub = Arc::new(ViewerHub::new(
        Config::default(),
        screen_rx,
        HubControl {
            input: control_tx,
            resize: resize_tx,
        },
        std::process::id(),
    ));

    let reject_next = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&reject_next);
    let gate = move |_s: &UnixStream| {
        if flag.swap(false, Ordering::SeqCst) {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "test reject",
            ))
        } else {
            Ok(())
        }
    };

    let (tx, rx) = oneshot::channel::<()>();
    let join = tokio::spawn(super::accept_loop_with_gate(
        listener,
        Arc::clone(&hub.shared),
        async {
            let _ = rx.await;
        },
        gate,
    ));

    // (a) The first viewer is gate-rejected → dropped before the handshake; NO HelloAck.
    // The write itself may fail (BrokenPipe/reset) because a correct gate accepts-then-closes
    // before we finish writing the Hello — that failure IS the rejection, not a test bug, so
    // treat a write error the same as "no HelloAck arrived".
    let mut stream = UnixStream::connect(&path).await.unwrap();
    let wrote = stream
        .write_all(&Hello::new(ChannelId::ViewerHost, CodecId::Postcard).encode())
        .await
        .is_ok();
    let handshaked = if wrote {
        let mut framed = Framed::new(stream, length_delimited(frame_cap()));
        let got = tokio::time::timeout(Duration::from_secs(2), framed.next()).await;
        matches!(&got, Ok(Some(Ok(_))))
    } else {
        false // the write failed → the peer was already dropped → certainly no HelloAck
    };
    assert!(
        !handshaked,
        "a gate-rejected viewer must receive NO HelloAck"
    );

    // (b) The loop continues → a later viewer handshakes (`connect` asserts ack.ok).
    let _v = TestViewer::connect(&path).await;

    let _ = tx.send(());
    tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("accept loop must stop on shutdown")
        .expect("accept loop task joined");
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
async fn a_worst_case_grid_fans_out_to_many_viewers_within_the_frame_ceiling() {
    // §18 max-grid multi-viewer stress (line 99). A worst-case `max_cells` snapshot
    // (400×160, every cell a max-byte glyph + RGB + all attrs + a max title) fans out to
    // N concurrent viewers while: (a) the serialized frame stays within the derived
    // `max_frame_length` (and so the 16 MiB hard ceiling), proving the §7.3 budget is not
    // under-budgeted and the host never emits a frame the wire codec would reject; and
    // (b) a burst of worst-case updates coalesces to ≤ 1 pending frame per viewer (§7.4).
    let cfg = Config::default();
    let cap = cfg.derived_max_frame_bytes();
    assert!(
        cap <= cfg.hard_frame_ceiling_bytes,
        "derived cap {cap} must be within the hard ceiling {}",
        cfg.hard_frame_ceiling_bytes
    );

    // (a) The worst-case snapshot frame body fits the derived budget that the per-channel
    // `length_delimited(derived_max_frame_bytes())` codec enforces on every viewer write.
    let seed = worst_case_snapshot(&cfg, b'A', 0);
    let frame = encode_body(&HostToViewer::Snapshot(seed.clone()), CodecId::Postcard).unwrap();
    assert!(
        frame.len() <= cap,
        "worst-case snapshot {} B must fit the derived cap {cap} B",
        frame.len()
    );

    // Fan the worst-case grid out to N viewers through the real hub.
    const N: usize = 8;
    let h = Harness::start_with_seed(cfg.clone(), seed.clone());
    let mut viewers = Vec::with_capacity(N);
    for _ in 0..N {
        let mut v = TestViewer::connect(&h.path).await;
        v.attach(Role::Observer, false).await;
        match v.recv().await {
            HostToViewer::Attached { cols, rows, .. } => {
                assert_eq!(
                    (cols, rows),
                    (cfg.max_cols, cfg.max_rows),
                    "the handshake reports the authoritative max-grid size"
                );
            }
            other => panic!("expected Attached, got {other:?}"),
        }
        viewers.push(v);
    }
    // Every viewer receives the full worst-case initial snapshot intact — the derived cap
    // accommodated the max grid for all N viewers (the §17 "× N viewers within budget").
    for v in &mut viewers {
        match v.recv().await {
            HostToViewer::Snapshot(s) => {
                assert_eq!(s.cells.len(), seed.cells.len(), "full max-cells grid");
                assert_eq!((s.cols, s.rows), (seed.cols, seed.rows));
            }
            other => panic!("expected the initial Snapshot, got {other:?}"),
        }
    }

    // (b) A synchronous burst of three *distinct* worst-case grids (each a near-total
    // change vs. the baseline → the heaviest frame path) collapses to a single pending
    // frame per viewer: the watch retains only the latest, so each viewer sees exactly
    // one frame carrying the final ('D') grid and nothing more — ≤ 1 pending/viewer.
    //
    // AIDEV-NOTE: like the sibling coalescing tests above, the "≤ 1 frame per viewer"
    // determinism depends on the default current-thread runtime + the absence of an
    // `.await` between the three `publish()` calls (so the viewer tasks observe only the
    // final watch value). Adding `flavor = "multi_thread"` here, or yielding between the
    // publishes, would let a viewer occasionally receive an intermediate grid too, breaking
    // the `recv_quiet() == None` check — the assertion verifies coalescing, not just the
    // final-grid content.
    h.publish(worst_case_snapshot(&cfg, b'B', 1));
    h.publish(worst_case_snapshot(&cfg, b'C', 2));
    let final_grid = worst_case_snapshot(&cfg, b'D', 3);
    h.publish(final_grid.clone());

    for v in &mut viewers {
        // The viewer's baseline is the initial worst-case snapshot ('A').
        let mut recon = seed.clone();
        match v.recv().await {
            HostToViewer::Snapshot(s) => recon = s,
            HostToViewer::Delta(d) => apply_delta(&mut recon, &d),
            other => panic!("expected one coalesced frame, got {other:?}"),
        }
        assert_eq!(
            recon.cells, final_grid.cells,
            "the single coalesced frame carries the final grid"
        );
        assert_eq!(
            v.recv_quiet().await,
            None,
            "the burst coalesced to at most one pending frame per viewer"
        );
    }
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

// ---- 5a-3: events (Bell/Exited/Denied) + Resize clamp + RequestNewWindow (M5 line 88) ----

/// Attach a controller and consume the handshake `Attached` + initial `Snapshot`.
async fn attach_controller(h: &Harness) -> TestViewer {
    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Controller, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    assert!(matches!(v.recv().await, HostToViewer::Snapshot(_)));
    v
}

#[tokio::test]
async fn a_bell_is_forwarded_to_the_viewer() {
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    h.publish_bell();
    assert!(matches!(v.recv().await, HostToViewer::Bell));
    // A second bell rings again.
    h.publish_bell();
    assert!(matches!(v.recv().await, HostToViewer::Bell));
    h.stop().await;
}

#[tokio::test]
async fn a_real_backend_bel_ring_reaches_the_viewer_as_a_bell_frame() {
    // End to end for the §9.3 source: a genuine BEL byte fed to a real backend
    // bumps its monotonic ring count, and publishing that count drives the hub to
    // emit one HostToViewer::Bell — but an OSC-terminator BEL first must NOT.
    use crawmux_vt::{Vt100Backend, VtBackend};
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;

    let mut backend = Vt100Backend::new(SIZE.cols, SIZE.rows, 64);
    // An OSC title terminated by BEL is not a ring: the count stays 0, no frame.
    backend.feed_bytes(b"\x1b]0;title\x07");
    h.publish_bell_from_backend(&backend);
    assert_eq!(
        v.recv_quiet().await,
        None,
        "an OSC-terminator BEL must not produce a Bell frame"
    );
    // A genuine BEL ring: count → 1, the hub emits one Bell.
    backend.feed_bytes(b"\x07");
    h.publish_bell_from_backend(&backend);
    assert!(matches!(v.recv().await, HostToViewer::Bell));
    h.stop().await;
}

#[tokio::test]
async fn rapid_bells_coalesce_to_one() {
    // Two BELs with no await between them collapse to a single Bell (one notification per
    // observed counter increase, §9.3) on the current-thread runtime.
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    h.publish_bell();
    h.publish_bell();
    assert!(matches!(v.recv().await, HostToViewer::Bell));
    assert_eq!(v.recv_quiet().await, None, "the two bells coalesced to one");
    h.stop().await;
}

#[tokio::test]
async fn program_exit_sends_the_final_grid_then_exited() {
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;

    // The program writes a final screen and exits.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 4, "Q", 5));
    h.publish_exit(Some(7));

    // The viewer gets the final grid first, then Exited (§6.2).
    match v.recv().await {
        HostToViewer::Delta(d) => {
            let mut recon = blank_snapshot(SIZE.cols, SIZE.rows, 0);
            apply_delta(&mut recon, &d);
            assert_eq!(
                recon.cells,
                snapshot_with_cell(SIZE.cols, SIZE.rows, 4, "Q", 5).cells
            );
        }
        other => panic!("expected the final-grid Delta, got {other:?}"),
    }
    assert!(matches!(
        v.recv().await,
        HostToViewer::Exited { exit_code: Some(7) }
    ));
    // Read-only after exit: nothing more is fanned out.
    assert_eq!(v.recv_quiet().await, None);
    h.stop().await;
}

#[tokio::test]
async fn exit_is_sent_exactly_once_even_without_a_grid_change() {
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    // Exit on the unchanged seed grid: no Delta, just Exited.
    h.publish_exit(None);
    assert!(matches!(
        v.recv().await,
        HostToViewer::Exited { exit_code: None }
    ));
    // A further (post-exit) publish is not re-sent as Exited.
    h.publish_bell();
    assert_eq!(v.recv_quiet().await, None, "no fan-out after exit");
    h.stop().await;
}

#[tokio::test]
async fn attach_to_an_exited_instance_is_read_only_with_the_final_grid() {
    // A viewer attaching after the program exited gets the final grid + exit code, then
    // nothing more (§6.2 — EXITED attach is read-only).
    let h = Harness::default_start();
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "E", 2));
    h.publish_exit(Some(3));

    let mut v = TestViewer::connect(&h.path).await;
    v.attach(Role::Observer, false).await;
    assert!(matches!(v.recv().await, HostToViewer::Attached { .. }));
    match v.recv().await {
        HostToViewer::Snapshot(s) => {
            assert_eq!(
                s.cells,
                snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "E", 2).cells
            );
        }
        other => panic!("expected the final-grid Snapshot, got {other:?}"),
    }
    assert!(matches!(
        v.recv().await,
        HostToViewer::Exited { exit_code: Some(3) }
    ));
    assert_eq!(v.recv_quiet().await, None);
    h.stop().await;
}

#[tokio::test]
async fn request_new_window_is_denied_unsupported_without_disconnecting() {
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::RequestNewWindow).await;
    assert!(matches!(
        v.recv().await,
        HostToViewer::Denied {
            reason: DeniedReason::Unsupported
        }
    ));
    // The connection stays attached: a later grid change still fans out.
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 1, "Z", 9));
    assert!(matches!(v.recv().await, HostToViewer::Delta(_)));
    h.stop().await;
}

#[tokio::test]
async fn a_controller_resize_is_clamped_and_forwarded_to_the_producer() {
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;

    // A within-caps resize is forwarded verbatim.
    v.send(&ViewerToHost::Resize {
        cols: 100,
        rows: 40,
    })
    .await;
    assert_eq!(h.next_resize().await, Some((100, 40)));

    // An over-cap resize is clamped (default caps 400x160, max_cells 64000) — no error.
    v.send(&ViewerToHost::Resize {
        cols: 9999,
        rows: 9999,
    })
    .await;
    let clamped = Config::default().clamp_to_caps(Size {
        cols: 9999,
        rows: 9999,
    });
    assert_eq!(h.next_resize().await, Some((clamped.cols, clamped.rows)));
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn an_observer_resize_is_ignored() {
    let mut h = Harness::default_start();
    // A controller holds the session, so the second viewer is an observer.
    let _ctrl = attach_controller(&h).await;
    let mut obs = TestViewer::connect(&h.path).await;
    obs.attach(Role::Controller, false).await; // downgraded to observer
    assert!(matches!(
        obs.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Observer,
            ..
        }
    ));
    assert!(matches!(obs.recv().await, HostToViewer::Snapshot(_)));

    obs.send(&ViewerToHost::Resize {
        cols: 120,
        rows: 50,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        None,
        "an observer must not reach the input channel"
    );
    assert_eq!(
        h.next_resize().await,
        None,
        "an observer must not resize the grid (the out-of-band watch too)"
    );
    h.stop().await;
}

#[tokio::test]
async fn a_resize_after_exit_is_ignored() {
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    h.publish_exit(Some(0));
    assert!(matches!(v.recv().await, HostToViewer::Exited { .. }));
    // The grid is final; a controller resize is now read-only/ignored.
    v.send(&ViewerToHost::Resize {
        cols: 100,
        rows: 40,
    })
    .await;
    assert_eq!(h.next_command().await, None, "no input after exit");
    assert_eq!(
        h.next_resize().await,
        None,
        "no resize after exit (the out-of-band watch too)"
    );
    h.stop().await;
}

// ---- 5a-3 DETERMINISTIC unit guards for the two Codex MAJORs ----
//
// The behavioral consequence of each bug (a swallowed Bell/Exited; a stale-gated Resize)
// only manifests through the poll-based fan-out tick, so an integration test of it
// inevitably races the 16.6ms tick against the inbound frame (~36-44% catch — confirmed
// empirically, and NOT fixed by a paused clock or a longer tick). So the regression
// surface is instead pinned at the source: each fix is a pure helper unit-tested directly.

#[tokio::test]
async fn request_snapshot_must_not_consume_the_watch() {
    use super::snapshot_for_request;
    // FIX-1 guard: serving a RequestSnapshot reads the screen with `borrow` (NOT
    // `borrow_and_update`), so a pending Bell/Exited is NOT marked seen and still fires on
    // the next fan-out tick. Deterministic — no tick involved.
    let (tx, mut rx) = watch::channel(Arc::new(ScreenState {
        snapshot: Arc::new(blank_snapshot(SIZE.cols, SIZE.rows, 0)),
        bell: 0,
        exited: None,
    }));
    rx.borrow_and_update(); // establish the seen baseline
    assert!(!rx.has_changed().unwrap());
    // The producer publishes a pending event (a bell).
    tx.send(Arc::new(ScreenState {
        snapshot: Arc::new(blank_snapshot(SIZE.cols, SIZE.rows, 0)),
        bell: 1,
        exited: None,
    }))
    .unwrap();
    assert!(rx.has_changed().unwrap(), "the bell is pending");
    // Serving a RequestSnapshot must NOT consume it.
    let _snap = snapshot_for_request(&rx);
    assert!(
        rx.has_changed().unwrap(),
        "RequestSnapshot must not mark the watch seen (else a pending Bell/Exited is lost)"
    );
}

#[test]
fn controller_active_gate_is_controller_and_running_only() {
    use super::{controller_active, Exit};
    // FIX-2 guard: the shared Resize/Input gate is honored iff the AUTHORITATIVE role is
    // controller AND the program has not exited. Deterministic — pure function over inputs.
    assert!(controller_active(Role::Controller, None));
    assert!(
        !controller_active(Role::Observer, None),
        "observers are read-only"
    );
    assert!(
        !controller_active(Role::Controller, Some(Exit { code: Some(0) })),
        "no input/resize after a clean exit"
    );
    assert!(
        !controller_active(Role::Controller, Some(Exit { code: None })),
        "no input/resize after a signal-kill exit"
    );
    assert!(!controller_active(
        Role::Observer,
        Some(Exit { code: Some(1) })
    ));
}

#[test]
fn paste_accumulator_state_machine() {
    use super::PasteAccumulator;

    // Normal: chunks assemble; end yields (payload, untruncated, begin-generation) and resets.
    let mut p = PasteAccumulator::new(1024);
    p.begin(7);
    p.chunk("foo");
    p.chunk("bar");
    assert_eq!(p.end(), Some(("foobar".to_string(), false, 7)));
    // A stray end (no active paste) yields nothing.
    assert_eq!(p.end(), None);

    // FIX (Codex MAJOR): a chunk after a truncation is dropped — never refilled out of order.
    let mut p = PasteAccumulator::new(4);
    p.begin(0);
    p.chunk("abcé"); // 'é' would split at byte 4 → keep "abc", latch truncated, 1 byte spare
    p.chunk("X"); // must NOT refill the spare byte to "abcX"
    assert_eq!(p.end(), Some(("abc".to_string(), true, 0)));

    // FIX (Codex MAJOR): cancel abandons an in-progress paste (control lost mid-paste), and
    // the accumulator is clean for the next one.
    let mut p = PasteAccumulator::new(1024);
    p.begin(0);
    p.chunk("secret");
    p.cancel();
    assert_eq!(p.end(), None, "an abandoned paste must not flush");
    p.begin(0);
    p.chunk("ok");
    assert_eq!(p.end(), Some(("ok".to_string(), false, 0)));

    // A fresh begin discards a prior unterminated buffer.
    let mut p = PasteAccumulator::new(1024);
    p.begin(0);
    p.chunk("stale");
    p.begin(1);
    p.chunk("fresh");
    assert_eq!(p.end(), Some(("fresh".to_string(), false, 1)));

    // A paste begun at generation G reports G back at end(), so the Input arm can compare it to
    // the live generation (the coalescing-hole guard is the deterministic test below).
    let mut p = PasteAccumulator::new(1024);
    p.begin(5);
    p.chunk("secret");
    assert_eq!(p.end(), Some(("secret".to_string(), false, 5)));
}

#[test]
fn the_control_generation_detects_a_coalesced_demote_repromote() {
    // FIX (Codex confirmation MAJOR, deterministic): drive the EXACT coalescing the bug needed
    // — a demote+repromote committed to a real `watch<ConnState>` via `set_role` BEFORE the
    // receiver ever polls `changed()`. The role coalesces back to Controller (defeating the
    // role-equality `cancel()`), but the generation counts both transitions, so the
    // begin-vs-live generation check still abandons the paste. This FAILS if `set_role` stops
    // bumping the generation — i.e. it catches a regression of the fix itself, which the steal/
    // handoff integration test cannot (that one cancels via the observed role change).
    use super::{set_role, ConnState, PasteAccumulator};
    use std::collections::HashMap;

    let id: super::registry::ViewerId = 1;
    let (tx, rx) = watch::channel(ConnState {
        role: Role::Controller,
        cols: 80,
        rows: 24,
        control_generation: 0,
    });
    let mut notifiers: HashMap<super::registry::ViewerId, watch::Sender<ConnState>> =
        HashMap::new();
    notifiers.insert(id, tx);

    // The controller begins a paste at the live generation (0).
    let mut paste = PasteAccumulator::new(1024);
    paste.begin(rx.borrow().control_generation);
    paste.chunk("secret");

    // Control is stolen then handed back — both committed before the receiver polls.
    set_role(&notifiers, id, Role::Observer, 80, 24); // demote → gen 1
    set_role(&notifiers, id, Role::Controller, 80, 24); // repromote → gen 2

    // The receiver sees the role COALESCED back to Controller, but generation 2.
    let live = *rx.borrow();
    assert_eq!(
        live.role,
        Role::Controller,
        "the role coalesced back to controller"
    );
    assert_eq!(
        live.control_generation, 2,
        "but the generation counted both transitions"
    );

    // The Input arm's flush gate (begin_gen != live gen) abandons the stale paste — even though
    // the role gate alone (Controller) would have flushed it.
    let (_text, _truncated, begin_gen) = paste.end().expect("active paste");
    assert_ne!(
        begin_gen, live.control_generation,
        "a coalesced demote+repromote must be detected by the generation, not the role"
    );
}

#[test]
fn hub_command_debug_redacts_secret_input() {
    // FIX (Codex/Workflow MAJOR): `HubCommand` carries typed/pasted content; its `Debug` must
    // redact it (matching `InputEvent`/`HostToViewer`), not print it verbatim.
    let p = format!(
        "{:?}",
        HubCommand::Paste {
            text: "hunter2".into()
        }
    );
    assert!(
        !p.contains("hunter2"),
        "paste content leaked via Debug: {p}"
    );
    assert!(p.contains("bytes"), "{p}");
    // A typed key char must not appear (delegates to InputEvent's redacting Debug).
    let k = format!(
        "{:?}",
        HubCommand::Key {
            event: key_press("Q")
        }
    );
    assert!(!k.contains('Q'), "key char leaked via Debug: {k}");
}

#[tokio::test]
async fn a_grid_change_and_a_bell_in_one_state_both_deliver() {
    // One ScreenState carries both a grid change and a bell increment; deliver_state must
    // send the Delta AND the Bell (the grid first, then the bell).
    let h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    h.publish(snapshot_with_cell(SIZE.cols, SIZE.rows, 0, "G", 1));
    h.publish_bell();
    let frames = v.recv_set(4).await;
    assert!(
        frames.iter().any(|f| matches!(f, HostToViewer::Delta(_))),
        "the grid change, got {frames:?}"
    );
    assert!(
        frames.iter().any(|f| matches!(f, HostToViewer::Bell)),
        "the bell, got {frames:?}"
    );
    h.stop().await;
}

#[tokio::test]
async fn pre_attach_bells_are_not_replayed() {
    // A viewer is not notified of BELs that rang before it attached (the bell baseline is
    // seeded from the initial state).
    let h = Harness::default_start();
    h.publish_bell();
    h.publish_bell();
    let mut v = attach_controller(&h).await;
    assert_eq!(
        v.recv_quiet().await,
        None,
        "pre-attach bells must not replay on attach"
    );
    // A bell after attach IS delivered.
    h.publish_bell();
    assert!(matches!(v.recv().await, HostToViewer::Bell));
    h.stop().await;
}

// ---- 5a-4: Input forwarding + paste cap/warn (M5 line 89) ----
//
// The hub forwards SEMANTIC controller input to the producer (it does not encode — the
// §7.5 InputEncoder needs the producer's live mode flags). These tests pin the routing
// (controller-only gate; key→`HubCommand::Key`; paste assembled+capped→`HubCommand::Paste`
// + a `Warning` on truncation). The byte-level encoder is covered by the pure golden tests
// in `crate::input_encoder`.

fn key_press(c: &str) -> InputEvent {
    InputEvent::Key {
        code: KeyCode::Char(c.into()),
        mods: Modifiers::empty(),
        kind: KeyKind::Press,
    }
}

#[tokio::test]
async fn a_controller_key_is_forwarded_to_the_producer() {
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    let event = key_press("a");
    v.send(&ViewerToHost::Input {
        event: event.clone(),
    })
    .await;
    assert_eq!(h.next_command().await, Some(HubCommand::Key { event }));
    // A named key forwards verbatim too (the producer encodes per the mode flags).
    let enter = InputEvent::Key {
        code: KeyCode::Enter,
        mods: Modifiers::CTRL,
        kind: KeyKind::Press,
    };
    v.send(&ViewerToHost::Input {
        event: enter.clone(),
    })
    .await;
    assert_eq!(
        h.next_command().await,
        Some(HubCommand::Key { event: enter })
    );
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn an_observer_input_is_ignored() {
    let mut h = Harness::default_start();
    // A controller holds the session, so the second viewer is an observer (read-only input).
    let _ctrl = attach_controller(&h).await;
    let mut obs = TestViewer::connect(&h.path).await;
    obs.attach(Role::Controller, false).await; // downgraded to observer
    assert!(matches!(
        obs.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Observer,
            ..
        }
    ));
    assert!(matches!(obs.recv().await, HostToViewer::Snapshot(_)));

    obs.send(&ViewerToHost::Input {
        event: key_press("x"),
    })
    .await;
    assert_eq!(
        h.next_command().await,
        None,
        "an observer must not inject input"
    );
    h.stop().await;
}

#[tokio::test]
async fn input_after_exit_is_ignored() {
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    h.publish_exit(Some(0));
    assert!(matches!(v.recv().await, HostToViewer::Exited { .. }));
    // The grid is final; the controller is now read-only.
    v.send(&ViewerToHost::Input {
        event: key_press("q"),
    })
    .await;
    assert_eq!(
        h.next_command().await,
        None,
        "no input after exit (read-only, §6.2)"
    );
    h.stop().await;
}

#[tokio::test]
async fn a_paste_under_the_cap_is_assembled_and_forwarded_whole() {
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteBegin,
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "hello ".into(),
        },
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "world".into(),
        },
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        Some(HubCommand::Paste {
            text: "hello world".into()
        })
    );
    // No Warning was sent (within the cap), and no extra frame fans out.
    assert_eq!(v.recv_quiet().await, None);
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn an_empty_paste_forwards_an_empty_payload_without_warning() {
    // PasteBegin immediately followed by PasteEnd: a degenerate but valid paste (the
    // producer's `wrap_paste` emits just the bracketed markers, matching real terminals).
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteBegin,
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        Some(HubCommand::Paste {
            text: String::new()
        })
    );
    assert_eq!(v.recv_quiet().await, None);
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn a_stray_paste_end_is_ignored() {
    // A PasteEnd / PasteChunk with no active paste is dropped (strict framing) — nothing
    // is forwarded.
    let mut h = Harness::default_start();
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk { text: "x".into() },
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        None,
        "a paste without PasteBegin is ignored"
    );
    h.stop().await;
}

#[tokio::test]
async fn an_oversize_paste_is_truncated_and_warned() {
    let config = Config {
        max_paste_bytes: 8,
        ..Config::default()
    };
    let mut h = Harness::start(config);
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteBegin,
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "12345".into(),
        },
    })
    .await;
    // This chunk pushes past the 8-byte cap → only the first 3 of its bytes are kept.
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "67890".into(),
        },
    })
    .await;
    // A further chunk after the overflow must be dropped (not refill any leftover budget).
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "ZZZZ".into(),
        },
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    // The producer receives exactly the capped payload, never lost entirely.
    assert_eq!(
        h.next_command().await,
        Some(HubCommand::Paste {
            text: "12345678".into()
        })
    );
    // The viewer is warned about the truncation.
    match v.recv().await {
        HostToViewer::Warning { text } => {
            assert!(
                text.contains("truncated"),
                "unexpected warning text: {text}"
            );
            assert!(text.contains('8'), "warning should cite the limit: {text}");
        }
        other => panic!("expected a Warning, got {other:?}"),
    }
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn paste_truncation_never_splits_a_utf8_grapheme() {
    // The cap (4) lands in the middle of the 2-byte 'é'; the partial char is dropped whole
    // rather than splitting it (the payload stays valid UTF-8).
    let config = Config {
        max_paste_bytes: 4,
        ..Config::default()
    };
    let mut h = Harness::start(config);
    let mut v = attach_controller(&h).await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteBegin,
    })
    .await;
    // "abcé" = 3 ASCII + a 2-byte 'é' = 5 bytes; cap 4 keeps "abc" (é would split at byte 4).
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "abcé".into(),
        },
    })
    .await;
    v.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        Some(HubCommand::Paste { text: "abc".into() })
    );
    assert!(matches!(v.recv().await, HostToViewer::Warning { .. }));
    drop(v);
    h.stop().await;
}

#[tokio::test]
async fn a_paste_interrupted_by_control_loss_is_not_flushed() {
    // FIX (Codex confirmation MAJOR): a paste must belong to one continuous controller tenure.
    // If control is lost and regained between PasteBegin and PasteEnd, the pre-interruption
    // content must NOT flush — even though the viewer is the controller again at PasteEnd.
    let mut h = Harness::default_start();
    let mut a = attach_controller(&h).await; // A is controller
                                             // A begins a paste, then a Resize as a SYNC BARRIER: when the hub forwards the Resize, A's
                                             // task has provably processed the PasteBegin/PasteChunk first (at generation 0, controller).
    a.send(&ViewerToHost::Input {
        event: InputEvent::PasteBegin,
    })
    .await;
    a.send(&ViewerToHost::Input {
        event: InputEvent::PasteChunk {
            text: "secret".into(),
        },
    })
    .await;
    a.send(&ViewerToHost::Resize {
        cols: 100,
        rows: 40,
    })
    .await;
    assert_eq!(
        h.next_resize().await,
        Some((100, 40)),
        "the barrier proves A buffered the paste while still the controller"
    );

    // B steals control → A is demoted to observer (A observes it, so its task ran the arm).
    let mut b = TestViewer::connect(&h.path).await;
    b.attach(Role::Controller, true).await; // steal
    assert!(matches!(
        b.recv().await,
        HostToViewer::Attached {
            granted_role: Role::Controller,
            ..
        }
    ));
    assert!(matches!(b.recv().await, HostToViewer::Snapshot(_)));
    assert!(matches!(
        a.recv_control().await,
        HostToViewer::ControllerChanged {
            you_are_now: Role::Observer,
            ..
        }
    ));

    // B detaches → control hands back to A (the longest-attached observer).
    b.send(&ViewerToHost::Detach).await;
    assert!(matches!(
        a.recv_control().await,
        HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            ..
        }
    ));

    // A (controller again) ends the paste — the interrupted content must be abandoned.
    a.send(&ViewerToHost::Input {
        event: InputEvent::PasteEnd,
    })
    .await;
    assert_eq!(
        h.next_command().await,
        None,
        "a paste whose controller tenure was interrupted is not flushed"
    );
    h.stop().await;
}
