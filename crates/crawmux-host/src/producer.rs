//! The **screen producer** (M7 line 115): the PTY→VtEngine→`ScreenWatch` loop
//! the M5 [`ViewerHub`] was built against.
//!
//! One task per instance. It consumes the hub's [`HubCommand`] channel (the
//! `Into<PtyCommand>` bound lets the hub's receiver pass straight through to
//! [`PtyIo::run`], which encodes keys/pastes against the **live**
//! `backend.mode_flags()` and applies resizes — the M5 contract), and publishes
//! a fresh [`ScreenState`] to the watch after every grid-changing step. The
//! watch holds only the latest value, so a burst of output batches coalesces
//! per-viewer for free (§7.4).
//!
//! **The final `exited` state is NOT published here.** [`produce_screen`]
//! returns at master EOF with the [`PtyOutcome`] (the backend holds the final
//! grid), but the authoritative exit **code** comes from the session loop's
//! reap (§4.5) — the daemon glue calls [`publish_final`] once it has both, so a
//! viewer never sees `Exited` without the exact screen it exited on (the
//! atomicity the [`ScreenState`] doc requires).
//!
//! AIDEV-TODO(M7): the [`ScreenState::bell`] counter has **no source** yet —
//! neither VT backend exposes bell events, so the producer carries the counter
//! forward unchanged (always 0 today; the hub only reacts to *increases*, so
//! this is a silent no-op, never a wrong notification). Wiring it needs a
//! `VtBackend` extension (e.g. a monotonic `bells()` counter fed by the
//! parser); revisit with the M7 DoD e2e if Bell coverage is wanted in v1.
//!
//! **§7.2(d) note (perf, deliberate):** `backend.snapshot()` runs on every
//! output batch. Correctness-first; the line-119 scale gates measure it, and
//! the render-state dirty-row path is the optimization lever if they fail.
//!
//! [`ViewerHub`]: crate::viewer_hub::ViewerHub
//! [`PtyIo::run`]: crate::pty_io::PtyIo::run

#![cfg(unix)]

use std::io;
use std::sync::Arc;

use tokio::sync::{mpsc, watch};

use crawmux_vt::VtBackend;

use crate::input_encoder::EncodeOptions;
use crate::pty_io::{PtyCommand, PtyIo, PtyOutcome};
use crate::viewer_hub::{Exit, HubCommand, ScreenState};

/// Build the producer's side of the screen watch: the initial state is a
/// snapshot of the (freshly-constructed, correctly-sized) backend so the hub
/// never observes a placeholder grid.
pub fn screen_channel<B: VtBackend>(
    backend: &mut B,
) -> (
    watch::Sender<Arc<ScreenState>>,
    watch::Receiver<Arc<ScreenState>>,
) {
    let initial = Arc::new(ScreenState {
        snapshot: Arc::new(backend.snapshot()),
        bell: 0,
        exited: None,
    });
    watch::channel(initial)
}

/// The byte-bearing command buffer between the hub adapter and the pump. Small
/// on purpose: the real backpressure lives in the pump's `want_input` gate, and
/// the hub's own send-side awaits propagate it to the controller.
const CMD_BUFFER: usize = 8;

/// Run the PTY loop, publishing a fresh [`ScreenState`] after every
/// grid-changing step, until master EOF. See the module docs for the exit
/// contract ([`publish_final`] is the daemon's job, post-reap).
///
/// Internally splits the hub's single [`HubCommand`] channel (the reviewed M5
/// seam) into the pump's two inputs: byte-bearing `Key`/`Paste` onto the
/// bounded command channel (backpressured), and `Resize` onto the out-of-band
/// latest-wins [`ResizeWatch`](crate::pty_io::ResizeWatch) — so a resize is
/// never stuck behind a non-reading child's input backlog (§6.4). The adapter
/// and the pump are polled **concurrently** in one `select!`: an adapter
/// forward that backpressures never stops the pump from draining (no
/// self-deadlock), and the pump finishing (EOF) ends everything.
pub async fn produce_screen<B: VtBackend>(
    io: PtyIo<B>,
    mut commands: mpsc::Receiver<HubCommand>,
    screen: watch::Sender<Arc<ScreenState>>,
    opts: EncodeOptions,
) -> io::Result<PtyOutcome<B>> {
    let (cmd_tx, cmd_rx) = mpsc::channel::<PtyCommand>(CMD_BUFFER);
    let (resize_tx, resize_rx) = watch::channel(None);

    let run = io.run(cmd_rx, resize_rx, opts, |backend, _moment| {
        // The bell counter is carried forward (see the module AIDEV-TODO).
        let bell = screen.borrow().bell;
        screen.send_replace(Arc::new(ScreenState {
            snapshot: Arc::new(backend.snapshot()),
            bell,
            exited: None,
        }));
    });

    // The hub->pump adapter. Once the hub channel closes (or the pump is gone)
    // it parks forever — the select below ends when the RUN future ends.
    let adapter = async move {
        loop {
            match commands.recv().await {
                Some(HubCommand::Resize { cols, rows }) => {
                    // latest-wins; a send error means the pump ended (EOF).
                    if resize_tx.send(Some((cols, rows))).is_err() {
                        break;
                    }
                }
                Some(HubCommand::Key { event }) => {
                    if cmd_tx.send(PtyCommand::Key(event)).await.is_err() {
                        break;
                    }
                }
                Some(HubCommand::Paste { text }) => {
                    if cmd_tx.send(PtyCommand::Paste(text)).await.is_err() {
                        break;
                    }
                }
                None => break,
            }
        }
        std::future::pending::<()>().await
    };

    tokio::select! {
        outcome = run => outcome,
        () = adapter => unreachable!("the adapter parks forever"),
    }
}

/// Publish the terminal `ScreenState`: the final grid and the reap's exit code
/// in ONE atomic value (a viewer never sees `Exited` without the screen it
/// exited on). Call once, after the session loop reaped the child; the hub
/// then goes read-only (§6.2).
pub fn publish_final<B: VtBackend>(
    screen: &watch::Sender<Arc<ScreenState>>,
    backend: &mut B,
    exit: Exit,
) {
    let bell = screen.borrow().bell;
    screen.send_replace(Arc::new(ScreenState {
        snapshot: Arc::new(backend.snapshot()),
        bell,
        exited: Some(exit),
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream as StdUnixStream;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;

    use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
    use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
    use crawmux_core::screen::{ScreenDelta, ScreenSnapshot};
    use crawmux_vt::ModeFlags;

    const RECV: Duration = Duration::from_secs(5);

    /// A minimal live backend: a grid that records how many bytes it has ever
    /// been fed (as `seq`), so tests can watch snapshots change.
    struct CountingBackend {
        fed: u64,
        cols: u16,
        rows: u16,
        flags: ModeFlags,
    }
    impl CountingBackend {
        fn new(cols: u16, rows: u16, flags: ModeFlags) -> Self {
            Self {
                fed: 0,
                cols,
                rows,
                flags,
            }
        }
    }
    impl VtBackend for CountingBackend {
        fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
            self.fed += bytes.len() as u64;
            Vec::new()
        }
        fn resize(&mut self, cols: u16, rows: u16) {
            self.cols = cols;
            self.rows = rows;
        }
        fn snapshot(&mut self) -> ScreenSnapshot {
            ScreenSnapshot {
                cols: self.cols,
                rows: self.rows,
                cells: vec![Cell::blank(); self.cols as usize * self.rows as usize],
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
                seq: self.fed,
            }
        }
        fn mode_flags(&self) -> ModeFlags {
            self.flags
        }
        fn diff(&mut self, _baseline: &ScreenSnapshot) -> ScreenDelta {
            unreachable!("the producer never diffs")
        }
    }

    fn pty_like_pair() -> (OwnedFd, UnixStream) {
        let (master, child) = StdUnixStream::pair().unwrap();
        child.set_nonblocking(true).unwrap();
        let child = UnixStream::from_std(child).unwrap();
        (OwnedFd::from(master), child)
    }

    struct Rig {
        commands: mpsc::Sender<HubCommand>,
        screen: watch::Receiver<Arc<ScreenState>>,
        child: UnixStream,
        task: tokio::task::JoinHandle<io::Result<PtyOutcome<CountingBackend>>>,
    }

    fn rig(flags: ModeFlags) -> Rig {
        let (master, child) = pty_like_pair();
        let mut backend = CountingBackend::new(80, 24, flags);
        let (screen_tx, screen_rx) = screen_channel(&mut backend);
        let io = PtyIo::new(master, backend).unwrap();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let task = tokio::spawn(produce_screen(
            io,
            cmd_rx,
            screen_tx,
            EncodeOptions::default(),
        ));
        Rig {
            commands: cmd_tx,
            screen: screen_rx,
            child,
            task,
        }
    }

    async fn next_state(rig: &mut Rig) -> Arc<ScreenState> {
        tokio::time::timeout(RECV, rig.screen.changed())
            .await
            .expect("a publish within the deadline")
            .expect("the producer is alive");
        rig.screen.borrow_and_update().clone()
    }

    #[tokio::test]
    async fn the_initial_watch_value_is_a_real_snapshot() {
        let rig = rig(ModeFlags::default());
        let s = rig.screen.borrow().clone();
        assert_eq!((s.snapshot.cols, s.snapshot.rows), (80, 24));
        assert!(s.exited.is_none());
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn output_batches_publish_fresh_snapshots() {
        let mut rig = rig(ModeFlags::default());
        rig.child.write_all(b"hello").await.unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!(s.snapshot.seq, 5, "the fed-bytes counter reached the watch");
        assert!(s.exited.is_none());
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_resize_command_publishes_the_new_dimensions() {
        let mut rig = rig(ModeFlags::default());
        rig.commands
            .send(HubCommand::Resize {
                cols: 100,
                rows: 40,
            })
            .await
            .unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!((s.snapshot.cols, s.snapshot.rows), (100, 40));
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn keys_and_pastes_reach_the_master_encoded_by_the_live_flags() {
        let mut rig = rig(ModeFlags {
            bracketed_paste: true,
            ..ModeFlags::default()
        });
        rig.commands
            .send(HubCommand::Key {
                event: InputEvent::Key {
                    code: KeyCode::Char("a".into()),
                    mods: Modifiers::empty(),
                    kind: KeyKind::Press,
                },
            })
            .await
            .unwrap();
        rig.commands
            .send(HubCommand::Paste { text: "hi".into() })
            .await
            .unwrap();

        let mut buf = vec![0u8; 64];
        let mut got = Vec::new();
        while got.len() < 1 + 6 + 2 + 6 {
            let n = tokio::time::timeout(RECV, rig.child.read(&mut buf))
                .await
                .expect("bytes within the deadline")
                .unwrap();
            assert_ne!(n, 0, "master closed early");
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, b"a\x1b[200~hi\x1b[201~", "live bracketed-paste wrap");
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn publish_final_carries_the_grid_and_code_atomically() {
        // The daemon keeps a CLONE of the watch sender (produce_screen consumes
        // the original): after EOF + reap it publishes the terminal state
        // through it, and the HUB'S receiver — the original channel — must see
        // the fresh final grid and the code in ONE value.
        let (master, mut child) = pty_like_pair();
        let mut backend = CountingBackend::new(80, 24, ModeFlags::default());
        let (screen_tx, mut screen_rx) = screen_channel(&mut backend);
        let final_tx = screen_tx.clone();
        let io = PtyIo::new(master, backend).unwrap();
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let task = tokio::spawn(produce_screen(
            io,
            cmd_rx,
            screen_tx,
            EncodeOptions::default(),
        ));

        child.write_all(b"final!").await.unwrap();
        tokio::time::timeout(RECV, screen_rx.changed())
            .await
            .unwrap()
            .unwrap();
        drop(child);
        drop(cmd_tx);
        let mut outcome = task.await.unwrap().unwrap();

        // Mutate the backend BEFORE the final publish: only a genuinely fresh
        // backend.snapshot() (not the stale watch value) can carry seq == 42.
        outcome.backend.fed = 42;
        publish_final(&final_tx, &mut outcome.backend, Exit { code: Some(3) });

        let s = screen_rx.borrow_and_update().clone();
        assert_eq!(s.exited, Some(Exit { code: Some(3) }));
        assert_eq!(s.snapshot.seq, 42, "a FRESH final grid rides with the exit");
    }

    /// W10: keys are encoded against the LIVE mode flags — application cursor
    /// mode turns Up into SS3 `ESC O A` instead of CSI `ESC [ A`.
    #[tokio::test]
    async fn key_encoding_follows_application_cursor_mode() {
        let mut rig = rig(ModeFlags {
            cursor_keys_application: true,
            ..ModeFlags::default()
        });
        rig.commands
            .send(HubCommand::Key {
                event: InputEvent::Key {
                    code: KeyCode::Up,
                    mods: Modifiers::empty(),
                    kind: KeyKind::Press,
                },
            })
            .await
            .unwrap();
        let mut buf = vec![0u8; 16];
        let n = tokio::time::timeout(RECV, rig.child.read(&mut buf))
            .await
            .expect("bytes within the deadline")
            .unwrap();
        assert_eq!(&buf[..n], b"\x1bOA", "application-mode SS3 encoding");
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    /// W12: with bracketed paste OFF, the paste bytes go through bare.
    #[tokio::test]
    async fn an_unbracketed_paste_is_sent_bare() {
        let mut rig = rig(ModeFlags::default());
        rig.commands
            .send(HubCommand::Paste { text: "hi".into() })
            .await
            .unwrap();
        let mut buf = vec![0u8; 16];
        let n = tokio::time::timeout(RECV, rig.child.read(&mut buf))
            .await
            .expect("bytes within the deadline")
            .unwrap();
        assert_eq!(&buf[..n], b"hi");
        drop(rig.commands);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }
}
