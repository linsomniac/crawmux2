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
//! AIDEV-NOTE(M7): the [`ScreenState::bell`] counter's source is
//! [`VtBackend::bells`] — a session-monotonic `BEL` (0x07) ring count kept by each
//! backend's side [`ModeTracker`](crawmux_vt::ModeTracker). The producer reads it
//! after every output batch and publishes it (see [`produce_screen`]); the hub
//! surfaces one `Bell` per observed increase (§9.3). Non-counting guarantee: the
//! tracker counts only `execute(0x07)` — vte routes a `BEL` that TERMINATES an OSC
//! string (e.g. `ESC ] 0 ; title BEL`) to `osc_dispatch` and a `BEL` inside a DCS
//! passthrough to `put`, so neither is miscounted as a ring. The count is `u64`,
//! never reset on `RIS`/resize/reconnect (verified in the mode_tracker tests).
//! `feed_bytes` → the `after(Output)` observer fires for EVERY output batch (not
//! gated on a grid change, see [`crate::pty_io`]), so a batch carrying only a
//! `BEL` still publishes and the increment reaches the watch.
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
use crate::pty_io::{PtyIo, PtyOutcome, ResizeWatch};
use crate::viewer_hub::{Exit, HubCommand, HubControl, ScreenState};

/// Build the producer's side of the screen watch: the initial state is a
/// snapshot of the (freshly-constructed, correctly-sized) backend so the hub
/// never observes a placeholder grid. The initial `bell` is the backend's current
/// ring count ([`VtBackend::bells`]) — `0` for a fresh backend, but read from it
/// so the watch is always seeded from the authoritative source.
pub fn screen_channel<B: VtBackend>(
    backend: &mut B,
) -> (
    watch::Sender<Arc<ScreenState>>,
    watch::Receiver<Arc<ScreenState>>,
) {
    let initial = Arc::new(ScreenState {
        snapshot: Arc::new(backend.snapshot()),
        bell: backend.bells(),
        exited: None,
    });
    watch::channel(initial)
}

/// Build the hub→producer control pair: the [`HubControl`] the daemon hands to
/// `ViewerHub::new`, and the two producer-side inputs [`produce_screen`] takes.
/// `buffer` bounds the byte-bearing input channel (the pump's `want_input` gate
/// is the real backpressure; the hub `try_send`s and drops on full).
#[must_use]
pub fn control_channel(buffer: usize) -> (HubControl, mpsc::Receiver<HubCommand>, ResizeWatch) {
    let (input_tx, input_rx) = mpsc::channel(buffer);
    let (resize_tx, resize_rx) = watch::channel(None);
    (
        HubControl {
            input: input_tx,
            resize: resize_tx,
        },
        input_rx,
        resize_rx,
    )
}

/// Run the PTY loop, publishing a fresh [`ScreenState`] after every
/// grid-changing step, until master EOF. See the module docs for the exit
/// contract ([`publish_final`] is the daemon's job, post-reap).
///
/// Both inputs come straight from [`control_channel`]: the hub's `Key`/`Paste`
/// receiver passes through the `Into` bound on `PtyIo::run`, and the resize
/// watch is out-of-band END TO END — the hub writes it directly (§6.4), so a
/// resize can never sit behind a non-reading child's input backlog at any
/// point in the chain.
///
/// AIDEV-NOTE(M7 15a-3): on the `Err` path (outbound overflow / write error)
/// the backend is lost with the pump — `publish_final` cannot run; the daemon
/// synthesizes the terminal `ScreenState` from the watch's last value instead
/// (grid-as-last-seen + the reap's exit code).
pub async fn produce_screen<B: VtBackend>(
    io: PtyIo<B>,
    commands: mpsc::Receiver<HubCommand>,
    resizes: ResizeWatch,
    screen: watch::Sender<Arc<ScreenState>>,
    opts: EncodeOptions,
) -> io::Result<PtyOutcome<B>> {
    io.run(commands, resizes, opts, |backend, _moment| {
        // The bell counter is read straight from the backend's monotonic ring
        // count (see the module AIDEV-NOTE): a BEL-only output batch still fires
        // this observer, so the increment reaches the watch.
        let bell = backend.bells();
        screen.send_replace(Arc::new(ScreenState {
            snapshot: Arc::new(backend.snapshot()),
            bell,
            exited: None,
        }));
    })
    .await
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
    // Read the ring count from the (live) final backend, not the stale watch, so a
    // BEL in the very last output batch is not lost (it is monotonic — always >=
    // the last published value). The Err path in the daemon has no backend and
    // reuses the watch's last `bell` instead (host_runtime.rs).
    let bell = backend.bells();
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
    use crawmux_vt::{ModeFlags, ModeTracker};

    const RECV: Duration = Duration::from_secs(5);

    /// A minimal live backend: a grid that records how many bytes it has ever
    /// been fed (as `seq`), so tests can watch snapshots change. It embeds a real
    /// [`ModeTracker`] fed the same bytes, so `bells()` reflects the genuine
    /// §9.3 BEL-routing (OSC-terminator/DCS `BEL`s excluded) end to end through the
    /// real `produce_screen` loop — exactly the bell source production uses.
    struct CountingBackend {
        fed: u64,
        cols: u16,
        rows: u16,
        flags: ModeFlags,
        modes: ModeTracker,
    }
    impl CountingBackend {
        fn new(cols: u16, rows: u16, flags: ModeFlags) -> Self {
            Self {
                fed: 0,
                cols,
                rows,
                flags,
                modes: ModeTracker::new(),
            }
        }
    }
    impl VtBackend for CountingBackend {
        fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
            self.fed += bytes.len() as u64;
            self.modes.feed(bytes);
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
        fn bells(&self) -> u64 {
            self.modes.bells()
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
        control: HubControl,
        screen: watch::Receiver<Arc<ScreenState>>,
        child: UnixStream,
        task: tokio::task::JoinHandle<io::Result<PtyOutcome<CountingBackend>>>,
    }

    fn rig(flags: ModeFlags) -> Rig {
        let (master, child) = pty_like_pair();
        let mut backend = CountingBackend::new(80, 24, flags);
        let (screen_tx, screen_rx) = screen_channel(&mut backend);
        let io = PtyIo::new(master, backend).unwrap();
        let (control, input_rx, resize_rx) = control_channel(8);
        let task = tokio::spawn(produce_screen(
            io,
            input_rx,
            resize_rx,
            screen_tx,
            EncodeOptions::default(),
        ));
        Rig {
            control,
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
        drop(rig.control);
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
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_bel_in_child_output_increments_the_bell_counter_in_the_watch() {
        // A genuine BEL (0x07) in the child's output reaches the watch as a bell
        // increment, through the real produce_screen → backend.bells() path.
        let mut rig = rig(ModeFlags::default());
        rig.child.write_all(b"ding\x07").await.unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!(s.bell, 1, "the BEL ring reached the watch");
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_osc_title_terminated_by_bel_does_not_increment_the_bell_counter() {
        // ESC ] 0 ; title BEL — the trailing BEL is the OSC string terminator, not
        // a ring, so the bell counter stays 0 (vte routes it to osc_dispatch).
        let mut rig = rig(ModeFlags::default());
        rig.child.write_all(b"\x1b]0;my title\x07").await.unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!(s.bell, 0, "an OSC-terminator BEL is not a bell ring");
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_bel_inside_a_dcs_passthrough_does_not_increment_the_bell_counter() {
        // ESC P ... BEL ... ST — a BEL inside a DCS payload is passthrough data
        // (routed to `put`), never a ring, so the counter stays 0.
        let mut rig = rig(ModeFlags::default());
        rig.child
            .write_all(b"\x1bPsomedata\x07more\x1b\\")
            .await
            .unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!(
            s.bell, 0,
            "a BEL in a DCS passthrough is payload, not a ring"
        );
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn bells_across_batches_accumulate_monotonically_in_the_watch() {
        let mut rig = rig(ModeFlags::default());
        rig.child.write_all(b"\x07\x07").await.unwrap();
        // The two BELs may arrive in one batch or two; drain until we observe 2.
        let mut s = next_state(&mut rig).await;
        while s.bell < 2 {
            s = next_state(&mut rig).await;
        }
        assert_eq!(s.bell, 2, "two BELs accumulated");
        // A third BEL in a later batch bumps the (monotonic) count to 3.
        rig.child.write_all(b"\x07").await.unwrap();
        let mut s = next_state(&mut rig).await;
        while s.bell < 3 {
            s = next_state(&mut rig).await;
        }
        assert_eq!(s.bell, 3, "the counter is monotonic across batches");
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_resize_does_not_reset_the_bell_counter() {
        // The bell count is session-monotonic: a resize between two bells must not
        // rewind it (guards against reading a fresh/placeholder count on resize).
        let mut rig = rig(ModeFlags::default());
        rig.child.write_all(b"\x07").await.unwrap();
        let mut s = next_state(&mut rig).await;
        while s.bell < 1 {
            s = next_state(&mut rig).await;
        }
        rig.control.resize.send(Some((100, 40))).unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!((s.snapshot.cols, s.snapshot.rows), (100, 40));
        assert_eq!(s.bell, 1, "resize must not reset the bell counter");
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_resize_command_publishes_the_new_dimensions() {
        let mut rig = rig(ModeFlags::default());
        rig.control.resize.send(Some((100, 40))).unwrap();
        let s = next_state(&mut rig).await;
        assert_eq!((s.snapshot.cols, s.snapshot.rows), (100, 40));
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn keys_and_pastes_reach_the_master_encoded_by_the_live_flags() {
        let mut rig = rig(ModeFlags {
            bracketed_paste: true,
            ..ModeFlags::default()
        });
        rig.control
            .input
            .send(HubCommand::Key {
                event: InputEvent::Key {
                    code: KeyCode::Char("a".into()),
                    mods: Modifiers::empty(),
                    kind: KeyKind::Press,
                },
            })
            .await
            .unwrap();
        rig.control
            .input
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
        drop(rig.control);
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
        let (control, input_rx, resize_rx) = control_channel(8);
        let task = tokio::spawn(produce_screen(
            io,
            input_rx,
            resize_rx,
            screen_tx,
            EncodeOptions::default(),
        ));

        child.write_all(b"final!").await.unwrap();
        tokio::time::timeout(RECV, screen_rx.changed())
            .await
            .unwrap()
            .unwrap();
        drop(child);
        drop(control);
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
        rig.control
            .input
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
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }

    /// W12: with bracketed paste OFF, the paste bytes go through bare.
    #[tokio::test]
    async fn an_unbracketed_paste_is_sent_bare() {
        let mut rig = rig(ModeFlags::default());
        rig.control
            .input
            .send(HubCommand::Paste { text: "hi".into() })
            .await
            .unwrap();
        let mut buf = vec![0u8; 16];
        let n = tokio::time::timeout(RECV, rig.child.read(&mut buf))
            .await
            .expect("bytes within the deadline")
            .unwrap();
        assert_eq!(&buf[..n], b"hi");
        drop(rig.control);
        drop(rig.child);
        rig.task.await.unwrap().unwrap();
    }
}
