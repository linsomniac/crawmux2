//! Cross-crate `VIEWER_HOST` end-to-end (§18 / M5 line 99).
//!
//! Every *other* viewer attach test drives a hand-rolled fake host; this is the one test
//! that wires the **real** host serving side (`crawmux_host::viewer_hub::ViewerHub`) to the
//! **real** viewer attach loop (`crawmux_viewer::app::run_attach_session` driving the real
//! `AttachClient`) over a single live AF_UNIX socket. It exercises the whole viewer path
//! against the real arbitration / per-viewer fan-out / input-encode gate:
//!
//! - attach as a controller → the host grants control (exactly one controller),
//! - the §6.4 **mandatory controller-grant `Resize`** reaches the host and is clamped +
//!   forwarded to the producer at the grid draw area,
//! - a controller keystroke reaches the host as semantic `Input` (→ a `HubCommand::Key`),
//! - a screen **delta** fans out and the real viewer reconstructs + renders it,
//! - a host **`Bell`** rings the terminal,
//! - the host-authored OSC **title is §13-sanitized** before display,
//! - the detach chord ends the session cleanly (`AttachReturn::Detached`).
//!
//! `crawmux-host` is a **unix-gated dev-dependency** (see `Cargo.toml`): the runtime graph
//! stays `viewer → {core, proto}` (the host never depends on the viewer; no cycle).

#![cfg(unix)]

use std::sync::Arc;
use std::time::Duration;

use crawmux_core::config::Config;
use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
use crawmux_core::screen::ScreenSnapshot;
use crawmux_core::wire::Role;
use crawmux_host::viewer_hub::{HubCommand, HubControl, ScreenState, ViewerHub};
use crawmux_proto::CodecId;
use crawmux_viewer::app::{run_attach_session, AttachReturn, TermControl};
use crawmux_viewer::attach::{AttachClient, AttachRequest};
use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot, watch};

/// A recording [`TermControl`]: the loop pushes the §13-sanitized OS title and rings the
/// bell out-of-band; we capture both with no real terminal.
#[derive(Default)]
struct RecControl {
    titles: Vec<String>,
    bells: usize,
}

impl TermControl for RecControl {
    fn set_title(&mut self, title: &str) {
        self.titles.push(title.to_string());
    }
    fn ring_bell(&mut self) {
        self.bells += 1;
    }
}

fn ctrl_a() -> Event {
    Event::Key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::CONTROL))
}

fn plain(c: char) -> Event {
    Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))
}

/// A `cols`×`rows` grid whose cell `idx` carries `glyph` (the rest blank), with an
/// (optionally hostile) program `title`.
fn snapshot(
    cols: u16,
    rows: u16,
    idx: usize,
    glyph: &str,
    title: Option<&str>,
    seq: u64,
) -> ScreenSnapshot {
    let mut cells = vec![Cell::blank(); cols as usize * rows as usize];
    cells[idx] = Cell {
        glyph: glyph.into(),
        ..Cell::blank()
    };
    ScreenSnapshot {
        cols,
        rows,
        cells,
        cursor: Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        },
        default_fg: Rgb::new(0, 0, 0),
        default_bg: Rgb::new(0, 0, 0),
        cursor_color: Rgb::new(0, 0, 0),
        title: title.map(str::to_string),
        seq,
    }
}

fn state(snap: ScreenSnapshot, bell: u64) -> Arc<ScreenState> {
    Arc::new(ScreenState {
        snapshot: Arc::new(snap),
        bell,
        exited: None,
    })
}

#[tokio::test]
async fn real_hub_and_real_viewer_attach_render_delta_bell_then_detach() {
    let cfg = Config::default();
    let max_frame = cfg.derived_max_frame_bytes();

    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("ABCDEFGH.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    // The real producer→hub watch (the M7 daemon wires a `PtyIo` producer here; this test
    // drives it directly). The seed title carries raw OSC/BEL bytes so the viewer's §13
    // sanitization is exercised end-to-end over the wire.
    let seed = snapshot(80, 24, 0, "S", Some("hi\x1b]0;evil\x07there"), 0);
    let (screen_tx, screen_rx) = watch::channel(state(seed, 0));
    let (control_tx, mut control_rx) = mpsc::channel::<HubCommand>(64);
    let (resize_tx, mut resize_rx) = watch::channel(None::<(u16, u16)>);
    let hub = Arc::new(ViewerHub::new(
        cfg.clone(),
        screen_rx,
        HubControl {
            input: control_tx,
            resize: resize_tx,
        },
        std::process::id(),
    ));

    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let hub_task = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move {
            hub.serve(listener, async {
                let _ = stop_rx.await;
            })
            .await;
        })
    };

    // The REAL viewer attach client connects + sends `Attach{Controller}` (§9.3).
    let mut client = AttachClient::connect(
        &sock,
        CodecId::Postcard,
        Duration::from_secs(2),
        max_frame,
        AttachRequest {
            role: Role::Controller,
            steal: false,
            viewer_cols: 80,
            viewer_rows: 24,
        },
    )
    .await
    .unwrap();

    let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
    let mut control = RecControl::default();
    let (tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
    let mut input = rx;
    // The driver sends through CLONES; the original `tx` (input) and `screen_tx` (producer
    // watch) stay alive in this outer scope across the `join!`, so neither closes while the
    // loop runs. That makes the detach CHORD the only way the loop can return: the attach
    // loop ALSO detaches on input-stream EOF (`Step::InputEnd`, attach_loop.rs) and returns
    // `HostGone` when the producer closes, so dropping either sender early would let a
    // regressed detach-prefix FSM still end the loop with `Detached` and pass for the wrong
    // reason. With both kept open, a regressed chord instead times out below — an explicit
    // failure, not a false pass.
    let driver_tx = tx.clone();
    let driver_screen = screen_tx.clone();

    let driver = {
        let hub = Arc::clone(&hub);
        async move {
            // 1. The §6.4 mandatory controller-grant Resize reaches the host and is
            //    clamped + forwarded to the producer OUT-OF-BAND (the resize watch)
            //    at the grid draw area (80×23 — one status row reserved out of the
            //    80×24 terminal).
            tokio::time::timeout(Duration::from_secs(2), resize_rx.changed())
                .await
                .expect("the grant-Resize must arrive")
                .expect("the resize watch stays open");
            assert_eq!(
                *resize_rx.borrow_and_update(),
                Some((80, 23)),
                "Resize to the grid draw area, out-of-band"
            );
            assert_eq!(hub.viewer_count(), 1, "exactly one controller is attached");

            // 2. A controller keystroke ('x', not the detach prefix) reaches the host as
            //    semantic Input → the encode gate forwards it as a HubCommand::Key.
            driver_tx.unbounded_send(Ok(plain('x'))).unwrap();
            let cmd = tokio::time::timeout(Duration::from_secs(2), control_rx.recv())
                .await
                .expect("the controller key must arrive")
                .expect("the control channel stays open");
            assert!(
                matches!(cmd, HubCommand::Key { .. }),
                "a controller key reaches the host as input: {cmd:?}"
            );

            // 3. A screen delta (cell 0 → 'Z') fans out; the real viewer reconstructs +
            //    renders it. A Bell rings the terminal. Keep the hostile title present.
            driver_screen
                .send(state(
                    snapshot(80, 24, 0, "Z", Some("hi\x1b]0;evil\x07there"), 1),
                    1,
                ))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(150)).await;
            // A Bell on the same grid (bell counter increment).
            driver_screen
                .send(state(
                    snapshot(80, 24, 0, "Z", Some("hi\x1b]0;evil\x07there"), 2),
                    2,
                ))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(150)).await;

            // 4. The detach chord (`ctrl-a d`) ends the session cleanly.
            driver_tx.unbounded_send(Ok(ctrl_a())).unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            driver_tx.unbounded_send(Ok(plain('d'))).unwrap();
            tokio::time::sleep(Duration::from_millis(200)).await;
            // Do NOT drop `tx` / `screen_tx` here — the outer originals keep both channels
            // open so the loop's only exit is the chord (see the comment at their clone).
        }
    };

    // Bound the loop: with the input + producer kept open, the chord is the only clean exit,
    // so a regressed detach-prefix FSM cannot fall back to an EOF/host-gone detach — it just
    // never returns, and this timeout turns that into an explicit failure.
    let loop_fut = tokio::time::timeout(
        Duration::from_secs(10),
        run_attach_session(
            &mut terminal,
            &mut input,
            &mut control,
            &mut client,
            "ctrl-a d",
            4096,
        ),
    );

    let (outcome, _) = tokio::join!(loop_fut, driver);
    let outcome = outcome
        .expect("the detach CHORD must end the loop within 10s (no input-EOF/host-gone fallback)")
        .unwrap();
    assert_eq!(
        outcome,
        AttachReturn::Detached,
        "the detach chord returned a clean detach"
    );

    // The original senders are dropped here, after the chord-driven detach has been asserted.
    drop(tx);
    drop(screen_tx);

    // The delta rendered: the 'Z' glyph reached the real `TestBackend` grid.
    let buf = terminal.backend().buffer();
    let rendered: String = buf.content().iter().map(|c| c.symbol()).collect();
    assert!(
        rendered.contains('Z'),
        "the screen delta reconstructed + rendered the new glyph"
    );

    // The host `Bell` rang the terminal.
    assert!(control.bells >= 1, "the host Bell rang the terminal");

    // The host-authored OSC title was §13-sanitized before being pushed (no raw escape /
    // BEL bytes ever reach the OS terminal).
    assert!(
        !control.titles.is_empty(),
        "the program title was pushed at least once"
    );
    assert!(
        control
            .titles
            .iter()
            .all(|t| !t.contains('\x1b') && !t.contains('\x07')),
        "every pushed title is sanitized: {:?}",
        control.titles
    );

    let _ = stop_tx.send(());
    let _ = hub_task.await;
}
