//! The `crawmux attach` / `ui`-attach live-session event loop (spec §6.2-§6.4, §9.3).
//!
//! A thin I/O shell around the pure pieces: it `select!`s over {terminal input, the
//! `VIEWER_HOST` frame stream, the detach-prefix timeout}, normalizes keys and drives
//! the [`DetachFsm`], folds host frames into the [`AttachState`], and renders the
//! neutral grid via [`render_attach`]. Like the dashboard loop it is generic over the
//! `ratatui` backend, the input stream, and the [`TermControl`], so it runs against a
//! `TestBackend` + a synthetic event stream + a fake Session Host in tests — no TTY.
//!
//! Key routing (§6.3/§6.4): every key is normalized and fed to the detach FSM; a
//! `Forward`ed event then goes to the host as `Input` for a **controller**, drives the
//! observer **pan** for an **observer**, and is dropped once the session has **exited**
//! (read-only). A `Detach` ends the loop. On a **controller grant** (`Attached` /
//! `ControllerChanged` with `must_resize`) the loop sends the mandatory immediate
//! `Resize` to the host (§6.4). The §13-sanitized program title is pushed to the OS
//! terminal whenever it changes.

#![cfg(unix)]

use std::time::Duration;

use crossterm::event::Event;
use futures::{Stream, StreamExt};
use ratatui::backend::Backend;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::Terminal;
use tokio::time::Instant;

use crawmux_core::wire::viewer_host::ViewerToHost;
use crawmux_core::wire::Role;

use super::dashboard_loop::render_status_line;
use super::error::AppError;
use super::pan::pan_delta;
use super::terminal::TermControl;
use crate::attach::{AttachClient, AttachEvent, AttachState};
use crate::input::{normalize_key, paste_events, DetachFsm, FsmAction, PREFIX_TIMEOUT};
use crate::render::{render_attach, sanitized_title};

/// The number of terminal rows reserved at the bottom for the status line (the detach
/// hint + transient host notices). The grid is drawn into the rows above.
const STATUS_ROWS: u16 = 1;

/// Why the attach loop returned to its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachReturn {
    /// The operator detached (the detach chord, or the input stream ended). The caller
    /// decides exit-vs-return-to-dashboard by entry path (§6.3/§6.5).
    Detached,
    /// The host finalized + closed the connection (a clean EOF) — the session is gone.
    HostGone,
}

/// Run the live-session event loop over an already-connected [`AttachClient`] until
/// the operator detaches or the host disconnects. Self-contained: it sizes a fresh
/// [`AttachState`] to the grid draw area, builds the [`DetachFsm`] from `detach_chord`
/// (default `ctrl-a d`), and derives the idle status hint from it. `paste_budget` is
/// the per-frame paste chunk size (`paste_chunk_budget` of the negotiated frame cap).
pub async fn run_attach_session<B, S, C>(
    terminal: &mut Terminal<B>,
    input: &mut S,
    control: &mut C,
    client: &mut AttachClient,
    detach_chord: &str,
    paste_budget: usize,
) -> Result<AttachReturn, AppError>
where
    B: Backend,
    S: Stream<Item = std::io::Result<Event>> + Unpin,
    C: TermControl,
{
    let (cols, rows) = grid_size(terminal)?;
    let mut state = AttachState::new(cols, rows);
    let mut fsm = DetachFsm::from_config(detach_chord);
    let detach_hint = format!("{detach_chord} — detach");

    let mut status: Option<String> = None;
    let mut last_title: Option<String> = None;
    let mut prefix_deadline: Option<Instant> = None;

    draw_attach(terminal, &state, status.as_deref(), &detach_hint)?;

    loop {
        let step = tokio::select! {
            ev = input.next() => match ev {
                Some(Ok(Event::Key(k))) => Step::Key(k),
                Some(Ok(Event::Paste(s))) => Step::Paste(s),
                // A resize (or any other event) just re-syncs the size + redraws.
                Some(Ok(_)) => Step::Resize,
                Some(Err(e)) => return Err(AppError::Io(e)),
                None => Step::InputEnd,
            },
            frame = client.recv() => match frame? {
                Some(m) => Step::Frame(m),
                None => return Ok(AttachReturn::HostGone),
            },
            _ = wait_until(prefix_deadline) => Step::PrefixTimeout,
        };

        // Collect the FSM actions this step produced (a key/paste/timeout), then act on
        // them below — keeping the `client` borrow out of the `select!`.
        let mut actions: Vec<FsmAction> = Vec::new();
        match step {
            Step::InputEnd => {
                let _ = client.send(&ViewerToHost::Detach).await;
                return Ok(AttachReturn::Detached);
            }
            Step::Resize => on_resize(terminal, client, &mut state).await?,
            Step::Key(k) => {
                if let Some(ie) = normalize_key(k) {
                    actions = fsm.on_event(ie);
                }
            }
            Step::Paste(s) => {
                for ie in paste_events(&s, paste_budget) {
                    actions.extend(fsm.on_event(ie));
                }
            }
            Step::PrefixTimeout => actions = fsm.on_timeout(),
            Step::Frame(msg) => match state.apply(msg) {
                AttachEvent::Attached {
                    role,
                    reason,
                    must_resize,
                } => {
                    if must_resize {
                        on_grant_resize(terminal, client, &mut state).await?;
                    }
                    status = Some(reason.unwrap_or_else(|| role_hint(role)));
                }
                AttachEvent::ControllerChanged { role, must_resize } => {
                    if must_resize {
                        on_grant_resize(terminal, client, &mut state).await?;
                    }
                    status = Some(role_hint(role));
                }
                AttachEvent::Bell => control.ring_bell(),
                AttachEvent::Exited { exit_code } => status = Some(exit_text(exit_code)),
                AttachEvent::Denied { reason } => status = Some(format!("denied: {reason:?}")),
                AttachEvent::Warning { text } => status = Some(text),
                AttachEvent::NeedsResync => {
                    client
                        .send(&ViewerToHost::RequestSnapshot {
                            last_seen_seq: Some(state.last_seq()),
                        })
                        .await?;
                }
                AttachEvent::GridChanged | AttachEvent::Ignored => {}
            },
        }

        for action in actions {
            match action {
                FsmAction::Detach => {
                    let _ = client.send(&ViewerToHost::Detach).await;
                    return Ok(AttachReturn::Detached);
                }
                FsmAction::Forward(ie) => {
                    if state.is_exited() {
                        // Read-only after exit (§6.2): input is rejected.
                        status = Some("session exited — read-only".to_string());
                    } else if state.role() == Role::Controller {
                        client.send(&ViewerToHost::Input { event: ie }).await?;
                    } else if let Some((dc, dr)) = pan_delta(&ie) {
                        // An observer pans; a non-pan key is silently ignored (§6.3 —
                        // observers send no input).
                        state.pan_by(dc, dr);
                    }
                }
            }
        }

        // Maintain the prefix-flush timeout (§6.3). Seed it ONLY when the prefix is
        // newly buffered (a `None` → armed transition); an in-flight deadline is
        // preserved across host frames / resizes (which leave the FSM armed but must
        // NOT slide the absolute deadline forward — otherwise a steady output stream
        // would starve the flush and a literal prefix could never pass through). A
        // flush / resolution disarms the FSM, clearing this to `None` so the next
        // prefix re-seeds a fresh deadline.
        prefix_deadline = if fsm.armed() {
            prefix_deadline.or_else(|| Some(Instant::now() + PREFIX_TIMEOUT))
        } else {
            None
        };

        push_title(control, &state, &mut last_title);
        draw_attach(terminal, &state, status.as_deref(), &detach_hint)?;
    }
}

/// One unit of work pulled from the `select!`, kept borrow-free.
enum Step {
    Key(crossterm::event::KeyEvent),
    Paste(String),
    Resize,
    Frame(crawmux_core::wire::viewer_host::HostToViewer),
    PrefixTimeout,
    InputEnd,
}

/// Await an optional deadline: a real `sleep_until` when armed, else a future that
/// never resolves (so the `select!` branch is effectively disabled).
async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(when) => tokio::time::sleep_until(when).await,
        None => std::future::pending().await,
    }
}

/// Handle a terminal resize: re-sync the pan view size to the new grid draw area and,
/// if we are the controller, send the host an explicit `Resize` to the new size (§6.4).
async fn on_resize<B: Backend>(
    terminal: &Terminal<B>,
    client: &mut AttachClient,
    state: &mut AttachState,
) -> Result<(), AppError> {
    let (cols, rows) = grid_size(terminal)?;
    state.set_view_size(cols, rows);
    if state.role() == Role::Controller && !state.is_exited() {
        client.send(&ViewerToHost::Resize { cols, rows }).await?;
    }
    Ok(())
}

/// On a controller grant the host never auto-resizes, so the new controller MUST send
/// an immediate `Resize` to the grid draw area (§6.4) — and sync its own pan view size.
async fn on_grant_resize<B: Backend>(
    terminal: &Terminal<B>,
    client: &mut AttachClient,
    state: &mut AttachState,
) -> Result<(), AppError> {
    let (cols, rows) = grid_size(terminal)?;
    state.set_view_size(cols, rows);
    client.send(&ViewerToHost::Resize { cols, rows }).await?;
    Ok(())
}

/// The grid draw-area size — the terminal size minus the reserved status row. Shared
/// with the entry points (which size the initial `Attach`/`AttachState` to it).
pub(super) fn grid_size<B: Backend>(terminal: &Terminal<B>) -> Result<(u16, u16), AppError> {
    let size = terminal
        .size()
        .map_err(|e| AppError::Render(e.to_string()))?;
    let rows = size.height.saturating_sub(STATUS_ROWS).max(1);
    Ok((size.width, rows))
}

/// Split an area into the (grid, status-line) sub-areas.
fn split_status(area: Rect) -> (Rect, Rect) {
    if area.height <= STATUS_ROWS {
        // Degenerate (a 1-row terminal): the grid and status overlap on the row.
        return (area, area);
    }
    let grid = Rect {
        height: area.height - STATUS_ROWS,
        ..area
    };
    let status = Rect {
        y: area.bottom() - STATUS_ROWS,
        height: STATUS_ROWS,
        ..area
    };
    (grid, status)
}

/// Push the §13-sanitized program title to the OS terminal whenever it changes (§13 —
/// [`sanitized_title`] is the single render-time entry point for the OSC title).
fn push_title<C: TermControl>(control: &mut C, state: &AttachState, last: &mut Option<String>) {
    if let Some(title) = state.grid().and_then(sanitized_title) {
        if last.as_deref() != Some(title.as_str()) {
            control.set_title(&title);
            *last = Some(title);
        }
    }
}

/// Render the attach frame: the neutral grid in the upper area + the status line.
fn draw_attach<B: Backend>(
    terminal: &mut Terminal<B>,
    state: &AttachState,
    status: Option<&str>,
    detach_hint: &str,
) -> Result<(), AppError> {
    // The bottom row always shows the detach hint (so the operator never loses it),
    // with the latest host notice (a grant reason, a truncated-paste warning, the exit
    // banner text, …) prepended when present. `render_status_line` sanitizes the whole
    // line, so the host-authored notice is §13-safe.
    let line = match status {
        Some(s) => format!("{s}  ·  {detach_hint}"),
        None => detach_hint.to_string(),
    };
    terminal
        .draw(|f| {
            let area = f.area();
            let (grid_area, _) = split_status(area);
            render_attach(state, grid_area, f.buffer_mut());
            render_status_line(
                area,
                f.buffer_mut(),
                &line,
                Style::default().add_modifier(Modifier::DIM),
            );
        })
        .map_err(|e| AppError::Render(e.to_string()))?;
    Ok(())
}

fn role_hint(role: Role) -> String {
    match role {
        Role::Controller => "you are the controller".to_string(),
        Role::Observer => "observing (read-only)".to_string(),
    }
}

fn exit_text(exit_code: Option<i32>) -> String {
    match exit_code {
        Some(c) => format!("session exited (code {c}) — read-only"),
        None => "session exited — read-only".to_string(),
    }
}

/// The detach reduction period is bounded by [`PREFIX_TIMEOUT`]; re-exported as a
/// module constant so the tests can reason about it without reaching into `input`.
#[allow(dead_code)]
const _PREFIX_TIMEOUT_IS: Duration = PREFIX_TIMEOUT;

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;

    #[test]
    fn split_status_reserves_the_bottom_row() {
        let (grid, status) = split_status(Rect::new(0, 0, 80, 24));
        assert_eq!(grid, Rect::new(0, 0, 80, 23));
        assert_eq!(status, Rect::new(0, 23, 80, 1));
    }

    #[test]
    fn split_status_degenerate_one_row_overlaps() {
        let (grid, status) = split_status(Rect::new(0, 0, 80, 1));
        assert_eq!(grid, status, "a 1-row terminal overlaps grid + status");
    }

    #[test]
    fn grid_size_subtracts_the_status_row() {
        let terminal = Terminal::new(TestBackend::new(100, 40)).unwrap();
        assert_eq!(grid_size(&terminal).unwrap(), (100, 39));
        // A 1-row terminal still yields a >= 1 grid height.
        let tiny = Terminal::new(TestBackend::new(10, 1)).unwrap();
        assert_eq!(grid_size(&tiny).unwrap(), (10, 1));
    }

    #[test]
    fn role_hint_and_exit_text_are_sensible() {
        assert_eq!(role_hint(Role::Controller), "you are the controller");
        assert_eq!(role_hint(Role::Observer), "observing (read-only)");
        assert_eq!(exit_text(Some(0)), "session exited (code 0) — read-only");
        assert_eq!(exit_text(None), "session exited — read-only");
    }

    // ---- end-to-end loop integration (TestBackend + a fake host, no TTY) -----

    mod e2e {
        use super::*;
        use crate::app::terminal::test_support::RecordingControl;
        use crate::attach::{AttachClient, AttachRequest};
        use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
        use crawmux_core::input::{InputEvent, KeyCode as CoreKeyCode, Modifiers};
        use crawmux_core::screen::ScreenSnapshot;
        use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
        use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
        use crawmux_proto::hello::{respond_to_hello, Hello, PeerRole, PRELUDE_LEN};
        use crawmux_proto::{ChannelId, CodecId};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use futures::{SinkExt, StreamExt};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        use tokio::net::UnixListener;
        use tokio_util::bytes::Bytes;
        use tokio_util::codec::Framed;

        const MAX_FRAME: usize = 1 << 20;

        fn snapshot(glyph: char, title: &str) -> ScreenSnapshot {
            ScreenSnapshot {
                cols: 4,
                rows: 2,
                cells: (0..8)
                    .map(|_| Cell {
                        glyph: glyph.to_string(),
                        ..Cell::blank()
                    })
                    .collect(),
                cursor: Cursor {
                    row: 0,
                    col: 0,
                    shape: CursorShape::Block,
                    visible: true,
                },
                default_fg: Rgb::new(200, 200, 200),
                default_bg: Rgb::new(0, 0, 0),
                cursor_color: Rgb::new(255, 255, 255),
                title: Some(title.to_string()),
                seq: 1,
            }
        }

        /// A fake Session Host that grants the requested role, sends an initial
        /// snapshot + a bell, then records every frame the viewer sends back until it
        /// detaches (or the connection closes).
        async fn fake_host(listener: UnixListener, recorded: Arc<Mutex<Vec<ViewerToHost>>>) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Host,
                0,
                None,
                &[ChannelId::ViewerHost],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();

            // First viewer frame is the Attach.
            let bytes = framed.next().await.unwrap().unwrap();
            let attach: ViewerToHost = decode_body(&bytes, hello.codec).unwrap();
            let granted = match attach {
                ViewerToHost::Attach { role, .. } => role,
                other => panic!("expected Attach, got {other:?}"),
            };
            for reply in [
                HostToViewer::Attached {
                    granted_role: granted,
                    reason: None,
                    cols: 4,
                    rows: 2,
                    seq: 0,
                },
                HostToViewer::Snapshot(snapshot('X', "my title")),
                HostToViewer::Bell,
            ] {
                let body = encode_body(&reply, hello.codec).unwrap();
                framed.send(Bytes::from(body)).await.unwrap();
            }
            // Record subsequent frames (the mandatory Resize, then the Detach).
            while let Some(Ok(bytes)) = framed.next().await {
                let msg: ViewerToHost = decode_body(&bytes, hello.codec).unwrap();
                let is_detach = matches!(msg, ViewerToHost::Detach);
                recorded.lock().unwrap().push(msg);
                if is_detach {
                    break;
                }
            }
        }

        fn ctrl_a() -> Event {
            Event::Key(KeyEvent::new(KeyCode::Char('a'), KeyModifiers::CONTROL))
        }
        fn plain(c: char) -> Event {
            Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))
        }

        #[tokio::test]
        async fn controller_grant_resizes_renders_bells_titles_then_detaches() {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("i.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            let recorded = Arc::new(Mutex::new(Vec::new()));
            let host = tokio::spawn(fake_host(listener, recorded.clone()));

            // Connect the viewer as a controller (the loop owns the live session).
            let mut client = AttachClient::connect(
                &sock,
                CodecId::Postcard,
                Duration::from_secs(2),
                MAX_FRAME,
                AttachRequest {
                    role: Role::Controller,
                    steal: false,
                    viewer_cols: 80,
                    viewer_rows: 24,
                },
            )
            .await
            .unwrap();

            // The loop sizes its own AttachState/DetachFsm from the terminal (20x6 →
            // grid 20x5) + the chord, so the test supplies only the terminal + chord.
            let mut terminal = Terminal::new(TestBackend::new(20, 6)).unwrap();
            let mut control = RecordingControl::default();

            // Feed the detach chord after the host's initial frames have been processed.
            let (tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
            let mut input = rx;
            let driver = async {
                tokio::time::sleep(Duration::from_millis(80)).await;
                tx.unbounded_send(Ok(ctrl_a())).unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                tx.unbounded_send(Ok(plain('d'))).unwrap();
                // Keep tx alive until the loop has detached.
                tokio::time::sleep(Duration::from_millis(200)).await;
                drop(tx);
            };

            let loop_fut = run_attach_session(
                &mut terminal,
                &mut input,
                &mut control,
                &mut client,
                "ctrl-a d",
                4096,
            );

            let (outcome, _) = tokio::join!(loop_fut, driver);
            assert_eq!(outcome.unwrap(), AttachReturn::Detached);
            let _ = host.await;

            // The grid rendered (the snapshot's 'X' glyph reached the TestBackend).
            let buf = terminal.backend().buffer();
            let top: String = (0..4).map(|x| buf[(x, 0)].symbol()).collect();
            assert_eq!(top, "XXXX", "the snapshot glyph rendered into the grid");

            // The bell rang and the §13-sanitized title was pushed.
            assert_eq!(control.bells, 1, "the host Bell rang the terminal");
            assert_eq!(
                control.titles,
                vec!["my title".to_string()],
                "the sanitized OSC title was pushed once"
            );

            // The host received the mandatory controller-grant Resize, then the Detach.
            let frames = recorded.lock().unwrap();
            assert!(
                frames
                    .iter()
                    .any(|f| matches!(f, ViewerToHost::Resize { cols: 20, rows: 5 })),
                "a controller grant sends an immediate Resize to the grid draw area: {frames:?}"
            );
            assert!(
                matches!(frames.last(), Some(ViewerToHost::Detach)),
                "the detach chord sent a clean Detach: {frames:?}"
            );
        }

        /// A fake host that grants control + sends an initial snapshot, then streams a
        /// `Bell` every 50ms (continuous output) while recording inbound frames; it
        /// stops on the first `Input` it receives (or a ~1.5s cap, so a regressed build
        /// cannot hang the test).
        async fn streaming_host(listener: UnixListener, recorded: Arc<Mutex<Vec<ViewerToHost>>>) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Host,
                0,
                None,
                &[ChannelId::ViewerHost],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
            let _ = framed.next().await.unwrap().unwrap(); // the Attach
            for reply in [
                HostToViewer::Attached {
                    granted_role: Role::Controller,
                    reason: None,
                    cols: 4,
                    rows: 2,
                    seq: 0,
                },
                HostToViewer::Snapshot(snapshot('X', "t")),
            ] {
                let body = encode_body(&reply, hello.codec).unwrap();
                framed.send(Bytes::from(body)).await.unwrap();
            }
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            let mut ticks = 0;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        ticks += 1;
                        if ticks > 30 {
                            break; // ~1.5s cap (well past PREFIX_TIMEOUT=600ms)
                        }
                        let bell = encode_body(&HostToViewer::Bell, hello.codec).unwrap();
                        let _ = framed.send(Bytes::from(bell)).await;
                    }
                    msg = framed.next() => match msg {
                        Some(Ok(bytes)) => {
                            let m: ViewerToHost = decode_body(&bytes, hello.codec).unwrap();
                            let is_input = matches!(m, ViewerToHost::Input { .. });
                            recorded.lock().unwrap().push(m);
                            if is_input {
                                break; // got the flushed prefix
                            }
                        }
                        _ => break,
                    },
                }
            }
        }

        #[tokio::test]
        async fn a_buffered_prefix_flushes_under_continuous_host_output() {
            // Regression for the prefix-flush deadline: a lone prefix key must pass
            // through to the host after PREFIX_TIMEOUT even while the host streams
            // frames (§6.3) — the deadline must be anchored at the buffering instant,
            // not re-anchored by every inbound frame.
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("i.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            let recorded = Arc::new(Mutex::new(Vec::new()));
            let host = tokio::spawn(streaming_host(listener, recorded.clone()));

            let mut client = AttachClient::connect(
                &sock,
                CodecId::Postcard,
                Duration::from_secs(2),
                MAX_FRAME,
                AttachRequest {
                    role: Role::Controller,
                    steal: false,
                    viewer_cols: 80,
                    viewer_rows: 24,
                },
            )
            .await
            .unwrap();

            let mut terminal = Terminal::new(TestBackend::new(20, 6)).unwrap();
            let mut control = RecordingControl::default();
            let (tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
            let mut input = rx;
            let driver = async {
                tokio::time::sleep(Duration::from_millis(60)).await;
                // The PREFIX only — no confirm key, so it must flush on the timeout.
                tx.unbounded_send(Ok(ctrl_a())).unwrap();
                // Keep the input stream open well past the flush (PREFIX_TIMEOUT=600ms).
                tokio::time::sleep(Duration::from_millis(1500)).await;
                drop(tx);
            };

            let loop_fut = run_attach_session(
                &mut terminal,
                &mut input,
                &mut control,
                &mut client,
                "ctrl-a d",
                4096,
            );
            let (outcome, _) = tokio::join!(loop_fut, driver);
            assert!(outcome.is_ok(), "loop returned an error: {outcome:?}");
            let _ = host.await;

            let frames = recorded.lock().unwrap();
            assert!(
                frames.iter().any(|f| matches!(
                    f,
                    ViewerToHost::Input { event: InputEvent::Key { code, mods, .. } }
                        if *code == CoreKeyCode::Char("a".into()) && mods.contains(Modifiers::CTRL)
                )),
                "the buffered Ctrl-a prefix must flush to the host after the timeout even \
                 under continuous output: {frames:?}"
            );
        }

        #[tokio::test]
        async fn a_host_finalize_returns_host_gone() {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("i.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            // A host that handshakes, reads the Attach, then drops (finalize + unlink).
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut prelude = [0u8; PRELUDE_LEN];
                stream.read_exact(&mut prelude).await.unwrap();
                let hello = Hello::decode(&prelude).unwrap();
                let ack = respond_to_hello(
                    &hello,
                    PeerRole::Host,
                    0,
                    None,
                    &[ChannelId::ViewerHost],
                    &[CodecId::Postcard, CodecId::JsonDebug],
                );
                let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
                framed
                    .send(Bytes::from(ack.encode().unwrap()))
                    .await
                    .unwrap();
                let _ = framed.next().await; // the Attach
                                             // Drop → clean EOF (host finalized).
            });

            let mut client = AttachClient::connect(
                &sock,
                CodecId::Postcard,
                Duration::from_secs(2),
                MAX_FRAME,
                AttachRequest {
                    role: Role::Observer,
                    steal: false,
                    viewer_cols: 80,
                    viewer_rows: 24,
                },
            )
            .await
            .unwrap();

            let mut terminal = Terminal::new(TestBackend::new(20, 6)).unwrap();
            let mut control = RecordingControl::default();
            let (_tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
            let mut input = rx;

            let outcome = run_attach_session(
                &mut terminal,
                &mut input,
                &mut control,
                &mut client,
                "ctrl-a d",
                4096,
            )
            .await
            .unwrap();
            assert_eq!(outcome, AttachReturn::HostGone);
        }
    }
}
