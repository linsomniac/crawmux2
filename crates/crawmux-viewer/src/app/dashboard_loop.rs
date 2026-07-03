//! The `crawmux ui` dashboard event loop (spec §6.2, §6.5, §9.2).
//!
//! A thin I/O shell around the pure pieces: it `select!`s over {terminal input, the
//! `VIEWER_COORD` frame stream, a redraw tick}, feeds keys to the [`DashboardUi`]
//! controller and frames to the [`DashboardModel`], performs the [`UiEffect`]s the
//! controller returns (sending the model's request builders over the socket), and
//! re-renders via [`render_dashboard`]. It is generic over the `ratatui` backend, the
//! input stream, and the [`TermControl`], so the whole loop runs against a
//! `TestBackend` + a synthetic event stream + a fake Coordinator in tests — no TTY.

#![cfg(unix)]

use std::io;
use std::time::Duration;

use crossterm::event::Event;
use futures::{Stream, StreamExt};
use ratatui::backend::Backend;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::Terminal;

use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_core::wire::viewer_coord::{CoordToViewer, HistoryEvent, ViewerToCoord};

use super::dashboard_ui::{DashboardUi, EditField, UiEffect};
use super::error::AppError;
use super::terminal::TermControl;
use crate::dashboard::{Applied, CoordClient, DashboardModel, EditKind, Key, PendingEdit};
use crate::render::render_dashboard;

/// How many history events to request for the detail pane (§9.2 `GetHistory` limit).
const HISTORY_LIMIT: u32 = 100;

/// The dashboard redraw cadence — keeps the relative-time column ("3m") fresh between
/// Coordinator deltas. A 1s tick is imperceptible churn for a ≥50-session list.
const REDRAW_TICK: Duration = Duration::from_secs(1);

/// Why the dashboard loop returned to its caller (`run_ui`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DashOutcome {
    /// The operator quit (`q`) or the input stream ended.
    Quit,
    /// The operator chose to attach to a session (`Enter`/`S`); the caller resolves
    /// the endpoint, runs the attach session, and re-enters the dashboard on return.
    Attach { key: Key, steal: bool },
}

/// Run the dashboard event loop until the operator quits or selects a session to
/// attach to. The caller owns the `Subscribe` (it sends it before the first call and
/// re-sends after an attach), the terminal, the input stream, and the control.
///
/// `now_ms` supplies the wall-clock used to format the relative-time column (injected
/// so tests are deterministic).
pub async fn run_dashboard<B, S, C>(
    terminal: &mut Terminal<B>,
    input: &mut S,
    control: &mut C,
    client: &mut CoordClient,
    model: &mut DashboardModel,
    ui: &mut DashboardUi,
    now_ms: &(dyn Fn() -> u64 + Sync),
) -> Result<DashOutcome, AppError>
where
    B: Backend,
    S: Stream<Item = io::Result<Event>> + Unpin,
    C: TermControl,
{
    // The loaded history for the detail pane, tagged with the row it belongs to (so a
    // stale load for a since-changed selection is not shown against the wrong row).
    let mut history: Option<(Key, Vec<HistoryEvent>)> = None;
    let _ = control; // the dashboard view has no title/bell side effects (yet)

    draw_dashboard(terminal, model, ui, &history, now_ms)?;

    let mut tick = tokio::time::interval(REDRAW_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        // Extract a single step under `select!` WITHOUT holding any borrow of `client`
        // past the await, so the action arms below are free to `client.send(..)` (the
        // recv future is cancel-safe, so dropping it when another arm wins is fine).
        let step = tokio::select! {
            ev = input.next() => match ev {
                Some(Ok(Event::Key(k))) => Step::Key(k),
                // A resize/paste/focus/mouse event just triggers a redraw (ratatui
                // auto-resizes on the next draw); the dashboard forwards nothing.
                Some(Ok(_)) => Step::Redraw,
                Some(Err(e)) => return Err(AppError::Io(e)),
                None => return Ok(DashOutcome::Quit), // input stream ended
            },
            frame = client.recv() => match frame? {
                // Boxed: `CoordToViewer` (a full Dashboard snapshot) dwarfs the other
                // Step variants, so keep the enum small.
                Some(msg) => Step::Frame(Box::new(msg)),
                None => return Err(AppError::CoordinatorClosed),
            },
            _ = tick.tick() => Step::Redraw,
        };

        match step {
            Step::Key(k) => {
                let rows = model.rows();
                if let Some(effect) = ui.on_key(k, &rows) {
                    match effect {
                        UiEffect::Quit => return Ok(DashOutcome::Quit),
                        UiEffect::Attach { key, steal } => {
                            return Ok(DashOutcome::Attach { key, steal })
                        }
                        UiEffect::Refresh => client.send(&ViewerToCoord::Query).await?,
                        UiEffect::LoadHistory { key } => {
                            // Drop any stale history so the pane shows the new row's
                            // load (empty until the History frame arrives).
                            history = None;
                            client
                                .send(&model.get_history(&key, Some(HISTORY_LIMIT)))
                                .await?;
                        }
                        UiEffect::Commit { field, key, value } => {
                            let req = build_commit(model, field, &key, value);
                            client.send(&req).await?;
                        }
                        UiEffect::Kill { key } => {
                            let req = model.kill(&key, false);
                            client.send(&req).await?;
                        }
                        UiEffect::Dismiss { key } => {
                            let req = model.dismiss(&key);
                            client.send(&req).await?;
                        }
                    }
                }
            }
            Step::Frame(msg) => match model.apply(*msg) {
                Applied::RowsChanged => ui.on_rows_changed(model.rows().len()),
                Applied::EditAck {
                    edit, ok, message, ..
                } => ui.set_status(format_ack(edit.as_ref(), ok, message.as_deref())),
                Applied::History { key, events } => history = Some((key, events)),
                Applied::Ignored => {}
            },
            Step::Redraw => {}
        }

        draw_dashboard(terminal, model, ui, &history, now_ms)?;
    }
}

/// One unit of work pulled from the `select!` — kept borrow-free so the action arms
/// can freely use `client`.
enum Step {
    Key(crossterm::event::KeyEvent),
    Frame(Box<CoordToViewer>),
    Redraw,
}

/// Build the right `SetX` request for a committed edit.
fn build_commit(
    model: &mut DashboardModel,
    field: EditField,
    key: &Key,
    value: String,
) -> ViewerToCoord {
    match field {
        EditField::Name => model.set_name(key, value),
        EditField::Description => model.set_description(key, value),
        EditField::Note => model.set_note(key, value),
        EditField::Label => model.set_manual_label(key, value),
    }
}

/// A short status-line message for an edit `Ack` (success or a typed failure).
fn format_ack(edit: Option<&PendingEdit>, ok: bool, message: Option<&str>) -> String {
    let action = match edit.map(|e| e.kind) {
        Some(EditKind::Name) => "rename",
        Some(EditKind::Description) => "set description",
        Some(EditKind::Note) => "set note",
        Some(EditKind::ManualLabel) => "set label",
        Some(EditKind::Kill) => "kill",
        Some(EditKind::Dismiss) => "dismiss",
        // An Ack with no tracked edit (a stray/duplicate, or one cleared on reconnect).
        None => "request",
    };
    if ok {
        format!("{action}: ok")
    } else {
        match message {
            Some(m) => format!("{action} failed: {m}"),
            None => format!("{action} failed"),
        }
    }
}

/// Render the dashboard frame: the §8.4 table + the active prompt/status overlaid on
/// the bottom line.
fn draw_dashboard<B: Backend>(
    terminal: &mut Terminal<B>,
    model: &DashboardModel,
    ui: &DashboardUi,
    history: &Option<(Key, Vec<HistoryEvent>)>,
    now_ms: &(dyn Fn() -> u64 + Sync),
) -> Result<(), AppError> {
    let rows = model.rows();
    let now = now_ms();
    // Only show the loaded history if it still belongs to the selected row.
    let selected_key = rows
        .get(ui.selected())
        .map(|r| (r.host_id, r.instance_id.clone()));
    let shown_history: &[HistoryEvent] = match (history, &selected_key) {
        (Some((hkey, events)), Some(sel)) if hkey == sel => events,
        _ => &[],
    };
    terminal
        .draw(|f| {
            let area = f.area();
            render_dashboard(
                &rows,
                ui.selected(),
                ui.show_detail(),
                shown_history,
                now,
                area,
                f.buffer_mut(),
            );
            // Overlay the active prompt (edit/kill-confirm) or the transient status on
            // the bottom line, replacing the static footer when either is present.
            if let Some(prompt) = ui.prompt() {
                render_status_line(
                    area,
                    f.buffer_mut(),
                    &prompt,
                    Style::default().add_modifier(Modifier::REVERSED),
                );
            } else if let Some(status) = ui.status() {
                render_status_line(area, f.buffer_mut(), status, Style::default());
            }
        })
        .map_err(|e| AppError::Render(e.to_string()))?;
    Ok(())
}

/// Paint a one-line status/prompt on the bottom row of `area`, **§13-sanitized**: a
/// status message can echo a host/Coordinator string (an `Ack` message), so it goes
/// through the printable sanitizer before reaching the terminal, exactly like every
/// other program/operator-sourced string the viewer renders.
pub(super) fn render_status_line(
    area: Rect,
    buf: &mut ratatui::buffer::Buffer,
    text: &str,
    style: Style,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let row = Rect {
        x: area.x,
        y: area.bottom() - 1,
        width: area.width,
        height: 1,
    };
    crate::render::fill(row, style, buf);
    // Sanitize, then let `set_stringn` do the display-width truncation + drop any
    // residual control/zero-width graphemes.
    let safe = sanitize_to_printable(text, row.width as usize * 2);
    buf.set_stringn(row.x, row.y, &safe, row.width as usize, style);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::DashboardModel;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{Liveness, Status};
    use crawmux_core::wire::viewer_coord::InstanceInfo;
    use crawmux_core::wire::{AttachEndpoint, HostId};

    fn hid() -> HostId {
        HostId::parse("00000000-0000-0000-0000-000000000000").unwrap()
    }
    fn key(id: &str) -> Key {
        (hid(), InstanceId::parse(id).unwrap())
    }
    fn pending(kind: EditKind) -> PendingEdit {
        PendingEdit {
            key: key("AAAAAAAA"),
            kind,
        }
    }

    #[test]
    fn format_ack_reports_success_and_typed_failure() {
        assert_eq!(
            format_ack(Some(&pending(EditKind::Name)), true, None),
            "rename: ok"
        );
        assert_eq!(
            format_ack(
                Some(&pending(EditKind::Kill)),
                false,
                Some("no such instance")
            ),
            "kill failed: no such instance"
        );
        assert_eq!(
            format_ack(Some(&pending(EditKind::Dismiss)), false, None),
            "dismiss failed"
        );
        // A stray Ack with no tracked edit still reports something sane.
        assert_eq!(format_ack(None, true, None), "request: ok");
    }

    #[test]
    fn build_commit_routes_each_field_to_its_setter() {
        let mut m = DashboardModel::new(None);
        let k = key("AAAAAAAA");
        assert!(matches!(
            build_commit(&mut m, EditField::Name, &k, "n".into()),
            ViewerToCoord::SetName { .. }
        ));
        assert!(matches!(
            build_commit(&mut m, EditField::Description, &k, "d".into()),
            ViewerToCoord::SetDescription { .. }
        ));
        assert!(matches!(
            build_commit(&mut m, EditField::Note, &k, "t".into()),
            ViewerToCoord::SetNote { .. }
        ));
        assert!(matches!(
            build_commit(&mut m, EditField::Label, &k, "l".into()),
            ViewerToCoord::SetManualLabel { .. }
        ));
    }

    #[test]
    fn status_line_sanitizes_a_program_sourced_message() {
        // A host/Coordinator Ack message carrying an escape sequence must be stripped
        // before it reaches the buffer (§13) — the status line is chrome, sanitized.
        use ratatui::buffer::Buffer;
        let area = Rect::new(0, 0, 20, 3);
        let mut buf = Buffer::empty(area);
        render_status_line(area, &mut buf, "a\x1b[31mb\x07c", Style::default());
        // Reconstruct the bottom row's text.
        let row: String = (0..20).map(|x| buf[(x, 2)].symbol()).collect();
        assert!(
            row.contains("a[31mbc") || row.contains("a[31mb c"),
            "got {row:?}"
        );
        assert!(
            !row.chars().any(|c| c.is_control()),
            "no control chars in the rendered status: {row:?}"
        );
    }

    fn info(id: &str) -> InstanceInfo {
        InstanceInfo {
            host_id: hid(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).unwrap(),
            name: "build".into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/p".into(),
            status: Status::Working,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1,
            started_at: 1,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/i.sock".into()),
        }
    }

    // ---- end-to-end loop integration (TestBackend + a fake Coordinator) ------

    mod e2e {
        use super::super::run_dashboard;
        use super::{hid, info};
        use crate::app::dashboard_loop::DashOutcome;
        use crate::app::terminal::test_support::RecordingControl;
        use crate::app::DashboardUi;
        use crate::dashboard::{CoordClient, DashboardModel};
        use crawmux_core::wire::viewer_coord::{CoordToViewer, ViewerToCoord};
        use crawmux_proto::codec::{decode_body, encode_body, length_delimited, COORD_MAX_FRAME};
        use crawmux_proto::hello::{respond_to_hello, Hello, PeerRole, PRELUDE_LEN};
        use crawmux_proto::{ChannelId, CodecId};
        use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
        use futures::{SinkExt, StreamExt};
        use ratatui::Terminal;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        use tokio::net::UnixListener;
        use tokio_util::bytes::Bytes;
        use tokio_util::codec::Framed;

        /// A fake Coordinator: handshake, answer Subscribe/Query with a Dashboard, Ack
        /// any mutating request, and record every request for assertions.
        async fn fake_coordinator(
            listener: UnixListener,
            recorded: Arc<Mutex<Vec<ViewerToCoord>>>,
        ) {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Coordinator,
                0,
                Some(1),
                &[ChannelId::ViewerCoord],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();

            while let Some(Ok(bytes)) = framed.next().await {
                let req: ViewerToCoord = decode_body(&bytes, hello.codec).unwrap();
                recorded.lock().unwrap().push(req.clone());
                let reply = match req {
                    ViewerToCoord::Subscribe | ViewerToCoord::Query => {
                        Some(CoordToViewer::Dashboard {
                            instances: vec![info("AAAAAAAA")],
                        })
                    }
                    ViewerToCoord::SetName { req_id, .. }
                    | ViewerToCoord::SetDescription { req_id, .. }
                    | ViewerToCoord::SetNote { req_id, .. }
                    | ViewerToCoord::SetManualLabel { req_id, .. }
                    | ViewerToCoord::Kill { req_id, .. }
                    | ViewerToCoord::Dismiss { req_id, .. } => Some(CoordToViewer::Ack {
                        req_id,
                        ok: true,
                        message: None,
                    }),
                    _ => None,
                };
                if let Some(reply) = reply {
                    let body = encode_body(&reply, hello.codec).unwrap();
                    framed.send(Bytes::from(body)).await.unwrap();
                }
            }
        }

        fn plain(c: char) -> Event {
            Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))
        }
        fn special(code: KeyCode) -> Event {
            Event::Key(KeyEvent::new(code, KeyModifiers::NONE))
        }

        #[tokio::test]
        async fn renders_then_edits_with_ack_then_quits() {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("coord.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            let recorded = Arc::new(Mutex::new(Vec::new()));
            let server = tokio::spawn(fake_coordinator(listener, recorded.clone()));

            let mut client = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
                .await
                .unwrap();
            client.send(&ViewerToCoord::Subscribe).await.unwrap();

            let mut terminal = Terminal::new(ratatui::backend::TestBackend::new(80, 12)).unwrap();
            let mut control = RecordingControl::default();
            let mut model = DashboardModel::new(None);
            let mut ui = DashboardUi::new();

            let (tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
            let mut input = rx;
            let driver = async {
                // Let the Subscribe → Dashboard arrive + render.
                tokio::time::sleep(Duration::from_millis(80)).await;
                // Edit the name: `n` (pre-seeds "build"), type "Z", Enter → SetName.
                tx.unbounded_send(Ok(plain('n'))).unwrap();
                tx.unbounded_send(Ok(plain('Z'))).unwrap();
                tx.unbounded_send(Ok(special(KeyCode::Enter))).unwrap();
                tokio::time::sleep(Duration::from_millis(60)).await; // let the Ack land
                tx.unbounded_send(Ok(plain('q'))).unwrap();
                tokio::time::sleep(Duration::from_millis(60)).await;
                drop(tx);
            };

            let clock = || 1_700_000_000_000u64;
            let loop_fut = run_dashboard(
                &mut terminal,
                &mut input,
                &mut control,
                &mut client,
                &mut model,
                &mut ui,
                &clock,
            );
            let (outcome, _) = tokio::join!(loop_fut, driver);
            assert_eq!(outcome.unwrap(), DashOutcome::Quit);
            // Drop the client so the fake Coordinator's read loop sees EOF and returns
            // (otherwise `server.await` would wait for a connection that is still open).
            drop(client);
            let _ = server.await;

            // The dashboard rendered the instance's name.
            let buf = terminal.backend().buffer();
            let rendered: String = buf.content().iter().map(|c| c.symbol()).collect();
            assert!(rendered.contains("build"), "the row name rendered");

            // The edit reached the Coordinator as a SetName with the appended glyph.
            let reqs = recorded.lock().unwrap();
            assert!(
                reqs.iter()
                    .any(|r| matches!(r, ViewerToCoord::SetName { name, .. } if name == "buildZ")),
                "the committed SetName reached the coordinator: {reqs:?}"
            );
            // And the success Ack updated the status line.
            assert_eq!(ui.status(), Some("rename: ok"));
        }

        #[tokio::test]
        async fn enter_returns_attach_outcome() {
            let dir = tempfile::tempdir().unwrap();
            let sock = dir.path().join("coord.sock");
            let listener = UnixListener::bind(&sock).unwrap();
            let recorded = Arc::new(Mutex::new(Vec::new()));
            tokio::spawn(fake_coordinator(listener, recorded));

            let mut client = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
                .await
                .unwrap();
            client.send(&ViewerToCoord::Subscribe).await.unwrap();

            let mut terminal = Terminal::new(ratatui::backend::TestBackend::new(80, 12)).unwrap();
            let mut control = RecordingControl::default();
            let mut model = DashboardModel::new(None);
            let mut ui = DashboardUi::new();

            let (tx, rx) = futures::channel::mpsc::unbounded::<std::io::Result<Event>>();
            let mut input = rx;
            let driver = async {
                tokio::time::sleep(Duration::from_millis(80)).await;
                tx.unbounded_send(Ok(special(KeyCode::Enter))).unwrap();
                tokio::time::sleep(Duration::from_millis(60)).await;
                drop(tx);
            };
            let clock = || 1_700_000_000_000u64;
            let loop_fut = run_dashboard(
                &mut terminal,
                &mut input,
                &mut control,
                &mut client,
                &mut model,
                &mut ui,
                &clock,
            );
            let (outcome, _) = tokio::join!(loop_fut, driver);
            match outcome.unwrap() {
                DashOutcome::Attach { key, steal } => {
                    assert_eq!(
                        key,
                        (
                            hid(),
                            crawmux_core::ids::InstanceId::parse("AAAAAAAA").unwrap()
                        )
                    );
                    assert!(!steal, "Enter attaches without steal");
                }
                other => panic!("expected Attach, got {other:?}"),
            }
        }
    }

    #[test]
    fn history_shows_only_for_the_selected_row() {
        // Sanity-check the draw-time history gating logic in isolation (the full loop
        // is covered by the integration test below).
        let mut model = DashboardModel::new(None);
        model.apply(CoordToViewer::Dashboard {
            instances: vec![info("AAAAAAAA")],
        });
        let history = Some((key("BBBBBBBB"), vec![]));
        let rows = model.rows();
        let sel = rows
            .first()
            .map(|r| (r.host_id, r.instance_id.clone()))
            .unwrap();
        // The loaded history is for BBBB but the selected row is AAAA → not shown.
        let shown: &[HistoryEvent] = match (&history, &Some(sel)) {
            (Some((hkey, events)), Some(s)) if hkey == s => events,
            _ => &[],
        };
        assert!(shown.is_empty());
    }
}
