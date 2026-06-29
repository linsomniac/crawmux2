//! The runnable entry points the `crawmux` binary (M7) calls: `crawmux ui` (the
//! dashboard, with attach-and-return) and `crawmux attach` / the `run` auto-attach
//! (a direct attach that exits on detach). Spec §6.3/§6.5/§11.2-§11.3.
//!
//! Each entry point owns the **prod harness** — the [`TerminalGuard`] (RAII restore),
//! a `ratatui::Terminal` over a `CrosstermBackend`, the async `EventStream`, and the
//! `crossterm` [`CrosstermControl`] — then hands a generic [`Terminal`]/input/control
//! to the entry-path-agnostic orchestration (`ui_loop` / `run_one_attach`). That
//! orchestration is what the integration tests exercise with a `TestBackend` + a
//! synthetic event stream + fake servers, so only the thin harness here needs a TTY.

#![cfg(unix)]

use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use crossterm::event::{Event, EventStream};
use futures::Stream;
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::Terminal;

use crawmux_core::config::Config;
use crawmux_core::wire::viewer_coord::ViewerToCoord;
use crawmux_core::wire::{AttachEndpoint, Role};
use crawmux_proto::CodecId;

use super::attach_loop::{grid_size, run_attach_session, AttachReturn};
use super::dashboard_loop::{run_dashboard, DashOutcome};
use super::dashboard_ui::DashboardUi;
use super::error::AppError;
use super::terminal::{CrosstermControl, TermControl, TerminalGuard};
use crate::attach::{validate_attach_endpoint, AttachClient, AttachRequest};
use crate::dashboard::{CoordClient, DashboardModel};
use crate::input::normalize::paste_chunk_budget;

/// The body codec the viewer uses on both channels — the production wire codec
/// (`JsonDebug` is a diagnostics-only alternative; both Coordinator + host accept
/// either, §9).
const CODEC: CodecId = CodecId::Postcard;

/// Wall-clock milliseconds since the Unix epoch, for the dashboard's relative-time
/// column. A pre-epoch clock (impossible in practice) floors to 0.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// `crawmux ui`: open the dashboard, attach on `Enter`/`S`, return to the dashboard on
/// detach, until the operator quits (§6.5). Connects the `VIEWER_COORD` channel to the
/// Coordinator at `$RT/coord.sock`.
pub async fn run_ui(config: &Config) -> Result<(), AppError> {
    let runtime_dir = config.resolve_runtime_dir();
    let coord_sock = runtime_dir.join("coord.sock");

    // Connect BEFORE taking over the terminal, so a connect failure surfaces as a
    // plain error on the normal screen rather than under the alt-screen guard.
    let mut client = CoordClient::connect(&coord_sock, CODEC, config.hello_deadline()).await?;
    client.send(&ViewerToCoord::Subscribe).await?;

    let _guard = TerminalGuard::enter().map_err(AppError::Io)?;
    let mut terminal = new_crossterm_terminal()?;
    let mut input = EventStream::new();
    let mut control = CrosstermControl::stdout();
    let mut model = DashboardModel::new(None);
    let mut ui = DashboardUi::new();

    // The guard restores the terminal on drop regardless of how the loop ends.
    ui_loop(
        &mut terminal,
        &mut input,
        &mut control,
        &mut client,
        &mut model,
        &mut ui,
        config,
    )
    .await
}

/// `crawmux attach <id>` / the `run` auto-attach: connect directly to one instance and
/// run the live session; detach (or a host finalize) exits the process (§6.3/§11.3).
/// `endpoint` is the `InstanceInfo.attach_endpoint` the CLI resolved via a Coordinator
/// `Query`; `steal` requests control from an existing controller.
pub async fn run_attach(
    config: &Config,
    endpoint: &AttachEndpoint,
    steal: bool,
) -> Result<(), AppError> {
    let _guard = TerminalGuard::enter().map_err(AppError::Io)?;
    let mut terminal = new_crossterm_terminal()?;
    let mut input = EventStream::new();
    let mut control = CrosstermControl::stdout();
    run_one_attach(
        &mut terminal,
        &mut input,
        &mut control,
        config,
        endpoint,
        steal,
    )
    .await
    .map(|_outcome| ()) // Detached or HostGone both exit the process
}

fn new_crossterm_terminal() -> Result<Terminal<CrosstermBackend<io::Stdout>>, AppError> {
    Terminal::new(CrosstermBackend::new(io::stdout())).map_err(|e| AppError::Render(e.to_string()))
}

/// The `ui` orchestration (generic — the integration tests drive it with a
/// `TestBackend`): dashboard → attach → back to the dashboard, until quit.
async fn ui_loop<B, S, C>(
    terminal: &mut Terminal<B>,
    input: &mut S,
    control: &mut C,
    client: &mut CoordClient,
    model: &mut DashboardModel,
    ui: &mut DashboardUi,
    config: &Config,
) -> Result<(), AppError>
where
    B: Backend,
    S: Stream<Item = io::Result<Event>> + Unpin,
    C: TermControl,
{
    loop {
        match run_dashboard(terminal, input, control, client, model, ui, &now_ms).await? {
            DashOutcome::Quit => return Ok(()),
            DashOutcome::Attach { key, steal } => {
                let Some(info) = model.get(&key) else {
                    ui.set_status("session no longer exists");
                    continue;
                };
                let endpoint = info.attach_endpoint.clone();

                // Pause the dashboard subscription while attached: the Coordinator must
                // not block writing deltas we are not reading (it would hit its
                // per-viewer write deadline and drop us). We re-subscribe on return for
                // a fresh snapshot. Stale pending edits are cleared (their Acks never
                // came / are now irrelevant).
                client.send(&ViewerToCoord::Unsubscribe).await?;
                model.set_self_key(Some(key.clone()));

                let attach_result =
                    run_one_attach(terminal, input, control, config, &endpoint, steal).await;

                model.set_self_key(None);
                model.clear_pending();
                client.send(&ViewerToCoord::Subscribe).await?;

                // A failed attach (bad path / refused / transport) is non-fatal for the
                // dashboard: surface it on the status line and stay in the `ui`.
                if let Err(e) = attach_result {
                    ui.set_status(format!("attach failed: {e}"));
                }
            }
        }
    }
}

/// Validate the endpoint (SEC-r7), connect the `VIEWER_HOST` channel requesting
/// control, and run the live-session loop. Shared by `run_attach` and the `ui` attach.
async fn run_one_attach<B, S, C>(
    terminal: &mut Terminal<B>,
    input: &mut S,
    control: &mut C,
    config: &Config,
    endpoint: &AttachEndpoint,
    steal: bool,
) -> Result<AttachReturn, AppError>
where
    B: Backend,
    S: Stream<Item = io::Result<Event>> + Unpin,
    C: TermControl,
{
    // SEC-r7: re-validate the Coordinator-supplied endpoint against the operator's own
    // already-validated runtime dir before connecting (§13).
    let runtime_dir = config.resolve_runtime_dir();
    let socket = validate_attach_endpoint(endpoint, &runtime_dir)?;
    let (cols, rows) = grid_size(terminal)?;
    let max_frame = config.derived_max_frame_bytes();

    let mut client = AttachClient::connect(
        &socket,
        CODEC,
        config.hello_deadline(),
        max_frame,
        AttachRequest {
            role: Role::Controller,
            steal,
            viewer_cols: cols,
            viewer_rows: rows,
        },
    )
    .await?;

    run_attach_session(
        terminal,
        input,
        control,
        &mut client,
        &config.keybindings.detach_chord,
        paste_chunk_budget(max_frame),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn now_ms_is_monotonic_nonzero() {
        // A sanity check that the clock helper returns a plausible epoch-ms value.
        let a = now_ms();
        assert!(a > 1_000_000_000_000, "epoch ms should be ~1.7e12, got {a}");
    }
}
