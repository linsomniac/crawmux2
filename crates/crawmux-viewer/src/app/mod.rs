//! The viewer **application layer** (spec §6.3, §6.5): the entry paths, the pure
//! interaction controllers, and (in a later slice) the `crossterm` event loops that
//! drive them.
//!
//! Split, like every other unit in this crate, into a **pure** core and a thin I/O
//! shell so the interaction logic is exhaustively unit-testable without a terminal:
//!
//! - [`dashboard_ui`] — the pure §6.5 dashboard interaction controller: the
//!   selection cursor, the detail toggle, the metadata-edit / kill-confirm modes,
//!   and the keymap that turns a `crossterm` key into a [`UiEffect`] the loop
//!   carries out (an attach, a metadata edit, a refresh, a quit, …).
//! - [`pan`] — the pure §6.4 observer-pan keymap (a normalized
//!   [`InputEvent`](crawmux_core::input::InputEvent) → a grid pan delta), applied
//!   only while the viewer is a read-only observer.
//!
//! The `crossterm` raw-mode/alt-screen RAII guard, the async dashboard/attach event
//! loops, and the runnable entry points the `crawmux` binary (M7) calls are layered
//! on top in the I/O slice.

pub mod dashboard_ui;
pub mod pan;

// The terminal guard + the async event loops + entry points speak over AF_UNIX
// sockets (the CoordClient / AttachClient transports) and drive a real `crossterm`
// terminal, so they are Unix-only — gated together with their re-exports.
#[cfg(unix)]
pub mod attach_loop;
#[cfg(unix)]
pub mod dashboard_loop;
#[cfg(unix)]
pub mod error;
#[cfg(unix)]
pub mod run;
#[cfg(unix)]
pub mod terminal;

#[cfg(unix)]
pub use attach_loop::{run_attach_session, AttachReturn};
#[cfg(unix)]
pub use dashboard_loop::{run_dashboard, DashOutcome};
pub use dashboard_ui::{DashboardUi, EditField, UiEffect};
#[cfg(unix)]
pub use error::AppError;
pub use pan::pan_delta;
#[cfg(unix)]
pub use run::{run_attach, run_ui};
#[cfg(unix)]
pub use terminal::{CrosstermControl, TermControl, TerminalGuard};

/// How the viewer was launched, which decides the **detach behavior** (§6.3/§6.5):
/// a viewer started via `crawmux run`/`crawmux attach` attaches directly and
/// **exits the process** on detach (the instance keeps running); a viewer started
/// via `crawmux ui` opens the dashboard first and **returns to it** on detach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryPath {
    /// `crawmux ui` — the dashboard is the home view; detach pops back to it.
    Ui,
    /// `crawmux attach <id>` — a direct attach; detach exits the viewer process.
    Attach,
    /// `crawmux run …` — spawn + auto-attach as controller; detach exits the viewer
    /// process (the detached session keeps running, §11.2).
    Run,
}

impl EntryPath {
    /// Whether a detach returns to the dashboard (`ui`) rather than exiting the
    /// process (`attach`/`run`) — the §6.5 "detach semantics differ by entry path".
    #[must_use]
    pub fn detach_returns_to_dashboard(self) -> bool {
        matches!(self, EntryPath::Ui)
    }
}
