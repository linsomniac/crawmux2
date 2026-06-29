//! The viewer application error type — the union of the terminal-I/O, transport, and
//! attach-path-validation failures the event loops + entry points can surface.

#![cfg(unix)]

use std::io;

use crate::attach::{AttachError, AttachPathError};
use crate::dashboard::CoordError;

/// A viewer app-layer failure.
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    /// Terminal setup / input-stream I/O failed.
    #[error("terminal I/O: {0}")]
    Io(#[source] io::Error),
    /// A `ratatui` draw / size query failed. Carried as a string because the backend's
    /// error type is generic (`io::Error` for the real `CrosstermBackend`,
    /// `Infallible` for the `TestBackend`), so it cannot be one concrete source type.
    #[error("terminal render: {0}")]
    Render(String),
    /// The `VIEWER_COORD` transport to the Coordinator failed.
    #[error(transparent)]
    Coord(#[from] CoordError),
    /// The `VIEWER_HOST` transport to a Session Host failed.
    #[error(transparent)]
    Attach(#[from] AttachError),
    /// The attach endpoint failed SEC-r7 re-validation (refused before connecting).
    #[error(transparent)]
    AttachPath(#[from] AttachPathError),
    /// The Coordinator closed the dashboard connection (a clean EOF) — the `ui` view
    /// cannot continue without it.
    #[error("the coordinator closed the connection")]
    CoordinatorClosed,
}
