//! The DashboardClient (spec §6.2, §6.5, §8.4, §9.2): the `crawmux ui` view.
//!
//! [`model`] is the pure, render-agnostic core — the §8.4 attention ranking, the
//! §6.2 row projection, and the §13 sanitization. The socket-driven controller
//! (Subscribe / apply deltas / metadata edits + `Ack` / `GetHistory`) and the
//! `ratatui` rendering are layered on top in later units.

// The socket transport uses tokio's `UnixStream`, so it is Unix-only (the whole
// crawmux runtime is). Gate the module + its re-exports together so the crate
// still type-checks on a non-Unix target (where `client` would be empty).
#[cfg(unix)]
pub mod client;
pub mod model;
pub mod state;

#[cfg(unix)]
pub use client::{CoordClient, CoordError};
pub use model::{attention_tier, project_rows, sort_rows, RankKey, RenderRow, Sanitized};
pub use state::{Applied, DashboardModel, EditKind, Key, PendingEdit};
