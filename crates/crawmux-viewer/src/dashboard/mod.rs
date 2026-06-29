//! The DashboardClient (spec §6.2, §6.5, §8.4, §9.2): the `crawmux ui` view.
//!
//! [`model`] is the pure, render-agnostic core — the §8.4 attention ranking, the
//! §6.2 row projection, and the §13 sanitization. The socket-driven controller
//! (Subscribe / apply deltas / metadata edits + `Ack` / `GetHistory`) and the
//! `ratatui` rendering are layered on top in later units.

pub mod model;

pub use model::{attention_tier, project_rows, sort_rows, RankKey, RenderRow, Sanitized};
