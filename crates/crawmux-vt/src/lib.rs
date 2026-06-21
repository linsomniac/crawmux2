//! `crawmux-vt` — the `VtBackend` trait + backends: `libghostty-vt` (default,
//! feature-gated, M1), `alacritty_terminal`/`vt100` fallbacks, the side
//! mode-tracker, the neutral-grid snapshot/diff, and the device-query response
//! path (impl-guide §2; spec §7).
//!
//! M1: the [`VtBackend`] trait + the backend-independent neutral-grid
//! diff/apply + the [`ModeFlags`] the InputEncoder consumes. Concrete backends
//! (`libghostty-vt`, `alacritty_terminal`, `vt100`) and the side mode-tracker
//! land in subsequent M1 units.

pub mod alacritty_backend;
pub mod backend;
pub mod mode;
pub mod mode_tracker;
pub mod neutral;
pub mod palette;
pub mod vt100_backend;

pub use alacritty_backend::AlacrittyBackend;
pub use backend::VtBackend;
pub use mode::ModeFlags;
pub use mode_tracker::ModeTracker;
pub use vt100_backend::Vt100Backend;

// The libghostty-vt backend (runtime default, feature-gated behind the Zig build).
#[cfg(feature = "ghostty-vt")]
pub mod ghostty_backend;
#[cfg(feature = "ghostty-vt")]
pub use ghostty_backend::GhosttyBackend;

// M0 de-risking harness: links + runs against the Zig-built libghostty-vt static
// lib (feature-gated; see the module). This is the G2-gate evidence.
#[cfg(feature = "ghostty-vt")]
mod m0_ghostty_smoke;
