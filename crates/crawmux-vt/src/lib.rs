//! `crawmux-vt` — the `VtBackend` trait + backends: `libghostty-vt` (default,
//! feature-gated, M1), `alacritty_terminal`/`vt100` fallbacks, the side
//! mode-tracker, the neutral-grid snapshot/diff, and the device-query response
//! path (impl-guide §2; spec §7).
//!
//! P0: crate skeleton only.

// M0 de-risking harness: links + runs against the Zig-built libghostty-vt static
// lib (feature-gated; see the module). This is the G2-gate evidence.
#[cfg(feature = "ghostty-vt")]
mod m0_ghostty_smoke;
