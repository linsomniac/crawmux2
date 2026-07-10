//! The [`VtBackend`] trait (spec §7.1, D5): the internal abstraction over the
//! terminal/VT engine. v1's runtime default is `libghostty-vt` (D29); the trait
//! retains `alacritty_terminal`/`vt100` as fallback/test backends so an upstream
//! break can't fully block work and CI can cross-check fidelity.

use crawmux_core::screen::{ScreenDelta, ScreenSnapshot};

use crate::mode::ModeFlags;
use crate::neutral;

/// The terminal engine behind a session host's grid (§7.1).
///
/// One instance owns the authoritative grid for one session: the host feeds it
/// the program's PTY output, writes any response bytes back to the PTY master,
/// and serves [`ScreenSnapshot`]s / [`ScreenDelta`]s to viewers.
pub trait VtBackend {
    /// Feed program output bytes into the parser, returning any **response bytes**
    /// the engine generates for device-query sequences (DA/DSR/cursor-position
    /// report, …). The host writes these back to the PTY master so a querying TUI
    /// does not hang (§7.1). `libghostty-vt` surfaces them via `on_pty_write`,
    /// `alacritty_terminal` via `PtyWrite` events; `vt100` (test-only) has no
    /// response API and returns an empty `Vec` (a host-side responder fills in).
    fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8>;

    /// Resize the authoritative grid to `cols`×`rows`. The caller clamps to the
    /// configured caps (§7.3) before calling.
    fn resize(&mut self, cols: u16, rows: u16);

    /// A full neutral-model snapshot of the current grid (§7.3/§7.4). Takes
    /// `&mut self` because a backend may update internal render state to read the
    /// grid (e.g. `libghostty-vt`'s render-state path resolves palette→RGB and the
    /// effective default colors).
    ///
    /// The `seq` here is the engine's internal change counter — a **placeholder**.
    /// The per-connection monotonic `seq` (§7.4) is owned by the ViewerHub's
    /// per-viewer send loop, which re-stamps it before the frame goes on the wire;
    /// do not treat this value as a viewer-facing sequence.
    fn snapshot(&mut self) -> ScreenSnapshot;

    /// The current terminal mode flags for the InputEncoder (§7.1). Where the
    /// engine cannot surface a flag, the host's side mode-tracker supplies it.
    fn mode_flags(&self) -> ModeFlags;

    /// The count of terminal bells (`BEL` rings, §9.3) observed so far —
    /// session-monotonic, the source for the host's `ScreenState::bell`. Real
    /// backends delegate to their side [`ModeTracker`](crate::ModeTracker) (a
    /// backend-neutral `execute(0x07)` count that excludes OSC-terminator/DCS
    /// `BEL`s); the default `0` is for test/stub backends that do not track it.
    fn bells(&self) -> u64 {
        0
    }

    /// Produce a [`ScreenDelta`] from `baseline` (a viewer's last-acked snapshot)
    /// to the engine's current grid.
    ///
    /// The default is a correct, backend-independent full row-by-row diff
    /// ([`neutral::full_diff`]). Backends with render-state dirty-row tracking
    /// (`libghostty-vt`, §7.2(d)) **override** this to scan only dirty rows, and
    /// must verify any derived `Scroll` op against the actual diff (§7.4). An
    /// overriding backend owns the dirty-window lifetime policy — with multiple
    /// viewers at different baselines it cannot clear engine dirty state per call;
    /// it tracks a rolling dirty union above the engine and diffs each viewer's
    /// own baseline within it (the dirty rows are an accelerator, not the source
    /// of truth — the per-viewer baseline diff is, §7.4).
    ///
    /// `baseline` must have the same `cols`×`rows` as the current grid — a resize
    /// is a fresh [`ScreenSnapshot`], never a delta (§7.4). Callers route via
    /// [`neutral::frame_for`], which never diffs across a dimension change.
    fn diff(&mut self, baseline: &ScreenSnapshot) -> ScreenDelta {
        neutral::full_diff(baseline, &self.snapshot())
    }
}
