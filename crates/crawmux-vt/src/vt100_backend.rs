//! The `vt100` [`VtBackend`] — a minimal **test-only** backend (spec §7.1/§7.2).
//! `vt100` has no device-query response API (`Parser::process` returns `()`), so
//! `feed_bytes` returns an empty `Vec` — it is never used where a querying TUI
//! must run, only in unit tests and as a cross-check. Modes come from the side
//! [`ModeTracker`]; OSC 10/11/12 default-color tracking is not modeled (the
//! built-in defaults are used), so this backend is not for color-fidelity goldens.

use crawmux_core::grid::{cap_glyph, Cell, CellAttrs, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::screen::{cap_title, ScreenSnapshot};

use crate::backend::VtBackend;
use crate::mode::ModeFlags;
use crate::mode_tracker::ModeTracker;
use crate::palette;

/// A session grid backed by the pure-Rust `vt100` parser.
pub struct Vt100Backend {
    parser: vt100::Parser,
    modes: ModeTracker,
    seq: u64,
    /// Per-cell glyph byte cap (the config's `max_glyph_bytes`), applied when
    /// building a snapshot so the wire bound (§7.3/§7.4) is enforced uniformly.
    max_glyph_bytes: usize,
}

impl Vt100Backend {
    /// Create a backend for a `cols`×`rows` grid. `max_glyph_bytes` is the config's
    /// per-cell glyph byte cap (`config.max_glyph_bytes`), which the snapshot
    /// applies to every cell glyph so the per-frame budget holds (§7.3/§7.4).
    #[must_use]
    pub fn new(cols: u16, rows: u16, max_glyph_bytes: usize) -> Self {
        Self {
            parser: vt100::Parser::new(rows, cols, 0),
            modes: ModeTracker::new(),
            seq: 0,
            max_glyph_bytes,
        }
    }
}

impl VtBackend for Vt100Backend {
    fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.parser.process(bytes);
        self.modes.feed(bytes);
        self.seq += 1;
        // `vt100` has no response API; a host-side query responder (built from the
        // mode-tracker) supplies device-query replies where needed (§7.1).
        Vec::new()
    }

    fn resize(&mut self, cols: u16, rows: u16) {
        self.parser.screen_mut().set_size(rows, cols);
        self.seq += 1;
    }

    fn mode_flags(&self) -> ModeFlags {
        self.modes.flags()
    }

    fn bells(&self) -> u64 {
        self.modes.bells()
    }

    fn snapshot(&mut self) -> ScreenSnapshot {
        let screen = self.parser.screen();
        let (rows, cols) = screen.size();
        let mut cells = Vec::with_capacity(cols as usize * rows as usize);
        for row in 0..rows {
            for col in 0..cols {
                cells.push(
                    screen
                        .cell(row, col)
                        .map_or_else(Cell::blank, |c| map_cell(c, self.max_glyph_bytes)),
                );
            }
        }
        let (crow, ccol) = screen.cursor_position();
        let cursor = Cursor {
            row: crow,
            col: ccol,
            shape: CursorShape::Block, // vt100 does not expose DECSCUSR shape
            visible: !screen.hide_cursor(),
        };
        ScreenSnapshot {
            cols,
            rows,
            cells,
            cursor,
            // vt100 does not track OSC 10/11/12 — use the host built-in defaults.
            default_fg: palette::DEFAULT_FG,
            default_bg: palette::DEFAULT_BG,
            cursor_color: palette::DEFAULT_CURSOR,
            // vt100 does not expose the window title; route through the shared cap
            // anyway so the wire bound (§7.3/§7.4) is enforced uniformly across all
            // backends (and stays correct should vt100 ever surface a title).
            title: cap_title(None),
            seq: self.seq,
        }
    }
}

fn map_cell(cell: &vt100::Cell, max_glyph_bytes: usize) -> Cell {
    let width = if cell.is_wide() {
        CellWidth::Wide
    } else if cell.is_wide_continuation() {
        CellWidth::Continuation
    } else {
        CellWidth::Single
    };
    let glyph = if width == CellWidth::Continuation {
        String::new()
    } else {
        // Cap the grapheme to the wire bound (§7.3/§7.4) before it enters a cell.
        cap_glyph(
            crate::neutral::normalize_glyph(cell.contents().to_string()),
            max_glyph_bytes,
        )
    };
    let mut attrs = CellAttrs::empty();
    attrs.set(CellAttrs::BOLD, cell.bold());
    attrs.set(CellAttrs::DIM, cell.dim());
    attrs.set(CellAttrs::ITALIC, cell.italic());
    attrs.set(CellAttrs::UNDERLINE, cell.underline());
    attrs.set(CellAttrs::INVERSE, cell.inverse());
    Cell {
        glyph,
        fg: color(cell.fgcolor()),
        bg: color(cell.bgcolor()),
        attrs,
        width,
    }
}

/// Map a `vt100` color (default / palette index / RGB) to a neutral [`Color`],
/// resolving palette indices to concrete RGB (§7.3).
fn color(c: vt100::Color) -> Color {
    match c {
        vt100::Color::Default => Color::Default,
        vt100::Color::Idx(i) => Color::Rgb(palette::xterm_256(i)),
        vt100::Color::Rgb(r, g, b) => Color::Rgb(Rgb::new(r, g, b)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mode::{MouseEncoding, MouseTracking};

    #[test]
    fn writes_text_and_snapshots_neutral_cells() {
        let mut b = Vt100Backend::new(20, 3, 64);
        assert!(b.feed_bytes(b"Hi").is_empty(), "vt100 has no response API");
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (20, 3));
        assert_eq!(snap.cells.len(), 60);
        assert_eq!(snap.cells[0].glyph, "H");
        assert_eq!(snap.cells[1].glyph, "i");
        assert_eq!((snap.cursor.row, snap.cursor.col), (0, 2));
    }

    #[test]
    fn sgr_bold_and_indexed_color_resolves_to_rgb() {
        let mut b = Vt100Backend::new(20, 1, 64);
        // bold + fg index 196 (pure red in the cube), then 'X'.
        b.feed_bytes(b"\x1b[1;38;5;196mX\x1b[0m");
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "X");
        assert!(snap.cells[0].attrs.contains(CellAttrs::BOLD));
        assert_eq!(snap.cells[0].fg, Color::Rgb(Rgb::new(255, 0, 0)));
    }

    #[test]
    fn wide_glyph_is_lead_plus_continuation() {
        let mut b = Vt100Backend::new(20, 1, 64);
        b.feed_bytes("世".as_bytes());
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].width, CellWidth::Wide);
        assert_eq!(snap.cells[0].glyph, "世");
        assert_eq!(snap.cells[1].width, CellWidth::Continuation);
        assert_eq!(snap.cells[1].glyph, "");
    }

    #[test]
    fn mode_flags_track_output() {
        let mut b = Vt100Backend::new(20, 1, 64);
        b.feed_bytes(b"\x1b[?1006h\x1b[?1000h");
        let f = b.mode_flags();
        assert_eq!(f.mouse_encoding, MouseEncoding::Sgr);
        assert_eq!(f.mouse_tracking, MouseTracking::Normal);
    }

    #[test]
    fn resize_changes_dims() {
        let mut b = Vt100Backend::new(20, 3, 64);
        b.resize(10, 5);
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (10, 5));
        assert_eq!(snap.cells.len(), 50);
    }

    #[test]
    fn diff_default_round_trips() {
        // The trait's default diff() over two vt100 snapshots must round-trip.
        use crate::neutral::{apply_delta, frame_for, Frame};
        let mut b = Vt100Backend::new(10, 2, 64);
        b.feed_bytes(b"ab");
        let base = b.snapshot();
        b.feed_bytes(b"\r\ncd");
        let cur = b.snapshot();
        match frame_for(&base, &cur) {
            Frame::Delta(d) => {
                let mut recon = base.clone();
                apply_delta(&mut recon, &d);
                assert_eq!(recon, cur);
            }
            Frame::Snapshot(_) => panic!("same dims must be a delta"),
        }
    }
}
