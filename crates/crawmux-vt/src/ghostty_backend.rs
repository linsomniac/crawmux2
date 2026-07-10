//! The `libghostty-vt` [`VtBackend`] (spec §7.2, D29) — v1's runtime default,
//! feature-gated behind `ghostty-vt` (the Zig/Ghostty build). Consumes the
//! M0-audited C-ABI symbols (grid read, device-query `on_pty_write`, render-state)
//! and maps libghostty's grid into the backend-neutral model (§7.3).
//!
//! Mode flags are supplied by the side [`ModeTracker`] fed the same output bytes
//! (uniform across backends, tested); the diff uses the default neutral full-diff
//! for now (the render-state dirty-row fast path is a later M1 unit).

use std::cell::RefCell;
use std::rc::Rc;

use libghostty_vt::render::{CellIterator, CursorVisualStyle, RenderState, RowIterator};
use libghostty_vt::style::{Style, Underline};
use libghostty_vt::terminal::Options;
use libghostty_vt::Terminal;

use crawmux_core::grid::{cap_glyph, Cell, CellAttrs, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::screen::{cap_title, ScreenSnapshot};

use crate::backend::VtBackend;
use crate::mode::ModeFlags;
use crate::mode_tracker::ModeTracker;
use crate::palette;

/// Nominal cell pixel size for `resize` (libghostty wants pixel dims for
/// sixel/pixel-mouse reporting, which v1 does not model; the grid is unaffected).
const CELL_W_PX: u32 = 8;
const CELL_H_PX: u32 = 16;
/// Scrollback retained by the engine (the neutral model only ships the viewport).
const MAX_SCROLLBACK: usize = 10_000;

/// A session grid backed by `libghostty-vt`.
pub struct GhosttyBackend {
    term: Terminal<'static, 'static>,
    /// Response bytes the engine wants written back to the PTY (device queries);
    /// the `on_pty_write` effect appends here, `feed_bytes` drains it.
    responses: Rc<RefCell<Vec<u8>>>,
    /// Side tracker fed the same output bytes for `mode_flags`.
    modes: ModeTracker,
    /// Internal change counter (re-stamped per-viewer by the ViewerHub).
    seq: u64,
    /// Per-cell glyph byte cap (the config's `max_glyph_bytes`), applied when
    /// building a snapshot so the wire bound (§7.3/§7.4) is enforced uniformly.
    max_glyph_bytes: usize,
}

impl GhosttyBackend {
    /// Create a backend for a `cols`×`rows` grid. `max_glyph_bytes` is the config's
    /// per-cell glyph byte cap (`config.max_glyph_bytes`), which the snapshot
    /// applies to every cell glyph so the per-frame budget holds (§7.3/§7.4).
    pub fn new(cols: u16, rows: u16, max_glyph_bytes: usize) -> Result<Self, libghostty_vt::Error> {
        let mut term = Terminal::new(Options {
            cols,
            rows,
            max_scrollback: MAX_SCROLLBACK,
        })?;
        // Resolve cell colors through the HOST's xterm-compatible palette (§7.3),
        // not libghostty's built-in theme, so palette-indexed colors are identical
        // across all backends (OSC 4 still overrides on top).
        term.set_default_color_palette(Some(host_palette()))?;
        // Likewise the effective DEFAULT fg/bg/cursor: use the host built-ins so a
        // `Color::Default` cell renders the same under every backend, until the
        // program sets OSC 10/11/12 (§7.3).
        term.set_default_fg_color(Some(to_lg_rgb(palette::DEFAULT_FG)))?;
        term.set_default_bg_color(Some(to_lg_rgb(palette::DEFAULT_BG)))?;
        term.set_default_cursor_color(Some(to_lg_rgb(palette::DEFAULT_CURSOR)))?;
        let responses = Rc::new(RefCell::new(Vec::new()));
        let sink = responses.clone();
        term.on_pty_write(move |_t, data| sink.borrow_mut().extend_from_slice(data))?;
        Ok(Self {
            term,
            responses,
            modes: ModeTracker::new(),
            seq: 0,
            max_glyph_bytes,
        })
    }
}

impl VtBackend for GhosttyBackend {
    fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
        // Do NOT clear first: the buffer is already empty after the previous
        // `take`, and any response queued by a preceding `resize` (an in-band size
        // report) must survive to be drained here rather than be discarded.
        self.term.vt_write(bytes);
        self.modes.feed(bytes);
        self.seq += 1;
        std::mem::take(&mut self.responses.borrow_mut())
    }

    fn resize(&mut self, cols: u16, rows: u16) {
        // The grid is the authority; ignore an engine error (it only fails on an
        // allocation failure, which would surface elsewhere) but bump seq so a
        // fresh snapshot is sent. If the program enabled in-band resize reports
        // (mode 2048 — not expected from the pinned Claude `TERM`), the report is
        // queued on `responses` and drained by the next `feed_bytes`.
        let _ = self.term.resize(cols, rows, CELL_W_PX, CELL_H_PX);
        self.seq += 1;
    }

    fn mode_flags(&self) -> ModeFlags {
        self.modes.flags()
    }

    fn bells(&self) -> u64 {
        self.modes.bells()
    }

    fn snapshot(&mut self) -> ScreenSnapshot {
        // Disjoint field borrows: render (mut) + term (shared). Cap the program-set
        // title to the wire bound (§7.3/§7.4) as it enters the snapshot — a program
        // can set an arbitrarily long OSC 0/2 title.
        let title = cap_title(
            self.term
                .title()
                .ok()
                .filter(|s| !s.is_empty())
                .map(str::to_string),
        );

        let mut render = RenderState::new().expect("RenderState::new");
        let snap = render.update(&self.term).expect("render_state update");
        let colors = snap.colors().expect("render colors");
        let cols = snap.cols().unwrap_or(0);
        let rows = snap.rows().unwrap_or(0);

        let default_fg = rgb(colors.foreground);
        let default_bg = rgb(colors.background);
        // No explicit OSC 12 cursor color → default the cursor to the foreground
        // (the effective color must be concrete on the wire, §7.3).
        let cursor_color = colors.cursor.map(rgb).unwrap_or(default_fg);
        let cursor = read_cursor(&snap);

        let mut cells = Vec::with_capacity(cols as usize * rows as usize);
        let mut row_iter = RowIterator::new().expect("RowIterator::new");
        let mut cell_iter = CellIterator::new().expect("CellIterator::new");
        let mut rows_it = row_iter.update(&snap).expect("row iter update");
        while let Some(row) = rows_it.next() {
            let mut n: u16 = 0;
            let mut cell_it = cell_iter.update(row).expect("cell iter update");
            while let Some(cell) = cell_it.next() {
                if n >= cols {
                    break; // defensive: never exceed cols per row
                }
                cells.push(map_cell(cell, self.max_glyph_bytes));
                n += 1;
            }
            // Pad a short row to exactly `cols` (keeps the cells.len() == cols*rows
            // invariant, §7.3).
            while n < cols {
                cells.push(Cell::blank());
                n += 1;
            }
        }

        ScreenSnapshot {
            cols,
            rows,
            cells,
            cursor,
            default_fg,
            default_bg,
            cursor_color,
            title,
            seq: self.seq,
        }
    }
}

/// Map a libghostty render-state cell to a neutral [`Cell`]. Per-cell reads
/// degrade gracefully (`.ok()`/`unwrap_or`) rather than panic — a single
/// unexpected cell-read error renders one blank/default cell instead of taking
/// down the whole host's snapshot loop; `None` from the color APIs is the normal
/// "unset → terminal default" signal, not an error.
fn map_cell(cell: &libghostty_vt::render::CellIteration<'_, '_>, max_glyph_bytes: usize) -> Cell {
    let width = match cell.raw_cell().and_then(|c| c.wide()) {
        Ok(libghostty_vt::screen::CellWide::Wide) => CellWidth::Wide,
        Ok(libghostty_vt::screen::CellWide::SpacerTail) => CellWidth::Continuation,
        // Narrow + SpacerHead (soft-wrap line-end spacer) render as a normal cell.
        _ => CellWidth::Single,
    };
    // The trailing continuation slot carries no glyph (§7.3).
    let glyph = if width == CellWidth::Continuation {
        String::new()
    } else {
        // Cap the (possibly long combining/ZWJ) grapheme to the wire bound
        // (§7.3/§7.4) before it enters a cell.
        cap_glyph(
            crate::neutral::normalize_glyph(
                cell.graphemes()
                    .map(|g| g.into_iter().collect())
                    .unwrap_or_default(),
            ),
            max_glyph_bytes,
        )
    };
    let fg = cell
        .fg_color()
        .ok()
        .flatten()
        .map(|c| Color::Rgb(rgb(c)))
        .unwrap_or(Color::Default);
    let bg = cell
        .bg_color()
        .ok()
        .flatten()
        .map(|c| Color::Rgb(rgb(c)))
        .unwrap_or(Color::Default);
    let attrs = cell.style().map(map_attrs).unwrap_or_default();
    Cell {
        glyph,
        fg,
        bg,
        attrs,
        width,
    }
}

/// Map a libghostty [`Style`] to neutral [`CellAttrs`] (§7.3).
fn map_attrs(s: Style) -> CellAttrs {
    let mut a = CellAttrs::empty();
    a.set(CellAttrs::BOLD, s.bold);
    a.set(CellAttrs::DIM, s.faint);
    a.set(CellAttrs::ITALIC, s.italic);
    a.set(CellAttrs::UNDERLINE, s.underline != Underline::None);
    a.set(CellAttrs::BLINK, s.blink);
    a.set(CellAttrs::INVERSE, s.inverse);
    a.set(CellAttrs::STRIKE, s.strikethrough);
    a.set(CellAttrs::HIDDEN, s.invisible);
    a
}

fn read_cursor(snap: &libghostty_vt::render::Snapshot<'_, '_>) -> Cursor {
    let visible = snap.cursor_visible().unwrap_or(false);
    let (col, row) = snap
        .cursor_viewport()
        .ok()
        .flatten()
        .map(|c| (c.x, c.y))
        .unwrap_or((0, 0));
    let shape = match snap.cursor_visual_style() {
        Ok(CursorVisualStyle::Bar) => CursorShape::Bar,
        Ok(CursorVisualStyle::Underline) => CursorShape::Underline,
        // Block + BlockHollow + any error → Block.
        _ => CursorShape::Block,
    };
    Cursor {
        row,
        col,
        shape,
        visible,
    }
}

fn rgb(c: libghostty_vt::style::RgbColor) -> Rgb {
    Rgb::new(c.r, c.g, c.b)
}

fn to_lg_rgb(c: Rgb) -> libghostty_vt::style::RgbColor {
    libghostty_vt::style::RgbColor {
        r: c.r,
        g: c.g,
        b: c.b,
    }
}

/// The host's xterm-compatible 256-color palette as libghostty colors (§7.3), so
/// libghostty resolves palette indices identically to the pure-Rust backends.
fn host_palette() -> [libghostty_vt::style::RgbColor; 256] {
    let mut p = [libghostty_vt::style::RgbColor { r: 0, g: 0, b: 0 }; 256];
    for (i, slot) in p.iter_mut().enumerate() {
        let c = palette::xterm_256(i as u8);
        *slot = libghostty_vt::style::RgbColor {
            r: c.r,
            g: c.g,
            b: c.b,
        };
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_text_and_snapshots_neutral_cells() {
        let mut b = GhosttyBackend::new(20, 3, 64).unwrap();
        assert!(b.feed_bytes(b"Hi").is_empty(), "plain text has no response");
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (20, 3));
        assert_eq!(snap.cells.len(), 20 * 3);
        assert_eq!(snap.cells[0].glyph, "H");
        assert_eq!(snap.cells[1].glyph, "i");
        assert_eq!(snap.cells[0].width, CellWidth::Single);
        // cursor advanced to col 2.
        assert_eq!((snap.cursor.row, snap.cursor.col), (0, 2));
    }

    #[test]
    fn device_query_returns_response_bytes() {
        let mut b = GhosttyBackend::new(20, 3, 64).unwrap();
        let resp = b.feed_bytes(b"\x1b[?7$p"); // DECRQM mode 7
        assert!(!resp.is_empty(), "device query produced a PTY response");
        assert!(resp.starts_with(b"\x1b[?7"));
    }

    #[test]
    fn sgr_attributes_and_colors_map() {
        let mut b = GhosttyBackend::new(20, 1, 64).unwrap();
        // bold + red fg (SGR 1;38;2;255;0;0), then 'X'.
        b.feed_bytes(b"\x1b[1;38;2;255;0;0mX\x1b[0m");
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "X");
        assert!(snap.cells[0].attrs.contains(CellAttrs::BOLD));
        assert_eq!(snap.cells[0].fg, Color::Rgb(Rgb::new(255, 0, 0)));
    }

    #[test]
    fn wide_glyph_is_lead_plus_continuation() {
        let mut b = GhosttyBackend::new(20, 1, 64).unwrap();
        b.feed_bytes("世".as_bytes()); // a double-width CJK glyph
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].width, CellWidth::Wide);
        assert_eq!(snap.cells[0].glyph, "世");
        assert_eq!(snap.cells[1].width, CellWidth::Continuation);
        assert_eq!(snap.cells[1].glyph, "");
    }

    #[test]
    fn mode_flags_track_output() {
        let mut b = GhosttyBackend::new(20, 1, 64).unwrap();
        b.feed_bytes(b"\x1b[?1006h\x1b[?1000h"); // SGR mouse + normal tracking
        let f = b.mode_flags();
        assert_eq!(f.mouse_encoding, crate::mode::MouseEncoding::Sgr);
        assert_eq!(f.mouse_tracking, crate::mode::MouseTracking::Normal);
    }

    #[test]
    fn default_colors_are_host_builtins_until_osc() {
        let mut b = GhosttyBackend::new(10, 1, 64).unwrap();
        let s0 = b.snapshot();
        assert_eq!(s0.default_fg, palette::DEFAULT_FG);
        assert_eq!(s0.default_bg, palette::DEFAULT_BG);
        // OSC 11 overrides the effective default background.
        b.feed_bytes(b"\x1b]11;rgb:ff/00/00\x07");
        assert_eq!(b.snapshot().default_bg, Rgb::new(255, 0, 0));
    }

    #[test]
    fn resize_changes_snapshot_dims() {
        let mut b = GhosttyBackend::new(20, 3, 64).unwrap();
        b.resize(10, 5);
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (10, 5));
        assert_eq!(snap.cells.len(), 50);
    }

    #[test]
    fn title_never_exceeds_wire_bound() {
        use crawmux_core::screen::MAX_TITLE_BYTES;
        // libghostty's own engine bounds a retained OSC 2 title well below our wire
        // cap (its internal title buffer truncates/drops long titles), so the title
        // coming OUT of the engine is already short — but the backend still routes
        // it through `cap_title`, so the wire bound holds regardless of engine. Feed
        // a range of lengths spanning the engine's own limit and assert the snapshot
        // title (when present) is always within MAX_TITLE_BYTES and valid UTF-8.
        for n in [
            10usize,
            256,
            1000,
            1024,
            MAX_TITLE_BYTES,
            MAX_TITLE_BYTES * 4,
        ] {
            let mut b = GhosttyBackend::new(20, 1, 64).unwrap();
            let osc = format!("\x1b]2;{}\x07", "A".repeat(n));
            b.feed_bytes(osc.as_bytes());
            if let Some(title) = b.snapshot().title {
                assert!(
                    title.len() <= MAX_TITLE_BYTES,
                    "title for input {n} B is {} B, over MAX_TITLE_BYTES {}",
                    title.len(),
                    MAX_TITLE_BYTES
                );
                assert!(std::str::from_utf8(title.as_bytes()).is_ok());
            }
        }
    }
}
