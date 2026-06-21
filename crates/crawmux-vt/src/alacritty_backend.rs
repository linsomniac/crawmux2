//! The `alacritty_terminal` [`VtBackend`] (spec §7.2) — the pure-Rust
//! CI-cross-check + fallback backend. A full VT engine (unlike the minimal
//! `vt100`): it produces device-query responses (captured via the event proxy's
//! `PtyWrite`) and tracks the window title.
//!
//! Modes come from the side [`ModeTracker`] (uniform with the other backends).
//! Cell + default colors are resolved through the engine's **active palette**
//! (`OSC 4` overrides + `OSC 10/11/12` effective defaults, §7.3); the real cursor
//! visibility/shape (DECTCEM/DECSCUSR) is read too. Blink is the one fidelity gap
//! (alacritty does not retain it in cell flags).

use std::sync::{Arc, Mutex};

use alacritty_terminal::event::{Event, EventListener};
use alacritty_terminal::grid::Dimensions;
use alacritty_terminal::index::{Column, Line, Point};
use alacritty_terminal::term::cell::{Cell as AtCell, Flags};
use alacritty_terminal::term::color::Colors;
use alacritty_terminal::term::{Config, Term, TermMode};
use alacritty_terminal::vte::ansi::{
    Color as AtColor, CursorShape as AtCursorShape, NamedColor, Processor, Rgb as AtRgb,
};

use crawmux_core::grid::{Cell, CellAttrs, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::screen::ScreenSnapshot;

use crate::backend::VtBackend;
use crate::mode::ModeFlags;
use crate::mode_tracker::ModeTracker;
use crate::palette;

/// Event proxy capturing the engine's PTY-write (device-query) responses and the
/// window title. Cheaply cloneable (the `Term` keeps one clone).
#[derive(Clone, Default)]
struct Proxy {
    responses: Arc<Mutex<Vec<u8>>>,
    title: Arc<Mutex<Option<String>>>,
}

impl EventListener for Proxy {
    fn send_event(&self, event: Event) {
        match event {
            Event::PtyWrite(s) => self
                .responses
                .lock()
                .expect("proxy lock")
                .extend_from_slice(s.as_bytes()),
            Event::Title(t) => *self.title.lock().expect("proxy lock") = Some(t),
            Event::ResetTitle => *self.title.lock().expect("proxy lock") = None,
            _ => {}
        }
    }
}

/// Grid dimensions passed to `Term::new`/`resize`. Only `screen_lines` + `columns`
/// are consulted by the engine; `total_lines` is unused (the snapshot iterates the
/// visible viewport only, so the engine's own scrollback is never read here).
#[derive(Clone, Copy)]
struct Dims {
    cols: usize,
    rows: usize,
}

impl Dimensions for Dims {
    fn total_lines(&self) -> usize {
        self.rows
    }
    fn screen_lines(&self) -> usize {
        self.rows
    }
    fn columns(&self) -> usize {
        self.cols
    }
}

/// A session grid backed by `alacritty_terminal`.
pub struct AlacrittyBackend {
    term: Term<Proxy>,
    parser: Processor,
    proxy: Proxy,
    modes: ModeTracker,
    seq: u64,
}

impl AlacrittyBackend {
    /// Create a backend for a `cols`×`rows` grid.
    #[must_use]
    pub fn new(cols: u16, rows: u16) -> Self {
        let proxy = Proxy::default();
        let dims = Dims {
            cols: cols as usize,
            rows: rows as usize,
        };
        let term = Term::new(Config::default(), &dims, proxy.clone());
        Self {
            term,
            parser: Processor::new(),
            proxy,
            modes: ModeTracker::new(),
            seq: 0,
        }
    }
}

impl VtBackend for AlacrittyBackend {
    fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.parser.advance(&mut self.term, bytes);
        self.modes.feed(bytes);
        self.seq += 1;
        std::mem::take(&mut self.proxy.responses.lock().expect("proxy lock"))
    }

    fn resize(&mut self, cols: u16, rows: u16) {
        self.term.resize(Dims {
            cols: cols as usize,
            rows: rows as usize,
        });
        self.seq += 1;
    }

    fn mode_flags(&self) -> ModeFlags {
        self.modes.flags()
    }

    fn snapshot(&mut self) -> ScreenSnapshot {
        let grid = self.term.grid();
        let colors = self.term.colors();
        let rows = grid.screen_lines();
        let cols = grid.columns();
        let mut cells = Vec::with_capacity(cols * rows);
        for line in 0..rows {
            for col in 0..cols {
                let point = Point::new(Line(line as i32), Column(col));
                cells.push(map_cell(&grid[point], colors));
            }
        }

        // Real cursor visibility (DECTCEM) + shape (DECSCUSR), which alacritty
        // exposes (the vt100 backend can only default to Block).
        let cursor_point = grid.cursor.point;
        let style = self.term.cursor_style();
        let shown = self.term.mode().contains(TermMode::SHOW_CURSOR)
            && style.shape != AtCursorShape::Hidden;
        let cursor = Cursor {
            row: cursor_point.line.0.max(0) as u16,
            col: cursor_point.column.0 as u16,
            shape: match style.shape {
                AtCursorShape::Beam => CursorShape::Bar,
                AtCursorShape::Underline => CursorShape::Underline,
                // Block / HollowBlock / Hidden → Block (visibility handled above).
                _ => CursorShape::Block,
            },
            visible: shown,
        };

        // Effective default colors (§7.3): OSC 10/11/12 overrides from the engine,
        // else the host built-in defaults.
        let default_fg = colors[NamedColor::Foreground]
            .map(at_rgb)
            .unwrap_or(palette::DEFAULT_FG);
        let default_bg = colors[NamedColor::Background]
            .map(at_rgb)
            .unwrap_or(palette::DEFAULT_BG);
        let cursor_color = colors[NamedColor::Cursor]
            .map(at_rgb)
            .unwrap_or(palette::DEFAULT_CURSOR);

        let title = self.proxy.title.lock().expect("proxy lock").clone();

        ScreenSnapshot {
            cols: cols as u16,
            rows: rows as u16,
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

fn map_cell(cell: &AtCell, colors: &Colors) -> Cell {
    let flags = cell.flags;
    let width = if flags.contains(Flags::WIDE_CHAR) {
        CellWidth::Wide
    } else if flags.contains(Flags::WIDE_CHAR_SPACER) {
        CellWidth::Continuation
    } else {
        CellWidth::Single
    };
    let mut attrs = CellAttrs::empty();
    attrs.set(CellAttrs::BOLD, flags.contains(Flags::BOLD));
    attrs.set(CellAttrs::DIM, flags.contains(Flags::DIM));
    attrs.set(CellAttrs::ITALIC, flags.contains(Flags::ITALIC));
    // Any underline variant (single/double/curl/dotted/dashed) → neutral UNDERLINE.
    attrs.set(
        CellAttrs::UNDERLINE,
        flags.intersects(Flags::ALL_UNDERLINES),
    );
    attrs.set(CellAttrs::INVERSE, flags.contains(Flags::INVERSE));
    attrs.set(CellAttrs::STRIKE, flags.contains(Flags::STRIKEOUT));
    attrs.set(CellAttrs::HIDDEN, flags.contains(Flags::HIDDEN));
    // NB: alacritty's raw cell flags do not preserve BLINK, so neutral BLINK is
    // unset under this fallback backend (a documented fidelity limitation).

    // The full grapheme cluster = the base char + any combining marks alacritty
    // stores out-of-band (§7.3 `glyph` is a grapheme cluster; the vt100 backend's
    // `contents()` includes these, so include them here for cross-check parity).
    let glyph = if width == CellWidth::Continuation {
        String::new()
    } else {
        let mut g = cell.c.to_string();
        if let Some(zw) = cell.zerowidth() {
            g.extend(zw.iter().copied());
        }
        crate::neutral::normalize_glyph(g)
    };

    Cell {
        glyph,
        fg: map_color(cell.fg, colors),
        bg: map_color(cell.bg, colors),
        attrs,
        width,
    }
}

/// Map an alacritty color to a neutral [`Color`], resolving palette/named colors
/// to concrete RGB through the engine's **active palette** (`OSC 4` overrides,
/// else the built-in xterm table) (§7.3). The terminal default fg/bg map to
/// [`Color::Default`] (the viewer substitutes the snapshot's effective default).
fn map_color(c: AtColor, colors: &Colors) -> Color {
    match c {
        AtColor::Named(NamedColor::Foreground | NamedColor::Background) => Color::Default,
        AtColor::Named(n) => {
            let idx = n as usize;
            if idx < 16 {
                Color::Rgb(resolve_index(colors, idx as u8))
            } else {
                // Other named colors (cursor, dim/bright fg/bg, …) → terminal default.
                Color::Default
            }
        }
        AtColor::Spec(rgb) => Color::Rgb(at_rgb(rgb)),
        AtColor::Indexed(i) => Color::Rgb(resolve_index(colors, i)),
    }
}

/// Resolve a palette index through the engine's active palette (`OSC 4` override),
/// falling back to the built-in xterm table.
fn resolve_index(colors: &Colors, idx: u8) -> Rgb {
    colors[idx as usize]
        .map(at_rgb)
        .unwrap_or_else(|| palette::xterm_256(idx))
}

fn at_rgb(c: AtRgb) -> Rgb {
    Rgb::new(c.r, c.g, c.b)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mode::{MouseEncoding, MouseTracking};

    #[test]
    fn writes_text_and_snapshots_neutral_cells() {
        let mut b = AlacrittyBackend::new(20, 3);
        b.feed_bytes(b"Hi");
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (20, 3));
        assert_eq!(snap.cells.len(), 60);
        assert_eq!(snap.cells[0].glyph, "H");
        assert_eq!(snap.cells[1].glyph, "i");
        assert_eq!((snap.cursor.row, snap.cursor.col), (0, 2));
    }

    #[test]
    fn device_query_returns_response() {
        let mut b = AlacrittyBackend::new(20, 3);
        let resp = b.feed_bytes(b"\x1b[c"); // Primary DA
        assert!(!resp.is_empty(), "DA produced a PTY response");
        assert!(resp.starts_with(b"\x1b["));
    }

    #[test]
    fn sgr_bold_and_indexed_color() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes(b"\x1b[1;38;5;196mX\x1b[0m");
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "X");
        assert!(snap.cells[0].attrs.contains(CellAttrs::BOLD));
        assert_eq!(snap.cells[0].fg, Color::Rgb(Rgb::new(255, 0, 0)));
    }

    #[test]
    fn named_ansi_color_resolves_to_rgb() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes(b"\x1b[31mR\x1b[0m"); // fg = ANSI red (NamedColor::Red)
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "R");
        assert_eq!(snap.cells[0].fg, Color::Rgb(Rgb::new(128, 0, 0)));
        // default-colored cell maps fg to Default.
        b.feed_bytes(b"\x1b[0m \x1b[mD");
        let s2 = b.snapshot();
        assert_eq!(s2.cells[0].fg, Color::Rgb(Rgb::new(128, 0, 0))); // unchanged 'R'
    }

    #[test]
    fn combining_marks_are_kept_in_the_glyph() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes("e\u{0301}".as_bytes()); // 'e' + combining acute accent
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "e\u{0301}", "combining mark retained");
    }

    #[test]
    fn default_colored_cell_is_color_default() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes(b"x"); // no SGR → terminal default fg/bg
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].fg, Color::Default);
        assert_eq!(snap.cells[0].bg, Color::Default);
    }

    #[test]
    fn wide_glyph_is_lead_plus_continuation() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes("世".as_bytes());
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].width, CellWidth::Wide);
        assert_eq!(snap.cells[0].glyph, "世");
        assert_eq!(snap.cells[1].width, CellWidth::Continuation);
        assert_eq!(snap.cells[1].glyph, "");
    }

    #[test]
    fn mode_flags_track_output() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes(b"\x1b[?1006h\x1b[?1000h");
        let f = b.mode_flags();
        assert_eq!(f.mouse_encoding, MouseEncoding::Sgr);
        assert_eq!(f.mouse_tracking, MouseTracking::Normal);
    }

    #[test]
    fn title_is_tracked() {
        let mut b = AlacrittyBackend::new(20, 1);
        b.feed_bytes(b"\x1b]2;hello\x07");
        assert_eq!(b.snapshot().title.as_deref(), Some("hello"));
    }

    #[test]
    fn osc_sets_effective_default_colors() {
        let mut b = AlacrittyBackend::new(20, 1);
        // OSC 11: set the default background to pure red.
        b.feed_bytes(b"\x1b]11;rgb:ff/00/00\x07");
        let snap = b.snapshot();
        assert_eq!(
            snap.default_bg,
            Rgb::new(255, 0, 0),
            "OSC 11 effective default_bg"
        );
        // default_fg keeps the built-in (no OSC 10 yet).
        assert_eq!(snap.default_fg, palette::DEFAULT_FG);
    }

    #[test]
    fn cursor_visibility_tracks_dectcem() {
        let mut b = AlacrittyBackend::new(20, 1);
        assert!(b.snapshot().cursor.visible, "cursor visible by default");
        b.feed_bytes(b"\x1b[?25l"); // DECTCEM reset → hide cursor
        assert!(!b.snapshot().cursor.visible);
        b.feed_bytes(b"\x1b[?25h"); // show again
        assert!(b.snapshot().cursor.visible);
    }

    #[test]
    fn resize_changes_dims() {
        let mut b = AlacrittyBackend::new(20, 3);
        b.resize(10, 5);
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (10, 5));
        assert_eq!(snap.cells.len(), 50);
    }
}
