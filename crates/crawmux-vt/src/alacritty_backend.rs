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

use crawmux_core::grid::{cap_glyph, Cell, CellAttrs, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::screen::{cap_title, ScreenSnapshot};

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
    /// Per-cell glyph byte cap (the config's `max_glyph_bytes`), applied when
    /// building a snapshot so the wire bound (§7.3/§7.4) is enforced uniformly.
    max_glyph_bytes: usize,
}

impl AlacrittyBackend {
    /// Create a backend for a `cols`×`rows` grid. `max_glyph_bytes` is the config's
    /// per-cell glyph byte cap (`config.max_glyph_bytes`), which the snapshot
    /// applies to every cell glyph so the per-frame budget holds (§7.3/§7.4).
    #[must_use]
    pub fn new(cols: u16, rows: u16, max_glyph_bytes: usize) -> Self {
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
            max_glyph_bytes,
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

    fn bells(&self) -> u64 {
        self.modes.bells()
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
                cells.push(map_cell(&grid[point], colors, self.max_glyph_bytes));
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

        // Cap the program-set title to the wire bound (§7.3/§7.4) as it enters the
        // snapshot — a program can set an arbitrarily long OSC 0/2 title.
        let title = cap_title(self.proxy.title.lock().expect("proxy lock").clone());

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

fn map_cell(cell: &AtCell, colors: &Colors, max_glyph_bytes: usize) -> Cell {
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
        // Cap the (possibly long combining/ZWJ) grapheme to the wire bound
        // (§7.3/§7.4) before it enters a cell.
        cap_glyph(crate::neutral::normalize_glyph(g), max_glyph_bytes)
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
        let mut b = AlacrittyBackend::new(20, 3, 64);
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
        let mut b = AlacrittyBackend::new(20, 3, 64);
        let resp = b.feed_bytes(b"\x1b[c"); // Primary DA
        assert!(!resp.is_empty(), "DA produced a PTY response");
        assert!(resp.starts_with(b"\x1b["));
    }

    #[test]
    fn sgr_bold_and_indexed_color() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes(b"\x1b[1;38;5;196mX\x1b[0m");
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "X");
        assert!(snap.cells[0].attrs.contains(CellAttrs::BOLD));
        assert_eq!(snap.cells[0].fg, Color::Rgb(Rgb::new(255, 0, 0)));
    }

    #[test]
    fn named_ansi_color_resolves_to_rgb() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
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
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes("e\u{0301}".as_bytes()); // 'e' + combining acute accent
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].glyph, "e\u{0301}", "combining mark retained");
    }

    #[test]
    fn oversized_grapheme_is_capped_to_max_glyph_bytes() {
        // A program emits a pathological grapheme: a base char followed by a long
        // run of combining marks alacritty stores out-of-band, whose concatenated
        // UTF-8 exceeds the per-cell cap. With a small max_glyph_bytes the backend
        // must truncate the cell glyph on a char boundary so the wire bound (§7.3/
        // §7.4) holds — and EVERY cell glyph in the snapshot stays within the cap.
        const CAP: usize = 4;
        let mut b = AlacrittyBackend::new(20, 1, CAP);
        // 'e' (1 byte) + many combining acute accents (2 bytes each) ≫ CAP.
        let mut input = String::from("e");
        for _ in 0..32 {
            input.push('\u{0301}');
        }
        b.feed_bytes(input.as_bytes());
        let snap = b.snapshot();
        for cell in &snap.cells {
            assert!(
                cell.glyph.len() <= CAP,
                "cell glyph {} B exceeds the cap {CAP} B",
                cell.glyph.len()
            );
            // A String is always valid UTF-8; this documents the no-split guarantee.
            assert!(std::str::from_utf8(cell.glyph.as_bytes()).is_ok());
        }
        // The lead cell actually carries a (truncated) non-empty glyph: the cap
        // genuinely fired, it didn't merely pass an already-short glyph through.
        assert!(!snap.cells[0].glyph.is_empty());
        assert!(snap.cells[0].glyph.starts_with('e'));
    }

    #[test]
    fn default_colored_cell_is_color_default() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes(b"x"); // no SGR → terminal default fg/bg
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].fg, Color::Default);
        assert_eq!(snap.cells[0].bg, Color::Default);
    }

    #[test]
    fn wide_glyph_is_lead_plus_continuation() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes("世".as_bytes());
        let snap = b.snapshot();
        assert_eq!(snap.cells[0].width, CellWidth::Wide);
        assert_eq!(snap.cells[0].glyph, "世");
        assert_eq!(snap.cells[1].width, CellWidth::Continuation);
        assert_eq!(snap.cells[1].glyph, "");
    }

    #[test]
    fn mode_flags_track_output() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes(b"\x1b[?1006h\x1b[?1000h");
        let f = b.mode_flags();
        assert_eq!(f.mouse_encoding, MouseEncoding::Sgr);
        assert_eq!(f.mouse_tracking, MouseTracking::Normal);
    }

    #[test]
    fn title_is_tracked() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
        b.feed_bytes(b"\x1b]2;hello\x07");
        assert_eq!(b.snapshot().title.as_deref(), Some("hello"));
    }

    #[test]
    fn oversized_title_is_capped_to_wire_bound() {
        use crawmux_core::screen::MAX_TITLE_BYTES;
        let mut b = AlacrittyBackend::new(20, 1, 64);
        // A program sets a title far longer than the cap via OSC 2, ending in a
        // multi-byte scalar so a naive byte-truncate could split it.
        let huge = format!("{}€", "A".repeat(MAX_TITLE_BYTES * 4));
        let osc = format!("\x1b]2;{huge}\x07");
        b.feed_bytes(osc.as_bytes());
        let title = b.snapshot().title.expect("title is set");
        assert!(
            title.len() <= MAX_TITLE_BYTES,
            "capped title {} B must be within MAX_TITLE_BYTES {}",
            title.len(),
            MAX_TITLE_BYTES
        );
        // Valid UTF-8 (a String always is; the assert documents the no-split guarantee).
        assert!(std::str::from_utf8(title.as_bytes()).is_ok());
        assert!(title.starts_with("AAAA"));
    }

    #[test]
    fn osc_sets_effective_default_colors() {
        let mut b = AlacrittyBackend::new(20, 1, 64);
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
        let mut b = AlacrittyBackend::new(20, 1, 64);
        assert!(b.snapshot().cursor.visible, "cursor visible by default");
        b.feed_bytes(b"\x1b[?25l"); // DECTCEM reset → hide cursor
        assert!(!b.snapshot().cursor.visible);
        b.feed_bytes(b"\x1b[?25h"); // show again
        assert!(b.snapshot().cursor.visible);
    }

    #[test]
    fn resize_changes_dims() {
        let mut b = AlacrittyBackend::new(20, 3, 64);
        b.resize(10, 5);
        let snap = b.snapshot();
        assert_eq!((snap.cols, snap.rows), (10, 5));
        assert_eq!(snap.cells.len(), 50);
    }
}
