//! The neutral-grid widget (spec §6.2, §6.4, §7.3, §13): blit a reconstructed
//! [`ScreenSnapshot`] into a `ratatui` [`Buffer`], panned + clipped to the viewer's
//! viewport, with the cursor drawn and wide/continuation cells honored. The viewer
//! runs **no** VT engine (D30) — it renders the host-parsed neutral cells directly.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use unicode_width::UnicodeWidthStr;

use crawmux_core::grid::{Cell, CellAttrs, CellWidth, CursorShape};
use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_core::screen::{ScreenSnapshot, MAX_TITLE_BYTES};

use super::{fill, render_centered_message, rgb_color, to_ratatui_color};
use crate::attach::AttachState;

/// Character cap for a title rendered in the attach view. Matches the wire byte cap
/// ([`MAX_TITLE_BYTES`]) as a generous scalar bound — the sanitizer caps by scalar
/// count and the render layer width-clips anyway.
pub const TITLE_RENDER_CAP: usize = MAX_TITLE_BYTES;

/// The §13 render-time entry point for the program-set terminal **title**.
///
/// The snapshot `title` crosses the wire only **length-capped** (`cap_title`), never
/// sanitized — an OSC `0/2` title can carry control/escape/bidi bytes. This runs it
/// through [`sanitize_to_printable`] (line 96) and drops a now-empty result, so the
/// app (which sets the real terminal title / a header from it) cannot display raw
/// escape bytes. This is the **only** sanctioned way to surface the title.
#[must_use]
pub fn sanitized_title(grid: &ScreenSnapshot) -> Option<String> {
    grid.title
        .as_deref()
        .map(|t| sanitize_to_printable(t, TITLE_RENDER_CAP))
        .filter(|s| !s.is_empty())
}

/// Map neutral [`CellAttrs`] rendition bits to a ratatui [`Modifier`] set. `INVERSE`
/// becomes `REVERSED` (the terminal swaps fg/bg) so it composes with the cursor.
#[must_use]
fn attrs_to_modifier(attrs: CellAttrs) -> Modifier {
    let mut m = Modifier::empty();
    if attrs.contains(CellAttrs::BOLD) {
        m |= Modifier::BOLD;
    }
    if attrs.contains(CellAttrs::DIM) {
        m |= Modifier::DIM;
    }
    if attrs.contains(CellAttrs::ITALIC) {
        m |= Modifier::ITALIC;
    }
    if attrs.contains(CellAttrs::UNDERLINE) {
        m |= Modifier::UNDERLINED;
    }
    if attrs.contains(CellAttrs::BLINK) {
        m |= Modifier::SLOW_BLINK;
    }
    if attrs.contains(CellAttrs::INVERSE) {
        m |= Modifier::REVERSED;
    }
    if attrs.contains(CellAttrs::STRIKE) {
        m |= Modifier::CROSSED_OUT;
    }
    if attrs.contains(CellAttrs::HIDDEN) {
        m |= Modifier::HIDDEN;
    }
    m
}

/// The ratatui [`Style`] for one neutral cell — colors resolved against the
/// snapshot's effective defaults (§7.3), attributes mapped to modifiers.
#[must_use]
fn cell_style(cell: &Cell, grid: &ScreenSnapshot) -> Style {
    Style::default()
        .fg(to_ratatui_color(cell.fg, grid.default_fg))
        .bg(to_ratatui_color(cell.bg, grid.default_bg))
        .add_modifier(attrs_to_modifier(cell.attrs))
}

/// The glyph to render for a cell — a single space for an empty (blank) glyph, so
/// every painted cell occupies its column.
#[must_use]
fn glyph_or_space(cell: &Cell) -> String {
    if cell.glyph.is_empty() {
        " ".to_string()
    } else {
        cell.glyph.clone()
    }
}

/// Render the neutral grid into `area`, panned so the cell at `(pan_col, pan_row)`
/// is the top-left of the viewport (§6.4). Cells beyond the grid (a grid smaller
/// than the viewport) are padded with the terminal-default background; content wider
/// than `area` is clipped.
///
/// AIDEV-NOTE: every cell read is bounds-checked — the source row/col loops stop at
/// `grid.rows`/`grid.cols` (the data actually indexed, NOT a separately-tracked
/// authoritative size, so a `ControllerChanged`-before-`Snapshot` window whose
/// `size()` transiently exceeds the stored grid can never over-read), and the cell
/// fetch is a `.get()` that breaks on miss — so even a future direct caller passing a
/// grid with `cells.len() < cols*rows` cannot panic. `pan_*` is trusted as already
/// grid-clamped by [`AttachState`].
pub fn render_grid(
    grid: &ScreenSnapshot,
    pan_col: u16,
    pan_row: u16,
    area: Rect,
    buf: &mut Buffer,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    // 1. Pad the whole area with the terminal-default background first. ratatui's
    //    `Terminal::draw` resets the frame buffer each draw, but `render_grid` does not
    //    rely on that — it may draw into a sub-region of a caller-managed buffer — so it
    //    clears its own area, which also pads a grid smaller than the viewport cleanly.
    let default_style = Style::default()
        .fg(rgb_color(grid.default_fg))
        .bg(rgb_color(grid.default_bg));
    fill(area, default_style, buf);

    let cols = grid.cols as usize;
    let rows = grid.rows as usize;
    let pan_col = pan_col as usize;
    let pan_row = pan_row as usize;

    // 2. Blit each visible cell at its OWN screen position. Painting per cell (rather
    //    than building one row-spanning `Line`) keeps each grid column pinned to a fixed
    //    screen column: a wide glyph whose ratatui-measured width disagrees with the
    //    host's `CellWidth`, or one that would straddle the right edge, can only affect
    //    its own cell — it can never shift, drop, or pull a neighbor into the viewport.
    for sy in 0..area.height as usize {
        let src_row = pan_row + sy;
        if src_row >= rows {
            break; // rows beyond the grid stay padded
        }
        let row_base = src_row * cols;
        let y = area.y + sy as u16;
        for sx in 0..area.width as usize {
            let src_col = pan_col + sx;
            if src_col >= cols {
                break; // columns beyond the grid stay padded
            }
            let Some(cell) = grid.cells.get(row_base + src_col) else {
                break;
            };
            let x = area.x + sx as u16;
            let style = cell_style(cell, grid);
            match cell.width {
                CellWidth::Continuation => {
                    // The trailing half of a wide glyph: its lead (src_col-1) already
                    // painted this screen column via a 2-wide write — UNLESS the lead is
                    // clipped off the left edge (this continuation is the leftmost
                    // visible column), in which case show a blank placeholder.
                    if src_col == pan_col {
                        buf.set_stringn(x, y, " ", 1, style);
                    }
                }
                CellWidth::Single => {
                    buf.set_stringn(x, y, glyph_or_space(cell), 1, style);
                }
                CellWidth::Wide => {
                    // A wide glyph needs two screen columns; if only one remains at the
                    // right edge it cannot be drawn faithfully, so show a blank rather
                    // than let ratatui drop it (which would leave the padded blank) or
                    // let an off-screen neighbor leak in. With room, `max_width = 2` so
                    // ratatui places the glyph and resets the column it covers.
                    if sx + 1 < area.width as usize {
                        buf.set_stringn(x, y, glyph_or_space(cell), 2, style);
                    } else {
                        buf.set_stringn(x, y, " ", 1, style);
                    }
                }
            }
        }
    }

    // 3. Draw the cursor on top.
    draw_cursor(grid, pan_col, pan_row, area, buf);
}

/// Overlay the program's cursor within the visible viewport (§7.4). A block cursor
/// inverts to the snapshot's effective `cursor_color`; a bar/underline cursor adds an
/// underline to the cell (a TUI cell cannot draw a sub-cell bar). The host's own
/// hardware cursor placement for a focused controller is the app loop's concern.
fn draw_cursor(
    grid: &ScreenSnapshot,
    pan_col: usize,
    pan_row: usize,
    area: Rect,
    buf: &mut Buffer,
) {
    let c = &grid.cursor;
    if !c.visible {
        return;
    }
    let (cc, cr) = (c.col as usize, c.row as usize);
    // Clamp to the GRID first (a cursor reported outside the actual grid — e.g. in the
    // observer pad region of a smaller grid — must not draw a phantom in the padding),
    // then to the pan origin and the viewport.
    if cc >= grid.cols as usize || cr >= grid.rows as usize {
        return;
    }
    if cc < pan_col || cr < pan_row {
        return;
    }
    let (sx, sy) = (cc - pan_col, cr - pan_row);
    if sx >= area.width as usize || sy >= area.height as usize {
        return;
    }
    let x = area.x + sx as u16;
    let y = area.y + sy as u16;
    if let Some(cell) = buf.cell_mut((x, y)) {
        match c.shape {
            CursorShape::Block => {
                // Invert to the cursor color. Clear any REVERSED the underlying cell
                // carried, else an INVERSE cell would re-swap and hide the cursor.
                cell.modifier.remove(Modifier::REVERSED);
                cell.fg = rgb_color(grid.default_bg);
                cell.bg = rgb_color(grid.cursor_color);
            }
            CursorShape::Bar | CursorShape::Underline => {
                cell.modifier.insert(Modifier::UNDERLINED);
            }
        }
    }
}

/// Render the whole attach view from the pure [`AttachState`]: the neutral grid
/// panned to the observer viewport, a "connecting…" placeholder before the first
/// snapshot, and a read-only banner once the session has exited (§6.2).
///
/// The caller is responsible for matching the AttachState's view size to `area`
/// (via [`AttachState::set_view_size`]) so the pan clamps to what is drawn.
pub fn render_attach(state: &AttachState, area: Rect, buf: &mut Buffer) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    match state.grid() {
        None => {
            // No grid yet: clear the area (self-contained) then center the placeholder.
            fill(area, Style::default(), buf);
            render_centered_message(
                area,
                buf,
                "connecting…",
                Style::default().add_modifier(Modifier::DIM),
            );
        }
        Some(grid) => {
            let (pan_col, pan_row) = state.pan();
            render_grid(grid, pan_col, pan_row, area, buf);
            if state.is_exited() {
                render_exit_banner(state.exit_code(), area, buf);
            }
        }
    }
}

/// Overlay a centered read-only exit banner on the bottom row of `area` (§6.2 —
/// "session exited (code N)"). `exit_code` is `Some(Some(n))` / `Some(None)` once
/// exited; the caller only invokes this when the session has exited.
fn render_exit_banner(exit_code: Option<Option<i32>>, area: Rect, buf: &mut Buffer) {
    let text = match exit_code {
        Some(Some(code)) => format!(" session exited (code {code}) — read-only "),
        _ => " session exited — read-only ".to_string(),
    };
    let row = Rect {
        x: area.x,
        y: area.bottom() - 1,
        width: area.width,
        height: 1,
    };
    let style = Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD);
    fill(row, style, buf);
    // Center manually: `Buffer::set_line` ignores `Line::alignment`, so compute the x.
    let w = UnicodeWidthStr::width(text.as_str()).min(row.width as usize) as u16;
    let x = row.x + (row.width.saturating_sub(w)) / 2;
    let line = Line::styled(text, style);
    buf.set_line(x, row.y, &line, w);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::grid::{Cell, Color, Cursor, Rgb};
    use crawmux_core::screen::ScreenSnapshot;
    use crawmux_core::wire::viewer_host::HostToViewer;
    use crawmux_core::wire::Role;
    use ratatui::style::Color as RColor;

    fn rgb(r: u8, g: u8, b: u8) -> Rgb {
        Rgb::new(r, g, b)
    }

    fn cursor(col: u16, row: u16, visible: bool) -> Cursor {
        Cursor {
            row,
            col,
            shape: CursorShape::Block,
            visible,
        }
    }

    /// A snapshot whose row `r`, col `c` glyph is `letters[r][c]` (single-width).
    fn text_snapshot(letters: &[&str]) -> ScreenSnapshot {
        let rows = letters.len() as u16;
        let cols = letters[0].chars().count() as u16;
        let mut cells = Vec::new();
        for line in letters {
            assert_eq!(line.chars().count(), cols as usize, "ragged test grid");
            for ch in line.chars() {
                cells.push(Cell {
                    glyph: ch.to_string(),
                    ..Cell::blank()
                });
            }
        }
        ScreenSnapshot {
            cols,
            rows,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(200, 200, 200),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(255, 255, 255),
            title: None,
            seq: 1,
        }
    }

    fn render_to(grid: &ScreenSnapshot, pan_col: u16, pan_row: u16, w: u16, h: u16) -> Buffer {
        let area = Rect::new(0, 0, w, h);
        let mut buf = Buffer::empty(area);
        render_grid(grid, pan_col, pan_row, area, &mut buf);
        buf
    }

    /// The concatenated glyphs of buffer row `y` over the full width.
    fn row_text(buf: &Buffer, y: u16) -> String {
        (0..buf.area.width)
            .map(|x| buf[(x, y)].symbol())
            .collect::<String>()
    }

    #[test]
    fn renders_each_cell_glyph_at_its_position() {
        let s = text_snapshot(&["abc", "def"]);
        let buf = render_to(&s, 0, 0, 3, 2);
        assert_eq!(row_text(&buf, 0), "abc");
        assert_eq!(row_text(&buf, 1), "def");
    }

    #[test]
    fn a_grid_smaller_than_the_viewport_pads_with_blanks() {
        let s = text_snapshot(&["ab"]);
        let buf = render_to(&s, 0, 0, 5, 3);
        // Row 0: "ab" then padded spaces; rows 1-2 all blank.
        assert_eq!(row_text(&buf, 0), "ab   ");
        assert_eq!(row_text(&buf, 1), "     ");
        assert_eq!(row_text(&buf, 2), "     ");
        // The pad cells carry the terminal-default background.
        assert_eq!(buf[(4, 0)].bg, RColor::Rgb(0, 0, 0));
    }

    #[test]
    fn the_pan_offset_selects_the_visible_window() {
        let s = text_snapshot(&["ABCDE", "FGHIJ", "KLMNO"]);
        // Pan to (2,1): top-left is 'H'; a 2x2 viewport shows H I / M N.
        let buf = render_to(&s, 2, 1, 2, 2);
        assert_eq!(row_text(&buf, 0), "HI");
        assert_eq!(row_text(&buf, 1), "MN");
    }

    #[test]
    fn content_wider_than_the_viewport_is_clipped() {
        let s = text_snapshot(&["ABCDE"]);
        let buf = render_to(&s, 0, 0, 3, 1);
        assert_eq!(row_text(&buf, 0), "ABC");
    }

    #[test]
    fn cell_colors_resolve_rgb_and_default() {
        let mut s = text_snapshot(&["xy"]);
        s.cells[0].fg = Color::Rgb(rgb(10, 20, 30));
        s.cells[0].bg = Color::Rgb(rgb(40, 50, 60));
        s.cells[1].fg = Color::Default; // → default_fg
        s.cells[1].bg = Color::Default; // → default_bg
        let buf = render_to(&s, 0, 0, 2, 1);
        assert_eq!(buf[(0, 0)].fg, RColor::Rgb(10, 20, 30));
        assert_eq!(buf[(0, 0)].bg, RColor::Rgb(40, 50, 60));
        assert_eq!(buf[(1, 0)].fg, RColor::Rgb(200, 200, 200));
        assert_eq!(buf[(1, 0)].bg, RColor::Rgb(0, 0, 0));
    }

    #[test]
    fn cell_attributes_map_to_modifiers() {
        let mut s = text_snapshot(&["z"]);
        s.cells[0].attrs = CellAttrs::BOLD | CellAttrs::UNDERLINE | CellAttrs::INVERSE;
        let buf = render_to(&s, 0, 0, 1, 1);
        let m = buf[(0, 0)].modifier;
        assert!(m.contains(Modifier::BOLD));
        assert!(m.contains(Modifier::UNDERLINED));
        assert!(m.contains(Modifier::REVERSED));
        assert!(!m.contains(Modifier::ITALIC));
    }

    #[test]
    fn a_wide_glyph_occupies_two_columns_and_skips_its_continuation() {
        // "世" (width 2) lead + continuation, then "x".
        let mut cells = vec![
            Cell {
                glyph: "世".to_string(),
                width: CellWidth::Wide,
                ..Cell::blank()
            },
            Cell::continuation(),
            Cell {
                glyph: "x".to_string(),
                ..Cell::blank()
            },
        ];
        // glyph widths: 世=2, continuation skipped, x=1 → 3 columns.
        let s = ScreenSnapshot {
            cols: 3,
            rows: 1,
            cells: std::mem::take(&mut cells),
            cursor: cursor(0, 0, false),
            default_fg: rgb(1, 1, 1),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(9, 9, 9),
            title: None,
            seq: 1,
        };
        let buf = render_to(&s, 0, 0, 3, 1);
        assert_eq!(buf[(0, 0)].symbol(), "世");
        // ratatui `reset()`s the column covered by the wide glyph (→ a blank space);
        // the real terminal still paints the wide glyph's right half there.
        assert_eq!(buf[(1, 0)].symbol(), " ");
        assert_eq!(buf[(2, 0)].symbol(), "x");
    }

    #[test]
    fn panning_onto_a_wide_continuation_shows_a_blank_lead_half() {
        // Same row, but pan_col=1 lands on the continuation: the wide lead is clipped
        // off the left, so column 0 of the viewport is a blank placeholder, then 'x'.
        let cells = vec![
            Cell {
                glyph: "世".to_string(),
                width: CellWidth::Wide,
                ..Cell::blank()
            },
            Cell::continuation(),
            Cell {
                glyph: "x".to_string(),
                ..Cell::blank()
            },
        ];
        let s = ScreenSnapshot {
            cols: 3,
            rows: 1,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(1, 1, 1),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(9, 9, 9),
            title: None,
            seq: 1,
        };
        let buf = render_to(&s, 1, 0, 2, 1);
        assert_eq!(buf[(0, 0)].symbol(), " ", "clipped wide-lead half is blank");
        assert_eq!(buf[(1, 0)].symbol(), "x");
    }

    #[test]
    fn a_visible_block_cursor_inverts_to_the_cursor_color() {
        let mut s = text_snapshot(&["ab"]);
        s.cursor = cursor(1, 0, true);
        s.cursor_color = rgb(255, 0, 0);
        let buf = render_to(&s, 0, 0, 2, 1);
        // Cursor cell: bg = cursor_color, fg = default_bg.
        assert_eq!(buf[(1, 0)].bg, RColor::Rgb(255, 0, 0));
        assert_eq!(buf[(1, 0)].fg, RColor::Rgb(0, 0, 0));
        // Non-cursor cell unchanged.
        assert_ne!(buf[(0, 0)].bg, RColor::Rgb(255, 0, 0));
    }

    #[test]
    fn an_invisible_or_out_of_view_cursor_is_not_drawn() {
        let mut s = text_snapshot(&["ab"]);
        s.cursor = cursor(1, 0, false);
        let buf = render_to(&s, 0, 0, 2, 1);
        assert_ne!(buf[(1, 0)].bg, RColor::Rgb(255, 255, 255));

        // Visible but panned out of the viewport → not drawn.
        let mut s2 = text_snapshot(&["abcd"]);
        s2.cursor = cursor(3, 0, true);
        s2.cursor_color = rgb(255, 0, 0);
        let buf2 = render_to(&s2, 0, 0, 2, 1); // only cols 0-1 visible
        assert_ne!(buf2[(0, 0)].bg, RColor::Rgb(255, 0, 0));
        assert_ne!(buf2[(1, 0)].bg, RColor::Rgb(255, 0, 0));
    }

    #[test]
    fn a_wide_glyph_at_the_right_viewport_edge_shows_a_blank_not_an_offscreen_neighbor() {
        // Regression: a Wide lead on the LAST visible column cannot fit its 2 columns.
        // It must render as a blank — the logically off-screen cell after it must NOT
        // teleport into the freed column. Grid: a b 世[cont] x ; viewport width 3.
        let cells = vec![
            Cell {
                glyph: "a".into(),
                ..Cell::blank()
            },
            Cell {
                glyph: "b".into(),
                ..Cell::blank()
            },
            Cell {
                glyph: "世".into(),
                width: CellWidth::Wide,
                ..Cell::blank()
            },
            Cell::continuation(),
            Cell {
                glyph: "x".into(),
                ..Cell::blank()
            },
        ];
        let s = ScreenSnapshot {
            cols: 5,
            rows: 1,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(1, 1, 1),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(9, 9, 9),
            title: None,
            seq: 1,
        };
        let buf = render_to(&s, 0, 0, 3, 1);
        assert_eq!(row_text(&buf, 0), "ab ", "off-screen 'x' must not leak in");
    }

    #[test]
    fn a_right_edge_wide_lead_does_not_reset_a_neighbor_buffer_column() {
        // Pins the guard specifically: render into a buffer WIDER than the draw area,
        // so the difference is observable. Without the blank-degrade guard, an
        // unconditional 2-wide write at the last drawn column would fit (remaining is
        // measured against the BUFFER edge, not the area) and `reset()` the column just
        // past the area — clobbering a neighbor region. With the guard it stays blank.
        let cells = vec![
            Cell {
                glyph: "a".into(),
                ..Cell::blank()
            },
            Cell {
                glyph: "世".into(),
                width: CellWidth::Wide,
                ..Cell::blank()
            },
            Cell::continuation(),
        ];
        let s = ScreenSnapshot {
            cols: 3,
            rows: 1,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(1, 1, 1),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(9, 9, 9),
            title: None,
            seq: 1,
        };
        let mut buf = Buffer::empty(Rect::new(0, 0, 4, 1)); // buffer wider than the area
        buf[(2, 0)].set_symbol("N"); // sentinel in the neighbor column (outside the area)
        render_grid(&s, 0, 0, Rect::new(0, 0, 2, 1), &mut buf); // draw only cols 0-1
        assert_eq!(buf[(0, 0)].symbol(), "a");
        assert_eq!(
            buf[(1, 0)].symbol(),
            " ",
            "right-edge wide lead degrades to blank"
        );
        assert_eq!(
            buf[(2, 0)].symbol(),
            "N",
            "the neighbor column outside the draw area must be untouched"
        );
    }

    #[test]
    fn a_cursor_outside_the_grid_is_not_drawn_in_the_pad_region() {
        // Regression: a (malformed) cursor at col/row >= the grid dims but inside the
        // padded viewport must not paint a phantom cursor in the pad.
        let mut s = text_snapshot(&["ab"]); // 2x1 grid
        s.cursor = Cursor {
            row: 0,
            col: 5, // beyond grid.cols (2)
            shape: CursorShape::Block,
            visible: true,
        };
        s.cursor_color = rgb(255, 0, 0);
        let buf = render_to(&s, 0, 0, 6, 2); // viewport larger than the grid
        for x in 0..6 {
            assert_ne!(
                buf[(x, 0)].bg,
                RColor::Rgb(255, 0, 0),
                "no phantom cursor at col {x}"
            );
        }
    }

    #[test]
    fn a_bar_or_underline_cursor_underlines_the_cell() {
        let mut s = text_snapshot(&["ab"]);
        s.cursor = Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Underline,
            visible: true,
        };
        let buf = render_to(&s, 0, 0, 2, 1);
        assert!(buf[(0, 0)].modifier.contains(Modifier::UNDERLINED));
        // A bar cursor behaves the same in a TUI cell.
        s.cursor.shape = CursorShape::Bar;
        let buf = render_to(&s, 0, 0, 2, 1);
        assert!(buf[(0, 0)].modifier.contains(Modifier::UNDERLINED));
    }

    #[test]
    fn a_block_cursor_over_an_inverse_cell_clears_reversed() {
        // Regression: a block cursor on an INVERSE cell must clear REVERSED, else the
        // re-swap would hide the cursor inversion.
        let mut s = text_snapshot(&["a"]);
        s.cells[0].attrs = CellAttrs::INVERSE;
        s.cursor = cursor(0, 0, true);
        s.cursor_color = rgb(255, 0, 0);
        let buf = render_to(&s, 0, 0, 1, 1);
        assert!(!buf[(0, 0)].modifier.contains(Modifier::REVERSED));
        assert_eq!(buf[(0, 0)].bg, RColor::Rgb(255, 0, 0));
    }

    // ---- title sanitization (§13 / line 96) --------------------------------

    #[test]
    fn sanitized_title_strips_escape_bytes() {
        let mut s = text_snapshot(&["a"]);
        s.title = Some("ti\x1b[31mtle\x07".to_string()); // CSI + BEL
        assert_eq!(sanitized_title(&s).as_deref(), Some("ti[31mtle"));
    }

    #[test]
    fn sanitized_title_is_none_when_absent_or_all_stripped() {
        let mut s = text_snapshot(&["a"]);
        s.title = None;
        assert_eq!(sanitized_title(&s), None);
        s.title = Some("\x1b\x07\x00".to_string()); // all control → empty → None
        assert_eq!(sanitized_title(&s), None);
    }

    // ---- render_attach (the AttachState composition) -----------------------

    fn snapshot_msg(cols: u16, rows: u16, fill_ch: char) -> HostToViewer {
        let cells = (0..cols as usize * rows as usize)
            .map(|_| Cell {
                glyph: fill_ch.to_string(),
                ..Cell::blank()
            })
            .collect();
        HostToViewer::Snapshot(ScreenSnapshot {
            cols,
            rows,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(200, 200, 200),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(255, 255, 255),
            title: None,
            seq: 1,
        })
    }

    fn buf_contains(buf: &Buffer, needle: &str) -> bool {
        (0..buf.area.height).any(|y| row_text(buf, y).contains(needle))
    }

    #[test]
    fn render_attach_shows_a_placeholder_before_the_first_snapshot() {
        let st = AttachState::new(10, 3);
        let area = Rect::new(0, 0, 10, 3);
        let mut buf = Buffer::empty(area);
        render_attach(&st, area, &mut buf);
        assert!(buf_contains(&buf, "connecting"));
    }

    #[test]
    fn render_attach_placeholder_clears_stale_buffer_content() {
        // Self-containment: rendering the no-grid placeholder over a dirty buffer must
        // not leave stale glyphs (it fills its area first).
        let area = Rect::new(0, 0, 10, 3);
        let mut buf = Buffer::empty(area);
        for x in 0..10 {
            buf[(x, 0)].set_symbol("Z");
        }
        let st = AttachState::new(10, 3);
        render_attach(&st, area, &mut buf);
        assert!(!buf_contains(&buf, "Z"), "stale content must be cleared");
    }

    #[test]
    fn render_attach_draws_the_grid_then_the_exit_banner() {
        let mut st = AttachState::new(40, 3);
        st.apply(snapshot_msg(40, 3, '.'));
        let area = Rect::new(0, 0, 40, 3);
        let mut buf = Buffer::empty(area);
        render_attach(&st, area, &mut buf);
        // Grid content present (top row of dots), no banner yet.
        assert_eq!(row_text(&buf, 0), ".".repeat(40));
        assert!(!buf_contains(&buf, "exited"));

        // After Exited, the bottom row carries the read-only banner.
        st.apply(HostToViewer::Exited { exit_code: Some(7) });
        let mut buf2 = Buffer::empty(area);
        render_attach(&st, area, &mut buf2);
        assert!(buf_contains(&buf2, "code 7"));
        assert!(buf_contains(&buf2, "read-only"));
        // The banner sits on the bottom row.
        assert!(row_text(&buf2, 2).contains("code 7"));
    }

    #[test]
    fn render_attach_honors_observer_pan() {
        // An observer in a 2x2 view over a larger grid, panned, sees the window.
        let mut st = AttachState::new(2, 2);
        st.apply(HostToViewer::Attached {
            granted_role: Role::Observer,
            reason: None,
            cols: 4,
            rows: 4,
            seq: 0,
        });
        // 4x4 grid: rows "0000","1111","2222","3333".
        let cells: Vec<Cell> = (0..4)
            .flat_map(|r| {
                (0..4).map(move |_| Cell {
                    glyph: std::char::from_digit(r, 10).unwrap().to_string(),
                    ..Cell::blank()
                })
            })
            .collect();
        st.apply(HostToViewer::Snapshot(ScreenSnapshot {
            cols: 4,
            rows: 4,
            cells,
            cursor: cursor(0, 0, false),
            default_fg: rgb(1, 1, 1),
            default_bg: rgb(0, 0, 0),
            cursor_color: rgb(9, 9, 9),
            title: None,
            seq: 1,
        }));
        st.pan_by(2, 2); // clamped to (2,2) max for a 4x4 grid in a 2x2 view
        let area = Rect::new(0, 0, 2, 2);
        let mut buf = Buffer::empty(area);
        render_attach(&st, area, &mut buf);
        assert_eq!(row_text(&buf, 0), "22");
        assert_eq!(row_text(&buf, 1), "33");
    }

    #[test]
    fn a_zero_sized_area_is_a_no_op() {
        let s = text_snapshot(&["a"]);
        let area = Rect::new(0, 0, 0, 0);
        let mut buf = Buffer::empty(Rect::new(0, 0, 1, 1));
        render_grid(&s, 0, 0, area, &mut buf); // must not panic
    }
}
