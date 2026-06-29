//! The `ratatui` rendering layer (spec §6.2, §7.3, §13).
//!
//! Two views, both **pure** (they take state + a target [`Buffer`](ratatui::buffer::Buffer) and draw — no
//! terminal I/O, no async), so each is exhaustively unit-testable against a
//! `ratatui::buffer::Buffer` without a real terminal (the app event loop in a later
//! unit owns the `crossterm` backend + the draw loop):
//!
//! - [`grid`] — the **neutral-grid widget**: it blits a reconstructed
//!   [`ScreenSnapshot`](crawmux_core::screen::ScreenSnapshot) (the viewer runs no VT
//!   engine, D30) into a `Buffer`, mapping each [`Cell`](crawmux_core::grid::Cell) to
//!   a styled glyph (RGB / effective-default colors + rendition attributes), drawing
//!   the cursor, honoring wide/continuation cells, and clipping/padding to the
//!   observer pan offset (§6.4).
//! - [`dashboard`] — the **DashboardClient view**: the §8.4-sorted
//!   [`RenderRow`](crate::dashboard::RenderRow)s as a table (attention-colored status,
//!   selection highlight, self-controlled de-emphasis) plus a detail pane.
//!
//! AIDEV-NOTE (§13 boundary): the **dashboard** strings are already
//! [`Sanitized`](crate::dashboard::Sanitized) (the type enforces it) so the table
//! writes them verbatim. The **attach grid** is the operator's faithful view of the
//! program's own screen, so individual cell glyphs are rendered as-is (they are
//! parsed graphemes from the host's VT engine, never raw escape/control bytes — the
//! engine consumes those). The one program-sourced grid string that is NOT already
//! sanitized is the OSC-set **title** (it is only length-capped on the wire,
//! [`cap_title`](crawmux_core::screen::cap_title)); [`grid::sanitized_title`] is the
//! single render-time entry point that runs it through the §13 sanitizer (line 96).

use ratatui::style::{Color as RColor, Style};
use ratatui::text::Line;

use crawmux_core::grid::{Color, Rgb};

pub mod dashboard;
pub mod grid;

pub use dashboard::{format_relative, render_dashboard};
pub use grid::{render_attach, render_grid, sanitized_title};

/// A neutral [`Rgb`] → a concrete ratatui truecolor.
#[must_use]
pub(crate) fn rgb_color(c: Rgb) -> RColor {
    RColor::Rgb(c.r, c.g, c.b)
}

/// Resolve a cell [`Color`] to a concrete ratatui color, substituting the snapshot's
/// effective `default` for [`Color::Default`] (§7.3 — the viewer holds no palette).
#[must_use]
pub(crate) fn to_ratatui_color(c: Color, default: Rgb) -> RColor {
    match c {
        Color::Rgb(rgb) => rgb_color(rgb),
        Color::Default => rgb_color(default),
    }
}

/// Truncate/pad `s` to **exactly** `width` display columns (not chars), so wide
/// (CJK/emoji) text cannot push later table columns out of alignment. Over-long
/// text is truncated with a trailing `…`; short text is right-padded with spaces.
#[must_use]
pub(crate) fn fit(s: &str, width: usize) -> String {
    use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};
    if width == 0 {
        return String::new();
    }
    let total = UnicodeWidthStr::width(s);
    if total <= width {
        let mut out = s.to_string();
        out.push_str(&" ".repeat(width - total));
        return out;
    }
    // Reserve one column for the ellipsis.
    let budget = width - 1;
    let mut used = 0usize;
    let mut out = String::new();
    for ch in s.chars() {
        let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + cw > budget {
            break;
        }
        used += cw;
        out.push(ch);
    }
    out.push('…');
    used += 1;
    if used < width {
        out.push_str(&" ".repeat(width - used));
    }
    out
}

/// Greedy word-wrap `text` to at most `width` display columns per line (used by the
/// detail pane's free-text). A single word longer than `width` is hard-split. An
/// empty input yields a single empty line so callers can render a blank row.
#[must_use]
pub(crate) fn wrap(text: &str, width: usize) -> Vec<String> {
    use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};
    if width == 0 {
        return vec![String::new()];
    }
    let mut lines: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut cur_w = 0usize;
    for word in text.split_whitespace() {
        let ww = UnicodeWidthStr::width(word);
        if ww > width {
            // Hard-split an over-long word across lines.
            if !cur.is_empty() {
                lines.push(std::mem::take(&mut cur));
            }
            let mut piece = String::new();
            let mut piece_w = 0usize;
            for ch in word.chars() {
                let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
                if cw > width {
                    // A single glyph wider than the whole line (only at width 1 with a
                    // wide glyph): flush the piece and emit a width-bounded placeholder
                    // so the "at most width columns" contract is never violated.
                    if !piece.is_empty() {
                        lines.push(std::mem::take(&mut piece));
                        piece_w = 0;
                    }
                    lines.push(fit(&ch.to_string(), width));
                    continue;
                }
                if piece_w + cw > width {
                    lines.push(std::mem::take(&mut piece));
                    piece_w = 0;
                }
                piece.push(ch);
                piece_w += cw;
            }
            cur = piece;
            cur_w = piece_w;
            continue;
        }
        // +1 for the joining space when the line is non-empty.
        let need = if cur.is_empty() { ww } else { cur_w + 1 + ww };
        if need > width {
            lines.push(std::mem::take(&mut cur));
            cur.push_str(word);
            cur_w = ww;
        } else {
            if !cur.is_empty() {
                cur.push(' ');
                cur_w += 1;
            }
            cur.push_str(word);
            cur_w += ww;
        }
    }
    // Capture the final partial line. Avoid appending a spurious trailing empty line
    // when the last action already flushed (e.g. an over-wide glyph), but still yield
    // one empty line for empty input.
    if !cur.is_empty() || lines.is_empty() {
        lines.push(cur);
    }
    lines
}

/// Fill `area` with blank cells in `style` (symbol `" "`), overwriting any prior
/// content — the deterministic background for a region (pad area / selected row /
/// a view's whole area). `Terminal::draw` does reset the frame buffer each draw, but
/// the render fns do not assume that (they may draw into a sub-region of a buffer the
/// caller manages, and tests render into reused buffers), so each clears what it owns.
pub(crate) fn fill(area: ratatui::layout::Rect, style: Style, buf: &mut ratatui::buffer::Buffer) {
    for y in area.top()..area.bottom() {
        for x in area.left()..area.right() {
            if let Some(cell) = buf.cell_mut((x, y)) {
                cell.reset();
                cell.set_style(style);
            }
        }
    }
}

/// Draw `msg` centered in `area` (used for the empty-dashboard / connecting states).
pub(crate) fn render_centered_message(
    area: ratatui::layout::Rect,
    buf: &mut ratatui::buffer::Buffer,
    msg: &str,
    style: Style,
) {
    use unicode_width::UnicodeWidthStr;
    if area.width == 0 || area.height == 0 {
        return;
    }
    let w = UnicodeWidthStr::width(msg).min(area.width as usize) as u16;
    let x = area.x + (area.width.saturating_sub(w)) / 2;
    let y = area.y + area.height / 2;
    let line = Line::styled(msg.to_string(), style);
    buf.set_line(x, y, &line, w);
}

#[cfg(test)]
mod tests {
    use super::{fit, wrap};
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn fit_pads_short_text_to_exact_width() {
        assert_eq!(fit("ab", 5), "ab   ");
        assert_eq!(fit("", 3), "   ");
        assert_eq!(fit("abc", 3), "abc");
    }

    #[test]
    fn fit_truncates_long_text_with_an_ellipsis() {
        assert_eq!(fit("abcdef", 4), "abc…");
        // The result is always exactly `width` display columns.
        assert_eq!(UnicodeWidthStr::width(fit("abcdef", 4).as_str()), 4);
        assert_eq!(fit("abc", 1), "…");
        assert_eq!(fit("abc", 0), "");
    }

    #[test]
    fn fit_is_display_width_correct_for_wide_glyphs() {
        // "世界" is 4 columns; fitting to 3 reserves 1 for the ellipsis, so only the
        // first wide glyph fits (2 cols) + "…" (1 col) = 3 columns exactly.
        let out = fit("世界", 3);
        assert_eq!(UnicodeWidthStr::width(out.as_str()), 3);
        assert_eq!(out, "世…");
        // Padding a wide glyph accounts for its 2-column width.
        assert_eq!(fit("世", 4), "世  ");
        assert_eq!(UnicodeWidthStr::width(fit("世", 4).as_str()), 4);
    }

    #[test]
    fn wrap_breaks_on_word_boundaries() {
        assert_eq!(wrap("one two three", 7), vec!["one two", "three"]);
        assert_eq!(wrap("", 10), vec![""]);
        assert_eq!(wrap("short", 10), vec!["short"]);
    }

    #[test]
    fn wrap_hard_splits_an_over_long_word() {
        // A word longer than the width is split across lines, each within the width.
        let lines = wrap("abcdefghij", 4);
        assert!(lines
            .iter()
            .all(|l| UnicodeWidthStr::width(l.as_str()) <= 4));
        assert_eq!(lines.concat(), "abcdefghij");
    }

    #[test]
    fn wrap_zero_width_yields_one_empty_line() {
        assert_eq!(wrap("anything here", 0), vec![""]);
    }

    #[test]
    fn wrap_width_one_with_a_wide_glyph_stays_within_width_and_has_no_blank_line() {
        // Regression: a 2-column glyph on a width-1 line must be a width-bounded
        // placeholder, and must not produce a spurious leading/trailing empty line.
        let lines = wrap("世界", 1);
        assert!(
            lines
                .iter()
                .all(|l| UnicodeWidthStr::width(l.as_str()) <= 1),
            "every line within width 1: {lines:?}"
        );
        assert!(
            lines.iter().all(|l| !l.is_empty()),
            "no spurious empty lines: {lines:?}"
        );
    }
}
