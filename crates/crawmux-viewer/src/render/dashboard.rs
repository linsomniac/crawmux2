//! The DashboardClient view (spec §6.2, §6.5, §8.4): the §8.4-ranked
//! [`RenderRow`]s as a table (attention-colored status, liveness/summary badge,
//! selection highlight, self-controlled de-emphasis) plus a per-row detail pane
//! (full description/note + status history). Pure — draws into a [`Buffer`].
//!
//! AIDEV-NOTE: every string written here is either a crate-owned static label or a
//! [`Sanitized`](crate::dashboard::Sanitized) field rendered verbatim — the §13
//! "sanitize before render" rule is already a type invariant on [`RenderRow`], so no
//! re-sanitization happens at this layer (cf. the grid title, which is not).

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};

use crawmux_core::status::{Liveness, Status};
use crawmux_core::wire::viewer_coord::HistoryEvent;

use super::{fill, fit, render_centered_message, wrap};
use crate::dashboard::{attention_tier, RenderRow};

/// Format `then_ms` as a compact age relative to `now_ms`: `s`/`m`/`h`/`d`. A
/// future timestamp (clock skew) clamps to `0s`.
#[must_use]
pub fn format_relative(now_ms: u64, then_ms: u64) -> String {
    let secs = now_ms.saturating_sub(then_ms) / 1000;
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86_400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86_400)
    }
}

/// The §6.5 dashboard view: header + the ranked table + (optionally) a detail pane
/// for the selected row + a key-hint footer. `selected` indexes `rows` (clamped);
/// `history` is the loaded status history for the selected row (may be empty).
pub fn render_dashboard(
    rows: &[RenderRow],
    selected: usize,
    show_detail: bool,
    history: &[HistoryEvent],
    now_ms: u64,
    area: Rect,
    buf: &mut Buffer,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    // Clear the whole area first so this view is self-contained: empty/short rows,
    // a collapsed detail pane, or a shrunk session list never leave stale content
    // (the table/detail paths only paint the cells they use).
    fill(area, Style::default(), buf);
    // Header + footer when there is room; otherwise give everything to the body.
    let (body, header, footer) = if area.height >= 3 {
        (
            Rect {
                y: area.y + 1,
                height: area.height - 2,
                ..area
            },
            Some(Rect { height: 1, ..area }),
            Some(Rect {
                y: area.bottom() - 1,
                height: 1,
                ..area
            }),
        )
    } else {
        (area, None, None)
    };
    if let Some(h) = header {
        render_header(rows.len(), h, buf);
    }
    if let Some(f) = footer {
        render_footer(f, buf);
    }

    if rows.is_empty() {
        render_centered_message(
            body,
            buf,
            "no sessions",
            Style::default().add_modifier(Modifier::DIM),
        );
        return;
    }

    let sel = selected.min(rows.len() - 1);
    let (table_area, detail_area) = if show_detail && body.height >= 5 {
        let detail_h = (body.height / 3).clamp(3, body.height.saturating_sub(2));
        (
            Rect {
                height: body.height - detail_h,
                ..body
            },
            Some(Rect {
                y: body.y + (body.height - detail_h),
                height: detail_h,
                ..body
            }),
        )
    } else {
        (body, None)
    };

    render_table(rows, sel, now_ms, table_area, buf);
    if let Some(da) = detail_area {
        render_detail(&rows[sel], history, now_ms, da, buf);
    }
}

fn render_header(count: usize, area: Rect, buf: &mut Buffer) {
    let label = format!("crawmux — {count} session(s)");
    let line = Line::styled(label, Style::default().add_modifier(Modifier::BOLD));
    buf.set_line(area.x, area.y, &line, area.width);
}

fn render_footer(area: Rect, buf: &mut Buffer) {
    // The §6.5 default keymap, condensed.
    let hints = "j/k move  Enter attach  S steal  n/d/t/l edit  K kill  x dismiss  Tab detail  r refresh  q quit";
    let line = Line::styled(
        hints.to_string(),
        Style::default().add_modifier(Modifier::DIM),
    );
    buf.set_line(area.x, area.y, &line, area.width);
}

/// Column widths for the table, derived from the available width. The
/// description/note column absorbs the remainder; on a too-narrow terminal it
/// collapses to 0 and trailing columns clip (no panic).
struct Cols {
    name: usize,
    status: usize,
    program: usize,
    activity: usize,
    desc: usize,
    host: usize,
}

fn columns(total_width: u16) -> Cols {
    let total = total_width as usize;
    let name = 16;
    let status = 24;
    let program = 12;
    let activity = 5;
    let host = 12;
    let seps = 5; // five single-space inter-column separators
    let fixed = name + status + program + activity + host + seps;
    Cols {
        name,
        status,
        program,
        activity,
        desc: total.saturating_sub(fixed),
        host,
    }
}

fn render_table(rows: &[RenderRow], sel: usize, now_ms: u64, area: Rect, buf: &mut Buffer) {
    if area.height == 0 {
        return;
    }
    let cols = columns(area.width);
    // Column-header row.
    buf.set_line(area.x, area.y, &table_header_line(&cols), area.width);
    let data = Rect {
        y: area.y + 1,
        height: area.height - 1,
        ..area
    };
    if data.height == 0 {
        return;
    }
    let visible = data.height as usize;
    // Scroll so the selected row stays in view.
    let first = if sel >= visible { sel - visible + 1 } else { 0 };
    for (i, row) in rows.iter().enumerate().skip(first).take(visible) {
        let y = data.y + (i - first) as u16;
        render_row(
            row,
            &cols,
            now_ms,
            i == sel,
            Rect {
                y,
                height: 1,
                ..data
            },
            buf,
        );
    }
}

fn table_header_line(cols: &Cols) -> Line<'static> {
    let spans = vec![
        Span::raw(fit("NAME", cols.name)),
        Span::raw(" "),
        Span::raw(fit("STATUS", cols.status)),
        Span::raw(" "),
        Span::raw(fit("PROGRAM", cols.program)),
        Span::raw(" "),
        Span::raw(fit("ACT", cols.activity)),
        Span::raw(" "),
        Span::raw(fit("DESCRIPTION", cols.desc)),
        Span::raw(" "),
        Span::raw(fit("HOST", cols.host)),
    ];
    Line::from(spans).style(Style::default().add_modifier(Modifier::BOLD | Modifier::UNDERLINED))
}

fn render_row(
    row: &RenderRow,
    cols: &Cols,
    now_ms: u64,
    selected: bool,
    area: Rect,
    buf: &mut Buffer,
) {
    let mut row_mod = Modifier::empty();
    if selected {
        row_mod |= Modifier::REVERSED;
    }
    if row.self_controlled {
        row_mod |= Modifier::DIM;
    }
    // A selected row gets a full-width highlight background first (set_line only
    // paints the content's width).
    if selected {
        fill(area, Style::default().add_modifier(row_mod), buf);
    }

    // Name: fall back to the (safe) instance id when unset, so every row is identifiable.
    let name_text = if row.name.is_blank() {
        row.instance_id.as_str().to_string()
    } else {
        row.name.as_str().to_string()
    };
    let spans = vec![
        Span::raw(fit(&name_text, cols.name)),
        Span::raw(" "),
        Span::styled(
            fit(&status_text(row), cols.status),
            Style::default().fg(tier_color(row)),
        ),
        Span::raw(" "),
        Span::raw(fit(row.program.as_str(), cols.program)),
        Span::raw(" "),
        Span::raw(fit_right(
            &format_relative(now_ms, row.last_activity_at),
            cols.activity,
        )),
        Span::raw(" "),
        Span::raw(fit(&row.description_note_column(), cols.desc)),
        Span::raw(" "),
        Span::raw(fit(row.host_label.as_str(), cols.host)),
    ];
    let line = Line::from(spans).style(Style::default().add_modifier(row_mod));
    buf.set_line(area.x, area.y, &line, area.width);
}

/// The status-column text: the most specific label (`status_summary` when it adds
/// information, else the bare `status`) plus the exit code and stale badge. The bare
/// status is still conveyed by the tier color and shown in full in the detail pane,
/// so preferring the summary keeps the narrow column informative (e.g.
/// `awaiting-permission:Bash` rather than the redundant `waiting-input …`).
fn status_text(row: &RenderRow) -> String {
    let summary = row.status_summary.as_str();
    let mut s = if !summary.is_empty() && summary != row.status.as_str() {
        summary.to_string()
    } else {
        row.status.as_str().to_string()
    };
    if row.status == Status::Exited {
        if let Some(code) = row.exit_code {
            s.push_str(&format!(" [{code}]"));
        }
    }
    if matches!(row.liveness, Liveness::Stale) {
        s.push_str(" ~stale");
    }
    s
}

/// The status color, keyed by the §8.4 attention tier (most-urgent → most-saturated).
fn tier_color(row: &RenderRow) -> Color {
    match attention_tier(row.status, row.attention) {
        1 => Color::Yellow,       // WAITING_INPUT — needs the operator now
        2 => Color::Red,          // IDLE(error)
        3 => Color::Green,        // IDLE
        4 => Color::DarkGray,     // EXITED
        5 => Color::Magenta,      // WORKING(stalled)
        6 => Color::LightMagenta, // degraded
        7 => Color::LightRed,     // WORKING(denied)
        8 => Color::DarkGray,     // UNKNOWN
        9 => Color::Cyan,         // WORKING
        _ => Color::Blue,         // STARTING (10)
    }
}

/// Right-align `s` within `w` columns (left-pad with spaces); truncates if too wide.
fn fit_right(s: &str, w: usize) -> String {
    use unicode_width::UnicodeWidthStr;
    let width = UnicodeWidthStr::width(s);
    if width >= w {
        return fit(s, w);
    }
    format!("{}{}", " ".repeat(w - width), s)
}

fn render_detail(
    row: &RenderRow,
    history: &[HistoryEvent],
    now_ms: u64,
    area: Rect,
    buf: &mut Buffer,
) {
    if area.height == 0 {
        return;
    }
    // A separator rule at the top of the pane.
    let rule = "─".repeat(area.width as usize);
    buf.set_line(
        area.x,
        area.y,
        &Line::styled(rule, Style::default().add_modifier(Modifier::DIM)),
        area.width,
    );
    let inner = Rect {
        y: area.y + 1,
        height: area.height - 1,
        ..area
    };
    if inner.height == 0 {
        return;
    }

    let dim = Style::default().add_modifier(Modifier::DIM);
    let bold = Style::default().add_modifier(Modifier::BOLD);
    let name_text = if row.name.is_blank() {
        row.instance_id.as_str().to_string()
    } else {
        row.name.as_str().to_string()
    };

    // The detail pane has room for the full status: the bare status enum AND the
    // (more specific) summary, unlike the summary-primary table cell.
    let summary = row.status_summary.as_str();
    let detail_status = if summary.is_empty() || summary == row.status.as_str() {
        status_text(row)
    } else {
        format!("{} ({})", row.status.as_str(), status_text(row))
    };

    let mut lines: Vec<Line> = Vec::new();
    lines.push(Line::styled(format!("Detail: {name_text}"), bold));
    lines.push(Line::raw(format!(
        "program {}   cwd {}",
        row.program.as_str(),
        row.cwd.as_str()
    )));
    lines.push(Line::raw(format!(
        "host {}   status {detail_status}",
        row.host_label.as_str(),
    )));
    if let Some(label) = &row.manual_label {
        lines.push(Line::raw(format!("label {}", label.as_str())));
    }

    let wrap_w = inner.width as usize;
    if !row.description.is_blank() {
        lines.push(Line::styled("description".to_string(), dim));
        lines.extend(
            wrap(row.description.as_str(), wrap_w)
                .into_iter()
                .map(Line::raw),
        );
    }
    if let Some(note) = &row.note {
        lines.push(Line::styled("note".to_string(), dim));
        lines.extend(wrap(note.as_str(), wrap_w).into_iter().map(Line::raw));
    }
    if row.description.is_blank() && row.note.is_none() {
        lines.extend(
            wrap(&row.description_note_column(), wrap_w)
                .into_iter()
                .map(Line::raw),
        );
    }

    lines.push(Line::styled("history".to_string(), dim));
    if history.is_empty() {
        lines.push(Line::raw("(none)".to_string()));
    } else {
        for ev in history {
            lines.push(Line::raw(format!(
                "{:>5}  {}",
                format_relative(now_ms, ev.ts),
                ev.status.as_str()
            )));
        }
    }

    for (i, line) in lines.iter().enumerate() {
        if i as u16 >= inner.height {
            break;
        }
        buf.set_line(inner.x, inner.y + i as u16, line, inner.width);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{AttentionReason, StatusSummary, SummaryTail};
    use crawmux_core::wire::viewer_coord::InstanceInfo;
    use crawmux_core::wire::{AttachEndpoint, HostId};

    fn hid() -> HostId {
        HostId::parse("00000000-0000-0000-0000-000000000000").unwrap()
    }

    fn info(id: &str, status: Status) -> InstanceInfo {
        InstanceInfo {
            host_id: hid(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).unwrap(),
            name: "build".into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/home/u/p".into(),
            status,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1_000,
            started_at: 1_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/i.sock".into()),
        }
    }

    fn row(id: &str, status: Status) -> RenderRow {
        RenderRow::project(&info(id, status), false)
    }

    fn render(rows: &[RenderRow], selected: usize, show_detail: bool, w: u16, h: u16) -> Buffer {
        render_with_history(rows, selected, show_detail, &[], w, h)
    }

    fn render_with_history(
        rows: &[RenderRow],
        selected: usize,
        show_detail: bool,
        history: &[HistoryEvent],
        w: u16,
        h: u16,
    ) -> Buffer {
        let area = Rect::new(0, 0, w, h);
        let mut buf = Buffer::empty(area);
        render_dashboard(rows, selected, show_detail, history, 1_000, area, &mut buf);
        buf
    }

    fn row_text(buf: &Buffer, y: u16) -> String {
        (0..buf.area.width)
            .map(|x| buf[(x, y)].symbol())
            .collect::<String>()
    }

    fn buf_contains(buf: &Buffer, needle: &str) -> bool {
        (0..buf.area.height).any(|y| row_text(buf, y).contains(needle))
    }

    // ---- format_relative ---------------------------------------------------

    #[test]
    fn relative_time_units() {
        assert_eq!(format_relative(10_000, 10_000), "0s");
        assert_eq!(format_relative(45_000, 40_000), "5s");
        assert_eq!(format_relative(200_000, 20_000), "3m");
        assert_eq!(format_relative(7_200_000, 0), "2h");
        assert_eq!(format_relative(200_000_000, 0), "2d");
        // Future timestamp (skew) clamps to 0s, never underflows.
        assert_eq!(format_relative(1_000, 9_000), "0s");
    }

    // ---- table rendering ---------------------------------------------------

    #[test]
    fn the_header_reports_the_session_count() {
        let rows = [row("AAAAAAAA", Status::Working)];
        let buf = render(&rows, 0, false, 100, 10);
        assert!(buf_contains(&buf, "crawmux"));
        assert!(buf_contains(&buf, "1 session"));
    }

    #[test]
    fn an_empty_dashboard_shows_a_placeholder() {
        let buf = render(&[], 0, false, 40, 10);
        assert!(buf_contains(&buf, "no sessions"));
    }

    #[test]
    fn a_row_renders_name_status_program_and_host() {
        let rows = [row("AAAAAAAA", Status::Working)];
        let buf = render(&rows, 0, false, 100, 6);
        // Data starts at y=2 (y0 header, y1 column header).
        let line = row_text(&buf, 2);
        assert!(line.contains("build"), "name: {line}");
        assert!(line.contains("working"), "status: {line}");
        assert!(line.contains("claude"), "program: {line}");
        assert!(line.contains("laptop"), "host: {line}");
    }

    #[test]
    fn the_status_cell_shows_the_specific_summary() {
        let mut i = info("AAAAAAAA", Status::WaitingInput);
        i.status_summary = Some(StatusSummary::AwaitingPermission {
            tool: SummaryTail::new("Bash"),
        });
        i.attention_reason = Some(AttentionReason::Permission);
        let rows = [RenderRow::project(&i, false)];
        // Table row: the specific summary fills the (24-wide) status column.
        let buf = render(&rows, 0, false, 100, 6);
        assert!(buf_contains(&buf, "awaiting-permission:Bash"));
        // Detail pane shows BOTH the bare status and the summary.
        let detail = render(&rows, 0, true, 100, 30);
        assert!(buf_contains(
            &detail,
            "waiting-input (awaiting-permission:Bash)"
        ));
    }

    #[test]
    fn an_exited_row_shows_its_code_and_the_status_is_dimmed_color() {
        let mut i = info("AAAAAAAA", Status::Exited);
        i.exit_code = Some(3);
        let rows = [RenderRow::project(&i, false)];
        let buf = render(&rows, 0, false, 100, 6);
        assert!(buf_contains(&buf, "exited [3]"));
    }

    #[test]
    fn a_stale_row_shows_the_stale_badge() {
        let mut i = info("AAAAAAAA", Status::Working);
        i.liveness = Liveness::Stale;
        let rows = [RenderRow::project(&i, false)];
        let buf = render(&rows, 0, false, 100, 6);
        assert!(buf_contains(&buf, "~stale"));
    }

    #[test]
    fn the_selected_row_is_highlighted_reversed() {
        let rows = [
            row("AAAAAAAA", Status::Working),
            row("BBBBBBBB", Status::Working),
        ];
        let buf = render(&rows, 1, false, 100, 6);
        // Row 1 (the second data row) is at y=3 and is REVERSED across its width.
        let y = 3;
        assert!(
            (0..buf.area.width).all(|x| buf[(x, y)].modifier.contains(Modifier::REVERSED)),
            "selected row must be fully reversed"
        );
        // The unselected row is not reversed.
        assert!(!buf[(0, 2)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn a_self_controlled_row_is_dimmed() {
        // One self row, one not — sorted equal tier, self sinks last (model rule).
        let infos = [
            info("AAAAAAAA", Status::Working),
            info("BBBBBBBB", Status::Working),
        ];
        let rows = crate::dashboard::project_rows(
            infos.iter(),
            Some(&(hid(), InstanceId::parse("AAAAAAAA").unwrap())),
        );
        // Select the NON-self row so the self row's DIM isn't entangled with a
        // selection highlight (project_rows sorts the self row last within the tier).
        let other_idx = rows.iter().position(|r| !r.self_controlled).unwrap();
        let buf = render(&rows, other_idx, false, 100, 6);
        let self_idx = rows.iter().position(|r| r.self_controlled).unwrap();
        let y = 2 + self_idx as u16;
        assert!(buf[(0, y)].modifier.contains(Modifier::DIM), "self row dim");
        let oy = 2 + other_idx as u16;
        assert!(!buf[(0, oy)].modifier.contains(Modifier::DIM));
    }

    #[test]
    fn the_status_color_tracks_the_attention_tier() {
        let waiting = {
            let mut i = info("AAAAAAAA", Status::WaitingInput);
            i.attention_reason = Some(AttentionReason::Permission);
            RenderRow::project(&i, false)
        };
        assert_eq!(tier_color(&waiting), Color::Yellow);
        assert_eq!(tier_color(&row("BBBBBBBB", Status::Working)), Color::Cyan);
        assert_eq!(tier_color(&row("CCCCCCCC", Status::Starting)), Color::Blue);
    }

    #[test]
    fn the_table_scrolls_to_keep_the_selection_visible() {
        // 10 rows with distinct names, a body that fits only a few; selecting the
        // last must scroll it into view (the name, not the id, is shown).
        let rows: Vec<RenderRow> = (0..10)
            .map(|n| {
                let mut i = info(&format!("{n}0000000"), Status::Working);
                i.name = format!("sess{n}");
                RenderRow::project(&i, false)
            })
            .collect();
        // height 6 → header(1)+footer(1) → body 4 → table header(1) → 3 data rows.
        let buf = render(&rows, 9, false, 100, 6);
        // The selected (last) row's name must be visible somewhere in the table.
        assert!(
            buf_contains(&buf, "sess9"),
            "selected row scrolled into view"
        );
        // The first row should have scrolled off.
        assert!(!buf_contains(&buf, "sess0 "), "first row scrolled off");
    }

    // ---- detail pane -------------------------------------------------------

    #[test]
    fn the_detail_pane_shows_full_description_and_history() {
        let mut i = info("AAAAAAAA", Status::Working);
        i.description = "a fairly long description that the detail pane shows in full".into();
        let rows = [RenderRow::project(&i, false)];
        let history = [
            HistoryEvent {
                ts: 500,
                status: Status::Starting,
            },
            HistoryEvent {
                ts: 900,
                status: Status::Working,
            },
        ];
        let buf = render_with_history(&rows, 0, true, &history, 80, 30);
        assert!(buf_contains(&buf, "Detail:"));
        assert!(buf_contains(&buf, "description"));
        assert!(buf_contains(&buf, "fairly long description"));
        assert!(buf_contains(&buf, "history"));
        // History statuses appear.
        assert!(buf_contains(&buf, "starting"));
    }

    #[test]
    fn the_detail_pane_falls_back_when_no_description_or_note() {
        let rows = [row("AAAAAAAA", Status::Working)]; // empty desc/note
        let buf = render_with_history(&rows, 0, true, &[], 80, 30);
        // §6.2 fallback: name + cwd + program.
        assert!(buf_contains(&buf, "build /home/u/p claude"));
        assert!(buf_contains(&buf, "(none)"), "no history → (none)");
    }

    #[test]
    fn detail_is_not_shown_when_toggled_off() {
        let rows = [row("AAAAAAAA", Status::Working)];
        let buf = render(&rows, 0, false, 80, 20);
        assert!(!buf_contains(&buf, "Detail:"));
    }

    #[test]
    fn render_dashboard_clears_stale_buffer_content() {
        // Self-containment: rendering over a dirty buffer (e.g. the session list
        // shrank) must not leave stale rows — render_dashboard fills its area first.
        let area = Rect::new(0, 0, 80, 10);
        let mut buf = Buffer::empty(area);
        for y in 0..10 {
            for x in 0..80 {
                buf[(x, y)].set_symbol("Z");
            }
        }
        let rows = [row("AAAAAAAA", Status::Working)];
        render_dashboard(&rows, 0, false, &[], 1_000, area, &mut buf);
        assert!(!buf_contains(&buf, "Z"), "stale content must be cleared");
    }
}
