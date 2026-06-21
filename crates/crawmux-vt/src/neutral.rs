//! Backend-independent neutral-grid operations (spec §7.4): diffing two
//! [`ScreenSnapshot`]s into a [`ScreenDelta`], and applying a delta back onto a
//! snapshot (viewer reconstruction + golden round-trip tests).
//!
//! `full_diff` here is the correct, unoptimized baseline (per-row changed runs →
//! `PutCells`). The `Scroll`/`ClearRegion` optimizations and the render-state
//! dirty-row fast path are layered on at M1 (§7.4); `apply_delta` already handles
//! all three `DeltaOp` variants so an optimized producer round-trips.

use crawmux_core::grid::Cell;
use crawmux_core::screen::{DeltaOp, ScreenDelta, ScreenSnapshot, TitleDelta};

/// Canonicalize a cell glyph to the neutral blank convention: a lone space is
/// visually identical to a blank cell, so it maps to the empty string
/// ([`Cell::blank`](crawmux_core::grid::Cell::blank)'s glyph). Backends differ on
/// how they report a blank (`vt100`/`libghostty` give `""`, `alacritty` gives
/// `" "`); normalizing in every backend keeps the **wire output identical** across
/// them (the bg/fg/attrs still carry any styling on a "blank" cell).
#[must_use]
pub fn normalize_glyph(glyph: String) -> String {
    if glyph == " " {
        String::new()
    } else {
        glyph
    }
}

/// The §7.4 frame decision for sending a viewer from `baseline` to `current`: a
/// dimension change is communicated by a **fresh snapshot**, never a delta.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// Dimensions changed (or first frame) — send the full snapshot, reset baseline.
    Snapshot(ScreenSnapshot),
    /// Same dimensions — send an incremental delta.
    Delta(ScreenDelta),
}

/// Decide the frame to send for `baseline` → `current` (§7.4): a `Snapshot` if
/// the dimensions differ (resize), otherwise a `Delta`. This is the **safe entry
/// point** — [`full_diff`] itself assumes equal dimensions.
#[must_use]
pub fn frame_for(baseline: &ScreenSnapshot, current: &ScreenSnapshot) -> Frame {
    if (baseline.cols, baseline.rows) != (current.cols, current.rows) {
        Frame::Snapshot(current.clone())
    } else {
        Frame::Delta(full_diff(baseline, current))
    }
}

/// Diff `baseline` → `current` into a [`ScreenDelta`] (§7.4). Emits one
/// `PutCells` per maximal changed run per row, plus cursor / effective-default /
/// title changes. `current.seq` is carried.
///
/// # Panics
/// Asserts the two snapshots share `cols`×`rows`: a resize is a fresh
/// [`ScreenSnapshot`], never a delta (§7.4). A delta across a dimension change is
/// un-applyable, so this is a caller bug, not a runtime condition — use
/// [`frame_for`], which never calls `full_diff` with mismatched dimensions.
#[must_use]
pub fn full_diff(baseline: &ScreenSnapshot, current: &ScreenSnapshot) -> ScreenDelta {
    assert_eq!(
        (baseline.cols, baseline.rows),
        (current.cols, current.rows),
        "full_diff requires equal dimensions; a resize is a fresh snapshot (§7.4) — use frame_for",
    );

    let cols = current.cols;
    let rows = current.rows;
    let mut ops = Vec::new();

    for row in 0..rows {
        let mut col = 0u16;
        while col < cols {
            if cell_at(current, col, row, cols) == cell_at(baseline, col, row, cols) {
                col += 1;
                continue;
            }
            // Start of a changed run — extend while cells differ.
            let start = col;
            let mut run = Vec::new();
            while col < cols
                && cell_at(current, col, row, cols) != cell_at(baseline, col, row, cols)
            {
                run.push(cell_at(current, col, row, cols).clone());
                col += 1;
            }
            ops.push(DeltaOp::PutCells {
                row,
                col: start,
                cells: run,
            });
        }
    }

    ScreenDelta {
        ops,
        cursor: current.cursor,
        default_fg: changed(baseline.default_fg, current.default_fg),
        default_bg: changed(baseline.default_bg, current.default_bg),
        cursor_color: changed(baseline.cursor_color, current.cursor_color),
        title: if baseline.title == current.title {
            TitleDelta::Unchanged
        } else {
            TitleDelta::Set(current.title.clone())
        },
        seq: current.seq,
    }
}

/// Apply `delta` onto `snapshot` in place (viewer reconstruction, §7.4). After
/// this, `snapshot` equals the producer's grid at `delta.seq`.
///
/// `cols`/`rows` are unchanged (a resize arrives as a fresh snapshot). Ops that
/// reference out-of-bounds positions are clamped/skipped defensively.
pub fn apply_delta(snapshot: &mut ScreenSnapshot, delta: &ScreenDelta) {
    let cols = snapshot.cols;
    let rows = snapshot.rows;
    for op in &delta.ops {
        match op {
            DeltaOp::PutCells { row, col, cells } => {
                if *row >= rows {
                    continue;
                }
                for (i, cell) in cells.iter().enumerate() {
                    let c = *col as usize + i;
                    if c >= cols as usize {
                        break;
                    }
                    let idx = *row as usize * cols as usize + c;
                    snapshot.cells[idx] = cell.clone();
                }
            }
            DeltaOp::ClearRegion {
                row,
                col,
                rows: h,
                cols: w,
            } => {
                for r in *row..(row.saturating_add(*h)).min(rows) {
                    for c in *col..(col.saturating_add(*w)).min(cols) {
                        let idx = r as usize * cols as usize + c as usize;
                        snapshot.cells[idx] = Cell::blank();
                    }
                }
            }
            DeltaOp::Scroll { top, bottom, count } => {
                scroll_region(snapshot, *top, *bottom, *count);
            }
        }
    }
    snapshot.cursor = delta.cursor;
    if let Some(fg) = delta.default_fg {
        snapshot.default_fg = fg;
    }
    if let Some(bg) = delta.default_bg {
        snapshot.default_bg = bg;
    }
    if let Some(cc) = delta.cursor_color {
        snapshot.cursor_color = cc;
    }
    if let TitleDelta::Set(t) = &delta.title {
        snapshot.title = t.clone();
    }
    snapshot.seq = delta.seq;

    // Defense-in-depth: a future optimized/dirty-row producer (M1) could emit an
    // op that bisects a wide glyph; catch the §7.3 invariant break in debug.
    #[cfg(debug_assertions)]
    debug_assert_wide_cell_invariant(snapshot);
}

/// Debug-only check of the §7.3 wide-cell invariant on a reconstructed grid: a
/// `Wide` lead is immediately followed by a `Continuation` (and never sits in the
/// last column), and a `Continuation` is immediately preceded by a `Wide`. A
/// malformed delta (e.g. a `ClearRegion` edge that bisects a wide glyph) trips
/// this rather than silently mis-rendering.
#[cfg(debug_assertions)]
fn debug_assert_wide_cell_invariant(s: &ScreenSnapshot) {
    use crawmux_core::grid::CellWidth;
    let cols = s.cols as usize;
    for row in 0..s.rows as usize {
        for col in 0..cols {
            match s.cells[row * cols + col].width {
                CellWidth::Wide => {
                    debug_assert!(
                        col + 1 < cols
                            && s.cells[row * cols + col + 1].width == CellWidth::Continuation,
                        "wide-cell invariant: Wide at ({row},{col}) lacks a trailing Continuation",
                    );
                }
                CellWidth::Continuation => {
                    debug_assert!(
                        col > 0 && s.cells[row * cols + col - 1].width == CellWidth::Wide,
                        "wide-cell invariant: orphan Continuation at ({row},{col})",
                    );
                }
                CellWidth::Single => {}
            }
        }
    }
}

/// Scroll rows `[top, bottom]` (inclusive) by `count` (positive = content up).
/// Vacated rows become blank. Out-of-range bounds are clamped.
fn scroll_region(snapshot: &mut ScreenSnapshot, top: u16, bottom: u16, count: i16) {
    let cols = snapshot.cols as usize;
    let rows = snapshot.rows;
    if rows == 0 || count == 0 {
        return;
    }
    // Clamp an over-broad bottom to the last row (rather than dropping the op).
    let bottom = bottom.min(rows - 1);
    if top > bottom {
        return;
    }
    let top = top as usize;
    let bottom = bottom as usize;
    let height = bottom - top + 1;
    let shift = count.unsigned_abs() as usize;
    let row =
        |snapshot: &ScreenSnapshot, r: usize| snapshot.cells[r * cols..r * cols + cols].to_vec();
    if shift >= height {
        // Everything scrolls away.
        for r in top..=bottom {
            blank_row(snapshot, r, cols);
        }
        return;
    }
    if count > 0 {
        // Content moves up: row r takes row r+shift; bottom `shift` rows blanked.
        for r in top..=(bottom - shift) {
            let src = row(snapshot, r + shift);
            snapshot.cells[r * cols..r * cols + cols].clone_from_slice(&src);
        }
        for r in (bottom - shift + 1)..=bottom {
            blank_row(snapshot, r, cols);
        }
    } else {
        // Content moves down: row r takes row r-shift; top `shift` rows blanked.
        for r in (top + shift..=bottom).rev() {
            let src = row(snapshot, r - shift);
            snapshot.cells[r * cols..r * cols + cols].clone_from_slice(&src);
        }
        for r in top..(top + shift) {
            blank_row(snapshot, r, cols);
        }
    }
}

fn blank_row(snapshot: &mut ScreenSnapshot, r: usize, cols: usize) {
    for c in 0..cols {
        snapshot.cells[r * cols + c] = Cell::blank();
    }
}

fn cell_at(s: &ScreenSnapshot, col: u16, row: u16, cols: u16) -> &Cell {
    &s.cells[row as usize * cols as usize + col as usize]
}

fn changed<T: PartialEq>(old: T, new: T) -> Option<T> {
    (old != new).then_some(new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::grid::{Cell, Color, Cursor, CursorShape, Rgb};

    fn snap(cols: u16, rows: u16, fill: char, seq: u64) -> ScreenSnapshot {
        let cell = |ch: char| Cell {
            glyph: ch.to_string(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: Default::default(),
            width: crawmux_core::grid::CellWidth::Single,
        };
        ScreenSnapshot {
            cols,
            rows,
            cells: vec![cell(fill); cols as usize * rows as usize],
            cursor: Cursor {
                row: 0,
                col: 0,
                shape: CursorShape::Block,
                visible: true,
            },
            default_fg: Rgb::new(0xcc, 0xcc, 0xcc),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(0xff, 0xff, 0xff),
            title: None,
            seq,
        }
    }

    fn put(s: &mut ScreenSnapshot, col: u16, row: u16, ch: char) {
        let cols = s.cols;
        s.cells[row as usize * cols as usize + col as usize].glyph = ch.to_string();
    }

    #[test]
    fn frame_for_resize_is_snapshot_same_dims_is_delta() {
        let a = snap(10, 3, 'x', 1);
        let same = snap(10, 3, 'y', 2);
        match frame_for(&a, &same) {
            Frame::Delta(_) => {}
            Frame::Snapshot(_) => panic!("equal dims must produce a Delta"),
        }
        let resized = snap(12, 3, 'x', 2);
        match frame_for(&a, &resized) {
            Frame::Snapshot(s) => assert_eq!((s.cols, s.rows), (12, 3)),
            Frame::Delta(_) => panic!("a resize must produce a fresh Snapshot (§7.4)"),
        }
    }

    #[test]
    fn identical_snapshots_produce_empty_delta() {
        let a = snap(10, 3, 'x', 1);
        let b = snap(10, 3, 'x', 2);
        let d = full_diff(&a, &b);
        assert!(d.ops.is_empty());
        assert_eq!(d.title, TitleDelta::Unchanged);
        assert_eq!(d.default_fg, None);
        assert_eq!(d.seq, 2);
    }

    #[test]
    fn single_run_change_is_one_putcells() {
        let a = snap(10, 2, '.', 1);
        let mut b = snap(10, 2, '.', 2);
        put(&mut b, 3, 1, 'A');
        put(&mut b, 4, 1, 'B');
        let d = full_diff(&a, &b);
        assert_eq!(d.ops.len(), 1);
        match &d.ops[0] {
            DeltaOp::PutCells { row, col, cells } => {
                assert_eq!((*row, *col), (1, 3));
                assert_eq!(cells.len(), 2);
                assert_eq!(cells[0].glyph, "A");
            }
            other => panic!("expected PutCells, got {other:?}"),
        }
    }

    #[test]
    fn two_runs_in_a_row_are_two_putcells() {
        let a = snap(10, 1, '.', 1);
        let mut b = snap(10, 1, '.', 2);
        put(&mut b, 1, 0, 'A');
        put(&mut b, 7, 0, 'B'); // gap of unchanged cells between
        let d = full_diff(&a, &b);
        assert_eq!(d.ops.len(), 2);
    }

    #[test]
    fn default_color_and_title_changes_are_carried() {
        let a = snap(4, 1, '.', 1);
        let mut b = snap(4, 1, '.', 2);
        b.default_bg = Rgb::new(1, 2, 3);
        b.title = Some("hi".into());
        let d = full_diff(&a, &b);
        assert_eq!(d.default_bg, Some(Rgb::new(1, 2, 3)));
        assert_eq!(d.default_fg, None);
        assert_eq!(d.title, TitleDelta::Set(Some("hi".into())));
    }

    #[test]
    fn diff_then_apply_round_trips() {
        let a = snap(12, 5, '.', 1);
        let mut b = snap(12, 5, '.', 7);
        put(&mut b, 0, 0, 'H');
        put(&mut b, 11, 4, 'Z');
        b.title = Some("t".into());
        b.cursor.col = 5;
        let d = full_diff(&a, &b);
        let mut recon = a.clone();
        apply_delta(&mut recon, &d);
        assert_eq!(recon, b, "applying the delta reconstructs the new snapshot");
    }

    fn wide(glyph: &str) -> Cell {
        Cell {
            glyph: glyph.to_string(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: Default::default(),
            width: crawmux_core::grid::CellWidth::Wide,
        }
    }
    fn cont() -> Cell {
        Cell {
            glyph: String::new(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: Default::default(),
            width: crawmux_core::grid::CellWidth::Continuation,
        }
    }

    #[test]
    fn wide_cell_pair_round_trips_and_satisfies_invariant() {
        let a = snap(6, 2, '.', 1);
        let mut b = snap(6, 2, '.', 2);
        // A wide glyph at row 0 cols 1..=2 (lead Wide + trailing Continuation).
        b.cells[1] = wide("你");
        b.cells[2] = cont();
        let d = full_diff(&a, &b);
        let mut recon = a.clone();
        apply_delta(&mut recon, &d); // internally debug-asserts the invariant
        assert_eq!(recon, b);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "orphan Continuation")]
    fn apply_delta_rejects_orphan_continuation_in_debug() {
        let mut s = snap(4, 1, '.', 1);
        let bad = ScreenDelta {
            ops: vec![DeltaOp::PutCells {
                row: 0,
                col: 2,
                cells: vec![cont()], // a Continuation with no preceding Wide
            }],
            cursor: s.cursor,
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Unchanged,
            seq: 2,
        };
        apply_delta(&mut s, &bad);
    }

    #[test]
    fn scroll_up_then_apply_matches_manual_scroll() {
        // Build a snapshot whose rows are 'a','b','c','d' then scroll [0,3] up 1.
        let mut s = snap(3, 4, '.', 1);
        for (r, ch) in ['a', 'b', 'c', 'd'].iter().enumerate() {
            for c in 0..3 {
                put(&mut s, c, r as u16, *ch);
            }
        }
        let mut scrolled = s.clone();
        let delta = ScreenDelta {
            ops: vec![DeltaOp::Scroll {
                top: 0,
                bottom: 3,
                count: 1,
            }],
            cursor: s.cursor,
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Unchanged,
            seq: 2,
        };
        apply_delta(&mut scrolled, &delta);
        // Row 0 now 'b', row 1 'c', row 2 'd', row 3 blank.
        assert_eq!(scrolled.cells[0].glyph, "b");
        assert_eq!(scrolled.cells[3].glyph, "c");
        assert_eq!(scrolled.cells[6].glyph, "d");
        assert_eq!(scrolled.cells[9].glyph, "", "vacated last row is blank");
    }
}
