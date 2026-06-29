//! Neutral-grid **reconstruction** (spec §7.4): apply a [`ScreenDelta`] onto a
//! baseline [`ScreenSnapshot`]. This is the viewer's half of the snapshot/delta
//! model — pure, backend-independent, and depending only on the core neutral types
//! — so it lives in `crawmux-core` where **both** the producer (`crawmux-vt`'s
//! `full_diff`, which uses these to verify a scroll candidate) and the consumer
//! (`crawmux-viewer`'s AttachClient, which cannot depend on `crawmux-vt`) can reach
//! it.
//!
//! AIDEV-NOTE: moved here from `crawmux-vt::neutral` at M5 5b-4 so the viewer can
//! reconstruct without depending on the VT engine crate (the dep graph forbids
//! `viewer → vt`). `crawmux-vt::neutral` re-exports [`apply_delta`] so its existing
//! consumers (vt100 backend, the backend-matrix + dod + viewer_hub tests) are
//! unchanged.

use crate::grid::Cell;
use crate::screen::{DeltaOp, ScreenDelta, ScreenSnapshot, TitleDelta};

/// Apply `delta` onto `snapshot` in place (viewer reconstruction, §7.4). After
/// this, `snapshot` equals the producer's grid at `delta.seq`.
///
/// `cols`/`rows` are unchanged (a resize arrives as a fresh snapshot). Ops that
/// reference out-of-bounds positions are clamped/skipped defensively.
pub fn apply_delta(snapshot: &mut ScreenSnapshot, delta: &ScreenDelta) {
    apply_cell_ops(snapshot, &delta.ops);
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

    // Defense-in-depth: a future optimized/dirty-row producer could emit an op that
    // bisects a wide glyph; catch the §7.3 invariant break in debug.
    #[cfg(debug_assertions)]
    debug_assert_wide_cell_invariant(snapshot);
}

/// Apply only the cell-affecting ops (`PutCells`/`ClearRegion`/`Scroll`) to a
/// snapshot's grid — shared by [`apply_delta`] and `crawmux-vt`'s scroll-candidate
/// verify (so the verify needs no probe `ScreenDelta` / `Vec` clone). Out-of-bounds
/// positions are clamped/skipped defensively.
pub fn apply_cell_ops(snapshot: &mut ScreenSnapshot, ops: &[DeltaOp]) {
    let cols = snapshot.cols;
    let rows = snapshot.rows;
    for op in ops {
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
}

/// Debug-only check of the §7.3 wide-cell invariant on a reconstructed grid: a
/// `Wide` lead is immediately followed by a `Continuation` (and never sits in the
/// last column), and a `Continuation` is immediately preceded by a `Wide`. A
/// malformed delta (e.g. a `ClearRegion` edge that bisects a wide glyph) trips
/// this rather than silently mis-rendering.
#[cfg(debug_assertions)]
fn debug_assert_wide_cell_invariant(s: &ScreenSnapshot) {
    use crate::grid::CellWidth;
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
pub fn scroll_region(snapshot: &mut ScreenSnapshot, top: u16, bottom: u16, count: i16) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::{Cell, Cursor, CursorShape, Rgb};
    use crate::screen::TitleDelta;

    fn cursor() -> Cursor {
        Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    /// A `cols`×`rows` grid filled with the ASCII char `fill`.
    fn snap(cols: u16, rows: u16, fill: char) -> ScreenSnapshot {
        let cells = (0..(cols as usize * rows as usize))
            .map(|_| Cell {
                glyph: fill.to_string(),
                ..Cell::blank()
            })
            .collect();
        ScreenSnapshot {
            cols,
            rows,
            cells,
            cursor: cursor(),
            default_fg: Rgb::new(200, 200, 200),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(255, 255, 255),
            title: None,
            seq: 0,
        }
    }

    fn glyphs(s: &ScreenSnapshot) -> Vec<String> {
        s.cells.iter().map(|c| c.glyph.clone()).collect()
    }

    #[test]
    fn apply_delta_updates_cells_cursor_colors_title_and_seq() {
        let mut s = snap(3, 1, '.');
        let delta = ScreenDelta {
            ops: vec![DeltaOp::PutCells {
                row: 0,
                col: 1,
                cells: vec![Cell {
                    glyph: "X".into(),
                    ..Cell::blank()
                }],
            }],
            cursor: Cursor { col: 2, ..cursor() },
            default_fg: Some(Rgb::new(1, 2, 3)),
            default_bg: Some(Rgb::new(4, 5, 6)),
            cursor_color: Some(Rgb::new(7, 8, 9)),
            title: TitleDelta::Set(Some("hi".into())),
            seq: 42,
        };
        apply_delta(&mut s, &delta);
        assert_eq!(glyphs(&s), vec![".", "X", "."]);
        assert_eq!(s.cursor.col, 2);
        assert_eq!(s.default_fg, Rgb::new(1, 2, 3));
        assert_eq!(s.default_bg, Rgb::new(4, 5, 6));
        assert_eq!(s.cursor_color, Rgb::new(7, 8, 9));
        assert_eq!(s.title.as_deref(), Some("hi"));
        assert_eq!(s.seq, 42);
    }

    #[test]
    fn out_of_bounds_putcells_are_clamped_or_skipped() {
        let mut s = snap(2, 2, '.');
        apply_cell_ops(
            &mut s,
            &[
                // row past the grid → skipped entirely.
                DeltaOp::PutCells {
                    row: 9,
                    col: 0,
                    cells: vec![Cell {
                        glyph: "Z".into(),
                        ..Cell::blank()
                    }],
                },
                // a run that overruns the row → the overrun is dropped.
                DeltaOp::PutCells {
                    row: 0,
                    col: 1,
                    cells: vec![
                        Cell {
                            glyph: "A".into(),
                            ..Cell::blank()
                        },
                        Cell {
                            glyph: "B".into(),
                            ..Cell::blank()
                        },
                    ],
                },
            ],
        );
        // Only (0,1)=A landed; (0,2) is out of the 2-wide row.
        assert_eq!(glyphs(&s), vec![".", "A", ".", "."]);
    }

    #[test]
    fn clear_region_clamps_to_the_grid() {
        let mut s = snap(3, 2, 'x');
        apply_cell_ops(
            &mut s,
            &[DeltaOp::ClearRegion {
                row: 1,
                col: 1,
                rows: 9,
                cols: 9,
            }],
        );
        // Row 0 untouched; row 1 cleared from col 1 (blank glyph = "").
        assert_eq!(glyphs(&s), vec!["x", "x", "x", "x", "", ""]);
    }

    #[test]
    fn scroll_up_and_down_blank_the_vacated_rows() {
        // 1 col × 3 rows: a/b/c.
        let rows = |a: &str, b: &str, c: &str| {
            let mut s = snap(1, 3, '.');
            s.cells[0].glyph = a.into();
            s.cells[1].glyph = b.into();
            s.cells[2].glyph = c.into();
            s
        };
        // Scroll up by 1 over [0,2]: b,c,<blank>. (blank glyph = "")
        let mut s = rows("a", "b", "c");
        scroll_region(&mut s, 0, 2, 1);
        assert_eq!(glyphs(&s), vec!["b", "c", ""]);

        // Scroll down by 1 over [0,2]: <blank>,a,b.
        let mut s = rows("a", "b", "c");
        scroll_region(&mut s, 0, 2, -1);
        assert_eq!(glyphs(&s), vec!["", "a", "b"]);

        // A shift >= height blanks everything.
        let mut s = rows("a", "b", "c");
        scroll_region(&mut s, 0, 2, 5);
        assert_eq!(glyphs(&s), vec!["", "", ""]);

        // count==0 is a no-op.
        let mut s = rows("a", "b", "c");
        scroll_region(&mut s, 0, 2, 0);
        assert_eq!(glyphs(&s), vec!["a", "b", "c"]);
    }
}
