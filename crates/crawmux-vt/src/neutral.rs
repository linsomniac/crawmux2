//! Backend-independent neutral-grid operations (spec §7.4): diffing two
//! [`ScreenSnapshot`]s into a [`ScreenDelta`], and applying a delta back onto a
//! snapshot (viewer reconstruction + golden round-trip tests).
//!
//! `full_diff` emits the cheaper of a per-row `PutCells`/`ClearRegion` diff and a
//! verified whole-grid `Scroll` encoding (§7.4); `apply_delta` reconstructs from
//! all three `DeltaOp` variants. The remaining optimization — the per-viewer
//! render-state **dirty-row** accelerator (a rolling dirty union restricting the
//! compare, §7.4/§7.2(d)) — is owned by the ViewerHub at M5/M6, where the
//! per-viewer baselines exist (it is not a property of this backend-independent
//! diff).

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

/// Diff `baseline` → `current` into a [`ScreenDelta`] (§7.4).
///
/// Both candidate encodings reconstruct `current` exactly when applied to
/// `baseline` via [`apply_delta`]; `full_diff` emits the **cheaper**:
/// - the **plain** per-row diff — one `PutCells` per maximal changed run, or a
///   `ClearRegion` when the run is entirely blank cells; and
/// - a **`Scroll`-based** encoding when the change is (mostly) a vertical shift —
///   a single `Scroll` op plus the residual `PutCells`/`ClearRegion` for the rows
///   the scroll could not reproduce. Per §7.4 the `Scroll` candidate is
///   **verified** by replaying it onto a copy of `baseline` and is used only if it
///   reproduces `current` exactly *and* is strictly smaller; otherwise the plain
///   diff (always exact by construction) is used.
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

    // The plain per-row diff's estimated cost, in one clone-free pass. A vertical
    // `Scroll` is explored only when that cost is **substantial** — more than
    // roughly one screen row of re-sent cells — because below that a shift cannot
    // save enough to justify the scroll path's grid clone (gating on changed-*row*
    // count instead would wrongly skip a scroll of repeated/blank rows whose few
    // changed rows are nonetheless full-width). When a scroll wins, `plain_diff_ops`
    // (the only cell-cloning path) is never materialized; correctness is identical
    // either way — the scroll candidate is verified and used only if strictly
    // cheaper.
    let plain_cost = plain_diff_cost(baseline, current);
    let cols = current.cols as usize;
    let ops = if plain_cost == 0 {
        Vec::new()
    } else if plain_cost > cols * 4 {
        scroll_candidate_ops(baseline, current)
            .filter(|s| ops_cost(s) < plain_cost)
            .unwrap_or_else(|| plain_diff_ops(baseline, current))
    } else {
        plain_diff_ops(baseline, current)
    };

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

/// The plain per-row diff: one `PutCells` per maximal changed run, or a
/// `ClearRegion` when that run is entirely [`Cell::blank`] cells (a `ClearRegion`
/// carries no per-cell payload, so it is much smaller than `PutCells` of blanks).
/// Always reconstructs `current` exactly.
fn plain_diff_ops(baseline: &ScreenSnapshot, current: &ScreenSnapshot) -> Vec<DeltaOp> {
    let cols = current.cols;
    let rows = current.rows;
    let blank = Cell::blank();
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
            if run.iter().all(|c| *c == blank) {
                ops.push(DeltaOp::ClearRegion {
                    row,
                    col: start,
                    rows: 1,
                    cols: run.len() as u16,
                });
            } else {
                ops.push(DeltaOp::PutCells {
                    row,
                    col: start,
                    cells: run,
                });
            }
        }
    }
    ops
}

// Rough encoded-size weights for the cost heuristic (an *estimate*, not the exact
// postcard size — good enough to choose the cheaper of two exact encodings).
const PUTCELLS_HEADER: usize = 6; // op tag + row + col + length
const CLEAR_REGION_COST: usize = 8; // op tag + row/col/rows/cols
const SCROLL_COST: usize = 6; // op tag + top/bottom/count
/// Per-cell weight inside a `PutCells` run: fixed fields + the glyph bytes.
fn cell_cost(c: &Cell) -> usize {
    4 + c.glyph.len()
}

/// One **clone-free** pass over the grid computing the plain diff's estimated
/// encoded cost (using the same per-op formula as [`ops_cost`]). This lets
/// `full_diff` decide between plain and scroll *without* materializing (and
/// cloning the cells of) the plain ops when the scroll wins.
fn plain_diff_cost(baseline: &ScreenSnapshot, current: &ScreenSnapshot) -> usize {
    let cols = current.cols;
    let rows = current.rows;
    let blank = Cell::blank();
    let mut cost = 0usize;
    for row in 0..rows {
        let mut col = 0u16;
        while col < cols {
            if cell_at(current, col, row, cols) == cell_at(baseline, col, row, cols) {
                col += 1;
                continue;
            }
            let mut all_blank = true;
            let mut run_bytes = 0usize;
            while col < cols
                && cell_at(current, col, row, cols) != cell_at(baseline, col, row, cols)
            {
                let c = cell_at(current, col, row, cols);
                if *c != blank {
                    all_blank = false;
                }
                run_bytes += cell_cost(c);
                col += 1;
            }
            cost += if all_blank {
                CLEAR_REGION_COST
            } else {
                PUTCELLS_HEADER + run_bytes
            };
        }
    }
    cost
}

/// Try to express `baseline` → `current` as a whole-grid vertical `Scroll` plus a
/// residual diff. Returns `Some(ops)` **only if** the candidate reproduces
/// `current` exactly (§7.4 "must verify against that diff").
///
/// AIDEV-NOTE: only a **whole-grid** `Scroll { top: 0, bottom: rows-1 }` is
/// derived. Partial-region (DECSTBM) scroll detection is deliberately deferred —
/// the wire `DeltaOp::Scroll` already supports an arbitrary `{top,bottom}`, and the
/// verify + cost-fallback keep any unrecognized scroll correct (it just falls back
/// to `PutCells`/`ClearRegion`).
fn scroll_candidate_ops(
    baseline: &ScreenSnapshot,
    current: &ScreenSnapshot,
) -> Option<Vec<DeltaOp>> {
    let count = detect_scroll(baseline, current)?;
    let bottom = current.rows.saturating_sub(1);

    // The ONLY grid clone in this path: apply the candidate scroll, then diff the
    // residual against it.
    let mut scrolled = baseline.clone();
    scroll_region(&mut scrolled, 0, bottom, count);
    let residual = plain_diff_ops(&scrolled, current);

    // Verify (§7.4): applying the residual back onto `scrolled` must reproduce
    // `current`. The Scroll already produced `scrolled`, so this consumes it (no
    // second clone) and still guards `plain_diff_ops`/`scroll_region` against a bug.
    apply_cell_ops(&mut scrolled, &residual);
    if scrolled.cells != current.cells {
        return None;
    }

    let mut ops = Vec::with_capacity(1 + residual.len());
    ops.push(DeltaOp::Scroll {
        top: 0,
        bottom,
        count,
    });
    ops.extend(residual);
    Some(ops)
}

/// Detect the most likely whole-grid vertical scroll: the non-zero shift that
/// realigns the **most** rows between `baseline` and `current`. Positive = content
/// moved up, negative = down. `None` if no shift realigns any row.
///
/// Real terminal scrolling writes the new line *then* scrolls, so the fresh
/// content lands inside the overlap (not only in the freed row); requiring a full
/// overlap match would miss it. Matching as many rows as possible and letting the
/// residual diff carry the rest is what catches it. Row hashing keeps this cheap
/// (`O(rows²)` u64 compares + one `O(rows·cols)` hash pass). A hash collision can
/// only yield a *suboptimal* (cost-rejected) candidate, never an incorrect delta —
/// the residual is an exact diff of the scrolled grid and the result is verified.
fn detect_scroll(baseline: &ScreenSnapshot, current: &ScreenSnapshot) -> Option<i16> {
    let rows = current.rows as usize;
    let cols = current.cols as usize;
    let bh = row_hashes(baseline, cols);
    let ch = row_hashes(current, cols);

    let mut best_k: i16 = 0;
    let mut best_score = 0usize;
    for k in 1..rows {
        // Scroll up by k: current rows [0, rows-k) align with baseline rows [k, rows).
        let up = (0..rows - k).filter(|&i| ch[i] == bh[i + k]).count();
        if up > best_score {
            best_score = up;
            best_k = k as i16;
        }
        // Scroll down by k: current rows [k, rows) align with baseline rows [0, rows-k).
        let down = (0..rows - k).filter(|&i| ch[i + k] == bh[i]).count();
        if down > best_score {
            best_score = down;
            best_k = -(k as i16);
        }
    }
    (best_k != 0 && best_score >= 1).then_some(best_k)
}

/// Per-row hashes of a snapshot's grid (for cheap scroll alignment). The exact
/// hash function is unspecified — these values are transient and never persisted
/// or sent on the wire, and a collision only ever yields a cost-rejected /
/// residual-corrected candidate (see [`detect_scroll`]).
fn row_hashes(s: &ScreenSnapshot, cols: usize) -> Vec<u64> {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    (0..s.rows as usize)
        .map(|r| {
            let mut h = DefaultHasher::new();
            s.cells[r * cols..r * cols + cols].hash(&mut h);
            h.finish()
        })
        .collect()
}

/// An **estimated** encoded-size cost of a set of delta ops, for picking the
/// cheaper of two exact encodings. `PutCells` pays per cell (including its glyph
/// bytes, like [`plain_diff_cost`]); `ClearRegion`/`Scroll` are fixed-size. This is
/// a heuristic, not the exact postcard size — both candidates reconstruct
/// `current` exactly, so a mis-estimate only risks a slightly-larger frame, never
/// incorrectness.
fn ops_cost(ops: &[DeltaOp]) -> usize {
    ops.iter()
        .map(|op| match op {
            DeltaOp::PutCells { cells, .. } => {
                PUTCELLS_HEADER + cells.iter().map(cell_cost).sum::<usize>()
            }
            DeltaOp::ClearRegion { .. } => CLEAR_REGION_COST,
            DeltaOp::Scroll { .. } => SCROLL_COST,
        })
        .sum()
}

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

    // Defense-in-depth: a future optimized/dirty-row producer (M1) could emit an
    // op that bisects a wide glyph; catch the §7.3 invariant break in debug.
    #[cfg(debug_assertions)]
    debug_assert_wide_cell_invariant(snapshot);
}

/// Apply only the cell-affecting ops (`PutCells`/`ClearRegion`/`Scroll`) to a
/// snapshot's grid — shared by [`apply_delta`] and the scroll-candidate verify
/// (so the verify needs no probe `ScreenDelta` / `Vec` clone). Out-of-bounds
/// positions are clamped/skipped defensively.
fn apply_cell_ops(snapshot: &mut ScreenSnapshot, ops: &[DeltaOp]) {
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

    /// Build a snapshot from row strings: each char becomes a Single cell; a row
    /// shorter than `cols` is padded with blank cells (glyph "" == `Cell::blank`).
    fn row_snap(rows: &[&str], cols: u16, seq: u64) -> ScreenSnapshot {
        let mk = |ch: Option<char>| Cell {
            glyph: ch.map(|c| c.to_string()).unwrap_or_default(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: Default::default(),
            width: crawmux_core::grid::CellWidth::Single,
        };
        let mut cells = Vec::new();
        for r in rows {
            let chars: Vec<char> = r.chars().collect();
            for c in 0..cols as usize {
                cells.push(mk(chars.get(c).copied()));
            }
        }
        ScreenSnapshot {
            cols,
            rows: rows.len() as u16,
            cells,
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

    fn round_trips(base: &ScreenSnapshot, cur: &ScreenSnapshot) -> ScreenDelta {
        let d = full_diff(base, cur);
        let mut recon = base.clone();
        apply_delta(&mut recon, &d);
        assert_eq!(&recon, cur, "delta must reconstruct current exactly");
        d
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
    fn scroll_up_is_derived_and_round_trips() {
        let base = row_snap(&["aaa", "bbb", "ccc", "ddd", "eee", "fff"], 3, 1);
        // Content scrolled up by 2; two fresh rows at the bottom.
        let cur = row_snap(&["ccc", "ddd", "eee", "fff", "ggg", "hhh"], 3, 2);
        let d = round_trips(&base, &cur);
        assert!(
            matches!(
                d.ops.first(),
                Some(DeltaOp::Scroll {
                    top: 0,
                    bottom: 5,
                    count: 2
                })
            ),
            "leads with a Scroll(+2); got {:?}",
            d.ops
        );
        // And it is strictly cheaper than the plain per-row diff (every row moved).
        assert!(ops_cost(&d.ops) < ops_cost(&plain_diff_ops(&base, &cur)));
    }

    #[test]
    fn scroll_down_is_derived_and_round_trips() {
        let base = row_snap(&["111", "222", "333", "444"], 3, 1);
        let cur = row_snap(&["099", "111", "222", "333"], 3, 2); // scrolled down 1, new top row
        let d = round_trips(&base, &cur);
        assert!(
            matches!(
                d.ops.first(),
                Some(DeltaOp::Scroll {
                    top: 0,
                    bottom: 3,
                    count: -1
                })
            ),
            "leads with a Scroll(-1); got {:?}",
            d.ops
        );
    }

    #[test]
    fn scroll_plus_local_edit_round_trips() {
        let base = row_snap(&["aaa", "bbb", "ccc", "ddd"], 3, 1);
        // Scroll up 1, plus a stray edit in a shifted row.
        let mut cur = row_snap(&["bbb", "ccc", "ddd", "eee"], 3, 2);
        put(&mut cur, 1, 0, 'X'); // edit a non-bottom (shifted) row
        let d = round_trips(&base, &cur);
        // The scroll alone can't reproduce the edit; the residual carries it.
        assert!(d.ops.len() >= 2, "scroll + residual; got {:?}", d.ops);
    }

    #[test]
    fn cleared_row_uses_clear_region_not_putcells() {
        let base = row_snap(&["filled-row", "keep"], 10, 1);
        let cur = row_snap(&["", "keep"], 10, 2); // row 0 blanked
        let d = round_trips(&base, &cur);
        assert!(
            d.ops
                .iter()
                .any(|o| matches!(o, DeltaOp::ClearRegion { row: 0, .. })),
            "a blanked run becomes ClearRegion; got {:?}",
            d.ops
        );
        assert!(
            !d.ops.iter().any(|o| matches!(o, DeltaOp::PutCells { .. })),
            "no PutCells of blanks",
        );
    }

    #[test]
    fn small_edit_prefers_plain_over_scroll() {
        let base = row_snap(&["hello", "world", "abcde"], 5, 1);
        let mut cur = base.clone();
        cur.seq = 2;
        put(&mut cur, 0, 1, 'W'); // a single-cell change
        let d = round_trips(&base, &cur);
        assert!(
            !d.ops.iter().any(|o| matches!(o, DeltaOp::Scroll { .. })),
            "a one-cell edit is not encoded as a scroll; got {:?}",
            d.ops
        );
    }

    #[test]
    fn repeated_row_scroll_is_detected() {
        // A grid of mostly-identical rows that scrolls: only a couple of rows
        // *change*, but they are full-width, so a Scroll is far cheaper than the
        // plain diff. A changed-row-count gate would wrongly skip this; the
        // plain-cost gate must not.
        let base = row_snap(
            &["samerow", "samerow", "samerow", "samerow", "DIFFERENT"],
            12,
            1,
        );
        // == base scrolled up by 1 (a perfect scroll).
        let cur = row_snap(&["samerow", "samerow", "samerow", "DIFFERENT", ""], 12, 2);
        let d = round_trips(&base, &cur);
        assert!(
            d.ops.iter().any(|o| matches!(o, DeltaOp::Scroll { .. })),
            "a full-width scroll of repeated rows is encoded as a Scroll; got {:?}",
            d.ops
        );
    }

    #[test]
    fn one_row_grid_round_trips_without_scroll() {
        let base = row_snap(&["hello"], 5, 1);
        let mut cur = base.clone();
        cur.seq = 2;
        put(&mut cur, 0, 0, 'J');
        let d = round_trips(&base, &cur);
        assert!(
            !d.ops.iter().any(|o| matches!(o, DeltaOp::Scroll { .. })),
            "a 1-row grid cannot scroll"
        );
    }

    #[test]
    fn all_blank_no_change_is_empty_delta() {
        let base = row_snap(&["", "", ""], 6, 1); // every row blank
        let mut cur = base.clone();
        cur.seq = 2;
        let d = round_trips(&base, &cur);
        assert!(
            d.ops.is_empty(),
            "no change on an all-blank grid → empty delta; got {:?}",
            d.ops
        );
    }

    #[test]
    fn near_full_height_scroll_round_trips() {
        let base = row_snap(&["r0", "r1", "r2", "r3", "r4", "r5"], 3, 1);
        // Scroll up by rows-1: only baseline's last row survives, at the top.
        let cur = row_snap(&["r5", "n1", "n2", "n3", "n4", "n6"], 3, 2);
        round_trips(&base, &cur);
    }

    #[test]
    fn wide_glyph_preserved_through_diff() {
        let mut base = row_snap(&["....", "....", "...."], 6, 1);
        base.cells[2] = wide("世"); // wide lead at row0 col2
        base.cells[3] = cont(); // continuation at col3
        let mut cur = base.clone();
        cur.seq = 2;
        put(&mut cur, 0, 2, 'X'); // edit row2, away from the wide glyph
        round_trips(&base, &cur); // apply debug-asserts the wide invariant holds
    }

    #[test]
    fn wide_glyph_survives_a_scroll() {
        let mut base = row_snap(&["row0a", "WW xx", "row2c", "row3d", "row4e"], 6, 1);
        base.cells[6] = wide("世"); // wide pair at row1 cols 0..=1
        base.cells[7] = cont();
        // current = baseline scrolled up 1 (wide glyph moves to row0) + new bottom.
        let mut cur = base.clone();
        cur.seq = 2;
        scroll_region(&mut cur, 0, 4, 1);
        for c in 0..6 {
            cur.cells[4 * 6 + c].glyph = "z".to_string();
        }
        round_trips(&base, &cur);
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
