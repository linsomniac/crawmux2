//! The redaction primitive (spec §13/§16): a reusable way to log a payload's
//! shape — sizes, counts, metadata — **without** its body.
//!
//! Logs and the `--debug-protocol` trace must never carry raw `Input`,
//! `ScreenSnapshot`/`ScreenDelta` cells, `HookEvent` bodies, tokens, raw
//! `detail`, or `argv` argument values. Centralizing the redacted views here
//! (rather than relying on `Debug`) makes "what may be logged" auditable in one
//! place. A type that can appear in a log implements [`Redact`]; logging code
//! calls `.redact()` instead of using `{:?}`.

use crate::screen::{DeltaOp, ScreenDelta, ScreenSnapshot, TitleDelta};

/// A body-free, log-safe summary of a payload.
pub trait Redact {
    /// Render only sizes / counts / metadata — never the sensitive body.
    fn redact(&self) -> String;
}

/// Helper: `"present"`/`"absent"` for an optional field whose *value* must not be
/// logged (e.g. a program-set title that may echo sensitive output).
fn presence<T>(opt: &Option<T>) -> &'static str {
    if opt.is_some() {
        "present"
    } else {
        "absent"
    }
}

/// Helper: a `TitleDelta`'s *kind* only — never the title text itself.
fn title_change(t: &TitleDelta) -> &'static str {
    match t {
        TitleDelta::Unchanged => "unchanged",
        TitleDelta::Set(Some(_)) => "set",
        TitleDelta::Set(None) => "cleared",
    }
}

impl Redact for ScreenSnapshot {
    fn redact(&self) -> String {
        format!(
            "ScreenSnapshot{{cols={}, rows={}, cells={}, title={}, seq={}}}",
            self.cols,
            self.rows,
            self.cells.len(),
            presence(&self.title),
            self.seq,
        )
    }
}

impl Redact for ScreenDelta {
    fn redact(&self) -> String {
        // Summarize the ops by kind + count, never their cell contents.
        let mut put_cells = 0u32;
        let mut put_cell_count = 0usize;
        let mut clear_region = 0u32;
        let mut scroll = 0u32;
        for op in &self.ops {
            match op {
                DeltaOp::PutCells { cells, .. } => {
                    put_cells += 1;
                    put_cell_count += cells.len();
                }
                DeltaOp::ClearRegion { .. } => clear_region += 1,
                DeltaOp::Scroll { .. } => scroll += 1,
            }
        }
        format!(
            "ScreenDelta{{ops={}, put_cells={}({} cells), clear_region={}, scroll={}, \
             default_fg={}, default_bg={}, cursor_color={}, title={}, seq={}}}",
            self.ops.len(),
            put_cells,
            put_cell_count,
            clear_region,
            scroll,
            presence(&self.default_fg),
            presence(&self.default_bg),
            presence(&self.cursor_color),
            title_change(&self.title),
            self.seq,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::{Cell, Cursor, CursorShape, Rgb};

    fn cursor() -> Cursor {
        Cursor {
            row: 3,
            col: 4,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    #[test]
    fn snapshot_redaction_omits_cell_and_title_contents() {
        let snap = ScreenSnapshot {
            cols: 80,
            rows: 24,
            cells: vec![
                Cell {
                    glyph: "SECRET".into(),
                    ..Cell::blank()
                };
                3
            ],
            cursor: cursor(),
            default_fg: Rgb::new(1, 2, 3),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(9, 9, 9),
            title: Some("api_key=AKIASECRET".into()),
            seq: 42,
        };
        let r = snap.redact();
        assert!(!r.contains("SECRET"), "must not leak cell glyphs");
        assert!(!r.contains("AKIASECRET"), "must not leak the title text");
        assert!(r.contains("cells=3"));
        assert!(r.contains("title=present"));
        assert!(r.contains("seq=42"));
    }

    #[test]
    fn delta_redaction_counts_ops_without_contents() {
        let delta = ScreenDelta {
            ops: vec![
                DeltaOp::PutCells {
                    row: 0,
                    col: 0,
                    cells: vec![
                        Cell {
                            glyph: "TOPSECRET".into(),
                            ..Cell::blank()
                        };
                        5
                    ],
                },
                DeltaOp::ClearRegion {
                    row: 0,
                    col: 0,
                    rows: 1,
                    cols: 1,
                },
            ],
            cursor: cursor(),
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Set(Some("hidden".into())),
            seq: 5,
        };
        let r = delta.redact();
        assert!(!r.contains("TOPSECRET"));
        assert!(!r.contains("hidden"));
        assert!(r.contains("ops=2"));
        assert!(r.contains("put_cells=1(5 cells)"));
        assert!(r.contains("clear_region=1"));
        assert!(r.contains("title=set"));
    }
}
