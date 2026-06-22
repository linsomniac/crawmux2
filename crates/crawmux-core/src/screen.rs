//! Screen snapshot / delta wire bodies (spec §7.4) and the default grid bounds
//! (§7.3/§14).
//!
//! A resize is **never** a delta — it is communicated by a fresh
//! [`ScreenSnapshot`], which alone carries the authoritative `cols,rows`. A
//! [`ScreenDelta`] carries only changed regions and (when an `OSC 10/11/12`
//! change occurred) the new effective default colors.
//!
//! AIDEV-NOTE: `DeltaOp` and `TitleDelta` cross the postcard `VIEWER_HOST` wire,
//! which encodes a variant by **declaration index** — variant order is
//! wire-significant (add at the end, never reorder).
//! `tests::postcard_deltaop_indices_are_pinned` guards it.

use serde::{Deserialize, Serialize};

use crate::grid::{Cell, Cursor, Rgb};

/// Hard upper bound, in **bytes**, on a program-set terminal title as it crosses
/// the `VIEWER_HOST` wire (§7.3/§7.4).
///
/// A program can set an arbitrarily long title via `OSC 0/2`; left uncapped it
/// would let a single snapshot blow past the per-frame budget and break the
/// "a full `ScreenSnapshot` always fits `VIEWER_HOST`" guarantee (§7.3/§7.4).
/// The host therefore truncates the title (on a UTF-8 char boundary) to at most
/// this many bytes when building a [`ScreenSnapshot`]/[`ScreenDelta`], and the
/// frame-budget derivation ([`crate::config::Config::derived_max_frame_bytes`])
/// includes this allowance so the guarantee holds analytically.
///
/// 2048 bytes is a generous bound: far beyond any realistic window title (xterm's
/// own title is bounded well below this) yet a negligible addition to the
/// multi-megabyte worst-case grid frame.
pub const MAX_TITLE_BYTES: usize = 2048;

/// Truncate a program-set terminal title to at most [`MAX_TITLE_BYTES`] bytes on a
/// UTF-8 char boundary (never splitting a scalar), returning the (possibly
/// shortened) title unchanged when it already fits. `None` passes through.
///
/// This is the single shared cap every VT backend applies at the point the title
/// enters a [`ScreenSnapshot`], so the wire bound is enforced uniformly (and a
/// [`ScreenDelta`]'s `TitleDelta::Set(Some(_))`, derived from a capped snapshot,
/// inherits the bound). It is purely a length bound — TUI-safety sanitization of
/// the title content is a separate render-time concern (see [`ScreenSnapshot::title`]).
#[must_use]
pub fn cap_title(title: Option<String>) -> Option<String> {
    title.map(|mut t| {
        if t.len() > MAX_TITLE_BYTES {
            // Floor to the largest char boundary <= MAX_TITLE_BYTES so we never
            // split a multi-byte scalar (which would yield invalid UTF-8 / a panic
            // on a non-boundary `truncate`).
            let mut end = MAX_TITLE_BYTES;
            while end > 0 && !t.is_char_boundary(end) {
                end -= 1;
            }
            t.truncate(end);
        }
        t
    })
}

/// Default grid bounds (§7.3/§14). The actual values are configurable; these are
/// the defaults the config layer (§14) starts from, and the host rejects at
/// startup any config whose derived worst-case frame would exceed the hard frame
/// ceiling (§7.3).
pub mod limits {
    /// Default maximum columns (§7.3 — a generous-but-realistic terminal).
    pub const DEFAULT_MAX_COLS: u16 = 400;
    /// Default maximum rows.
    pub const DEFAULT_MAX_ROWS: u16 = 160;
    /// Default maximum total cells.
    pub const DEFAULT_MAX_CELLS: u32 = 64_000;
    /// Default maximum bytes for a single cell's grapheme cluster.
    pub const DEFAULT_MAX_GLYPH_BYTES: usize = 64;
}

/// A full grid snapshot (§7.4): sent on attach, on any authoritative size change
/// (resize), and in response to `RequestSnapshot`. Resets the per-viewer baseline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenSnapshot {
    /// Authoritative column count.
    pub cols: u16,
    /// Authoritative row count.
    pub rows: u16,
    /// Row-major cells — always **exactly** `cols * rows` entries (one per
    /// column including every continuation slot, §7.3).
    pub cells: Vec<Cell>,
    /// Cursor state.
    pub cursor: Cursor,
    /// Effective terminal-default foreground (concrete RGB, §7.3).
    pub default_fg: Rgb,
    /// Effective terminal-default background.
    pub default_bg: Rgb,
    /// Effective cursor color.
    pub cursor_color: Rgb,
    /// The program-set terminal title, if any (sanitized before render, and
    /// length-capped to [`MAX_TITLE_BYTES`] when built — see [`cap_title`]).
    pub title: Option<String>,
    /// Monotonic per-instance sequence number.
    pub seq: u64,
}

/// One delta operation (§7.4). `Scroll` is an optional optimization the host
/// derives from its own successive-grid diff and must verify against that diff,
/// else emit `PutCells`/`ClearRegion` instead.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeltaOp {
    /// Replace a run of cells starting at (`row`, `col`) along the row.
    PutCells {
        row: u16,
        col: u16,
        cells: Vec<Cell>,
    },
    /// Clear a rectangular region to blank cells.
    ClearRegion {
        row: u16,
        col: u16,
        rows: u16,
        cols: u16,
    },
    /// Scroll rows `[top, bottom]` by `count` lines (positive = content moves up).
    Scroll { top: u16, bottom: u16, count: i16 },
}

/// A delta to the optional terminal title (§7.4). `Unchanged` on the vast
/// majority of frames; `Set(Some(s))` sets new title text; `Set(None)` clears a
/// previously-set title.
///
/// This three-state form (rather than a plain `Option<String>`, where `None`
/// would be ambiguous between "unchanged" and "cleared") makes "the title was
/// cleared" representable — so a viewer never keeps a **stale** title until the
/// next snapshot. (The default-color delta fields below stay `Option<Rgb>`
/// because the *effective* default color is always concrete: it has no "absent"
/// state, so `None` = "unchanged" is unambiguous there.)
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TitleDelta {
    /// The title did not change this frame.
    #[default]
    Unchanged,
    /// The title changed: `Some(text)` set new text, `None` cleared it.
    Set(Option<String>),
}

/// An incremental update (§7.4). Carries **no** `cols,rows` (a resize is a fresh
/// [`ScreenSnapshot`]); the default-color fields appear only when an
/// `OSC 10/11/12` change occurred since the last frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenDelta {
    /// The ordered operations to apply to the viewer's baseline grid.
    pub ops: Vec<DeltaOp>,
    /// Cursor state after applying `ops`.
    pub cursor: Cursor,
    /// New effective default foreground, if it changed.
    pub default_fg: Option<Rgb>,
    /// New effective default background, if it changed.
    pub default_bg: Option<Rgb>,
    /// New effective cursor color, if it changed.
    pub cursor_color: Option<Rgb>,
    /// Title change this frame (`Unchanged` / set / cleared).
    pub title: TitleDelta,
    /// Monotonic per-instance sequence number.
    pub seq: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::{Cell, CellWidth, Color, CursorShape};

    fn cursor() -> Cursor {
        Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    #[test]
    fn snapshot_roundtrip() {
        let snap = ScreenSnapshot {
            cols: 2,
            rows: 1,
            cells: vec![Cell::blank(), Cell::blank()],
            cursor: cursor(),
            default_fg: Rgb::new(200, 200, 200),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(255, 255, 255),
            title: Some("hello".into()),
            seq: 7,
        };
        let bytes = postcard::to_allocvec(&snap).unwrap();
        assert_eq!(
            postcard::from_bytes::<ScreenSnapshot>(&bytes).unwrap(),
            snap
        );
    }

    #[test]
    fn delta_roundtrip_with_each_op() {
        let delta = ScreenDelta {
            ops: vec![
                DeltaOp::PutCells {
                    row: 1,
                    col: 2,
                    cells: vec![Cell {
                        glyph: "x".into(),
                        fg: Color::Default,
                        bg: Color::Default,
                        attrs: Default::default(),
                        width: CellWidth::Single,
                    }],
                },
                DeltaOp::ClearRegion {
                    row: 0,
                    col: 0,
                    rows: 2,
                    cols: 2,
                },
                DeltaOp::Scroll {
                    top: 0,
                    bottom: 23,
                    count: -3,
                },
            ],
            cursor: cursor(),
            default_fg: None,
            default_bg: Some(Rgb::new(1, 1, 1)),
            cursor_color: None,
            title: TitleDelta::Unchanged,
            seq: 9,
        };
        let bytes = postcard::to_allocvec(&delta).unwrap();
        assert_eq!(postcard::from_bytes::<ScreenDelta>(&bytes).unwrap(), delta);
    }

    #[test]
    fn title_delta_three_states_roundtrip() {
        // Unchanged, set-to-text, and cleared are all distinct + round-trip.
        for t in [
            TitleDelta::Unchanged,
            TitleDelta::Set(Some("new title".into())),
            TitleDelta::Set(None),
        ] {
            let bytes = postcard::to_allocvec(&t).unwrap();
            assert_eq!(postcard::from_bytes::<TitleDelta>(&bytes).unwrap(), t);
        }
        // The whole point: "unchanged" and "cleared" are NOT equal.
        assert_ne!(TitleDelta::Unchanged, TitleDelta::Set(None));
        assert_eq!(TitleDelta::default(), TitleDelta::Unchanged);
    }

    #[test]
    fn delta_has_no_dimensions() {
        // Compile-time guarantee the delta carries no cols/rows: this fails to
        // compile if such fields are ever added (a §7.4 invariant).
        fn _assert_no_dims(d: &ScreenDelta) {
            let ScreenDelta {
                ops: _,
                cursor: _,
                default_fg: _,
                default_bg: _,
                cursor_color: _,
                title: _,
                seq: _,
            } = d;
        }
    }

    #[test]
    fn cap_title_passes_through_short_and_none() {
        assert_eq!(cap_title(None), None);
        assert_eq!(cap_title(Some("short".into())), Some("short".into()));
        // A title exactly at the cap is unchanged.
        let exact = "a".repeat(MAX_TITLE_BYTES);
        assert_eq!(cap_title(Some(exact.clone())), Some(exact));
    }

    #[test]
    fn cap_title_truncates_to_byte_bound_on_char_boundary() {
        // An over-long ASCII title is truncated to exactly MAX_TITLE_BYTES.
        let long = "x".repeat(MAX_TITLE_BYTES * 3);
        let capped = cap_title(Some(long)).unwrap();
        assert_eq!(capped.len(), MAX_TITLE_BYTES);

        // A multi-byte scalar straddling the cap is never split: the result is
        // valid UTF-8 and ends on a char boundary, length <= MAX_TITLE_BYTES.
        // '€' is 3 bytes; choose a count so the boundary lands mid-scalar.
        let euros = "€".repeat(MAX_TITLE_BYTES); // 3 * MAX_TITLE_BYTES bytes
        let capped = cap_title(Some(euros)).unwrap();
        assert!(capped.len() <= MAX_TITLE_BYTES);
        // The whole-scalar invariant: length is a multiple of 3 (no split '€').
        assert_eq!(capped.len() % 3, 0);
        assert!(capped.chars().all(|c| c == '€'));
        // std::str is always valid UTF-8; this just documents the guarantee.
        assert!(std::str::from_utf8(capped.as_bytes()).is_ok());
    }

    #[test]
    fn default_limits() {
        assert_eq!(limits::DEFAULT_MAX_COLS, 400);
        assert_eq!(limits::DEFAULT_MAX_ROWS, 160);
        assert_eq!(limits::DEFAULT_MAX_CELLS, 64_000);
        assert_eq!(limits::DEFAULT_MAX_GLYPH_BYTES, 64);
    }

    /// Pin DeltaOp postcard variant indices (declaration order is wire-significant
    /// under postcard — see the module AIDEV-NOTE).
    #[test]
    fn postcard_deltaop_indices_are_pinned() {
        fn idx<T: serde::Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        assert_eq!(
            idx(&DeltaOp::PutCells {
                row: 0,
                col: 0,
                cells: vec![]
            }),
            0
        );
        assert_eq!(
            idx(&DeltaOp::ClearRegion {
                row: 0,
                col: 0,
                rows: 0,
                cols: 0
            }),
            1
        );
        assert_eq!(
            idx(&DeltaOp::Scroll {
                top: 0,
                bottom: 0,
                count: 0
            }),
            2
        );
        // TitleDelta is also wire-order-significant.
        assert_eq!(idx(&TitleDelta::Unchanged), 0);
        assert_eq!(idx(&TitleDelta::Set(None)), 1);
    }
}
