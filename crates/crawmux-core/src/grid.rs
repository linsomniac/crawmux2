//! The neutral, backend-independent cell model (spec §7.3).
//!
//! Viewers render this model directly and run **no** VT engine of their own
//! (D30): the host resolves palette indices to concrete RGB and emits `Default`
//! for terminal-default colors, so there is no palette dependency on the wire.
//!
//! AIDEV-NOTE: these types cross the postcard `VIEWER_HOST` wire, which encodes
//! an enum variant by its **declaration index** (not the serde label). So
//! **variant order is wire-significant** for `Color`, `CellWidth`, `CursorShape`
//! (and `screen::DeltaOp`): add variants only at the end, never reorder.
//! `tests::postcard_variant_indices_are_pinned` guards this. (`CellAttrs` is
//! exempt — its manual `u8` serde is order-independent.)

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A concrete 24-bit color.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Rgb {
    pub r: u8,
    pub g: u8,
    pub b: u8,
}

impl Rgb {
    /// Construct an `Rgb`.
    #[must_use]
    pub const fn new(r: u8, g: u8, b: u8) -> Self {
        Self { r, g, b }
    }
}

/// A cell color: a concrete [`Rgb`], or the terminal default (resolved to the
/// effective default carried by the enclosing snapshot/delta, §7.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Color {
    /// A concrete color.
    Rgb(Rgb),
    /// The terminal default foreground/background (the viewer substitutes the
    /// snapshot's effective `default_fg`/`default_bg`).
    Default,
}

bitflags::bitflags! {
    /// Cell rendition attributes (§7.3). Serialized as the underlying `u8` bits
    /// (compact + stable on the wire); unknown bits are dropped on decode.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct CellAttrs: u8 {
        const BOLD = 1 << 0;
        const DIM = 1 << 1;
        const ITALIC = 1 << 2;
        const UNDERLINE = 1 << 3;
        const BLINK = 1 << 4;
        const INVERSE = 1 << 5;
        const STRIKE = 1 << 6;
        const HIDDEN = 1 << 7;
    }
}

impl Serialize for CellAttrs {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.bits().serialize(s)
    }
}

impl<'de> Deserialize<'de> for CellAttrs {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // Truncate unknown bits so a peer that sets a reserved attr does not fail
        // the whole frame — it just renders without the unknown attribute.
        Ok(Self::from_bits_truncate(u8::deserialize(d)?))
    }
}

/// The display width of a cell (§7.3). The lead column of a wide glyph is `Wide`
/// (carries the glyph); its trailing column is `Continuation` (empty glyph, a
/// positional placeholder so the `cells` array is always exactly `cols×rows`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CellWidth {
    /// `width = 0`: the trailing continuation slot of a wide glyph.
    Continuation,
    /// `width = 1`: an ordinary single-width cell.
    Single,
    /// `width = 2`: the lead column of a double-width glyph.
    Wide,
}

impl CellWidth {
    /// The number of terminal columns this cell occupies (0, 1, or 2).
    #[must_use]
    pub fn columns(self) -> u16 {
        match self {
            Self::Continuation => 0,
            Self::Single => 1,
            Self::Wide => 2,
        }
    }
}

/// One grid cell (§7.3). `glyph` is a grapheme-cluster string (empty for a
/// [`CellWidth::Continuation`] slot).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cell {
    /// The grapheme cluster rendered in this cell (capped at `max_glyph_bytes`).
    pub glyph: String,
    /// Foreground color.
    pub fg: Color,
    /// Background color.
    pub bg: Color,
    /// Rendition attributes.
    pub attrs: CellAttrs,
    /// Display width / continuation marker.
    pub width: CellWidth,
}

impl Cell {
    /// A blank single-width cell with default colors and no attributes — the
    /// neutral "empty space" cell.
    #[must_use]
    pub fn blank() -> Self {
        Self {
            glyph: String::new(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: CellAttrs::empty(),
            width: CellWidth::Single,
        }
    }

    /// The trailing continuation slot following a [`CellWidth::Wide`] lead cell:
    /// an empty glyph the viewer skips rendering (§7.3).
    #[must_use]
    pub fn continuation() -> Self {
        Self {
            glyph: String::new(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: CellAttrs::empty(),
            width: CellWidth::Continuation,
        }
    }
}

impl Default for Cell {
    fn default() -> Self {
        Self::blank()
    }
}

/// Cursor shape (§7.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CursorShape {
    /// A filled block.
    Block,
    /// A vertical bar (beam).
    Bar,
    /// An underline.
    Underline,
}

/// The cursor position and presentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor {
    /// Zero-based row.
    pub row: u16,
    /// Zero-based column.
    pub col: u16,
    /// Shape.
    pub shape: CursorShape,
    /// Whether the cursor is currently visible.
    pub visible: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cell_attrs_roundtrip_postcard_as_u8() {
        let a = CellAttrs::BOLD | CellAttrs::ITALIC | CellAttrs::HIDDEN;
        let bytes = postcard::to_allocvec(&a).unwrap();
        // Serialized as a single u8 of bits: bit0 | bit2 | bit7 = 0b1000_0101.
        assert_eq!(bytes, vec![0b1000_0101]);
        let back: CellAttrs = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(a, back);
    }

    #[test]
    fn cell_attrs_decode_truncates_reserved_bits() {
        // All 8 u8 bits are currently defined, so there is nothing to truncate
        // today — `from_bits_truncate(0xFF) == all()`. The decode uses
        // `from_bits_truncate` (not `from_bits().unwrap()`) so that IF a future
        // wire peer ever sets a reserved bit, the frame still decodes (the
        // unknown attr is simply dropped) instead of failing. This pins that
        // forward-compatible choice.
        assert_eq!(CellAttrs::from_bits_truncate(0xFF), CellAttrs::all());
    }

    /// Pin each postcard variant index — postcard encodes by declaration order,
    /// so a reorder is a silent cross-version wire break (see the module
    /// AIDEV-NOTE). `CellWidth` is especially trap-laden: its indices 0/1/2
    /// coincide with its documented column widths, so a reorder looks cosmetic.
    #[test]
    fn postcard_variant_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        assert_eq!(idx(&Color::Rgb(Rgb::new(0, 0, 0))), 0);
        assert_eq!(idx(&Color::Default), 1);
        assert_eq!(idx(&CellWidth::Continuation), 0);
        assert_eq!(idx(&CellWidth::Single), 1);
        assert_eq!(idx(&CellWidth::Wide), 2);
        assert_eq!(idx(&CursorShape::Block), 0);
        assert_eq!(idx(&CursorShape::Bar), 1);
        assert_eq!(idx(&CursorShape::Underline), 2);
    }

    #[test]
    fn color_roundtrip() {
        for c in [Color::Default, Color::Rgb(Rgb::new(10, 20, 30))] {
            let j = serde_json::to_string(&c).unwrap();
            assert_eq!(serde_json::from_str::<Color>(&j).unwrap(), c);
        }
        // Default serializes to its kebab tag.
        assert_eq!(
            serde_json::to_string(&Color::Default).unwrap(),
            "\"default\""
        );
    }

    #[test]
    fn cell_width_columns() {
        assert_eq!(CellWidth::Continuation.columns(), 0);
        assert_eq!(CellWidth::Single.columns(), 1);
        assert_eq!(CellWidth::Wide.columns(), 2);
    }

    #[test]
    fn blank_and_continuation_cells() {
        assert_eq!(Cell::default(), Cell::blank());
        assert!(Cell::blank().glyph.is_empty());
        assert_eq!(Cell::continuation().width, CellWidth::Continuation);
    }

    #[test]
    fn cell_roundtrip() {
        let cell = Cell {
            glyph: "🎉".to_string(),
            fg: Color::Rgb(Rgb::new(1, 2, 3)),
            bg: Color::Default,
            attrs: CellAttrs::BOLD | CellAttrs::UNDERLINE,
            width: CellWidth::Wide,
        };
        let bytes = postcard::to_allocvec(&cell).unwrap();
        assert_eq!(postcard::from_bytes::<Cell>(&bytes).unwrap(), cell);
    }
}
