//! Viewer→Host input events (spec §9.3 / §7.5).
//!
//! `InputEvent` is crawmux-owned (not raw terminal bytes): the viewer normalizes
//! keystrokes into these, and the Session Host's input encoder turns them back
//! into the bytes the PTY expects. Paste is framed explicitly so the host can
//! wrap it in one bracketed-paste stream and enforce the paste cap.

use serde::{Deserialize, Serialize};

bitflags::bitflags! {
    /// Keyboard modifiers (§9.3). Serialized as the underlying `u8` bits
    /// (compact + stable on the wire). On decode, unknown bits are **dropped**
    /// (`from_bits_truncate`) rather than rejected: a stray/future modifier bit
    /// should degrade to a best-effort keystroke, never drop the whole input
    /// frame. (VIEWER_HOST peers share a Hello-negotiated version, so unknown
    /// bits are not expected in normal operation.)
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
    pub struct Modifiers: u8 {
        const CTRL = 1 << 0;
        const ALT = 1 << 1;
        const SHIFT = 1 << 2;
        const SUPER = 1 << 3;
    }
}

impl Serialize for Modifiers {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.bits().serialize(s)
    }
}

impl<'de> Deserialize<'de> for Modifiers {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Self::from_bits_truncate(u8::deserialize(d)?))
    }
}

/// Whether a key event is an initial press, an auto-repeat, or a release.
///
/// AIDEV-NOTE: wire-significant variant order (postcard, `VIEWER_HOST`); append
/// only. Pinned by `tests::postcard_indices_are_pinned`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyKind {
    Press,
    Repeat,
    Release,
}

/// A numeric-keypad key (§9.3). The Session Host's input encoder (§7.5) maps
/// these to the correct bytes depending on the program's keypad mode (DECKPAM/
/// DECKPNM), which is why keypad keys are modeled distinctly from their
/// main-keyboard equivalents.
///
/// AIDEV-NOTE: wire-significant variant order (postcard, `VIEWER_HOST`); append
/// only. Pinned by `tests::postcard_indices_are_pinned`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeypadKey {
    Num0,
    Num1,
    Num2,
    Num3,
    Num4,
    Num5,
    Num6,
    Num7,
    Num8,
    Num9,
    Enter,
    Add,
    Subtract,
    Multiply,
    Divide,
    Decimal,
    Equal,
    Comma,
}

/// A logical key (§9.3). `Char` carries a grapheme-cluster string (so composed
/// characters survive); the rest are named keys.
///
/// `F(n)` is a function key with `n` in 1..=12; construct it via
/// [`KeyCode::function`] to validate the range. A wire-received `KeyCode` is
/// permissive (any `F(u8)`, any `Char` string); the Session Host's input encoder
/// (§7.5) validates and ignores anything it cannot map, so an out-of-range
/// `F`/multi-grapheme `Char` is harmless rather than a wire-safety bug.
///
/// AIDEV-NOTE: wire-significant variant order (postcard, `VIEWER_HOST`); append
/// only — never reorder. Pinned by `tests::postcard_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KeyCode {
    /// A printable grapheme cluster.
    Char(String),
    Enter,
    Tab,
    Backspace,
    Esc,
    Up,
    Down,
    Left,
    Right,
    Home,
    End,
    PageUp,
    PageDown,
    Insert,
    Delete,
    /// A function key `F1..=F12` (`n` in 1..=12; prefer [`KeyCode::function`]).
    F(u8),
    /// A numeric-keypad key.
    Keypad(KeypadKey),
}

impl KeyCode {
    /// Construct a function key, validating `n` is in 1..=12. Returns `None`
    /// otherwise.
    #[must_use]
    pub fn function(n: u8) -> Option<Self> {
        if (1..=12).contains(&n) {
            Some(Self::F(n))
        } else {
            None
        }
    }
}

/// One viewer→host input event (§9.3). Mouse input is deferred (§9.3).
///
/// `Debug` is **redacting** (delegates to [`Redact`](crate::redact::Redact)): a
/// `Key { code: Char(_) }` or a `PasteChunk` can carry a typed/pasted secret, so
/// `{:?}` must not expose it.
///
/// AIDEV-NOTE: wire-significant variant order (postcard, `VIEWER_HOST`); append
/// only — never reorder. Pinned by `tests::postcard_indices_are_pinned`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InputEvent {
    /// A key event.
    Key {
        code: KeyCode,
        mods: Modifiers,
        kind: KeyKind,
    },
    /// Start of a bracketed paste.
    PasteBegin,
    /// A chunk of pasted text (the host enforces the paste cap across chunks).
    PasteChunk { text: String },
    /// End of a bracketed paste.
    PasteEnd,
}

impl std::fmt::Debug for InputEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Debug == redaction: never expose a typed key char or pasted text.
        f.write_str(&crate::redact::Redact::redact(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modifiers_roundtrip_as_u8() {
        let m = Modifiers::CTRL | Modifiers::SHIFT;
        let bytes = postcard::to_allocvec(&m).unwrap();
        assert_eq!(bytes, vec![0b0000_0101]); // bit0 | bit2
        assert_eq!(postcard::from_bytes::<Modifiers>(&bytes).unwrap(), m);
    }

    #[test]
    fn input_event_roundtrip() {
        for ev in [
            InputEvent::Key {
                code: KeyCode::Char("é".into()),
                mods: Modifiers::ALT,
                kind: KeyKind::Press,
            },
            InputEvent::Key {
                code: KeyCode::F(5),
                mods: Modifiers::empty(),
                kind: KeyKind::Repeat,
            },
            InputEvent::PasteBegin,
            InputEvent::PasteChunk {
                text: "pasted".into(),
            },
            InputEvent::PasteEnd,
        ] {
            let bytes = postcard::to_allocvec(&ev).unwrap();
            assert_eq!(postcard::from_bytes::<InputEvent>(&bytes).unwrap(), ev);
        }
    }

    /// Pin postcard variant indices for the wire enums (declaration order is
    /// wire-significant under postcard — see the AIDEV-NOTEs).
    #[test]
    fn postcard_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // KeyKind
        assert_eq!(idx(&KeyKind::Press), 0);
        assert_eq!(idx(&KeyKind::Repeat), 1);
        assert_eq!(idx(&KeyKind::Release), 2);
        // KeyCode (a representative spread incl. first/last)
        assert_eq!(idx(&KeyCode::Char(String::new())), 0);
        assert_eq!(idx(&KeyCode::Enter), 1);
        assert_eq!(idx(&KeyCode::Esc), 4);
        assert_eq!(idx(&KeyCode::Delete), 14);
        assert_eq!(idx(&KeyCode::F(1)), 15);
        assert_eq!(idx(&KeyCode::Keypad(KeypadKey::Num0)), 16);
        // KeypadKey — pin EVERY variant's index so any reorder (incl. interior
        // ones like Add/Subtract) fails CI.
        for (i, k) in [
            KeypadKey::Num0,
            KeypadKey::Num1,
            KeypadKey::Num2,
            KeypadKey::Num3,
            KeypadKey::Num4,
            KeypadKey::Num5,
            KeypadKey::Num6,
            KeypadKey::Num7,
            KeypadKey::Num8,
            KeypadKey::Num9,
            KeypadKey::Enter,
            KeypadKey::Add,
            KeypadKey::Subtract,
            KeypadKey::Multiply,
            KeypadKey::Divide,
            KeypadKey::Decimal,
            KeypadKey::Equal,
            KeypadKey::Comma,
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(idx(k), u8::try_from(i).unwrap(), "KeypadKey index drift");
        }
        // InputEvent
        assert_eq!(
            idx(&InputEvent::Key {
                code: KeyCode::Enter,
                mods: Modifiers::empty(),
                kind: KeyKind::Press
            }),
            0
        );
        assert_eq!(idx(&InputEvent::PasteBegin), 1);
        assert_eq!(
            idx(&InputEvent::PasteChunk {
                text: String::new()
            }),
            2
        );
        assert_eq!(idx(&InputEvent::PasteEnd), 3);
    }

    #[test]
    fn keypad_key_roundtrip() {
        for k in [
            KeypadKey::Num0,
            KeypadKey::Enter,
            KeypadKey::Decimal,
            KeypadKey::Equal,
        ] {
            let ev = InputEvent::Key {
                code: KeyCode::Keypad(k),
                mods: Modifiers::empty(),
                kind: KeyKind::Press,
            };
            let bytes = postcard::to_allocvec(&ev).unwrap();
            assert_eq!(postcard::from_bytes::<InputEvent>(&bytes).unwrap(), ev);
        }
    }

    #[test]
    fn function_key_constructor_validates_range() {
        assert_eq!(KeyCode::function(1), Some(KeyCode::F(1)));
        assert_eq!(KeyCode::function(12), Some(KeyCode::F(12)));
        assert_eq!(KeyCode::function(0), None);
        assert_eq!(KeyCode::function(13), None);
    }

    #[test]
    fn input_event_debug_is_redacting() {
        // A typed secret char / pasted text must not appear via `{:?}`.
        let k = format!(
            "{:?}",
            InputEvent::Key {
                code: KeyCode::Char("p".into()),
                mods: Modifiers::CTRL,
                kind: KeyKind::Press,
            }
        );
        assert!(!k.contains("\"p\""));
        assert!(k.contains("kind=Press"));
        let p = format!(
            "{:?}",
            InputEvent::PasteChunk {
                text: "hunter2".into()
            }
        );
        assert!(!p.contains("hunter2"));
        assert!(p.contains("bytes"));
    }
}
