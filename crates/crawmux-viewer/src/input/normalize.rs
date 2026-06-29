//! crossterm key/paste events → crawmux [`InputEvent`] normalization (spec §6.3,
//! §9.3). crossterm types never go on the wire — the viewer turns them into
//! crawmux's own semantic events here; the Session Host's encoder (§7.5) turns
//! those back into PTY bytes.
//!
//! Normalization rules (§6.3, the inverse of the §7.5 host matrix):
//! - a printable key → `Char(grapheme)` carrying the **already-cased** glyph, with
//!   `Shift` **not** separately set (the glyph encodes the case);
//! - a control combination → `Char(base) + ctrl` (not a pre-folded control byte) —
//!   crossterm already reports `Char('a') + CONTROL` for `Ctrl-a`, so this is just
//!   the modifier fold;
//! - `Alt` → the key + `alt`; named keys → the matching [`KeyCode`];
//! - `Press`/`Repeat` both emit, `Release` is dropped (v1);
//! - bracketed paste → `PasteBegin`/`PasteChunk`/`PasteEnd`.

use crossterm::event::{KeyCode as XKeyCode, KeyEvent, KeyEventKind, KeyEventState, KeyModifiers};

use crawmux_core::input::{InputEvent, KeyCode, KeyKind, KeypadKey, Modifiers};

/// Conservative wire overhead (bytes) of wrapping a paste payload in a
/// `ViewerToHost::Input(InputEvent::PasteChunk { text })` postcard frame: the two
/// enum tags + the string length varint, with generous slack. The caller subtracts
/// this from the negotiated `VIEWER_HOST` frame cap to size a chunk that fits.
pub const PASTE_CHUNK_WIRE_OVERHEAD: usize = 64;

/// The maximum paste *payload* bytes that fit one `VIEWER_HOST` frame of
/// `frame_cap` bytes (the host's `derived_max_frame_bytes`), leaving room for the
/// wrapping overhead. Always `>= 4` so a single UTF-8 scalar always fits — the
/// host reassembles the chunks and enforces `max_paste_bytes` across them
/// (§7.3/§9.3), so this is purely the per-frame transport bound.
#[must_use]
pub fn paste_chunk_budget(frame_cap: usize) -> usize {
    frame_cap.saturating_sub(PASTE_CHUNK_WIRE_OVERHEAD).max(4)
}

/// Normalize a crossterm [`KeyEvent`] into a crawmux [`InputEvent`] (§6.3). Returns
/// `None` for an event with no crawmux equivalent: a `Release` (dropped in v1) or a
/// key crawmux does not model (lock keys, media keys, bare modifier keys, `F13+`).
#[must_use]
pub fn normalize_key(ev: KeyEvent) -> Option<InputEvent> {
    let kind = match ev.kind {
        KeyEventKind::Press => KeyKind::Press,
        KeyEventKind::Repeat => KeyKind::Repeat,
        KeyEventKind::Release => return None, // dropped in v1 (§6.3)
    };
    // Keypad-origin keys (crossterm sets `KeyEventState::KEYPAD` when the kitty
    // keyboard protocol disambiguates them) map to the distinct `KeyCode::Keypad`
    // so the host can choose numeric vs application (DECKPAM) form (§7.5); without
    // this they would collapse to an ordinary `Char`/`Enter` and the keypad mode
    // would be lost.
    if ev.state.contains(KeyEventState::KEYPAD) {
        if let Some(kk) = keypad_key(ev.code) {
            return Some(InputEvent::Key {
                code: KeyCode::Keypad(kk),
                mods: fold_mods(ev.modifiers),
                kind,
            });
        }
    }
    let mut mods = fold_mods(ev.modifiers);
    let code = match ev.code {
        XKeyCode::Char(c) => {
            // A printable glyph already encodes its case → Shift is not separately
            // set (§6.3). (Ctrl/Alt stay so the host can build the control chord.)
            mods.remove(Modifiers::SHIFT);
            KeyCode::Char(c.to_string())
        }
        XKeyCode::Enter => KeyCode::Enter,
        XKeyCode::Tab => KeyCode::Tab,
        // crossterm reports Shift+Tab as a distinct BackTab; the host encodes
        // Shift+Tab → CSI Z, so map it to Tab and force the Shift modifier on
        // (crossterm does not always include SHIFT in the modifier set for BackTab).
        XKeyCode::BackTab => {
            mods.insert(Modifiers::SHIFT);
            KeyCode::Tab
        }
        XKeyCode::Backspace => KeyCode::Backspace,
        XKeyCode::Esc => KeyCode::Esc,
        XKeyCode::Left => KeyCode::Left,
        XKeyCode::Right => KeyCode::Right,
        XKeyCode::Up => KeyCode::Up,
        XKeyCode::Down => KeyCode::Down,
        XKeyCode::Home => KeyCode::Home,
        XKeyCode::End => KeyCode::End,
        XKeyCode::PageUp => KeyCode::PageUp,
        XKeyCode::PageDown => KeyCode::PageDown,
        XKeyCode::Insert => KeyCode::Insert,
        XKeyCode::Delete => KeyCode::Delete,
        // `function` validates 1..=12 → an out-of-range F-key drops to None.
        XKeyCode::F(n) => KeyCode::function(n)?,
        // No crawmux equivalent (mouse is deferred; these keys are unmodelled) → drop.
        XKeyCode::Null
        | XKeyCode::CapsLock
        | XKeyCode::ScrollLock
        | XKeyCode::NumLock
        | XKeyCode::PrintScreen
        | XKeyCode::Pause
        | XKeyCode::Menu
        | XKeyCode::KeypadBegin
        | XKeyCode::Media(_)
        | XKeyCode::Modifier(_) => return None,
    };
    Some(InputEvent::Key { code, mods, kind })
}

/// Fold crossterm [`KeyModifiers`] into crawmux [`Modifiers`]. `SUPER`/`META`/`HYPER`
/// all collapse to crawmux `SUPER` (best-effort, §6.3 "super/Meta best-effort").
fn fold_mods(m: KeyModifiers) -> Modifiers {
    let mut out = Modifiers::empty();
    if m.contains(KeyModifiers::CONTROL) {
        out |= Modifiers::CTRL;
    }
    if m.contains(KeyModifiers::ALT) {
        out |= Modifiers::ALT;
    }
    if m.contains(KeyModifiers::SHIFT) {
        out |= Modifiers::SHIFT;
    }
    if m.intersects(KeyModifiers::SUPER | KeyModifiers::META | KeyModifiers::HYPER) {
        out |= Modifiers::SUPER;
    }
    out
}

/// Map a keypad-origin crossterm key code to a crawmux [`KeypadKey`] (called only
/// when `KeyEventState::KEYPAD` is set, §6.3/§9.3). `KeypadBegin` (the centre `5`
/// with NumLock off) has no exact crawmux equivalent and returns `None` (the key
/// then falls through to its ordinary mapping).
fn keypad_key(code: XKeyCode) -> Option<KeypadKey> {
    Some(match code {
        XKeyCode::Char('0') => KeypadKey::Num0,
        XKeyCode::Char('1') => KeypadKey::Num1,
        XKeyCode::Char('2') => KeypadKey::Num2,
        XKeyCode::Char('3') => KeypadKey::Num3,
        XKeyCode::Char('4') => KeypadKey::Num4,
        XKeyCode::Char('5') => KeypadKey::Num5,
        XKeyCode::Char('6') => KeypadKey::Num6,
        XKeyCode::Char('7') => KeypadKey::Num7,
        XKeyCode::Char('8') => KeypadKey::Num8,
        XKeyCode::Char('9') => KeypadKey::Num9,
        XKeyCode::Char('.') => KeypadKey::Decimal,
        XKeyCode::Char('/') => KeypadKey::Divide,
        XKeyCode::Char('*') => KeypadKey::Multiply,
        XKeyCode::Char('-') => KeypadKey::Subtract,
        XKeyCode::Char('+') => KeypadKey::Add,
        XKeyCode::Char('=') => KeypadKey::Equal,
        XKeyCode::Char(',') => KeypadKey::Comma,
        XKeyCode::Enter => KeypadKey::Enter,
        _ => return None,
    })
}

/// Frame a bracketed-paste string into `PasteBegin` / `PasteChunk`(s) / `PasteEnd`
/// (§9.3), chunking on UTF-8 boundaries so each chunk's payload is at most
/// `max_chunk_bytes` — size it via [`paste_chunk_budget`] from the negotiated
/// `VIEWER_HOST` frame cap so the host never rejects an over-cap frame. An empty
/// paste still emits `PasteBegin`/`PasteEnd` (the host wraps it in one
/// bracketed-paste stream and enforces `max_paste_bytes` across the chunks).
#[must_use]
pub fn paste_events(text: &str, max_chunk_bytes: usize) -> Vec<InputEvent> {
    // A UTF-8 scalar is at most 4 bytes; floor the budget so at least one scalar
    // always fits, guaranteeing forward progress.
    let max = max_chunk_bytes.max(4);
    let mut out = vec![InputEvent::PasteBegin];
    let mut start = 0;
    while start < text.len() {
        let mut end = (start + max).min(text.len());
        // Back off to a char boundary so a chunk never splits a scalar.
        while end > start && !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            // A single scalar at `start` is wider than `max` (only reachable for a
            // pathological budget the `.max(4)` floor already prevents) — advance one
            // whole scalar to guarantee progress rather than loop forever.
            end = start + 1;
            while end < text.len() && !text.is_char_boundary(end) {
                end += 1;
            }
        }
        out.push(InputEvent::PasteChunk {
            text: text[start..end].to_string(),
        });
        start = end;
    }
    out.push(InputEvent::PasteEnd);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn press(code: XKeyCode, mods: KeyModifiers) -> KeyEvent {
        KeyEvent::new_with_kind(code, mods, KeyEventKind::Press)
    }

    /// Extract the (code, mods, kind) of a normalized `Key` event for assertions.
    fn key(ev: InputEvent) -> (KeyCode, Modifiers, KeyKind) {
        match ev {
            InputEvent::Key { code, mods, kind } => (code, mods, kind),
            other => panic!("expected Key, got {other:?}"),
        }
    }

    #[test]
    fn plain_char_carries_no_modifiers() {
        let (code, mods, kind) =
            key(normalize_key(press(XKeyCode::Char('a'), KeyModifiers::NONE)).unwrap());
        assert_eq!(code, KeyCode::Char("a".into()));
        assert_eq!(mods, Modifiers::empty());
        assert_eq!(kind, KeyKind::Press);
    }

    #[test]
    fn shift_is_dropped_for_a_printable_char_already_cased() {
        // crossterm reports Shift+a as Char('A') + SHIFT; the glyph carries the case,
        // so Shift must NOT be separately set (§6.3).
        let (code, mods, _) =
            key(normalize_key(press(XKeyCode::Char('A'), KeyModifiers::SHIFT)).unwrap());
        assert_eq!(code, KeyCode::Char("A".into()));
        assert_eq!(mods, Modifiers::empty(), "shift must be dropped for a Char");
    }

    #[test]
    fn control_combo_keeps_ctrl_and_the_base_char() {
        let (code, mods, _) =
            key(normalize_key(press(XKeyCode::Char('a'), KeyModifiers::CONTROL)).unwrap());
        assert_eq!(
            code,
            KeyCode::Char("a".into()),
            "not pre-folded to a ctrl byte"
        );
        assert_eq!(mods, Modifiers::CTRL);
    }

    #[test]
    fn alt_and_super_fold_through() {
        let (_, mods, _) =
            key(normalize_key(press(XKeyCode::Char('x'), KeyModifiers::ALT)).unwrap());
        assert_eq!(mods, Modifiers::ALT);

        let (_, mods, _) =
            key(normalize_key(press(XKeyCode::Char('k'), KeyModifiers::SUPER)).unwrap());
        assert_eq!(mods, Modifiers::SUPER);

        // META and HYPER both collapse to SUPER (best-effort).
        let (_, mods, _) =
            key(normalize_key(press(XKeyCode::Char('m'), KeyModifiers::META)).unwrap());
        assert_eq!(mods, Modifiers::SUPER);

        // Ctrl+Alt is preserved as a combination.
        let (_, mods, _) = key(normalize_key(press(
            XKeyCode::Char('c'),
            KeyModifiers::CONTROL | KeyModifiers::ALT,
        ))
        .unwrap());
        assert_eq!(mods, Modifiers::CTRL | Modifiers::ALT);
    }

    #[test]
    fn named_keys_map_to_their_variants() {
        for (x, expected) in [
            (XKeyCode::Enter, KeyCode::Enter),
            (XKeyCode::Tab, KeyCode::Tab),
            (XKeyCode::Backspace, KeyCode::Backspace),
            (XKeyCode::Esc, KeyCode::Esc),
            (XKeyCode::Up, KeyCode::Up),
            (XKeyCode::Down, KeyCode::Down),
            (XKeyCode::Left, KeyCode::Left),
            (XKeyCode::Right, KeyCode::Right),
            (XKeyCode::Home, KeyCode::Home),
            (XKeyCode::End, KeyCode::End),
            (XKeyCode::PageUp, KeyCode::PageUp),
            (XKeyCode::PageDown, KeyCode::PageDown),
            (XKeyCode::Insert, KeyCode::Insert),
            (XKeyCode::Delete, KeyCode::Delete),
        ] {
            let (code, _, _) = key(normalize_key(press(x, KeyModifiers::NONE)).unwrap());
            assert_eq!(code, expected);
        }
    }

    #[test]
    fn backtab_becomes_shift_tab() {
        // crossterm BackTab → crawmux Tab with Shift forced on (host encodes CSI Z).
        let (code, mods, _) =
            key(normalize_key(press(XKeyCode::BackTab, KeyModifiers::NONE)).unwrap());
        assert_eq!(code, KeyCode::Tab);
        assert_eq!(mods, Modifiers::SHIFT);
    }

    #[test]
    fn function_keys_validate_their_range() {
        let (code, _, _) = key(normalize_key(press(XKeyCode::F(1), KeyModifiers::NONE)).unwrap());
        assert_eq!(code, KeyCode::F(1));
        let (code, _, _) = key(normalize_key(press(XKeyCode::F(12), KeyModifiers::NONE)).unwrap());
        assert_eq!(code, KeyCode::F(12));
        // F13+ has no crawmux variant → dropped.
        assert!(normalize_key(press(XKeyCode::F(13), KeyModifiers::NONE)).is_none());
    }

    #[test]
    fn release_is_dropped_repeat_is_kept() {
        let release = KeyEvent::new_with_kind(
            XKeyCode::Char('a'),
            KeyModifiers::NONE,
            KeyEventKind::Release,
        );
        assert!(normalize_key(release).is_none(), "Release dropped in v1");

        let repeat = KeyEvent::new_with_kind(
            XKeyCode::Char('a'),
            KeyModifiers::NONE,
            KeyEventKind::Repeat,
        );
        let (_, _, kind) = key(normalize_key(repeat).unwrap());
        assert_eq!(kind, KeyKind::Repeat);
    }

    #[test]
    fn unmodelled_keys_are_dropped() {
        for x in [
            XKeyCode::Null,
            XKeyCode::CapsLock,
            XKeyCode::ScrollLock,
            XKeyCode::NumLock,
            XKeyCode::PrintScreen,
            XKeyCode::Pause,
            XKeyCode::Menu,
            XKeyCode::KeypadBegin,
        ] {
            assert!(normalize_key(press(x, KeyModifiers::NONE)).is_none());
        }
    }

    #[test]
    fn paste_empty_still_brackets() {
        assert_eq!(
            paste_events("", 4096),
            vec![InputEvent::PasteBegin, InputEvent::PasteEnd]
        );
    }

    #[test]
    fn paste_small_is_a_single_chunk() {
        assert_eq!(
            paste_events("hello", 4096),
            vec![
                InputEvent::PasteBegin,
                InputEvent::PasteChunk {
                    text: "hello".into()
                },
                InputEvent::PasteEnd,
            ]
        );
    }

    #[test]
    fn paste_chunks_split_on_a_multibyte_scalar_boundary_and_reassemble() {
        // Force a chunk boundary to land INSIDE a 4-byte scalar: `cap` ASCII bytes
        // followed by a 🦀 means byte `cap` is the 2nd byte of 🦀, so the back-off
        // is exercised. A mutation removing it would panic (slice mid-scalar).
        let cap = 16usize;
        let s = format!("{}🦀tail", "a".repeat(cap - 1));
        let evs = paste_events(&s, cap);
        assert_eq!(evs.first(), Some(&InputEvent::PasteBegin));
        assert_eq!(evs.last(), Some(&InputEvent::PasteEnd));
        let mut reassembled = String::new();
        let mut chunk_count = 0;
        for e in &evs[1..evs.len() - 1] {
            match e {
                InputEvent::PasteChunk { text } => {
                    assert!(text.len() <= cap, "chunk over the cap");
                    assert!(
                        std::str::from_utf8(text.as_bytes()).is_ok(),
                        "chunk must be valid UTF-8 (no split scalar)"
                    );
                    reassembled.push_str(text);
                    chunk_count += 1;
                }
                other => panic!("expected PasteChunk, got {other:?}"),
            }
        }
        assert!(
            chunk_count >= 2,
            "the payload must split into multiple chunks"
        );
        assert_eq!(
            reassembled, s,
            "chunks must reassemble the original exactly"
        );
    }

    #[test]
    fn paste_chunk_budget_subtracts_overhead_and_floors_at_four() {
        assert_eq!(
            paste_chunk_budget(10_000),
            10_000 - PASTE_CHUNK_WIRE_OVERHEAD
        );
        assert_eq!(paste_chunk_budget(0), 4, "a tiny cap still fits one scalar");
        assert_eq!(paste_chunk_budget(PASTE_CHUNK_WIRE_OVERHEAD), 4);
    }

    fn keypad(code: XKeyCode) -> KeyEvent {
        KeyEvent::new_with_kind_and_state(
            code,
            KeyModifiers::NONE,
            KeyEventKind::Press,
            KeyEventState::KEYPAD,
        )
    }

    #[test]
    fn keypad_state_maps_to_the_distinct_keypad_keycode() {
        // With KeyEventState::KEYPAD set, a keypad digit/operator/Enter becomes a
        // KeyCode::Keypad so the host can pick numeric vs application (DECKPAM) form.
        let (code, _, _) = key(normalize_key(keypad(XKeyCode::Char('0'))).unwrap());
        assert_eq!(code, KeyCode::Keypad(KeypadKey::Num0));
        let (code, _, _) = key(normalize_key(keypad(XKeyCode::Char('+'))).unwrap());
        assert_eq!(code, KeyCode::Keypad(KeypadKey::Add));
        let (code, _, _) = key(normalize_key(keypad(XKeyCode::Char('.'))).unwrap());
        assert_eq!(code, KeyCode::Keypad(KeypadKey::Decimal));
        let (code, _, _) = key(normalize_key(keypad(XKeyCode::Enter)).unwrap());
        assert_eq!(code, KeyCode::Keypad(KeypadKey::Enter));

        // WITHOUT the keypad state, the same digit is an ordinary Char (the host
        // sees no keypad origin, so it stays numeric).
        let (code, _, _) =
            key(normalize_key(press(XKeyCode::Char('0'), KeyModifiers::NONE)).unwrap());
        assert_eq!(code, KeyCode::Char("0".into()));

        // KeypadBegin has no crawmux equivalent → dropped even in keypad state.
        assert!(normalize_key(keypad(XKeyCode::KeypadBegin)).is_none());
    }
}
