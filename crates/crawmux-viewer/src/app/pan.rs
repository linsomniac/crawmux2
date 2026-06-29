//! The §6.4 observer-pan keymap: a normalized [`InputEvent`] → a grid pan delta.
//!
//! An **observer** sees the full authoritative (controller-sized) grid and may pan a
//! read-only viewport over it (§6.4). Pan is a viewer-local affordance — no wire
//! message — so this maps a key to a `(d_col, d_row)` step the app feeds to
//! [`AttachState::pan_by`](crate::attach::AttachState::pan_by) (which clamps to the
//! grid edges). A **controller never pans** (it resizes), so the app only consults
//! this keymap while the viewer is an observer; for a controller every key is
//! forwarded to the host instead.
//!
//! It operates on the **normalized [`InputEvent`]** — the same value the detach FSM
//! emits via [`FsmAction::Forward`](crate::input::FsmAction) — so the attach loop can
//! route every key uniformly (key → normalize → detach FSM; a forwarded event then
//! goes to the host for a controller, or here for an observer). Because normalization
//! already drops key *releases* (only `Press`/`Repeat` become an [`InputEvent`]) and
//! observers forward **no** input to the host (§6.3), the plain arrow keys are free to
//! drive the pan directly; the vim-style `h/j/k/l` are accepted too, and
//! `PageUp`/`PageDown` page vertically.

use crawmux_core::input::{InputEvent, KeyCode};

/// One vertical page for `PageUp`/`PageDown` panning — a fixed step (the state clamps
/// it to the grid, so over-paging a short grid is harmless).
const PAGE_ROWS: i32 = 10;

/// Map a normalized [`InputEvent`] to an observer pan delta `(d_col, d_row)`, or
/// `None` if it is not a pan key (the app then ignores it — an observer sends
/// nothing). Modifiers are ignored, so `Shift+arrow` and a plain arrow pan alike.
#[must_use]
pub fn pan_delta(ev: &InputEvent) -> Option<(i32, i32)> {
    let InputEvent::Key { code, .. } = ev else {
        return None;
    };
    Some(match code {
        KeyCode::Left => (-1, 0),
        KeyCode::Right => (1, 0),
        KeyCode::Up => (0, -1),
        KeyCode::Down => (0, 1),
        KeyCode::PageUp => (0, -PAGE_ROWS),
        KeyCode::PageDown => (0, PAGE_ROWS),
        KeyCode::Char(s) => match s.as_str() {
            "h" | "H" => (-1, 0),
            "l" | "L" => (1, 0),
            "k" | "K" => (0, -1),
            "j" | "J" => (0, 1),
            _ => return None,
        },
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::input::{KeyKind, Modifiers};

    fn key(code: KeyCode) -> InputEvent {
        InputEvent::Key {
            code,
            mods: Modifiers::empty(),
            kind: KeyKind::Press,
        }
    }
    fn ch(c: &str) -> InputEvent {
        key(KeyCode::Char(c.to_string()))
    }

    #[test]
    fn arrows_map_to_unit_steps() {
        assert_eq!(pan_delta(&key(KeyCode::Left)), Some((-1, 0)));
        assert_eq!(pan_delta(&key(KeyCode::Right)), Some((1, 0)));
        assert_eq!(pan_delta(&key(KeyCode::Up)), Some((0, -1)));
        assert_eq!(pan_delta(&key(KeyCode::Down)), Some((0, 1)));
    }

    #[test]
    fn vim_keys_pan_like_the_arrows_regardless_of_case() {
        for (c, expected) in [
            ("h", (-1, 0)),
            ("H", (-1, 0)),
            ("l", (1, 0)),
            ("L", (1, 0)),
            ("k", (0, -1)),
            ("K", (0, -1)),
            ("j", (0, 1)),
            ("J", (0, 1)),
        ] {
            assert_eq!(pan_delta(&ch(c)), Some(expected), "char {c}");
        }
    }

    #[test]
    fn page_keys_page_vertically() {
        assert_eq!(pan_delta(&key(KeyCode::PageUp)), Some((0, -PAGE_ROWS)));
        assert_eq!(pan_delta(&key(KeyCode::PageDown)), Some((0, PAGE_ROWS)));
    }

    #[test]
    fn modifiers_do_not_change_the_pan() {
        // Shift+arrow (the §6.4 named default) pans identically to a plain arrow.
        let shift_left = InputEvent::Key {
            code: KeyCode::Left,
            mods: Modifiers::SHIFT,
            kind: KeyKind::Press,
        };
        assert_eq!(pan_delta(&shift_left), Some((-1, 0)));
    }

    #[test]
    fn non_pan_keys_and_non_key_events_return_none() {
        assert_eq!(pan_delta(&ch("x")), None);
        assert_eq!(pan_delta(&key(KeyCode::Enter)), None);
        assert_eq!(pan_delta(&key(KeyCode::Esc)), None);
        // A non-Key event (e.g. a paste) is never a pan.
        assert_eq!(pan_delta(&InputEvent::PasteBegin), None);
        assert_eq!(
            pan_delta(&InputEvent::PasteChunk { text: "j".into() }),
            None
        );
    }

    #[test]
    fn a_repeat_still_pans() {
        // A held arrow (Repeat) keeps panning; releases never reach here (normalization
        // drops them before they become an InputEvent).
        let repeat = InputEvent::Key {
            code: KeyCode::Left,
            mods: Modifiers::empty(),
            kind: KeyKind::Repeat,
        };
        assert_eq!(pan_delta(&repeat), Some((-1, 0)));
    }
}
