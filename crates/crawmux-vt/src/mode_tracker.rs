//! The side mode-tracker (spec §7.1): parses the program's **output** byte stream
//! for the terminal mode SET/RESET sequences the InputEncoder needs, supplying any
//! flag a [`VtBackend`](crate::VtBackend) does not expose. Because the child's
//! `TERM` is pinned (§4.4) the relevant mode set is bounded.
//!
//! Built on the `vte` parser (robust ESC/CSI tokenization, including sequences
//! split across `feed` calls) so we don't hand-roll a bug-prone state machine.
//! Mode flags are driven purely by explicit SET/RESET + `RIS`; alt-screen
//! `DECSET 1049` intentionally does **not** scope modes (verified against the
//! backend, [[impl-decisions]] ID8), so the tracker does not diverge from it.

use vte::{Params, Parser, Perform};

use crate::mode::{KeyboardProtocol, ModeFlags, MouseEncoding, MouseTracking};

/// Parses program output and maintains the current [`ModeFlags`].
pub struct ModeTracker {
    parser: Parser,
    modes: Modes,
    /// Kitty keyboard-protocol push/pop stack (`CSI > flags u` / `CSI < n u`).
    kitty_stack: Vec<KeyboardProtocol>,
}

impl Default for ModeTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ModeTracker {
    /// A fresh tracker in the reset state (all modes off / legacy).
    #[must_use]
    pub fn new() -> Self {
        Self {
            parser: Parser::new(),
            modes: Modes::default(),
            kitty_stack: Vec::new(),
        }
    }

    /// Feed a chunk of the program's output. Sequences may be split arbitrarily
    /// across calls — `vte` carries the parse state.
    pub fn feed(&mut self, bytes: &[u8]) {
        // Split the borrow so the parser can drive a sink over our state.
        let Self {
            parser,
            modes,
            kitty_stack,
        } = self;
        let mut sink = Sink { modes, kitty_stack };
        parser.advance(&mut sink, bytes);
    }

    /// The current mode flags.
    #[must_use]
    pub fn flags(&self) -> ModeFlags {
        self.modes.to_flags()
    }
}

/// The tracked mode state. Mouse tracking/encoding modes are kept **independently**
/// (a program may toggle one without clearing another) and the effective value is
/// derived; this avoids a stray `DECRST` of an inactive mode clobbering an active
/// one.
#[derive(Clone, Copy, Default)]
struct Modes {
    cursor_keys_app: bool, // DECCKM (1)
    keypad_app: bool,      // DECKPAM / DECKPNM
    bracketed_paste: bool, // 2004
    mouse_x10: bool,       // 9
    mouse_normal: bool,    // 1000
    mouse_button: bool,    // 1002
    mouse_any: bool,       // 1003
    enc_utf8: bool,        // 1005
    enc_sgr: bool,         // 1006
    enc_urxvt: bool,       // 1015
    keyboard: KeyboardProtocol,
}

impl Modes {
    fn to_flags(self) -> ModeFlags {
        ModeFlags {
            cursor_keys_application: self.cursor_keys_app,
            keypad_application: self.keypad_app,
            bracketed_paste: self.bracketed_paste,
            // Effective tracking is the most-capable active mode.
            mouse_tracking: if self.mouse_any {
                MouseTracking::AnyEvent
            } else if self.mouse_button {
                MouseTracking::ButtonEvent
            } else if self.mouse_normal {
                MouseTracking::Normal
            } else if self.mouse_x10 {
                MouseTracking::X10
            } else {
                MouseTracking::Off
            },
            // SGR (1006) is preferred over urxvt (1015) over UTF-8 (1005).
            mouse_encoding: if self.enc_sgr {
                MouseEncoding::Sgr
            } else if self.enc_urxvt {
                MouseEncoding::Urxvt
            } else if self.enc_utf8 {
                MouseEncoding::Utf8
            } else {
                MouseEncoding::Default
            },
            keyboard_protocol: self.keyboard,
        }
    }

    fn apply_private_mode(&mut self, mode: u16, set: bool) {
        match mode {
            1 => self.cursor_keys_app = set,
            9 => self.mouse_x10 = set,
            1000 => self.mouse_normal = set,
            1002 => self.mouse_button = set,
            1003 => self.mouse_any = set,
            1005 => self.enc_utf8 = set,
            1006 => self.enc_sgr = set,
            1015 => self.enc_urxvt = set,
            2004 => self.bracketed_paste = set,
            _ => {}
        }
    }
}

/// The transient vte sink: live mode state plus the kitty push/pop stack.
struct Sink<'a> {
    modes: &'a mut Modes,
    kitty_stack: &'a mut Vec<KeyboardProtocol>,
}

impl Perform for Sink<'_> {
    fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, action: char) {
        // `ignore` = the CSI overflowed its intermediate/param buffer; its retained
        // params are partial, so don't mutate tracker state from it.
        if ignore {
            return;
        }
        match (action, intermediates) {
            // DECSET / DECRST (private modes). Note: `DECSET 1049` (alt screen) is
            // intentionally NOT a mode save/restore — a real terminal (and
            // libghostty, M0-verified) scopes only the cursor + screen buffer to
            // 1049, NOT the input modes (DECCKM/mouse/paste/keypad/keyboard), which
            // persist across the buffer switch. Driving `ModeFlags` purely from
            // explicit SET/RESET + RIS is exactly what keeps us in sync with the
            // backend (§7.1 "does not diverge from the backend").
            ('h', [b'?']) | ('l', [b'?']) => {
                let set = action == 'h';
                for p in params.iter() {
                    self.modes
                        .apply_private_mode(p.first().copied().unwrap_or(0), set);
                }
            }
            // Kitty keyboard protocol: push the active flags (`CSI > flags u`).
            ('u', [b'>']) => {
                self.kitty_stack.push(self.modes.keyboard);
                self.modes.keyboard = kitty_from_flags(first_param(params) as u8);
            }
            // Pop `n` (default 1) pushed entries (`CSI < n u`).
            ('u', [b'<']) => {
                let n = first_param(params).max(1);
                for _ in 0..n {
                    self.modes.keyboard =
                        self.kitty_stack.pop().unwrap_or(KeyboardProtocol::Legacy);
                }
            }
            // Set the active flags (`CSI = flags ; mode u`); the `mode` param
            // selects the apply behavior: 1 (default) replace, 2 OR, 3 AND-NOT.
            ('u', [b'=']) => {
                let mut it = params.iter();
                let flags = it.next().and_then(|p| p.first().copied()).unwrap_or(0) as u8;
                let mode_op = it.next().and_then(|p| p.first().copied()).unwrap_or(1);
                let current = match self.modes.keyboard {
                    KeyboardProtocol::Kitty(f) => f,
                    KeyboardProtocol::Legacy => 0,
                };
                let new = match mode_op {
                    2 => current | flags,
                    3 => current & !flags,
                    _ => flags, // 1 / default = replace
                };
                self.modes.keyboard = kitty_from_flags(new);
            }
            _ => {}
        }
    }

    fn esc_dispatch(&mut self, intermediates: &[u8], _ignore: bool, byte: u8) {
        if !intermediates.is_empty() {
            return;
        }
        match byte {
            b'=' => self.modes.keypad_app = true,  // DECKPAM
            b'>' => self.modes.keypad_app = false, // DECKPNM
            b'c' => {
                // RIS: reset every mode + the kitty push stack.
                *self.modes = Modes::default();
                self.kitty_stack.clear();
            }
            _ => {}
        }
    }
}

fn first_param(params: &Params) -> u16 {
    params
        .iter()
        .next()
        .and_then(|p| p.first().copied())
        .unwrap_or(0)
}

fn kitty_from_flags(flags: u8) -> KeyboardProtocol {
    if flags == 0 {
        KeyboardProtocol::Legacy
    } else {
        KeyboardProtocol::Kitty(flags)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(bytes: &[u8]) -> ModeFlags {
        let mut t = ModeTracker::new();
        t.feed(bytes);
        t.flags()
    }

    #[test]
    fn deccmk_cursor_keys() {
        assert!(track(b"\x1b[?1h").cursor_keys_application);
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?1h");
        t.feed(b"\x1b[?1l");
        assert!(!t.flags().cursor_keys_application);
    }

    #[test]
    fn mouse_modes_are_independent() {
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?1000h"); // normal
        assert_eq!(t.flags().mouse_tracking, MouseTracking::Normal);
        t.feed(b"\x1b[?1002h"); // also button-event → effective ButtonEvent
        assert_eq!(t.flags().mouse_tracking, MouseTracking::ButtonEvent);
        t.feed(b"\x1b[?1000l"); // clearing normal must NOT turn tracking off
        assert_eq!(t.flags().mouse_tracking, MouseTracking::ButtonEvent);
        t.feed(b"\x1b[?1002l");
        assert_eq!(t.flags().mouse_tracking, MouseTracking::Off);
    }

    #[test]
    fn mouse_encoding_and_bracketed_paste() {
        assert_eq!(track(b"\x1b[?1006h").mouse_encoding, MouseEncoding::Sgr);
        assert!(track(b"\x1b[?2004h").bracketed_paste);
    }

    #[test]
    fn keypad_application_via_esc() {
        assert!(track(b"\x1b=").keypad_application); // DECKPAM
        let mut t = ModeTracker::new();
        t.feed(b"\x1b=");
        t.feed(b"\x1b>"); // DECKPNM
        assert!(!t.flags().keypad_application);
    }

    #[test]
    fn kitty_keyboard_set_and_push_pop() {
        assert_eq!(
            track(b"\x1b[=5;1u").keyboard_protocol,
            KeyboardProtocol::Kitty(5)
        );
        assert_eq!(
            track(b"\x1b[=0;1u").keyboard_protocol,
            KeyboardProtocol::Legacy
        );
        // push then pop restores the prior (legacy) state.
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[>3u");
        assert_eq!(t.flags().keyboard_protocol, KeyboardProtocol::Kitty(3));
        t.feed(b"\x1b[<u");
        assert_eq!(t.flags().keyboard_protocol, KeyboardProtocol::Legacy);
    }

    #[test]
    fn alt_screen_1049_does_not_scope_modes() {
        // 1049 switches the screen buffer + cursor, but the INPUT modes are not
        // screen-scoped — they persist across the switch (matching the backend).
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?1h"); // cursor-keys app on the main screen
        t.feed(b"\x1b[?1049h"); // enter alt screen
        t.feed(b"\x1b[?1000h"); // a TUI enables mouse on the alt screen
        assert_eq!(t.flags().mouse_tracking, MouseTracking::Normal);
        t.feed(b"\x1b[?1049l"); // leave alt screen — modes are NOT auto-reset
        assert_eq!(
            t.flags().mouse_tracking,
            MouseTracking::Normal,
            "1049 must not reset modes (the TUI resets its own; we mirror the backend)"
        );
        assert!(t.flags().cursor_keys_application);
        // The program resets its own modes explicitly:
        t.feed(b"\x1b[?1000l");
        assert_eq!(t.flags().mouse_tracking, MouseTracking::Off);
    }

    #[test]
    fn kitty_set_mode_replace_or_andnot() {
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[=1;1u"); // replace → 1
        assert_eq!(t.flags().keyboard_protocol, KeyboardProtocol::Kitty(1));
        t.feed(b"\x1b[=4;2u"); // OR 4 → 5
        assert_eq!(t.flags().keyboard_protocol, KeyboardProtocol::Kitty(5));
        t.feed(b"\x1b[=1;3u"); // AND-NOT 1 → 4
        assert_eq!(t.flags().keyboard_protocol, KeyboardProtocol::Kitty(4));
    }

    #[test]
    fn ris_resets_everything() {
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?1h\x1b[?1000h\x1b=\x1b[>3u\x1b[?1049h");
        t.feed(b"\x1bc"); // RIS
        let f = t.flags();
        assert!(!f.cursor_keys_application);
        assert_eq!(f.mouse_tracking, MouseTracking::Off);
        assert!(!f.keypad_application);
        assert_eq!(f.keyboard_protocol, KeyboardProtocol::Legacy);
    }

    #[test]
    fn sequence_split_across_feeds() {
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?");
        t.feed(b"1006h");
        assert_eq!(t.flags().mouse_encoding, MouseEncoding::Sgr);
    }

    #[test]
    fn multiple_params_one_sequence() {
        // CSI ? 1000 ; 1006 ; 2004 h — set several at once.
        let f = track(b"\x1b[?1000;1006;2004h");
        assert_eq!(f.mouse_tracking, MouseTracking::Normal);
        assert_eq!(f.mouse_encoding, MouseEncoding::Sgr);
        assert!(f.bracketed_paste);
    }
}
