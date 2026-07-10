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
//!
//! It also counts terminal **bells** (`BEL`, 0x07, §9.3) as the backend-neutral
//! source for the host's `ScreenState::bell` counter: the same `vte` parse that
//! drives modes routes a genuine bell ring to `Perform::execute`, but a `BEL` that
//! terminates a **7-bit** OSC string (e.g. `ESC ] 0 ; title BEL`) to `osc_dispatch`
//! and a `BEL` inside a 7-bit DCS passthrough to `put` — so counting `execute(0x07)`
//! counts rings only, never a 7-bit string terminator. The counter is monotonic for
//! the tracker's whole life and is **not** reset by `RIS` (a session-monotonic ring
//! count, unlike the modes).
//!
//! **7-bit only (deliberate divergence).** `vte` recognizes only the ESC-introduced
//! 7-bit forms, not the single-byte **8-bit C1** introducers (`0x9d` OSC, `0x90`
//! DCS): a `0x9d ... BEL` or `0x90 ... BEL` stream is not seen as a string context,
//! so its `BEL` is `execute`d and DOES count. This is unreachable with realistic
//! UTF-8 child output (`0x9d`/`0x90` are UTF-8 continuation bytes, never a lone
//! introducer), matches how the mode SET/RESET parse already behaves, and is pinned
//! by a test. A `BEL` embedded mid-CSI (`ESC [ 3 BEL m`) is also `execute`d
//! immediately (xterm-like) and counts — a CSI is not a string context.

use vte::{Params, Parser, Perform};

use crate::mode::{KeyboardProtocol, ModeFlags, MouseEncoding, MouseTracking};

/// Parses program output and maintains the current [`ModeFlags`] plus the
/// session-monotonic bell count (§9.3).
pub struct ModeTracker {
    parser: Parser,
    modes: Modes,
    /// Kitty keyboard-protocol push/pop stack (`CSI > flags u` / `CSI < n u`).
    kitty_stack: Vec<KeyboardProtocol>,
    /// Count of genuine `BEL` rings (`execute(0x07)`) seen since construction.
    /// Session-monotonic: deliberately OUTSIDE [`Modes`] so `RIS` (which resets the
    /// modes) does NOT reset it — the host's bell counter must never go backwards.
    bells: u64,
}

impl Default for ModeTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ModeTracker {
    /// A fresh tracker in the reset state (all modes off / legacy, zero bells).
    #[must_use]
    pub fn new() -> Self {
        Self {
            parser: Parser::new(),
            modes: Modes::default(),
            kitty_stack: Vec::new(),
            bells: 0,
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
            bells,
        } = self;
        let mut sink = Sink {
            modes,
            kitty_stack,
            bells,
        };
        parser.advance(&mut sink, bytes);
    }

    /// The current mode flags.
    #[must_use]
    pub fn flags(&self) -> ModeFlags {
        self.modes.to_flags()
    }

    /// The count of terminal bells (`BEL` rings, §9.3) seen so far — the
    /// backend-neutral source for the host's `ScreenState::bell`. Monotonic;
    /// never reset by `RIS` or resize.
    #[must_use]
    pub fn bells(&self) -> u64 {
        self.bells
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

/// The transient vte sink: live mode state, the kitty push/pop stack, and the
/// session-monotonic bell counter.
struct Sink<'a> {
    modes: &'a mut Modes,
    kitty_stack: &'a mut Vec<KeyboardProtocol>,
    bells: &'a mut u64,
}

impl Perform for Sink<'_> {
    /// C0/C1 control functions. `vte` routes a `BEL` (0x07) here for every ring,
    /// including one in a non-string context (mid-CSI); only a `BEL` that
    /// terminates a 7-bit OSC string or sits inside a 7-bit DCS passthrough goes
    /// elsewhere. So `execute(0x07)` is exactly the "program rang the bell" event
    /// (§9.3) — see the module docs for the full routing table and the 8-bit C1
    /// divergence.
    fn execute(&mut self, byte: u8) {
        if byte == 0x07 {
            *self.bells = self.bells.saturating_add(1);
        }
    }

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
                // RIS: reset every mode + the kitty push stack. The bell count is
                // deliberately NOT reset — it is a session-monotonic ring tally
                // (the host's `ScreenState::bell` must never go backwards, §9.3).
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

    // --- bell counting (§9.3): the backend-neutral BEL source -----------------

    #[test]
    fn a_bare_bel_counts_as_one_ring() {
        let mut t = ModeTracker::new();
        assert_eq!(t.bells(), 0);
        t.feed(b"hi\x07bye");
        assert_eq!(t.bells(), 1, "a BEL in the byte stream is one ring");
    }

    #[test]
    fn multiple_bels_accumulate() {
        let mut t = ModeTracker::new();
        t.feed(b"\x07\x07");
        t.feed(b"\x07");
        assert_eq!(t.bells(), 3, "bells accumulate across feeds, monotonically");
    }

    #[test]
    fn a_bel_split_across_feeds_still_counts_once() {
        // The BEL byte itself is atomic, but pin that feeding it alone works.
        let mut t = ModeTracker::new();
        t.feed(b"a");
        t.feed(b"\x07");
        assert_eq!(t.bells(), 1);
    }

    #[test]
    fn an_osc_title_terminated_by_bel_does_not_count() {
        // ESC ] 0 ; title BEL — the trailing BEL is the OSC string terminator, NOT
        // a ring: vte routes it to osc_dispatch, so execute(0x07) never fires.
        let mut t = ModeTracker::new();
        t.feed(b"\x1b]0;my title\x07");
        assert_eq!(t.bells(), 0, "an OSC terminator BEL is not a bell ring");
    }

    #[test]
    fn an_osc_terminator_bel_then_a_real_bel_counts_only_the_real_one() {
        let mut t = ModeTracker::new();
        t.feed(b"\x1b]0;t\x07\x07");
        assert_eq!(t.bells(), 1, "only the second, standalone BEL is a ring");
    }

    #[test]
    fn a_bel_inside_a_dcs_passthrough_does_not_count() {
        // ESC P ... BEL ... ST — a BEL inside a DCS payload is passthrough data
        // (routed to `put`), not a control ring.
        let mut t = ModeTracker::new();
        t.feed(b"\x1bPsomedata\x07more\x1b\\");
        assert_eq!(
            t.bells(),
            0,
            "a BEL in a DCS passthrough is payload, not a ring"
        );
    }

    #[test]
    fn ris_does_not_reset_the_bell_count() {
        // RIS resets the modes (session state) but the bell count is a
        // session-monotonic ring tally — it must NOT go backwards.
        let mut t = ModeTracker::new();
        t.feed(b"\x07\x1b[?1h");
        assert_eq!(t.bells(), 1);
        assert!(t.flags().cursor_keys_application);
        t.feed(b"\x1bc"); // RIS
        assert!(!t.flags().cursor_keys_application, "RIS reset the modes");
        assert_eq!(t.bells(), 1, "RIS must NOT reset the monotonic bell count");
        t.feed(b"\x07");
        assert_eq!(t.bells(), 2, "counting resumes from where it was");
    }

    #[test]
    fn a_bel_embedded_mid_csi_counts_as_a_ring() {
        // ESC [ 3 BEL m — a C0 BEL embedded in a CSI is executed immediately (a
        // CSI is not a string context), which xterm likewise rings. Pin that it
        // counts AND the CSI still applies afterward (mouse-normal here).
        let mut t = ModeTracker::new();
        t.feed(b"\x1b[?1000\x07h"); // BEL mid private-mode-set CSI
        assert_eq!(t.bells(), 1, "an embedded mid-CSI BEL is a ring");
        assert_eq!(
            t.flags().mouse_tracking,
            MouseTracking::Normal,
            "the CSI still dispatches after the embedded BEL"
        );
    }

    #[test]
    fn an_8bit_c1_osc_is_not_recognized_so_its_bel_counts_documented_divergence() {
        // vte is 7-bit-only: the single-byte C1 OSC introducer (0x9d) is NOT a
        // string context, so a trailing BEL is executed and DOES count — a
        // deliberate, documented divergence from a C1-aware grid engine. This is
        // unreachable with realistic UTF-8 output (0x9d is a continuation byte).
        let mut t = ModeTracker::new();
        t.feed(&[0x9d, b'0', b';', b't', b'i', b't', b'l', b'e', 0x07]);
        assert_eq!(
            t.bells(),
            1,
            "an 8-bit C1 OSC introducer is unrecognized, so its BEL counts"
        );
    }

    #[test]
    fn an_8bit_c1_dcs_is_not_recognized_so_its_bel_counts_documented_divergence() {
        // Likewise the single-byte C1 DCS introducer (0x90): unrecognized, so a
        // payload BEL is executed and counts (documented 7-bit divergence).
        let mut t = ModeTracker::new();
        t.feed(&[0x90, b'd', b'a', b't', b'a', 0x07, 0x1b, b'\\']);
        assert_eq!(
            t.bells(),
            1,
            "an 8-bit C1 DCS introducer is unrecognized, so its BEL counts"
        );
    }
}
