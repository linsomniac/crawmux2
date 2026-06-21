//! Terminal mode flags a [`VtBackend`](crate::VtBackend) exposes for the host's
//! InputEncoder (spec §7.1). These are **local** host state (VtBackend → encoder),
//! never sent on the wire — so they live here, not in `crawmux-core`.
//!
//! The child's `TERM` is pinned (§4.4), so the relevant mode set is bounded: the
//! cursor-key/keypad application modes, mouse tracking + its encoding, bracketed
//! paste, and the active keyboard protocol. A backend exposes what it can; any
//! flag it does not surface is filled by the side mode-tracker (§7.1, M1d).

/// Mouse-tracking mode (the `DECSET` 9 / 1000 / 1002 / 1003 family). Determines
/// *which* mouse events the program wants reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MouseTracking {
    /// No mouse reporting.
    #[default]
    Off,
    /// `DECSET 9` — X10 compatibility: button-press only.
    X10,
    /// `DECSET 1000` — normal: button press + release.
    Normal,
    /// `DECSET 1002` — button-event: press/release + motion while a button is down.
    ButtonEvent,
    /// `DECSET 1003` — any-event: press/release + all motion.
    AnyEvent,
}

/// Mouse-report **encoding** (the `DECSET` 1005 / 1006 / 1015 family). Determines
/// how a tracked event is serialized back to the program.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MouseEncoding {
    /// Legacy `CSI M` with byte-offset coordinates (the default).
    #[default]
    Default,
    /// `DECSET 1005` — UTF-8 extended coordinates.
    Utf8,
    /// `DECSET 1006` — SGR extended (`CSI < … M/m`). The common modern encoding.
    Sgr,
    /// `DECSET 1015` — urxvt extended.
    Urxvt,
}

/// The active keyboard protocol. `Legacy` is traditional xterm encoding; `Kitty`
/// carries the progressive-enhancement flag bits (`CSI > flags u`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KeyboardProtocol {
    /// Traditional xterm key encoding.
    #[default]
    Legacy,
    /// Kitty keyboard protocol with the given progressive-enhancement flags.
    Kitty(u8),
}

/// The terminal mode flags the InputEncoder needs (§7.1). `Default` is the reset
/// state (every mode off / legacy) — what a fresh terminal or a `RIS` yields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ModeFlags {
    /// `DECCKM` (`DECSET 1`): cursor keys send application sequences (`SS3`) vs
    /// normal (`CSI`).
    pub cursor_keys_application: bool,
    /// `DECKPAM`/`DECKPNM`: the numeric keypad sends application sequences.
    pub keypad_application: bool,
    /// `DECSET 2004`: bracketed paste is enabled.
    pub bracketed_paste: bool,
    /// Which mouse events are tracked.
    pub mouse_tracking: MouseTracking,
    /// How tracked mouse events are encoded.
    pub mouse_encoding: MouseEncoding,
    /// The active keyboard protocol.
    pub keyboard_protocol: KeyboardProtocol,
}

impl ModeFlags {
    /// Whether any mouse reporting is active.
    #[must_use]
    pub fn mouse_enabled(&self) -> bool {
        self.mouse_tracking != MouseTracking::Off
    }
}
