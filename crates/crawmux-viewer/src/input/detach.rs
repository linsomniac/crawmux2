//! The detach-prefix state machine + chord parsing (spec §6.3).
//!
//! The controller viewer buffers a configurable prefix chord (default `Ctrl-a`)
//! locally and, on the confirm key (`d`), detaches. All operations are in
//! [`InputEvent`] terms — the viewer never emits bytes; the host encodes the
//! forwarded `Key` events to bytes (§7.5). The FSM is entry-path agnostic: it emits
//! a [`FsmAction::Detach`], and the app decides exit-vs-return-to-dashboard by the
//! launch path (§6.5).

use std::time::Duration;

use crawmux_core::input::{InputEvent, KeyCode, Modifiers};

/// A short timeout: with the prefix buffered and no following key within this
/// window, the prefix is flushed to the host (§6.3 "a prefix timeout passes the
/// prefix through"). No §14 key governs it, so it is a module constant.
pub const PREFIX_TIMEOUT: Duration = Duration::from_millis(600);

/// A parsed key chord — a modifier set + a key code — matched against a normalized
/// [`InputEvent`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyMatch {
    pub mods: Modifiers,
    pub code: KeyCode,
}

impl KeyMatch {
    /// Whether a normalized key event matches this chord (kind-agnostic:
    /// `Press`/`Repeat` both count; a non-`Key` event never matches).
    #[must_use]
    pub fn matches(&self, ev: &InputEvent) -> bool {
        matches!(
            ev,
            InputEvent::Key { code, mods, .. } if *code == self.code && *mods == self.mods
        )
    }
}

/// Parse a single chord token such as `ctrl-a`, `ctrl-alt-x`, `enter`, `f1`, `d`.
/// Modifiers (`ctrl`/`control`, `alt`, `shift`, `super`) are `-`-joined before the
/// key; the final segment is the key. Returns `None` on an unknown modifier/key.
///
/// AIDEV-NOTE: a literal `-` *key* (e.g. `ctrl--`) is not expressible through this
/// `-`-split grammar; the default chord (`ctrl-a`) and all named keys are fine.
#[must_use]
pub fn parse_chord(s: &str) -> Option<KeyMatch> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let parts: Vec<&str> = s.split('-').collect();
    let (key_str, mod_strs) = parts.split_last()?;
    let mut mods = Modifiers::empty();
    for m in mod_strs {
        match m.to_ascii_lowercase().as_str() {
            "ctrl" | "control" => mods |= Modifiers::CTRL,
            "alt" => mods |= Modifiers::ALT,
            "shift" => mods |= Modifiers::SHIFT,
            "super" => mods |= Modifiers::SUPER,
            _ => return None,
        }
    }
    canonicalize_shift(mods, parse_key(key_str)?)
}

/// A normalized printable `Char` drops `Shift` and carries the shifted glyph
/// (§6.3), so a chord can never match `SHIFT + Char`. Canonicalize a shifted ASCII
/// letter to its uppercase glyph with `SHIFT` removed (so both `ctrl-shift-d` and
/// `ctrl-D` match Ctrl+Shift+D); reject any other `SHIFT + Char` as unmatchable
/// (→ a malformed config so [`DetachFsm::from_config`] falls back to the default);
/// pass everything else through (incl. `SHIFT` on a named key like `shift-tab`).
fn canonicalize_shift(mods: Modifiers, code: KeyCode) -> Option<KeyMatch> {
    if mods.contains(Modifiers::SHIFT) {
        if let KeyCode::Char(g) = &code {
            let mut chars = g.chars();
            return match (chars.next(), chars.next()) {
                (Some(c), None) if c.is_ascii_alphabetic() => {
                    let mut m = mods;
                    m.remove(Modifiers::SHIFT);
                    Some(KeyMatch {
                        mods: m,
                        code: KeyCode::Char(c.to_ascii_uppercase().to_string()),
                    })
                }
                _ => None, // SHIFT + a non-letter Char is unmatchable
            };
        }
    }
    Some(KeyMatch { mods, code })
}

/// Parse the key segment of a chord into a [`KeyCode`]: a named key, `fN`, or a
/// single character. Returns `None` for an empty/multi-character unknown token.
fn parse_key(s: &str) -> Option<KeyCode> {
    let lower = s.to_ascii_lowercase();
    Some(match lower.as_str() {
        "enter" | "return" => KeyCode::Enter,
        "tab" => KeyCode::Tab,
        "backspace" | "bs" => KeyCode::Backspace,
        "esc" | "escape" => KeyCode::Esc,
        "space" => KeyCode::Char(" ".to_string()),
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "pageup" | "pgup" => KeyCode::PageUp,
        "pagedown" | "pgdn" => KeyCode::PageDown,
        "insert" | "ins" => KeyCode::Insert,
        "delete" | "del" => KeyCode::Delete,
        _ => {
            if let Some(n) = lower.strip_prefix('f').and_then(|d| d.parse::<u8>().ok()) {
                return KeyCode::function(n);
            }
            // A single character key (kept case-sensitive; a chord is typically
            // lowercase, matching the normalized no-shift glyph).
            let mut chars = s.chars();
            let c = chars.next()?;
            if chars.next().is_some() {
                return None; // multi-char token that is not a known name
            }
            KeyCode::Char(c.to_string())
        }
    })
}

/// Parse the `detach_chord` config (two whitespace-separated chords, e.g.
/// `"ctrl-a d"`) into `(prefix, confirm)`. Returns `None` unless there are exactly
/// two well-formed, **distinct** chords — an identical prefix/confirm (e.g.
/// `ctrl-a ctrl-a`) is rejected, since the doubled-prefix branch would then shadow
/// the confirm key and detach could never fire as a pass-through (§6.3).
#[must_use]
pub fn parse_detach_chord(s: &str) -> Option<(KeyMatch, KeyMatch)> {
    let mut it = s.split_whitespace();
    let prefix = parse_chord(it.next()?)?;
    let confirm = parse_chord(it.next()?)?;
    if it.next().is_some() || prefix == confirm {
        return None;
    }
    Some((prefix, confirm))
}

/// One action the detach FSM emits for the app to carry out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FsmAction {
    /// Forward this event to the host.
    Forward(InputEvent),
    /// Detach from the session (the app decides exit vs. return-to-dashboard).
    Detach,
}

/// The §6.3 detach-prefix state machine. Buffers the prefix chord; on the confirm
/// key it detaches; a doubled prefix passes one literal prefix through; an
/// unrecognized next key passes both through; a prefix timeout passes the prefix
/// through.
#[derive(Debug, Clone)]
pub struct DetachFsm {
    prefix: KeyMatch,
    confirm: KeyMatch,
    /// The actual buffered prefix event (`Some` = armed). Storing the event itself
    /// — rather than a bool — lets a flush forward it verbatim (preserving its
    /// `Press`/`Repeat` kind) instead of a synthesized `Press`.
    buffered: Option<InputEvent>,
}

impl DetachFsm {
    /// Construct from an explicit prefix/confirm pair.
    ///
    /// **Precondition:** `prefix != confirm` — an identical pair makes the
    /// doubled-prefix branch shadow the confirm key, so detach could never fire.
    /// [`parse_detach_chord`] enforces this; a direct caller must too.
    #[must_use]
    pub fn new(prefix: KeyMatch, confirm: KeyMatch) -> Self {
        debug_assert!(
            prefix != confirm,
            "detach prefix and confirm chords must differ"
        );
        Self {
            prefix,
            confirm,
            buffered: None,
        }
    }

    /// Construct from the `detach_chord` config string, falling back to the default
    /// `Ctrl-a` / `d` chord on a malformed value.
    #[must_use]
    pub fn from_config(detach_chord: &str) -> Self {
        let (prefix, confirm) = parse_detach_chord(detach_chord).unwrap_or_else(default_chord);
        Self::new(prefix, confirm)
    }

    /// Whether the prefix is currently buffered (the app should run a
    /// [`PREFIX_TIMEOUT`] while this is true).
    #[must_use]
    pub fn armed(&self) -> bool {
        self.buffered.is_some()
    }

    /// Feed one normalized [`InputEvent`]. Returns the ordered actions to take. When
    /// the prefix is newly buffered the result is empty (the caller should start a
    /// [`PREFIX_TIMEOUT`]).
    pub fn on_event(&mut self, ev: InputEvent) -> Vec<FsmAction> {
        let Some(buffered) = self.buffered.take() else {
            // Not armed.
            if self.prefix.matches(&ev) {
                self.buffered = Some(ev);
                return vec![]; // buffered; await the next key or the timeout
            }
            return vec![FsmAction::Forward(ev)];
        };
        // Armed: the prefix is buffered; this event resolves it (buffered taken, so
        // we are now disarmed).
        if self.confirm.matches(&ev) {
            vec![FsmAction::Detach]
        } else if self.prefix.matches(&ev) {
            // Doubled prefix → send a single literal prefix (the first one) through.
            vec![FsmAction::Forward(buffered)]
        } else {
            // Unrecognized next key → send the buffered prefix, then this event.
            vec![FsmAction::Forward(buffered), FsmAction::Forward(ev)]
        }
    }

    /// The [`PREFIX_TIMEOUT`] elapsed with the prefix still buffered → flush it.
    pub fn on_timeout(&mut self) -> Vec<FsmAction> {
        match self.buffered.take() {
            Some(buffered) => vec![FsmAction::Forward(buffered)],
            None => vec![],
        }
    }
}

/// The default detach chord (`Ctrl-a` then `d`, §6.3/§14).
fn default_chord() -> (KeyMatch, KeyMatch) {
    (
        KeyMatch {
            mods: Modifiers::CTRL,
            code: KeyCode::Char("a".to_string()),
        },
        KeyMatch {
            mods: Modifiers::empty(),
            code: KeyCode::Char("d".to_string()),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::input::KeyKind;

    fn k(code: KeyCode, mods: Modifiers) -> InputEvent {
        InputEvent::Key {
            code,
            mods,
            kind: KeyKind::Press,
        }
    }

    // ---- chord parsing -----------------------------------------------------

    #[test]
    fn parse_chord_handles_modifiers_named_and_char_keys() {
        assert_eq!(
            parse_chord("ctrl-a"),
            Some(KeyMatch {
                mods: Modifiers::CTRL,
                code: KeyCode::Char("a".into())
            })
        );
        assert_eq!(
            parse_chord("ctrl-alt-x"),
            Some(KeyMatch {
                mods: Modifiers::CTRL | Modifiers::ALT,
                code: KeyCode::Char("x".into())
            })
        );
        assert_eq!(
            parse_chord("control-shift-enter"),
            Some(KeyMatch {
                mods: Modifiers::CTRL | Modifiers::SHIFT,
                code: KeyCode::Enter
            })
        );
        assert_eq!(parse_chord("f1").unwrap().code, KeyCode::F(1));
        assert_eq!(parse_chord("d").unwrap().code, KeyCode::Char("d".into()));
        assert_eq!(
            parse_chord("space").unwrap().code,
            KeyCode::Char(" ".into())
        );
    }

    #[test]
    fn parse_chord_rejects_garbage() {
        assert_eq!(parse_chord(""), None);
        assert_eq!(parse_chord("bogus-a"), None); // unknown modifier
        assert_eq!(parse_chord("ctrl-nope"), None); // multi-char non-name key
        assert_eq!(parse_chord("f13"), None); // out of F-range
    }

    #[test]
    fn parse_chord_does_not_panic_on_weird_input() {
        // Robustness: degenerate/dash-heavy/unicode tokens must return cleanly, never
        // panic (the parser slices on chars()/strip_prefix, no byte indexing).
        for s in [
            "-", "--", "-a", "ctrl-", "ctrl-a-", "-ctrl-a", "日本", "ctrl-日",
        ] {
            let _ = parse_chord(s); // must not panic
        }
        // A trailing-dash chord ("ctrl-") parses the empty key segment → not a known
        // name and not a single char → None.
        assert_eq!(parse_chord("ctrl-"), None);
        // A multi-scalar unicode key is not a single char → None.
        assert_eq!(parse_chord("ctrl-日本"), None);
    }

    #[test]
    fn parse_key_maps_every_named_key_and_alias() {
        // Pin the whole named-key table so a mis-wire (e.g. up→Down) is caught.
        for (tok, expected) in [
            ("enter", KeyCode::Enter),
            ("return", KeyCode::Enter),
            ("tab", KeyCode::Tab),
            ("backspace", KeyCode::Backspace),
            ("bs", KeyCode::Backspace),
            ("esc", KeyCode::Esc),
            ("escape", KeyCode::Esc),
            ("up", KeyCode::Up),
            ("down", KeyCode::Down),
            ("left", KeyCode::Left),
            ("right", KeyCode::Right),
            ("home", KeyCode::Home),
            ("end", KeyCode::End),
            ("pageup", KeyCode::PageUp),
            ("pgup", KeyCode::PageUp),
            ("pagedown", KeyCode::PageDown),
            ("pgdn", KeyCode::PageDown),
            ("insert", KeyCode::Insert),
            ("ins", KeyCode::Insert),
            ("delete", KeyCode::Delete),
            ("del", KeyCode::Delete),
            ("f7", KeyCode::F(7)),
        ] {
            assert_eq!(parse_chord(tok).unwrap().code, expected, "token {tok:?}");
        }
    }

    #[test]
    fn super_modifier_parses() {
        assert_eq!(
            parse_chord("super-x"),
            Some(KeyMatch {
                mods: Modifiers::SUPER,
                code: KeyCode::Char("x".into())
            })
        );
    }

    #[test]
    fn shift_char_chord_is_canonicalized_or_rejected() {
        // A shifted ASCII LETTER canonicalizes to the uppercase glyph with Shift
        // dropped, so it matches the normalized event (which drops Shift for a Char).
        assert_eq!(
            parse_chord("ctrl-shift-d"),
            Some(KeyMatch {
                mods: Modifiers::CTRL,
                code: KeyCode::Char("D".into())
            })
        );
        // `ctrl-D` is already canonical and parses to the same chord.
        assert_eq!(parse_chord("ctrl-D"), parse_chord("ctrl-shift-d"));
        // SHIFT on a non-letter Char is unmatchable → rejected (None).
        assert_eq!(parse_chord("shift-1"), None);
        // SHIFT on a NAMED key is fine (e.g. shift-tab).
        assert_eq!(
            parse_chord("shift-tab"),
            Some(KeyMatch {
                mods: Modifiers::SHIFT,
                code: KeyCode::Tab
            })
        );
    }

    #[test]
    fn parse_detach_chord_requires_exactly_two_distinct_tokens() {
        let (p, c) = parse_detach_chord("ctrl-a d").unwrap();
        assert_eq!(p.mods, Modifiers::CTRL);
        assert_eq!(p.code, KeyCode::Char("a".into()));
        assert_eq!(c.code, KeyCode::Char("d".into()));
        assert_eq!(parse_detach_chord("ctrl-a"), None); // one token
        assert_eq!(parse_detach_chord("ctrl-a d e"), None); // three tokens
        assert_eq!(parse_detach_chord("bogus-x d"), None); // bad prefix
        assert_eq!(parse_detach_chord("ctrl-a bogus-x"), None); // bad confirm
                                                                // Identical prefix/confirm is rejected — doubled-prefix would shadow detach.
        assert_eq!(parse_detach_chord("ctrl-a ctrl-a"), None);
    }

    // ---- FSM ---------------------------------------------------------------

    fn fsm() -> DetachFsm {
        DetachFsm::from_config("ctrl-a d")
    }

    fn prefix_ev() -> InputEvent {
        k(KeyCode::Char("a".into()), Modifiers::CTRL)
    }
    fn confirm_ev() -> InputEvent {
        k(KeyCode::Char("d".into()), Modifiers::empty())
    }

    #[test]
    fn from_config_falls_back_to_default_on_garbage() {
        let mut f = DetachFsm::from_config("totally bogus chord here");
        // The default Ctrl-a / d still works.
        assert!(f.on_event(prefix_ev()).is_empty());
        assert_eq!(f.on_event(confirm_ev()), vec![FsmAction::Detach]);
    }

    #[test]
    fn prefix_then_confirm_detaches() {
        let mut f = fsm();
        assert!(f.on_event(prefix_ev()).is_empty(), "prefix is buffered");
        assert!(f.armed());
        assert_eq!(f.on_event(confirm_ev()), vec![FsmAction::Detach]);
        assert!(!f.armed());
    }

    #[test]
    fn a_non_prefix_key_forwards_immediately() {
        let mut f = fsm();
        let ev = k(KeyCode::Char("z".into()), Modifiers::empty());
        assert_eq!(f.on_event(ev.clone()), vec![FsmAction::Forward(ev)]);
        assert!(!f.armed());
    }

    #[test]
    fn a_flushed_prefix_is_forwarded_verbatim_preserving_its_kind() {
        // A prefix that arrived as a Repeat (held key) is buffered and, on flush,
        // forwarded AS the Repeat — not a synthesized Press.
        let mut f = fsm();
        let repeat_prefix = InputEvent::Key {
            code: KeyCode::Char("a".into()),
            mods: Modifiers::CTRL,
            kind: KeyKind::Repeat,
        };
        assert!(f.on_event(repeat_prefix.clone()).is_empty());
        assert_eq!(f.on_timeout(), vec![FsmAction::Forward(repeat_prefix)]);
    }

    #[test]
    fn doubled_prefix_passes_one_literal_through() {
        let mut f = fsm();
        f.on_event(prefix_ev());
        assert_eq!(
            f.on_event(prefix_ev()),
            vec![FsmAction::Forward(prefix_ev())],
            "Ctrl-a Ctrl-a → a single literal Ctrl-a"
        );
        assert!(!f.armed());
    }

    #[test]
    fn unrecognized_next_key_passes_both_through() {
        let mut f = fsm();
        f.on_event(prefix_ev());
        let other = k(KeyCode::Char("x".into()), Modifiers::empty());
        assert_eq!(
            f.on_event(other.clone()),
            vec![FsmAction::Forward(prefix_ev()), FsmAction::Forward(other)]
        );
    }

    #[test]
    fn prefix_timeout_flushes_the_buffered_prefix() {
        let mut f = fsm();
        f.on_event(prefix_ev());
        assert_eq!(f.on_timeout(), vec![FsmAction::Forward(prefix_ev())]);
        assert!(!f.armed());
        // A timeout while idle is a no-op.
        assert!(f.on_timeout().is_empty());
    }

    #[test]
    fn a_paste_after_the_prefix_flushes_the_prefix_first() {
        // A paste is not the confirm/prefix key → unrecognized next: the buffered
        // prefix is flushed, then the paste begins (the paste is not lost/broken).
        let mut f = fsm();
        f.on_event(prefix_ev());
        assert_eq!(
            f.on_event(InputEvent::PasteBegin),
            vec![
                FsmAction::Forward(prefix_ev()),
                FsmAction::Forward(InputEvent::PasteBegin)
            ]
        );
        // Subsequent paste events pass straight through.
        assert_eq!(
            f.on_event(InputEvent::PasteEnd),
            vec![FsmAction::Forward(InputEvent::PasteEnd)]
        );
    }

    #[test]
    fn a_custom_chord_is_honored() {
        // ctrl-b then q.
        let mut f = DetachFsm::from_config("ctrl-b q");
        let pfx = k(KeyCode::Char("b".into()), Modifiers::CTRL);
        let cfm = k(KeyCode::Char("q".into()), Modifiers::empty());
        assert!(f.on_event(pfx).is_empty());
        assert_eq!(f.on_event(cfm), vec![FsmAction::Detach]);
    }
}
