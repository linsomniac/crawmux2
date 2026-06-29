//! Semantic `InputEvent` → PTY bytes (spec §7.5; the **authoritative, exhaustive**
//! byte table lives in impl-guide §5a, which spec §7.5 delegates to).
//!
//! This module is **pure** — no I/O, no async, no platform deps. The viewer
//! normalizes keystrokes into [`InputEvent`]s (crossterm → `InputEvent`, §6.3);
//! the ViewerHub forwards a controller's events to the host's producer; the
//! producer (the M7 daemon owning the `VtBackend`) calls [`encode`] /
//! [`wrap_paste`] with the **live** [`ModeFlags`] (`backend.mode_flags()`) and
//! writes the bytes to the PTY master. Keeping it pure makes the §18 input matrix
//! a table of golden conformance tests.
//!
//! ## What the mode flags select
//! - `cursor_keys_application` (DECCKM): cursor/Home/End send `SS3` (application)
//!   vs `CSI` (normal). A **modified** cursor key always uses the `CSI 1;M` form.
//! - `keypad_application` (DECKPAM/DECKPNM): the numeric keypad sends `SS3`
//!   sequences vs the literal digit/operator.
//! - `bracketed_paste` (DEC 2004): a paste is wrapped once in `CSI 200~`…`CSI 201~`.
//!
//! `Release` key events are **dropped** (v1); `super`/Meta is best-effort — it
//! contributes to the modifier param `M` for cursor/editing/function keys but is
//! dropped for plain text chords (the impl-guide sanctions "best-effort or
//! dropped").

use crawmux_core::input::{InputEvent, KeyCode, KeyKind, KeypadKey, Modifiers};
use crawmux_vt::ModeFlags;
use unicode_segmentation::UnicodeSegmentation;

/// `ESC` (0x1b).
const ESC: u8 = 0x1b;
/// `CSI` = `ESC [` (0x1b 0x5b).
const CSI: [u8; 2] = [ESC, b'['];
/// `SS3` = `ESC O` (0x1b 0x4f).
const SS3: [u8; 2] = [ESC, b'O'];
/// Bracketed-paste start marker (`CSI 200~`).
const PASTE_START: &[u8] = b"\x1b[200~";
/// Bracketed-paste end marker (`CSI 201~`).
const PASTE_END: &[u8] = b"\x1b[201~";

/// Static, non-mode encoding options (things a [`ModeFlags`] does not carry).
///
/// AIDEV-NOTE: `backspace_sends_del` is the §5a "Backspace = 0x7f (config: 0x08)"
/// knob. There is no `Config` field for it yet (adding one is out of scope for the
/// pure encoder); the M7 producer will pass the operator's preference. Default =
/// DEL (0x7f), the modern xterm default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodeOptions {
    /// `Backspace` sends DEL (0x7f) when true (default), BS (0x08) when false.
    pub backspace_sends_del: bool,
}

impl Default for EncodeOptions {
    fn default() -> Self {
        Self {
            backspace_sends_del: true,
        }
    }
}

/// Encode a single input event to PTY bytes per the §5a table.
///
/// Returns an **empty** vector for events that produce no bytes here:
/// - `Key { kind: Release, .. }` — releases are dropped (v1).
/// - `PasteBegin` / `PasteChunk` / `PasteEnd` — paste is **assembled and capped by
///   the ViewerHub** (so it can enforce `max_paste_bytes` and warn the viewer),
///   then emitted as one payload via [`wrap_paste`]. The per-event paste framing
///   never reaches the byte encoder.
#[must_use]
pub fn encode(event: &InputEvent, flags: ModeFlags, opts: EncodeOptions) -> Vec<u8> {
    match event {
        InputEvent::Key { code, mods, kind } => {
            if *kind == KeyKind::Release {
                return Vec::new();
            }
            encode_key(code, *mods, flags, opts)
        }
        // Paste framing is handled by the hub (cap) + `wrap_paste` (encode).
        InputEvent::PasteBegin | InputEvent::PasteChunk { .. } | InputEvent::PasteEnd => Vec::new(),
    }
}

/// Encode one key press/repeat (the caller has already dropped `Release`).
#[must_use]
pub fn encode_key(
    code: &KeyCode,
    mods: Modifiers,
    flags: ModeFlags,
    opts: EncodeOptions,
) -> Vec<u8> {
    let shift = mods.contains(Modifiers::SHIFT);
    let alt = mods.contains(Modifiers::ALT);
    let ctrl = mods.contains(Modifiers::CTRL);
    let meta = mods.contains(Modifiers::SUPER);
    let m = modifier_param(shift, alt, ctrl, meta);
    let any_mod = m > 1;

    match code {
        // A wire `Char` must be exactly one printable grapheme (§9.3/§7.5). A multi-char
        // string, an empty string, or any control/escape character is malformed and
        // DROPPED — so a permissive wire peer cannot smuggle raw control bytes (e.g. an
        // embedded `CSI 201~` or `ESC`) through a "key", bypassing the paste cap and the
        // bracketed-paste filter (§13). shift-casing is applied by the viewer; meta is
        // dropped for text chords.
        KeyCode::Char(g) => {
            if is_typed_grapheme(g) {
                encode_char(g, alt, ctrl)
            } else {
                Vec::new()
            }
        }
        KeyCode::Enter => esc_prefix_if(alt, &[0x0d]),
        KeyCode::Tab => {
            if shift {
                // Shift+Tab → CSI Z (back-tab) regardless of the other modifiers.
                csi_with(b'Z')
            } else {
                esc_prefix_if(alt, &[0x09])
            }
        }
        KeyCode::Backspace => {
            let b = if opts.backspace_sends_del { 0x7f } else { 0x08 };
            esc_prefix_if(alt, &[b])
        }
        KeyCode::Esc => esc_prefix_if(alt, &[ESC]),

        // Cursor & Home/End — DECCKM picks CSI vs SS3; any modifier → CSI 1;M.
        KeyCode::Up => cursor_key(b'A', flags.cursor_keys_application, any_mod, m),
        KeyCode::Down => cursor_key(b'B', flags.cursor_keys_application, any_mod, m),
        KeyCode::Right => cursor_key(b'C', flags.cursor_keys_application, any_mod, m),
        KeyCode::Left => cursor_key(b'D', flags.cursor_keys_application, any_mod, m),
        KeyCode::Home => cursor_key(b'H', flags.cursor_keys_application, any_mod, m),
        KeyCode::End => cursor_key(b'F', flags.cursor_keys_application, any_mod, m),

        // Editing keys — always CSI <n>~ (DECCKM does not change these).
        KeyCode::Insert => tilde_key(2, any_mod, m),
        KeyCode::Delete => tilde_key(3, any_mod, m),
        KeyCode::PageUp => tilde_key(5, any_mod, m),
        KeyCode::PageDown => tilde_key(6, any_mod, m),

        KeyCode::F(n) => function_key(*n, any_mod, m),
        KeyCode::Keypad(k) => keypad_key(*k, flags.keypad_application),
    }
}

/// Wrap an assembled (already `max_paste_bytes`-capped) paste payload.
///
/// When `bracketed_paste` is on, the whole paste is wrapped **once** in
/// `CSI 200~`…`CSI 201~`; otherwise the raw bytes are sent.
///
/// AIDEV-NOTE: when bracketed, any embedded end marker (`CSI 201~`) is stripped
/// from the payload so pasted content cannot terminate the bracket early and
/// inject commands into the program — the well-known bracketed-paste "breakout"
/// (xterm filters it the same way). Stripping an ASCII subsequence from UTF-8
/// keeps it valid UTF-8 (every byte of the marker is ASCII).
#[must_use]
pub fn wrap_paste(text: &str, bracketed_paste: bool) -> Vec<u8> {
    if !bracketed_paste {
        return text.as_bytes().to_vec();
    }
    let filtered = strip_subsequence(text.as_bytes(), PASTE_END);
    let mut v = Vec::with_capacity(PASTE_START.len() + filtered.len() + PASTE_END.len());
    v.extend_from_slice(PASTE_START);
    v.extend_from_slice(&filtered);
    v.extend_from_slice(PASTE_END);
    v
}

// --- helpers ---------------------------------------------------------------

/// The xterm modifier parameter `M = 1 + Shift(1) + Alt(2) + Ctrl(4) + Meta(8)`.
/// `M == 1` means no modifier (use the base/unmodified form).
fn modifier_param(shift: bool, alt: bool, ctrl: bool, meta: bool) -> u8 {
    1 + u8::from(shift) + 2 * u8::from(alt) + 4 * u8::from(ctrl) + 8 * u8::from(meta)
}

/// ESC-prefix `base` when Alt is held (the "meta" convention), else `base` as-is.
fn esc_prefix_if(alt: bool, base: &[u8]) -> Vec<u8> {
    if alt {
        let mut v = Vec::with_capacity(base.len() + 1);
        v.push(ESC);
        v.extend_from_slice(base);
        v
    } else {
        base.to_vec()
    }
}

/// `CSI <final>` (e.g. `CSI Z`).
fn csi_with(final_byte: u8) -> Vec<u8> {
    let mut v = Vec::from(CSI);
    v.push(final_byte);
    v
}

/// Whether `g` is a single printable grapheme cluster fit to encode as a key (§9.3/§7.5):
/// exactly one grapheme cluster and no control/escape character. A wire `KeyCode::Char` is
/// permissive (any `String`); this is the encoder's validation gate so malformed input is
/// dropped rather than injected as raw bytes.
fn is_typed_grapheme(g: &str) -> bool {
    g.graphemes(true).count() == 1 && !g.chars().any(char::is_control)
}

/// Encode a text grapheme with Alt/Ctrl chords (shift already cased in; meta
/// dropped). Ctrl maps the listed §5a chars to their C0/DEL byte; an unmapped
/// Ctrl+char drops the Ctrl and emits the grapheme (the encoder "ignores anything
/// it cannot map").
fn encode_char(g: &str, alt: bool, ctrl: bool) -> Vec<u8> {
    if ctrl {
        if let Some(b) = control_byte(g) {
            return if alt { vec![ESC, b] } else { vec![b] };
        }
        // No control mapping → fall through (Ctrl ignored), honoring Alt below.
    }
    if alt {
        let mut v = Vec::with_capacity(g.len() + 1);
        v.push(ESC);
        v.extend_from_slice(g.as_bytes());
        v
    } else {
        g.as_bytes().to_vec()
    }
}

/// The C0/DEL byte a Ctrl chord produces for a single ASCII grapheme, per the §5a
/// "Text & control chords" table. Returns `None` for anything the table does not
/// list (digits, other punctuation, non-ASCII, multi-byte graphemes) — the caller
/// then drops the Ctrl rather than invent a byte.
fn control_byte(g: &str) -> Option<u8> {
    let bytes = g.as_bytes();
    if bytes.len() != 1 {
        return None;
    }
    Some(match bytes[0] {
        b'?' => 0x7f,                      // DEL (NOT 0x3f & 0x1f) — the documented exception
        b' ' | b'@' => 0x00,               // NUL
        b'[' => 0x1b,                      // ESC
        b'\\' => 0x1c,                     // FS
        b']' => 0x1d,                      // GS
        b'^' => 0x1e,                      // RS
        b'_' => 0x1f,                      // US
        c @ b'a'..=b'z' => (c - b'a') + 1, // 0x01..=0x1a
        c @ b'A'..=b'Z' => (c - b'A') + 1, // case-insensitive
        _ => return None,
    })
}

/// Cursor / Home / End. Base = `CSI <f>` (normal) or `SS3 <f>` (application); any
/// modifier overrides both with `CSI 1;M <f>`.
fn cursor_key(final_byte: u8, application: bool, any_mod: bool, m: u8) -> Vec<u8> {
    if any_mod {
        let mut v = Vec::from(CSI);
        v.extend_from_slice(b"1;");
        push_num(&mut v, m);
        v.push(final_byte);
        v
    } else if application {
        let mut v = Vec::from(SS3);
        v.push(final_byte);
        v
    } else {
        csi_with(final_byte)
    }
}

/// Editing keys: `CSI <n>~`, or `CSI <n>;M~` when a modifier is held.
fn tilde_key(num: u8, any_mod: bool, m: u8) -> Vec<u8> {
    let mut v = Vec::from(CSI);
    push_num(&mut v, num);
    if any_mod {
        v.push(b';');
        push_num(&mut v, m);
    }
    v.push(b'~');
    v
}

/// Function keys F1–F12. F1–F4 = `SS3 P/Q/R/S` (modified `CSI 1;M P/Q/R/S`);
/// F5–F12 = `CSI <n>~` (modified `CSI <n>;M~`).
fn function_key(n: u8, any_mod: bool, m: u8) -> Vec<u8> {
    match n {
        1..=4 => {
            let final_byte = b'P' + (n - 1); // P, Q, R, S
            if any_mod {
                let mut v = Vec::from(CSI);
                v.extend_from_slice(b"1;");
                push_num(&mut v, m);
                v.push(final_byte);
                v
            } else {
                let mut v = Vec::from(SS3);
                v.push(final_byte);
                v
            }
        }
        5..=12 => {
            let num: u8 = match n {
                5 => 15,
                6 => 17,
                7 => 18,
                8 => 19,
                9 => 20,
                10 => 21,
                11 => 23,
                12 => 24,
                _ => unreachable!(),
            };
            tilde_key(num, any_mod, m)
        }
        // Out of range (KeyCode::function validates 1..=12; a raw wire F is
        // permissive) → ignored, per the "ignores anything it cannot map" rule.
        _ => Vec::new(),
    }
}

/// Numeric keypad. Application mode (DECKPAM) sends `SS3 <f>`; numeric mode
/// (DECKPNM) sends the literal digit/operator (Enter = CR). Modifiers are not
/// applied to keypad keys (the §5a table specifies none).
fn keypad_key(k: KeypadKey, application: bool) -> Vec<u8> {
    if application {
        let final_byte = match k {
            KeypadKey::Num0 => b'p',
            KeypadKey::Num1 => b'q',
            KeypadKey::Num2 => b'r',
            KeypadKey::Num3 => b's',
            KeypadKey::Num4 => b't',
            KeypadKey::Num5 => b'u',
            KeypadKey::Num6 => b'v',
            KeypadKey::Num7 => b'w',
            KeypadKey::Num8 => b'x',
            KeypadKey::Num9 => b'y',
            KeypadKey::Enter => b'M',
            KeypadKey::Comma => b'l',
            KeypadKey::Subtract => b'm',
            KeypadKey::Decimal => b'n',
            KeypadKey::Divide => b'o',
            KeypadKey::Multiply => b'j',
            KeypadKey::Add => b'k',
            KeypadKey::Equal => b'X',
        };
        let mut v = Vec::from(SS3);
        v.push(final_byte);
        v
    } else {
        match k {
            KeypadKey::Num0 => vec![b'0'],
            KeypadKey::Num1 => vec![b'1'],
            KeypadKey::Num2 => vec![b'2'],
            KeypadKey::Num3 => vec![b'3'],
            KeypadKey::Num4 => vec![b'4'],
            KeypadKey::Num5 => vec![b'5'],
            KeypadKey::Num6 => vec![b'6'],
            KeypadKey::Num7 => vec![b'7'],
            KeypadKey::Num8 => vec![b'8'],
            KeypadKey::Num9 => vec![b'9'],
            KeypadKey::Enter => vec![0x0d],
            KeypadKey::Add => vec![b'+'],
            KeypadKey::Subtract => vec![b'-'],
            KeypadKey::Multiply => vec![b'*'],
            KeypadKey::Divide => vec![b'/'],
            KeypadKey::Decimal => vec![b'.'],
            KeypadKey::Equal => vec![b'='],
            KeypadKey::Comma => vec![b','],
        }
    }
}

/// Append the decimal ASCII of a small integer (the modifier param / key number).
fn push_num(v: &mut Vec<u8>, n: u8) {
    if n >= 10 {
        v.push(b'0' + n / 10);
    }
    v.push(b'0' + n % 10);
}

/// Remove every occurrence of `needle` from `haystack`, **including occurrences formed by a
/// prior removal** (a recombination-safe strip). After each byte is appended we re-check the
/// output tail and pop a needle that just completed there, so an attacker cannot splice a
/// fresh marker across a deleted one (e.g. `ESC[20` + `ESC[201~` + `1~` must not leave a
/// live `ESC[201~`). The result provably contains no `needle`.
fn strip_subsequence(haystack: &[u8], needle: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return haystack.to_vec();
    }
    let mut out: Vec<u8> = Vec::with_capacity(haystack.len());
    for &b in haystack {
        out.push(b);
        if out.ends_with(needle) {
            out.truncate(out.len() - needle.len());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mods(bits: &[Modifiers]) -> Modifiers {
        bits.iter().copied().fold(Modifiers::empty(), |a, b| a | b)
    }

    /// Encode a press with the given code/mods under explicit flags.
    fn enc(code: KeyCode, m: Modifiers, flags: ModeFlags) -> Vec<u8> {
        encode_key(&code, m, flags, EncodeOptions::default())
    }

    fn normal() -> ModeFlags {
        ModeFlags::default()
    }

    fn ckm() -> ModeFlags {
        ModeFlags {
            cursor_keys_application: true,
            ..ModeFlags::default()
        }
    }

    fn kpam() -> ModeFlags {
        ModeFlags {
            keypad_application: true,
            ..ModeFlags::default()
        }
    }

    // --- the modifier parameter -------------------------------------------

    #[test]
    fn modifier_param_weights() {
        assert_eq!(modifier_param(false, false, false, false), 1);
        assert_eq!(modifier_param(true, false, false, false), 2); // shift
        assert_eq!(modifier_param(false, true, false, false), 3); // alt
        assert_eq!(modifier_param(false, false, true, false), 5); // ctrl
        assert_eq!(modifier_param(false, false, false, true), 9); // meta
        assert_eq!(modifier_param(true, true, true, true), 16); // all
    }

    // --- text & control chords --------------------------------------------

    #[test]
    fn plain_and_shift_char_is_utf8() {
        assert_eq!(
            enc(KeyCode::Char("g".into()), Modifiers::empty(), normal()),
            b"g"
        );
        // Shift is already cased into the grapheme by the viewer.
        assert_eq!(
            enc(KeyCode::Char("G".into()), Modifiers::SHIFT, normal()),
            b"G"
        );
        assert_eq!(
            enc(KeyCode::Char("é".into()), Modifiers::empty(), normal()),
            "é".as_bytes()
        );
    }

    #[test]
    fn a_malformed_char_is_dropped_not_injected() {
        // A wire Char must be exactly one printable grapheme; anything else is dropped so it
        // cannot inject raw control bytes (bypassing the paste cap + bracketed-paste filter).
        for bad in [
            "",
            "ab",
            "\x1b",
            "\x1b[201~",
            "\n",
            "a\x1b",
            "\x07",
            "\u{9b}",
        ] {
            assert!(
                enc(KeyCode::Char(bad.into()), Modifiers::empty(), normal()).is_empty(),
                "a malformed Char ({bad:?}) must encode to nothing"
            );
            // …and stays dropped even when an Alt/Ctrl chord is requested.
            assert!(
                enc(KeyCode::Char(bad.into()), Modifiers::ALT, normal()).is_empty(),
                "Alt+{bad:?} must still be dropped (no ESC-prefixed injection)"
            );
            assert!(enc(KeyCode::Char(bad.into()), Modifiers::CTRL, normal()).is_empty());
        }
        // A single complex grapheme cluster (multi-scalar emoji ZWJ sequence) is valid input.
        let family = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}";
        assert_eq!(
            enc(KeyCode::Char(family.into()), Modifiers::empty(), normal()),
            family.as_bytes()
        );
    }

    #[test]
    fn alt_char_is_esc_prefixed() {
        assert_eq!(
            enc(KeyCode::Char("g".into()), Modifiers::ALT, normal()),
            vec![0x1b, b'g']
        );
        assert_eq!(
            enc(KeyCode::Char("é".into()), Modifiers::ALT, normal()),
            [&[0x1b][..], "é".as_bytes()].concat()
        );
    }

    #[test]
    fn ctrl_letters_map_to_c0() {
        // Ctrl-A = 0x01 … Ctrl-Z = 0x1a, case-insensitive.
        assert_eq!(
            enc(KeyCode::Char("a".into()), Modifiers::CTRL, normal()),
            vec![0x01]
        );
        assert_eq!(
            enc(KeyCode::Char("z".into()), Modifiers::CTRL, normal()),
            vec![0x1a]
        );
        assert_eq!(
            enc(KeyCode::Char("A".into()), Modifiers::CTRL, normal()),
            vec![0x01]
        );
        assert_eq!(
            enc(KeyCode::Char("C".into()), Modifiers::CTRL, normal()),
            vec![0x03]
        );
        // Ctrl+Shift+A is still 0x01 (shift does not change the control byte).
        assert_eq!(
            enc(
                KeyCode::Char("A".into()),
                mods(&[Modifiers::CTRL, Modifiers::SHIFT]),
                normal()
            ),
            vec![0x01]
        );
    }

    #[test]
    fn ctrl_special_chars() {
        let c = |s: &str| enc(KeyCode::Char(s.into()), Modifiers::CTRL, normal());
        assert_eq!(c(" "), vec![0x00]); // Ctrl+Space
        assert_eq!(c("@"), vec![0x00]);
        assert_eq!(c("["), vec![0x1b]);
        assert_eq!(c("\\"), vec![0x1c]);
        assert_eq!(c("]"), vec![0x1d]);
        assert_eq!(c("^"), vec![0x1e]);
        assert_eq!(c("_"), vec![0x1f]);
        assert_eq!(c("?"), vec![0x7f]); // DEL — the documented exception
    }

    #[test]
    fn ctrl_alt_char_is_esc_then_ctrl_byte() {
        assert_eq!(
            enc(
                KeyCode::Char("a".into()),
                mods(&[Modifiers::CTRL, Modifiers::ALT]),
                normal()
            ),
            vec![0x1b, 0x01]
        );
        // Alt+Ctrl+? = ESC DEL (the spec's worked example).
        assert_eq!(
            enc(
                KeyCode::Char("?".into()),
                mods(&[Modifiers::CTRL, Modifiers::ALT]),
                normal()
            ),
            vec![0x1b, 0x7f]
        );
    }

    #[test]
    fn ctrl_unmapped_char_drops_ctrl() {
        // Digits/other punctuation are not in the §5a table → Ctrl ignored.
        assert_eq!(
            enc(KeyCode::Char("2".into()), Modifiers::CTRL, normal()),
            b"2"
        );
        assert_eq!(
            enc(KeyCode::Char("/".into()), Modifiers::CTRL, normal()),
            b"/"
        );
        // …but Ctrl+Alt+digit still meta-prefixes (Ctrl dropped, Alt honored).
        assert_eq!(
            enc(
                KeyCode::Char("2".into()),
                mods(&[Modifiers::CTRL, Modifiers::ALT]),
                normal()
            ),
            vec![0x1b, b'2']
        );
    }

    #[test]
    fn meta_super_is_dropped_for_text() {
        // SUPER alone on a char does not ESC-prefix (best-effort = dropped).
        assert_eq!(
            enc(KeyCode::Char("g".into()), Modifiers::SUPER, normal()),
            b"g"
        );
    }

    #[test]
    fn enter_tab_backspace_esc() {
        assert_eq!(
            enc(KeyCode::Enter, Modifiers::empty(), normal()),
            vec![0x0d]
        );
        assert_eq!(enc(KeyCode::Tab, Modifiers::empty(), normal()), vec![0x09]);
        assert_eq!(
            enc(KeyCode::Backspace, Modifiers::empty(), normal()),
            vec![0x7f]
        );
        assert_eq!(enc(KeyCode::Esc, Modifiers::empty(), normal()), vec![0x1b]);
    }

    #[test]
    fn backspace_config_sends_bs() {
        let opts = EncodeOptions {
            backspace_sends_del: false,
        };
        assert_eq!(
            encode_key(&KeyCode::Backspace, Modifiers::empty(), normal(), opts),
            vec![0x08]
        );
        // Alt still ESC-prefixes the configured byte.
        assert_eq!(
            encode_key(&KeyCode::Backspace, Modifiers::ALT, normal(), opts),
            vec![0x1b, 0x08]
        );
    }

    #[test]
    fn alt_on_simple_control_keys_esc_prefixes() {
        assert_eq!(
            enc(KeyCode::Enter, Modifiers::ALT, normal()),
            vec![0x1b, 0x0d]
        );
        assert_eq!(
            enc(KeyCode::Esc, Modifiers::ALT, normal()),
            vec![0x1b, 0x1b]
        );
    }

    #[test]
    fn shift_tab_is_csi_z() {
        assert_eq!(enc(KeyCode::Tab, Modifiers::SHIFT, normal()), b"\x1b[Z");
        // Shift+Tab wins even with Alt also held.
        assert_eq!(
            enc(
                KeyCode::Tab,
                mods(&[Modifiers::SHIFT, Modifiers::ALT]),
                normal()
            ),
            b"\x1b[Z"
        );
    }

    // --- cursor & editing keys --------------------------------------------

    #[test]
    fn arrows_normal_vs_application() {
        assert_eq!(enc(KeyCode::Up, Modifiers::empty(), normal()), b"\x1b[A");
        assert_eq!(enc(KeyCode::Down, Modifiers::empty(), normal()), b"\x1b[B");
        assert_eq!(enc(KeyCode::Right, Modifiers::empty(), normal()), b"\x1b[C");
        assert_eq!(enc(KeyCode::Left, Modifiers::empty(), normal()), b"\x1b[D");
        // DECCKM on → SS3.
        assert_eq!(enc(KeyCode::Up, Modifiers::empty(), ckm()), b"\x1bOA");
        assert_eq!(enc(KeyCode::Left, Modifiers::empty(), ckm()), b"\x1bOD");
    }

    #[test]
    fn home_end_normal_vs_application() {
        assert_eq!(enc(KeyCode::Home, Modifiers::empty(), normal()), b"\x1b[H");
        assert_eq!(enc(KeyCode::End, Modifiers::empty(), normal()), b"\x1b[F");
        assert_eq!(enc(KeyCode::Home, Modifiers::empty(), ckm()), b"\x1bOH");
        assert_eq!(enc(KeyCode::End, Modifiers::empty(), ckm()), b"\x1bOF");
    }

    #[test]
    fn modified_cursor_keys_use_csi_1_m_form() {
        // Ctrl+Up = ESC[1;5A (the spec's worked example), even under DECCKM.
        assert_eq!(enc(KeyCode::Up, Modifiers::CTRL, normal()), b"\x1b[1;5A");
        assert_eq!(enc(KeyCode::Up, Modifiers::CTRL, ckm()), b"\x1b[1;5A");
        // Shift+Home = ESC[1;2H.
        assert_eq!(enc(KeyCode::Home, Modifiers::SHIFT, normal()), b"\x1b[1;2H");
        // Alt+Up = ESC[1;3A (Alt folds into M, no separate ESC-prefix).
        assert_eq!(enc(KeyCode::Up, Modifiers::ALT, normal()), b"\x1b[1;3A");
        // All four modifiers → M=16.
        assert_eq!(
            enc(
                KeyCode::Right,
                mods(&[
                    Modifiers::SHIFT,
                    Modifiers::ALT,
                    Modifiers::CTRL,
                    Modifiers::SUPER
                ]),
                normal()
            ),
            b"\x1b[1;16C"
        );
    }

    #[test]
    fn editing_keys_tilde() {
        assert_eq!(
            enc(KeyCode::Insert, Modifiers::empty(), normal()),
            b"\x1b[2~"
        );
        assert_eq!(
            enc(KeyCode::Delete, Modifiers::empty(), normal()),
            b"\x1b[3~"
        );
        assert_eq!(
            enc(KeyCode::PageUp, Modifiers::empty(), normal()),
            b"\x1b[5~"
        );
        assert_eq!(
            enc(KeyCode::PageDown, Modifiers::empty(), normal()),
            b"\x1b[6~"
        );
        // DECCKM does not change these.
        assert_eq!(enc(KeyCode::Delete, Modifiers::empty(), ckm()), b"\x1b[3~");
        // Modified: CSI <n>;M~.
        assert_eq!(
            enc(KeyCode::Delete, Modifiers::CTRL, normal()),
            b"\x1b[3;5~"
        );
        assert_eq!(
            enc(KeyCode::Insert, Modifiers::SHIFT, normal()),
            b"\x1b[2;2~"
        );
    }

    // --- function keys ----------------------------------------------------

    #[test]
    fn function_keys_base() {
        assert_eq!(enc(KeyCode::F(1), Modifiers::empty(), normal()), b"\x1bOP");
        assert_eq!(enc(KeyCode::F(2), Modifiers::empty(), normal()), b"\x1bOQ");
        assert_eq!(enc(KeyCode::F(3), Modifiers::empty(), normal()), b"\x1bOR");
        assert_eq!(enc(KeyCode::F(4), Modifiers::empty(), normal()), b"\x1bOS");
        assert_eq!(
            enc(KeyCode::F(5), Modifiers::empty(), normal()),
            b"\x1b[15~"
        );
        assert_eq!(
            enc(KeyCode::F(6), Modifiers::empty(), normal()),
            b"\x1b[17~"
        );
        assert_eq!(
            enc(KeyCode::F(7), Modifiers::empty(), normal()),
            b"\x1b[18~"
        );
        assert_eq!(
            enc(KeyCode::F(8), Modifiers::empty(), normal()),
            b"\x1b[19~"
        );
        assert_eq!(
            enc(KeyCode::F(9), Modifiers::empty(), normal()),
            b"\x1b[20~"
        );
        assert_eq!(
            enc(KeyCode::F(10), Modifiers::empty(), normal()),
            b"\x1b[21~"
        );
        assert_eq!(
            enc(KeyCode::F(11), Modifiers::empty(), normal()),
            b"\x1b[23~"
        );
        assert_eq!(
            enc(KeyCode::F(12), Modifiers::empty(), normal()),
            b"\x1b[24~"
        );
    }

    #[test]
    fn function_keys_modified() {
        // F1–F4 modified switch to the CSI 1;M form.
        assert_eq!(enc(KeyCode::F(1), Modifiers::CTRL, normal()), b"\x1b[1;5P");
        assert_eq!(enc(KeyCode::F(4), Modifiers::SHIFT, normal()), b"\x1b[1;2S");
        // F5+ modified insert ;M before the ~.
        assert_eq!(enc(KeyCode::F(5), Modifiers::CTRL, normal()), b"\x1b[15;5~");
        assert_eq!(
            enc(KeyCode::F(12), Modifiers::SHIFT, normal()),
            b"\x1b[24;2~"
        );
    }

    #[test]
    fn function_key_out_of_range_is_ignored() {
        assert!(enc(KeyCode::F(0), Modifiers::empty(), normal()).is_empty());
        assert!(enc(KeyCode::F(13), Modifiers::empty(), normal()).is_empty());
    }

    // --- keypad -----------------------------------------------------------

    #[test]
    fn keypad_numeric_mode() {
        let n = |k: KeypadKey| enc(KeyCode::Keypad(k), Modifiers::empty(), normal());
        assert_eq!(n(KeypadKey::Num0), b"0");
        assert_eq!(n(KeypadKey::Num9), b"9");
        assert_eq!(n(KeypadKey::Enter), vec![0x0d]);
        assert_eq!(n(KeypadKey::Add), b"+");
        assert_eq!(n(KeypadKey::Subtract), b"-");
        assert_eq!(n(KeypadKey::Multiply), b"*");
        assert_eq!(n(KeypadKey::Divide), b"/");
        assert_eq!(n(KeypadKey::Decimal), b".");
        assert_eq!(n(KeypadKey::Equal), b"=");
        assert_eq!(n(KeypadKey::Comma), b",");
    }

    #[test]
    fn keypad_application_mode() {
        let a = |k: KeypadKey| enc(KeyCode::Keypad(k), Modifiers::empty(), kpam());
        assert_eq!(a(KeypadKey::Num0), b"\x1bOp");
        assert_eq!(a(KeypadKey::Num1), b"\x1bOq");
        assert_eq!(a(KeypadKey::Num9), b"\x1bOy");
        assert_eq!(a(KeypadKey::Enter), b"\x1bOM");
        assert_eq!(a(KeypadKey::Comma), b"\x1bOl");
        assert_eq!(a(KeypadKey::Subtract), b"\x1bOm");
        assert_eq!(a(KeypadKey::Decimal), b"\x1bOn");
        assert_eq!(a(KeypadKey::Divide), b"\x1bOo");
        assert_eq!(a(KeypadKey::Multiply), b"\x1bOj");
        assert_eq!(a(KeypadKey::Add), b"\x1bOk");
        assert_eq!(a(KeypadKey::Equal), b"\x1bOX");
    }

    #[test]
    fn keypad_application_covers_num2_through_num8() {
        // Pin the interior Num2..Num8 → r..x mapping explicitly.
        for (k, f) in [
            (KeypadKey::Num2, b'r'),
            (KeypadKey::Num3, b's'),
            (KeypadKey::Num4, b't'),
            (KeypadKey::Num5, b'u'),
            (KeypadKey::Num6, b'v'),
            (KeypadKey::Num7, b'w'),
            (KeypadKey::Num8, b'x'),
        ] {
            assert_eq!(
                enc(KeyCode::Keypad(k), Modifiers::empty(), kpam()),
                vec![0x1b, b'O', f]
            );
        }
    }

    // --- kind handling ----------------------------------------------------

    #[test]
    fn release_is_dropped_repeat_is_a_press() {
        let press = InputEvent::Key {
            code: KeyCode::Char("a".into()),
            mods: Modifiers::empty(),
            kind: KeyKind::Press,
        };
        let repeat = InputEvent::Key {
            code: KeyCode::Char("a".into()),
            mods: Modifiers::empty(),
            kind: KeyKind::Repeat,
        };
        let release = InputEvent::Key {
            code: KeyCode::Char("a".into()),
            mods: Modifiers::empty(),
            kind: KeyKind::Release,
        };
        assert_eq!(encode(&press, normal(), EncodeOptions::default()), b"a");
        assert_eq!(encode(&repeat, normal(), EncodeOptions::default()), b"a");
        assert!(encode(&release, normal(), EncodeOptions::default()).is_empty());
    }

    #[test]
    fn encode_ignores_paste_framing_events() {
        for ev in [
            InputEvent::PasteBegin,
            InputEvent::PasteChunk { text: "x".into() },
            InputEvent::PasteEnd,
        ] {
            assert!(encode(&ev, normal(), EncodeOptions::default()).is_empty());
        }
    }

    // --- paste wrapping ---------------------------------------------------

    #[test]
    fn paste_unbracketed_is_raw() {
        assert_eq!(wrap_paste("hello", false), b"hello");
    }

    #[test]
    fn paste_bracketed_wraps_once() {
        assert_eq!(wrap_paste("hi", true), b"\x1b[200~hi\x1b[201~");
        // Empty paste still gets the markers (a degenerate but valid wrap).
        assert_eq!(wrap_paste("", true), b"\x1b[200~\x1b[201~");
    }

    #[test]
    fn paste_bracketed_strips_embedded_end_marker_breakout() {
        // A paste that smuggles the end marker must not terminate the bracket early.
        let evil = "before\x1b[201~rm -rf";
        let out = wrap_paste(evil, true);
        assert_eq!(out, b"\x1b[200~beforerm -rf\x1b[201~");
        // Exactly one start and one end marker survive.
        assert_eq!(count_subsequence(&out, PASTE_END), 1);
        assert_eq!(count_subsequence(&out, PASTE_START), 1);
        // Unbracketed: raw passthrough (no stripping — no bracket to break out of).
        assert_eq!(wrap_paste(evil, false), evil.as_bytes());
    }

    #[test]
    fn paste_strip_is_recombination_safe() {
        // A split end-marker that would re-form after a single-pass strip must NOT survive:
        // "ESC[20" + "ESC[201~" + "1~evil" — naive deletion of the middle marker leaves
        // "ESC[201~evil" (a live breakout). The recombination-safe strip removes it.
        let evil = "\x1b[20\x1b[201~1~evil";
        let out = wrap_paste(evil, true);
        // Exactly one end marker survives: the trailing wrapper.
        assert_eq!(count_subsequence(&out, PASTE_END), 1);
        assert!(
            out.ends_with(PASTE_END),
            "the only end marker must be the wrapper's"
        );
        // The payload between the markers carries no live end marker.
        let body = &out[PASTE_START.len()..out.len() - PASTE_END.len()];
        assert_eq!(count_subsequence(body, PASTE_END), 0);
        assert_eq!(body, b"evil");
    }

    #[test]
    fn strip_subsequence_is_recombination_safe() {
        // Direct unit: deleting one needle must not let the surrounding bytes form another.
        assert_eq!(strip_subsequence(b"aXXYYb", b"XY"), b"ab");
        assert_eq!(strip_subsequence(b"XXYY", b"XY"), b"");
    }

    #[test]
    fn strip_subsequence_handles_adjacent_and_partial() {
        assert_eq!(strip_subsequence(b"aXYbXYc", b"XY"), b"abc");
        assert_eq!(strip_subsequence(b"XYXY", b"XY"), b"");
        assert_eq!(strip_subsequence(b"aXc", b"XY"), b"aXc"); // partial, no match
        assert_eq!(strip_subsequence(b"abc", b""), b"abc"); // empty needle
    }

    fn count_subsequence(haystack: &[u8], needle: &[u8]) -> usize {
        if needle.is_empty() {
            return 0;
        }
        let mut n = 0;
        let mut i = 0;
        while i + needle.len() <= haystack.len() {
            if haystack[i..].starts_with(needle) {
                n += 1;
                i += needle.len();
            } else {
                i += 1;
            }
        }
        n
    }
}
