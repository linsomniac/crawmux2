//! Sanitization of program- and hook-sourced strings before they are rendered
//! in the TUI or used in a status summary (spec §13 SEC-5 / SEC-A1 / SEC-L6,
//! §8.4 tail rule).
//!
//! Untrusted strings (a program-set terminal title, a hook `detail`, an operator
//! description/note/name, an MCP tool/server name) must never carry terminal
//! control or escape sequences into the viewer's own terminal, nor bidi/zero-width
//! characters that could spoof what the operator sees. Two helpers:
//!
//! - [`sanitize_to_printable`] — general: drop control/escape/bidi/zero-width
//!   characters, keep printable text, cap the length.
//! - [`sanitize_summary_tail`] — stricter: keep only `[A-Za-z0-9_-]`, cap the
//!   length (the single instance-derived token allowed in a `status_summary`).

/// Default cap for a `status_summary` tail (tool / MCP-server name), §8.4.
pub const SUMMARY_TAIL_MAX: usize = 32;

/// Return true if `c` must be removed from a TUI-rendered string.
///
/// Three threat classes are stripped: (1) **control** characters (C0, DEL, the
/// C1 block incl. single-byte CSI/OSC/DCS introducers, NEL) — the terminal-escape
/// injection vector; (2) **line/paragraph separators** (Zl/Zp) that some
/// terminals treat as line breaks; (3) the **default-ignorable + format**
/// characters (soft hyphen, the bidi marks/overrides/isolates, zero-width chars,
/// BOM, Hangul/Khmer/Mongolian fillers, variation selectors, interlinear
/// annotations, the deprecated format controls, and the tag block) that can
/// invisibly hide or visually spoof text (§13 SEC-A1/SEC-L6).
///
/// Deliberately **kept**: private-use (`Co`, e.g. Nerd-Font icons a Claude TUI
/// may legitimately draw) and unassigned (`Cn`, so a glyph from a Unicode version
/// newer than this code is not stripped). The ranges below are the Unicode
/// `Default_Ignorable_Code_Point` set plus the interlinear-annotation format
/// chars and Zl/Zp; using explicit ranges keeps the rule dependency-free.
fn is_disallowed(c: char) -> bool {
    if c.is_control() {
        return true;
    }
    matches!(
        c,
        '\u{00AD}'                 // SOFT HYPHEN
        | '\u{034F}'               // COMBINING GRAPHEME JOINER
        | '\u{061C}'               // ARABIC LETTER MARK (bidi)
        | '\u{115F}'..='\u{1160}'  // HANGUL CHOSEONG/JUNGSEONG FILLER
        | '\u{17B4}'..='\u{17B5}'  // KHMER VOWEL INHERENT AQ/AA
        | '\u{180B}'..='\u{180F}'  // MONGOLIAN free variation selectors + MVS
        | '\u{200B}'..='\u{200F}'  // zero-width space/non-joiner/joiner, LRM/RLM
        | '\u{2028}'..='\u{2029}'  // LINE / PARAGRAPH SEPARATOR (Zl/Zp)
        | '\u{202A}'..='\u{202E}'  // bidi embeddings/overrides (LRE..RLO)
        | '\u{2060}'..='\u{206F}'  // word joiner, invisible math ops, bidi isolates, deprecated format
        | '\u{3164}'               // HANGUL FILLER
        | '\u{FE00}'..='\u{FE0F}'  // VARIATION SELECTORS 1..16
        | '\u{FEFF}'               // ZERO WIDTH NO-BREAK SPACE / BOM
        | '\u{FFA0}'               // HALFWIDTH HANGUL FILLER
        | '\u{FFF9}'..='\u{FFFB}'  // INTERLINEAR ANNOTATION ANCHOR/SEPARATOR/TERMINATOR
        | '\u{1BCA0}'..='\u{1BCA3}'// SHORTHAND FORMAT CONTROLS
        | '\u{1D173}'..='\u{1D17A}'// MUSICAL SYMBOL BEGIN/END format controls
        | '\u{E0000}'..='\u{E0FFF}'// language tag, TAG block, VARIATION SELECTORS SUPPLEMENT
    )
}

/// Strip control/escape/bidi/zero-width characters and cap to `max_chars`
/// characters (Unicode scalar values). The result contains only printable text
/// and ordinary spaces; it is safe to render in a terminal cell.
///
/// Length is capped by scalar count, which is a sufficient DoS bound; the viewer
/// applies display-width handling at render time.
#[must_use]
pub fn sanitize_to_printable(input: &str, max_chars: usize) -> String {
    input
        .chars()
        .filter(|&c| !is_disallowed(c))
        .take(max_chars)
        .collect()
}

/// Restrict to `[A-Za-z0-9_-]` and cap to `max_chars`. Used for the one
/// instance-derived token allowed in a `status_summary` (a tool or MCP-server
/// name), so a verbose/secret-bearing identifier cannot leak (§8.4).
#[must_use]
pub fn sanitize_summary_tail(input: &str, max_chars: usize) -> String {
    input
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(max_chars)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_escape_and_control_sequences() {
        // A hostile title trying to inject a cursor-move + color escape.
        let hostile = "ok\u{1b}[2J\u{1b}[31mEVIL\u{07}\ttab\nnewline";
        let clean = sanitize_to_printable(hostile, 1000);
        assert!(!clean.contains('\u{1b}'), "ESC must be removed");
        assert!(!clean.contains('\u{07}'), "BEL must be removed");
        assert!(!clean.contains('\t'), "tab must be removed");
        assert!(!clean.contains('\n'), "newline must be removed");
        // The printable letters survive (the '[2J'/'[31m' brackets/letters are
        // ordinary printable chars and remain — only the ESC that arms them is
        // gone, so they are inert text).
        assert!(clean.contains("ok"));
        assert!(clean.contains("EVIL"));
    }

    #[test]
    fn strips_bidi_and_zero_width() {
        let spoof = "admin\u{202E}txt.exe\u{200B}\u{FEFF}";
        let clean = sanitize_to_printable(spoof, 1000);
        assert_eq!(clean, "admintxt.exe");
    }

    #[test]
    fn strips_line_and_paragraph_separators() {
        let s = "line1\u{2028}line2\u{2029}line3";
        assert_eq!(sanitize_to_printable(s, 1000), "line1line2line3");
    }

    #[test]
    fn strips_format_and_default_ignorable_chars() {
        // One of each class flagged in review: soft hyphen, Arabic letter mark,
        // combining grapheme joiner, invisible-times, interlinear anchor,
        // variation selector, Mongolian VS, a deprecated format char, a tag char.
        let s =
            "a\u{00AD}b\u{061C}c\u{034F}d\u{2062}e\u{FFF9}f\u{FE0F}g\u{180E}h\u{206A}i\u{E0041}j";
        assert_eq!(sanitize_to_printable(s, 1000), "abcdefghij");
    }

    #[test]
    fn keeps_private_use_glyphs() {
        // Private-use BMP scalars (e.g. a Nerd-Font icon a Claude TUI may draw)
        // are deliberately preserved, not stripped. U+E0A0 (BMP PUA) must not be
        // confused with the plane-14 tag block U+E0000.. which IS stripped.
        let nerd = '\u{E0A0}'; // common Nerd Font branch glyph (BMP private use)
        let s = format!("branch {nerd} main");
        assert_eq!(sanitize_to_printable(&s, 1000), s);
    }

    #[test]
    fn keeps_ordinary_unicode_and_spaces() {
        let s = "café — naïve 日本語 🎉";
        assert_eq!(sanitize_to_printable(s, 1000), s);
    }

    #[test]
    fn caps_length_by_scalar_count() {
        let s = "abcdefghij";
        assert_eq!(sanitize_to_printable(s, 4), "abcd");
        // The cap counts scalars, applied after stripping.
        let with_controls = "a\u{1b}b\u{1b}c\u{1b}d\u{1b}e";
        assert_eq!(sanitize_to_printable(with_controls, 3), "abc");
    }

    #[test]
    fn summary_tail_restricts_charset() {
        assert_eq!(sanitize_summary_tail("Bash", SUMMARY_TAIL_MAX), "Bash");
        assert_eq!(
            sanitize_summary_tail("mcp__srv__send", SUMMARY_TAIL_MAX),
            "mcp__srv__send"
        );
        // Secret-bearing / punctuation-laden names are stripped to the safe set.
        assert_eq!(
            sanitize_summary_tail("send(AKIA:secret/.)", SUMMARY_TAIL_MAX),
            "sendAKIAsecret"
        );
        // A space and a slash are dropped; a dash and underscore survive.
        assert_eq!(
            sanitize_summary_tail("a b/c-d_e", SUMMARY_TAIL_MAX),
            "abc-d_e"
        );
    }

    #[test]
    fn summary_tail_caps_length() {
        let long = "a".repeat(100);
        assert_eq!(
            sanitize_summary_tail(&long, SUMMARY_TAIL_MAX).len(),
            SUMMARY_TAIL_MAX
        );
    }

    #[test]
    fn empty_after_sanitizing() {
        assert_eq!(sanitize_to_printable("\u{1b}\u{07}\n", 10), "");
        assert_eq!(sanitize_summary_tail("!@#$ /\\", SUMMARY_TAIL_MAX), "");
    }
}
