//! The `crossterm` terminal setup: the raw-mode / alt-screen RAII guard and the
//! out-of-band terminal controls (OS title, bell) the event loops use.
//!
//! This is the **only** part of the app layer that touches the real terminal, so it is
//! kept tiny and isolated: the event loops themselves are generic over a
//! `ratatui::backend::Backend` and a [`TermControl`], so they run unchanged against a
//! `TestBackend` + a recording control in tests (no TTY needed). The guard and the
//! `crossterm` control here are the thin shell that is exercised end-to-end only by a
//! real terminal (the §18 e2e path).

#![cfg(unix)]

use std::io::{self, Write};

use crossterm::cursor::{Hide, Show};
use crossterm::event::{
    DisableBracketedPaste, EnableBracketedPaste, KeyboardEnhancementFlags,
    PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, supports_keyboard_enhancement, EnterAlternateScreen,
    LeaveAlternateScreen, SetTitle,
};
use crossterm::{execute, queue};

/// Out-of-band terminal controls the event loops invoke between frames — setting the
/// OS window title (the §13-sanitized program title) and ringing the bell. Abstracted
/// behind a trait so the loops stay backend-agnostic: production writes the control
/// sequences to the real terminal ([`CrosstermControl`]); tests record the calls.
pub trait TermControl {
    /// Set the OS terminal window title (already §13-sanitized by the caller).
    fn set_title(&mut self, title: &str);
    /// Ring the terminal bell (a `BEL`, §9.3) — the program rang its bell.
    fn ring_bell(&mut self);
}

/// The production [`TermControl`]: writes control sequences to a `crossterm` writer
/// (stdout). Title/bell are out-of-band control sequences, so writing them between
/// `ratatui` frames never corrupts the rendered grid.
#[derive(Debug)]
pub struct CrosstermControl<W: Write> {
    writer: W,
}

impl CrosstermControl<io::Stdout> {
    /// A control writing to the process stdout (the same sink `CrosstermBackend` draws
    /// to). The two never interleave mid-frame because the loop calls these between
    /// `Terminal::draw` calls, not during one.
    #[must_use]
    pub fn stdout() -> Self {
        Self {
            writer: io::stdout(),
        }
    }
}

impl<W: Write> CrosstermControl<W> {
    /// Wrap an explicit writer (used by tests).
    #[must_use]
    pub fn new(writer: W) -> Self {
        Self { writer }
    }
}

impl<W: Write> TermControl for CrosstermControl<W> {
    fn set_title(&mut self, title: &str) {
        // Best-effort: a title-set failure must never abort the session.
        let _ = execute!(self.writer, SetTitle(title));
    }

    fn ring_bell(&mut self) {
        let _ = self.writer.write_all(b"\x07");
        let _ = self.writer.flush();
    }
}

/// The RAII terminal guard: on construction it puts the terminal into the viewer's
/// input/display mode (raw mode, the alternate screen, bracketed paste, the kitty
/// keyboard-enhancement flags, hidden cursor); on [`Drop`] it reverses every step —
/// **even on a panic** — so a crash never leaves the operator's terminal wedged.
///
/// The kitty `DISAMBIGUATE_ESCAPE_CODES` flag is what makes `crossterm` set
/// [`KeyEventState::KEYPAD`](crossterm::event::KeyEventState) (so the §6.3 normalizer
/// can distinguish keypad keys); `REPORT_EVENT_TYPES` surfaces key *releases* (which
/// the normalizer + the dashboard keymap deliberately ignore). Both are pushed only
/// when the terminal advertises support, and popped symmetrically on drop.
#[derive(Debug)]
#[must_use = "the guard restores the terminal on drop; binding it to `_` drops it immediately"]
pub struct TerminalGuard {
    /// Whether the kitty enhancement flags were actually pushed (so drop pops exactly
    /// as many as were pushed — popping an empty stack would corrupt another app's).
    kbd_enhanced: bool,
}

impl TerminalGuard {
    /// Enter raw mode + the alternate screen and enable the input enhancements. Fails
    /// (restoring anything already enabled) if the terminal rejects the setup.
    pub fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut out = io::stdout();
        // `execute!` is NOT transactional — a failure can occur after some of the
        // escape sequences were already emitted. Reverse them all best-effort (an
        // un-entered mode reversed is a harmless no-op) AND undo raw mode before
        // returning, so a partial-setup failure never leaves the alt screen /
        // bracketed paste / hidden cursor dangling with no guard to clean them up.
        if let Err(e) = execute!(out, EnterAlternateScreen, EnableBracketedPaste, Hide) {
            undo_partial_enter(&mut out);
            return Err(e);
        }
        // The enhancement flags are best-effort: only push them when the terminal
        // advertises support, so a terminal that ignores the query is not left with a
        // dangling push to pop. (No kitty flags pushed yet on this failure path.)
        let kbd_enhanced = supports_keyboard_enhancement().unwrap_or(false);
        if kbd_enhanced {
            let flags = KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
                | KeyboardEnhancementFlags::REPORT_EVENT_TYPES;
            if let Err(e) = execute!(out, PushKeyboardEnhancementFlags(flags)) {
                undo_partial_enter(&mut out);
                return Err(e);
            }
        }
        Ok(Self { kbd_enhanced })
    }
}

/// Best-effort rollback of a failed [`TerminalGuard::enter`]: reverse the screen modes
/// (an un-entered mode reversed is a harmless no-op) then undo raw mode. The kitty
/// flags are never pushed on a failure path, so they need no popping here.
fn undo_partial_enter(out: &mut io::Stdout) {
    let _ = execute!(out, DisableBracketedPaste, LeaveAlternateScreen, Show);
    let _ = disable_raw_mode();
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        // Reverse order of `enter`, all best-effort (a drop cannot fail). Pop the
        // enhancement flags first (only if we pushed them), then the screen modes,
        // then raw mode last.
        let mut out = io::stdout();
        if self.kbd_enhanced {
            let _ = queue!(out, PopKeyboardEnhancementFlags);
        }
        let _ = queue!(out, DisableBracketedPaste, LeaveAlternateScreen, Show);
        let _ = out.flush();
        let _ = disable_raw_mode();
    }
}

/// Test-only support shared by the loop integration tests in sibling modules.
#[cfg(test)]
pub(crate) mod test_support {
    use super::TermControl;

    /// A recording [`TermControl`] for the loop integration tests — captures the
    /// titles pushed and counts bells, with no real terminal.
    #[derive(Debug, Default)]
    pub(crate) struct RecordingControl {
        pub titles: Vec<String>,
        pub bells: usize,
    }

    impl TermControl for RecordingControl {
        fn set_title(&mut self, title: &str) {
            self.titles.push(title.to_string());
        }
        fn ring_bell(&mut self) {
            self.bells += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crossterm_control_writes_a_bel_and_an_osc_title() {
        // Write into an in-memory buffer (no TTY) and assert the byte sequences.
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut ctl = CrosstermControl::new(&mut buf);
            ctl.ring_bell();
            ctl.set_title("hi");
        }
        // The bell is a bare BEL.
        assert!(buf.starts_with(b"\x07"), "bell writes BEL: {buf:?}");
        // The title is an OSC-0 set-title sequence wrapping the text.
        let s = String::from_utf8_lossy(&buf);
        assert!(s.contains("hi"), "title text present: {s:?}");
        assert!(
            s.contains("\x1b]0;") || s.contains("\x1b]2;"),
            "OSC set-title introducer present: {s:?}"
        );
    }

    #[test]
    fn recording_control_captures_titles_and_bells() {
        let mut ctl = test_support::RecordingControl::default();
        ctl.set_title("a");
        ctl.ring_bell();
        ctl.ring_bell();
        ctl.set_title("b");
        assert_eq!(ctl.titles, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(ctl.bells, 2);
    }
}
