//! The redaction primitive (spec §13/§16): a reusable way to log a payload's
//! shape — sizes, counts, metadata — **without** its body.
//!
//! Logs and the `--debug-protocol` trace must never carry raw `Input`,
//! `ScreenSnapshot`/`ScreenDelta` cells, `HookEvent` bodies, tokens, raw
//! `detail`, or `argv` argument values. Centralizing the redacted views here
//! (rather than relying on `Debug`) makes "what may be logged" auditable in one
//! place. A type that can appear in a log implements [`Redact`]; logging code
//! calls `.redact()` instead of using `{:?}`.

use std::ffi::OsStr;
use std::path::Path;

use crate::hook::HookEvent;
use crate::input::InputEvent;
use crate::sanitize::sanitize_to_printable;
use crate::screen::{DeltaOp, ScreenDelta, ScreenSnapshot, TitleDelta};

/// Max chars of a (non-secret, sanitized) category label we let into a redacted
/// log line — enough to identify it, capped so a hostile field can't bloat logs.
const LABEL_CAP: usize = 64;

/// A body-free, log-safe summary of a payload.
pub trait Redact {
    /// Render only sizes / counts / metadata — never the sensitive body.
    fn redact(&self) -> String;
}

/// Redact an `argv` vector to its program **basename + argument count** only —
/// never the argument VALUES, regardless of `persist-argv` (a command-line secret
/// must never reach a log, §9.1/§13).
///
/// Generic over `AsRef<OsStr>` so a raw, possibly non-UTF8 Unix `argv`
/// (`OsString`) is handled without a prior lossy conversion; the basename is
/// extracted on the `OsStr`, then rendered lossily + sanitized for the log line.
#[must_use]
pub fn redact_argv<S: AsRef<OsStr>>(argv: &[S]) -> String {
    let basename = argv.first().map_or_else(
        || "<none>".to_string(),
        |p0| {
            let p = Path::new(p0.as_ref());
            // `file_name()` is None for a degenerate path (`/`, `.`, `foo/..`). Emit an
            // empty basename rather than fall back to the whole arg — the full path
            // must never leak (mirrors `wire::program_basename`, §9.1/§13).
            p.file_name()
                .map(|f| f.to_string_lossy().into_owned())
                .unwrap_or_default()
        },
    );
    format!(
        "argv{{basename={}, argc={}}}",
        sanitize_to_printable(&basename, LABEL_CAP),
        argv.len(),
    )
}

/// Helper: `"present"`/`"absent"` for an optional field whose *value* must not be
/// logged (e.g. a program-set title that may echo sensitive output).
fn presence<T>(opt: &Option<T>) -> &'static str {
    if opt.is_some() {
        "present"
    } else {
        "absent"
    }
}

/// Helper: a `TitleDelta`'s *kind* only — never the title text itself.
fn title_change(t: &TitleDelta) -> &'static str {
    match t {
        TitleDelta::Unchanged => "unchanged",
        TitleDelta::Set(Some(_)) => "set",
        TitleDelta::Set(None) => "cleared",
    }
}

impl Redact for ScreenSnapshot {
    fn redact(&self) -> String {
        format!(
            "ScreenSnapshot{{cols={}, rows={}, cells={}, title={}, seq={}}}",
            self.cols,
            self.rows,
            self.cells.len(),
            presence(&self.title),
            self.seq,
        )
    }
}

impl Redact for ScreenDelta {
    fn redact(&self) -> String {
        // Summarize the ops by kind + count, never their cell contents.
        let mut put_cells = 0u32;
        let mut put_cell_count = 0usize;
        let mut clear_region = 0u32;
        let mut scroll = 0u32;
        for op in &self.ops {
            match op {
                DeltaOp::PutCells { cells, .. } => {
                    put_cells += 1;
                    put_cell_count += cells.len();
                }
                DeltaOp::ClearRegion { .. } => clear_region += 1,
                DeltaOp::Scroll { .. } => scroll += 1,
            }
        }
        format!(
            "ScreenDelta{{ops={}, put_cells={}({} cells), clear_region={}, scroll={}, \
             default_fg={}, default_bg={}, cursor_color={}, title={}, seq={}}}",
            self.ops.len(),
            put_cells,
            put_cell_count,
            clear_region,
            scroll,
            presence(&self.default_fg),
            presence(&self.default_bg),
            presence(&self.cursor_color),
            title_change(&self.title),
            self.seq,
        )
    }
}

impl Redact for HookEvent {
    fn redact(&self) -> String {
        // event_name/subtype are non-secret category labels but come from the
        // hook JSON, so sanitize them before they enter a log line. The token is
        // never shown; detail is reduced to a byte count; session_id to presence.
        let subtype = self.subtype.as_deref().map_or_else(
            || "absent".to_string(),
            |s| sanitize_to_printable(s, LABEL_CAP),
        );
        let detail = self
            .detail
            .as_ref()
            .map_or_else(|| "absent".to_string(), |d| format!("{} bytes", d.len()));
        // A tool name can be secret-bearing (§8.4) — presence only, like detail.
        format!(
            "HookEvent{{instance_id={}, event={}, subtype={}, session_id={}, detail={}, \
             tool_name={}, ts={}}}",
            self.instance_id,
            sanitize_to_printable(&self.event_name, LABEL_CAP),
            subtype,
            presence(&self.session_id),
            detail,
            presence(&self.tool_name),
            self.ts,
        )
    }
}

impl Redact for InputEvent {
    fn redact(&self) -> String {
        match self {
            // The key CODE is omitted: a `Char` could be one character of a typed
            // secret. Modifiers/kind are not sensitive.
            InputEvent::Key { mods, kind, .. } => {
                format!("Input::Key{{mods={mods:?}, kind={kind:?}}}")
            }
            InputEvent::PasteBegin => "Input::PasteBegin".to_string(),
            InputEvent::PasteChunk { text } => {
                format!("Input::PasteChunk{{{} bytes}}", text.len())
            }
            InputEvent::PasteEnd => "Input::PasteEnd".to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::{Cell, Cursor, CursorShape, Rgb};

    fn cursor() -> Cursor {
        Cursor {
            row: 3,
            col: 4,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    #[test]
    fn snapshot_redaction_omits_cell_and_title_contents() {
        let snap = ScreenSnapshot {
            cols: 80,
            rows: 24,
            cells: vec![
                Cell {
                    glyph: "SECRET".into(),
                    ..Cell::blank()
                };
                3
            ],
            cursor: cursor(),
            default_fg: Rgb::new(1, 2, 3),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(9, 9, 9),
            title: Some("api_key=AKIASECRET".into()),
            seq: 42,
        };
        let r = snap.redact();
        assert!(!r.contains("SECRET"), "must not leak cell glyphs");
        assert!(!r.contains("AKIASECRET"), "must not leak the title text");
        assert!(r.contains("cells=3"));
        assert!(r.contains("title=present"));
        assert!(r.contains("seq=42"));
    }

    #[test]
    fn delta_redaction_counts_ops_without_contents() {
        let delta = ScreenDelta {
            ops: vec![
                DeltaOp::PutCells {
                    row: 0,
                    col: 0,
                    cells: vec![
                        Cell {
                            glyph: "TOPSECRET".into(),
                            ..Cell::blank()
                        };
                        5
                    ],
                },
                DeltaOp::ClearRegion {
                    row: 0,
                    col: 0,
                    rows: 1,
                    cols: 1,
                },
            ],
            cursor: cursor(),
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Set(Some("hidden".into())),
            seq: 5,
        };
        let r = delta.redact();
        assert!(!r.contains("TOPSECRET"));
        assert!(!r.contains("hidden"));
        assert!(r.contains("ops=2"));
        assert!(r.contains("put_cells=1(5 cells)"));
        assert!(r.contains("clear_region=1"));
        assert!(r.contains("title=set"));
    }

    #[test]
    fn hook_event_redaction_omits_secrets() {
        use crate::hook::{HookEvent, StatusToken};
        use crate::ids::InstanceId;
        let ev = HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("supersecret-token"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "Notification".into(),
            subtype: Some("permission_prompt".into()),
            detail: Some("Bash: rm -rf /secret/path".into()),
            ts: 1_700_000_000_000,
            tool_name: Some("mcp__srv__send_AKIASECRET".into()),
        };
        let r = ev.redact();
        assert!(!r.contains("supersecret"), "no token");
        assert!(!r.contains("rm -rf"), "no detail text");
        assert!(!r.contains("11111111"), "no session_id value");
        assert!(!r.contains("AKIASECRET"), "no tool_name text (§8.4)");
        assert!(r.contains("event=Notification"));
        assert!(r.contains("subtype=permission_prompt"));
        assert!(r.contains("session_id=present"));
        assert!(r.contains("detail=25 bytes"));
        assert!(r.contains("tool_name=present"));
    }

    #[test]
    fn hook_event_redaction_sanitizes_event_name() {
        use crate::hook::{HookEvent, StatusToken};
        use crate::ids::InstanceId;
        // A hostile event_name with an escape sequence must not reach the log raw.
        let ev = HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("t"),
            session_id: None,
            event_name: "evil\u{1b}[2Jname".into(),
            subtype: None,
            detail: None,
            ts: 0,
            tool_name: None,
        };
        let r = ev.redact();
        assert!(!r.contains('\u{1b}'), "escape stripped from event_name");
        assert!(r.contains("session_id=absent"));
        assert!(r.contains("detail=absent"));
        assert!(r.contains("tool_name=absent"));
    }

    #[test]
    fn input_event_redaction_omits_keystroke_and_paste_text() {
        use crate::input::{InputEvent, KeyCode, KeyKind, Modifiers};
        // A typed secret character must not appear.
        let k = InputEvent::Key {
            code: KeyCode::Char("p".into()),
            mods: Modifiers::CTRL,
            kind: KeyKind::Press,
        };
        let rk = k.redact();
        assert!(!rk.contains("\"p\""), "the typed char must be omitted");
        assert!(rk.contains("kind=Press"));
        // Pasted text (could be a password) is reduced to a byte count.
        let p = InputEvent::PasteChunk {
            text: "hunter2-the-password".into(),
        };
        let rp = p.redact();
        assert!(!rp.contains("hunter2"));
        assert!(rp.contains("20 bytes"));
    }

    #[test]
    fn argv_redaction_keeps_only_basename_and_count() {
        let argv = vec![
            "/usr/bin/claude".to_string(),
            "--api-key".to_string(),
            "AKIASECRETVALUE".to_string(),
        ];
        let r = redact_argv(&argv);
        assert!(!r.contains("AKIASECRETVALUE"), "no argument values");
        assert!(!r.contains("--api-key"), "no argument names");
        assert!(r.contains("basename=claude"));
        assert!(r.contains("argc=3"));
        // Empty argv is handled.
        assert!(redact_argv::<String>(&[]).contains("basename=<none>"));
    }

    #[test]
    fn argv_redaction_never_leaks_a_degenerate_path() {
        // A degenerate `argv[0]` with no final component (`file_name()` is None) must
        // NOT fall back to the whole path — the directory text must never leak.
        for argv0 in ["/secret/dir/path/..", "/", "."] {
            let r = redact_argv(&[argv0.to_string()]);
            assert!(
                !r.contains("secret") && !r.contains("dir") && !r.contains("path"),
                "degenerate path leaked into the redaction: {r}"
            );
            assert!(r.contains("basename="), "{r}");
            assert!(r.contains("argc=1"), "{r}");
        }
    }

    #[test]
    #[cfg(unix)]
    fn argv_redaction_handles_non_utf8() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;
        // argv[0] = "/bin/\xFF\xFEbad" — invalid UTF-8 bytes in the basename.
        let argv0 = OsString::from_vec(b"/bin/\xff\xfebad".to_vec());
        let r = redact_argv(&[argv0]);
        // No panic; the basename is rendered lossily (no raw bytes leak) + argc.
        assert!(r.contains("argc=1"));
        assert!(r.contains("basename="));
        assert!(r.contains("bad"));
    }
}
