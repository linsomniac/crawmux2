//! §8.3 hook settings-shape generator — the **full Claude settings `hooks` map**
//! crawmux installs so a launched `claude` reports status.
//!
//! Both delivery modes install the **same shape** with a different `--source`
//! (§8.3 D27): the per-invocation `--settings` injection (`Source::Injected`, an
//! inline JSON string on the launch — [`Source`]) and the `crawmux init` global
//! bundle (`Source::Global`, merged into the operator's settings file). This module
//! is the **single source of truth** for that shape so the two paths cannot drift.
//!
//! The shape (verified against Claude 2.1.197): a top-level `hooks` map of
//! **event name → matcher-group array → handler array**, installing crawmux's
//! **exec-form** handler on **every event the §8.2 adapter consumes**:
//! ```jsonc
//! { "hooks": {
//!     "PreToolUse":  [ { "matcher": "*", "hooks": [ <handler> ] } ],  // tool-scoped
//!     "Stop":        [ {                 "hooks": [ <handler> ] } ],  // lifecycle
//!     …one entry per HOOK_EVENTS…
//! } }
//! ```
//! where `<handler>` is
//! `{ "type": "command", "command": "<abs crawmux>", "args": ["hook-report",
//!    "--source", "<injected|global>"], "async": true, "timeout": 2 }`.
//!
//! **Never shell-form** (§8.3/§13): the args reach the reporter's `argv` verbatim
//! with no shell tokenization, so a crawmux path with spaces / metacharacters is
//! safe. **`async: true`** (never `asyncRewake`) makes the hook non-blocking; the
//! Claude-side `timeout` is a coarse **seconds** backstop distinct from the
//! reporter's ~250 ms internal deadline (§8.3/D23).
//!
//! This module is **pure** (no I/O, no spawn, never panics): the launch-path
//! decision + probe (M6 L105 supervisor wiring) and the global-bundle installer
//! (`crawmux init`, L105) are separate.
//!
//! AIDEV-NOTE(M6 L105): the exact wrapper shape (`event → [ { matcher?, hooks:[…] } ]`)
//! is the L104-probe-confirmed form — the merge probe used the identical
//! `{ "hooks": [ handler ] }` group on `SessionStart`/`UserPromptSubmit` and it
//! fired `Verified` against 2.1.197. Here it is generalized to all §8.2 events with
//! the real `hook-report` handler. `matcher` is `H.string().optional()` in Claude's
//! settings schema (uniform across events), so `"*"` on the tool-scoped events and
//! its omission elsewhere both parse; we follow the §8.3 example's minimal form.

#![cfg(unix)]

use std::io;
use std::path::Path;

use serde_json::{json, Map, Value};

use crate::hook_report::Source;

/// The Claude-side hook `timeout`, in **seconds** (§8.3): a coarse 1–2 s backstop,
/// distinct from `hook-report`'s ~250 ms internal connect+write deadline
/// ([`crate::hook_report::DEADLINE`]). A `u64` because the settings `timeout` is a
/// whole-seconds JSON number.
pub const HOOK_TIMEOUT_SECS: u64 = 2;

/// The `hook-report` subcommand token — the first `args` entry of the exec-form
/// handler (the crawmux binary is invoked as `<crawmux> hook-report --source <mode>`).
pub const HOOK_REPORT_SUBCOMMAND: &str = "hook-report";

/// The §8.2-consumed hook events that exist as real Claude 2.1.197 hook events —
/// crawmux installs its handler on each (§8.3). Ordering is stable so the generated JSON
/// is deterministic (aids the global-bundle idempotency marker + `--check` drift
/// detection, L105). Includes the failure/retry events (`PostToolUseFailure`,
/// `StopFailure`) and the MCP elicitation pair (`Elicitation`/`ElicitationResult`), and
/// omits events the adapter ignores (e.g. `PreCompact`).
///
/// AIDEV-TODO(M6): §8.2 also maps the **"if present" (R3)** events `PermissionRequest`
/// and `PermissionDenied`, which do NOT exist as hook events in 2.1.197 (permission is a
/// `Notification` subtype there), so they are intentionally absent here. Add them if a
/// future Claude exposes them as first-class hook events (bump the marker schema).
pub const HOOK_EVENTS: &[&str] = &[
    "SessionStart",
    "UserPromptSubmit",
    "PreToolUse",
    "PostToolUse",
    "PostToolUseFailure",
    "Notification",
    "Stop",
    "StopFailure",
    "SubagentStop",
    "SessionEnd",
    "Elicitation",
    "ElicitationResult",
];

/// The tool-scoped events that carry an explicit `"matcher": "*"` (match every tool),
/// per the §8.3 example. `matcher` is an optional string in Claude's schema, ignored
/// for the non-tool lifecycle events, so its omission on the others is deliberate
/// (the minimal spec form) rather than significant.
const TOOL_SCOPED_EVENTS: &[&str] = &["PreToolUse", "PostToolUse", "PostToolUseFailure"];

/// The `"*"` matcher value — matches every tool name (§8.3).
const MATCH_ALL: &str = "*";

/// Build the exec-form crawmux hook handler pointing at `crawmux_abs`, tagged with
/// `source` (§8.3 D27 de-dup). `crawmux_abs` must be UTF-8 (an absolute path to the
/// running crawmux binary); a non-UTF-8 path yields [`io::ErrorKind::InvalidData`]
/// rather than a `serde_json::json!` panic (upholding the never-panic contract, as
/// in [`crate::hook_probe`]).
fn handler(crawmux_abs: &Path, source: Source) -> io::Result<Value> {
    // The hook `command` MUST be absolute (§8.3): Claude runs it in the session's cwd, so
    // a relative path would resolve against the wrong dir (fail to fire, or run the wrong
    // binary). Enforce here so both delivery paths (per-invocation + the global bundle,
    // which builds its settings via this generator) reject a non-absolute command.
    if !crawmux_abs.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "crawmux binary path must be absolute for a hook command",
        ));
    }
    let command = crawmux_abs.to_str().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "crawmux binary path is not valid UTF-8; cannot build a hook handler",
        )
    })?;
    Ok(json!({
        "type": "command",
        "command": command,
        "args": [HOOK_REPORT_SUBCOMMAND, "--source", source.as_arg()],
        "async": true,
        "timeout": HOOK_TIMEOUT_SECS,
    }))
}

/// Build the top-level Claude settings **value** installing the crawmux hook on every
/// [`HOOK_EVENTS`] entry, tagged with `source`. This is the shape merged into the
/// operator's settings file by `crawmux init` (`Source::Global`) and passed inline to
/// `claude --settings` per launch (`Source::Injected`).
///
/// Pure + never panics: the only failure is a non-UTF-8 `crawmux_abs`
/// ([`io::ErrorKind::InvalidData`]).
pub fn hooks_settings_value(crawmux_abs: &Path, source: Source) -> io::Result<Value> {
    let handler = handler(crawmux_abs, source)?;
    let mut hooks = Map::with_capacity(HOOK_EVENTS.len());
    for &event in HOOK_EVENTS {
        // One matcher-group per event, each with a single crawmux handler. The group
        // carries `matcher:"*"` only for the tool-scoped events (§8.3).
        let group = if TOOL_SCOPED_EVENTS.contains(&event) {
            json!({ "matcher": MATCH_ALL, "hooks": [handler.clone()] })
        } else {
            json!({ "hooks": [handler.clone()] })
        };
        hooks.insert(event.to_string(), json!([group]));
    }
    Ok(json!({ "hooks": Value::Object(hooks) }))
}

/// The [`hooks_settings_value`] shape as a **compact JSON string** — the exact value
/// passed to `claude --settings <string>` for per-invocation injection (§8.3;
/// `--settings` accepts an inline JSON string, verified against 2.1.197). Never
/// pretty-printed: it travels as a single `argv` element.
pub fn hooks_settings_string(crawmux_abs: &Path, source: Source) -> io::Result<String> {
    let value = hooks_settings_value(crawmux_abs, source)?;
    // `to_string` on a `serde_json::Value` cannot fail (no non-string map keys, no
    // NaN/Inf), but map the theoretical error rather than unwrap (never-panic).
    serde_json::to_string(&value).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn abs() -> PathBuf {
        PathBuf::from("/opt/crawmux bin/crawmux")
    }

    /// Pull the single handler object out of an event's matcher-group array, asserting
    /// the wrapper shape along the way: `event -> [ { matcher?, hooks: [ handler ] } ]`.
    fn handler_of<'a>(settings: &'a Value, event: &str) -> &'a Value {
        let groups = settings["hooks"][event]
            .as_array()
            .unwrap_or_else(|| panic!("{event}: hooks[event] must be an array"));
        assert_eq!(groups.len(), 1, "{event}: exactly one matcher-group");
        let handlers = groups[0]["hooks"]
            .as_array()
            .unwrap_or_else(|| panic!("{event}: group.hooks must be an array"));
        assert_eq!(handlers.len(), 1, "{event}: exactly one handler");
        &handlers[0]
    }

    #[test]
    fn installs_a_handler_on_every_consumed_event_and_nothing_else() {
        let v = hooks_settings_value(&abs(), Source::Injected).unwrap();
        let map = v["hooks"].as_object().unwrap();
        assert_eq!(
            map.len(),
            HOOK_EVENTS.len(),
            "exactly the §8.2-consumed events, no more"
        );
        for &event in HOOK_EVENTS {
            assert!(map.contains_key(event), "{event} must be installed");
        }
        // A non-consumed event is absent (forward-compat: adapter ignores it, §8.2).
        assert!(!map.contains_key("PreCompact"));
    }

    #[test]
    fn handler_is_exec_form_async_with_the_seconds_timeout() {
        let v = hooks_settings_value(&abs(), Source::Injected).unwrap();
        let h = handler_of(&v, "Stop");
        assert_eq!(h["type"], "command");
        assert_eq!(h["command"], "/opt/crawmux bin/crawmux");
        assert_eq!(h["async"], true);
        assert_eq!(h["timeout"], HOOK_TIMEOUT_SECS);
        // args are exec-form (no shell): [hook-report, --source, <mode>].
        assert_eq!(
            h["args"].as_array().unwrap(),
            &[
                json!(HOOK_REPORT_SUBCOMMAND),
                json!("--source"),
                json!("injected")
            ]
        );
        // Never shell-form: no `sh`/`-c`, and `command` is the bare binary path.
        assert_ne!(h["command"], "sh");
        // The handler key SET is closed (SS18 "plain async"): exactly these five
        // keys - a regression adding the conversation-injecting `asyncRewake`/
        // `rewakeMessage` (or anything else) fails here, not just their values.
        let keys: Vec<&str> = h.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys.len(), 5, "{keys:?}");
        for k in ["type", "command", "args", "async", "timeout"] {
            assert!(keys.contains(&k), "missing {k}: {keys:?}");
        }
    }

    #[test]
    fn source_tags_the_args_and_round_trips() {
        for source in [Source::Injected, Source::Global] {
            let v = hooks_settings_value(&abs(), source).unwrap();
            let h = handler_of(&v, "SessionStart");
            let args = h["args"].as_array().unwrap();
            let got = args[2].as_str().unwrap();
            assert_eq!(got, source.as_arg());
            assert_eq!(Source::from_value(got), Some(source));
        }
    }

    #[test]
    fn matcher_is_present_only_on_tool_scoped_events() {
        let v = hooks_settings_value(&abs(), Source::Global).unwrap();
        for &event in HOOK_EVENTS {
            let group = &v["hooks"][event][0];
            let has_matcher = group.get("matcher").is_some();
            let should = TOOL_SCOPED_EVENTS.contains(&event);
            assert_eq!(has_matcher, should, "{event}: matcher presence");
            if should {
                assert_eq!(group["matcher"], MATCH_ALL, "{event}: match-all");
            }
        }
    }

    #[test]
    fn string_form_is_compact_and_reparses_to_the_value() {
        let s = hooks_settings_string(&abs(), Source::Injected).unwrap();
        // Compact: no pretty-print whitespace (single argv element).
        assert!(!s.contains('\n'));
        assert!(!s.contains("  "));
        let reparsed: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(
            reparsed,
            hooks_settings_value(&abs(), Source::Injected).unwrap()
        );
    }

    #[test]
    fn a_relative_command_is_rejected() {
        // Claude runs the hook in the session cwd, so a relative command would resolve
        // wrong — the generator must refuse it (both source modes).
        for source in [Source::Injected, Source::Global] {
            let err = hooks_settings_value(Path::new("relative/crawmux"), source).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
        // An absolute path is accepted.
        assert!(hooks_settings_value(&abs(), Source::Injected).is_ok());
    }

    #[test]
    fn non_utf8_command_is_invalid_data_not_a_panic() {
        use std::os::unix::ffi::OsStrExt;
        let bad = Path::new(std::ffi::OsStr::from_bytes(b"/x/\xff/crawmux"));
        let err = hooks_settings_value(bad, Source::Injected).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        // The string form surfaces the same error (never a panic).
        assert!(hooks_settings_string(bad, Source::Global).is_err());
    }
}
