//! `crawmux hook-report` — the fire-and-forget Claude status hook reporter
//! (spec §8.3 delivery, §9.4 STATUS frame, §13 SEC-3/SEC-4/SEC-L1/SEC-R5).
//!
//! Claude runs this binary on every status-relevant hook (`async: true`, a
//! seconds-valued Claude-side `timeout` backstop). It must be **cheap, bounded
//! and silent**: it reads the hook JSON from stdin, pulls a handful of small
//! fields, and writes **one** [`HookEvent`] STATUS frame to the per-instance
//! `<id>.status.sock`, then exits — `connect → write one frame → close`, no
//! `Hello`, no ack (§9.4).
//!
//! The hard invariants (tested — §18):
//! - **Always exit 0**, even on panic; **never exit 2** (the bin wraps the
//!   dispatch in `catch_unwind`, and the work runs on a detached worker thread
//!   bounded by [`DEADLINE`] so a stuck stdin/socket can never block the process).
//! - **Env-only identifiers** (§13): the socket, instance id and token come
//!   **only** from the process environment ([`Env::from_process_env`]), never
//!   from config/figment — an ambient/config value cannot activate the reporter.
//! - **One bounded read rule** (§8.3): read/extract up to [`MAX_HOOK_STDIN_BYTES`]
//!   bytes **or** the deadline, whichever first, then exit 0; an early pipe close
//!   is tolerated (not an error). There is **no** full-drain / never-broken-pipe
//!   guarantee for an arbitrarily large/slow stdin.
//! - **Streaming extraction**: the large `PostToolUse` `tool_input`/`tool_response`
//!   are **never materialized** — they are skipped via `serde_json`'s default
//!   unknown-field handling (`IgnoredAny`). Overall memory is bounded by the read
//!   cap [`MAX_HOOK_STDIN_BYTES`]: even a pathological oversize *declared* string
//!   (e.g. a giant `message`) is capped by that read bound, not unbounded — and the
//!   common-case small fields stay small.
//!
//! AIDEV-NOTE: this is the producer side of the STATUS channel; the host-side
//! listener + `StatusEngine` (token / `session_id` validation, the §8.2 adapter)
//! are later M6 items. The reporter does **no** validation beyond the §13
//! defensive sock check — token/`session_id` enforcement is the listener's job.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::Duration;

use crawmux_core::fsval::effective_uid;
use crawmux_core::hook::{HookEvent, StatusToken};
use crawmux_core::ids::InstanceId;
use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_proto::status::encode_status_frame;

/// The bounded-read cap for the hook JSON on stdin (§8.3). A **generous** safety
/// bound, deliberately well above a large `PostToolUse` `tool_input`/`tool_response`
/// so the common case completes cleanly; a pathological over-cap input is cut off
/// here (then dropped, exit 0).
///
/// AIDEV-NOTE: a fixed const, **not** a §14 config key — the reporter is env-only
/// and must not read config/figment in the hot path (§13). It is a DoS/memory
/// bound, not an operator knob.
pub const MAX_HOOK_STDIN_BYTES: usize = 8 * 1024 * 1024;

/// The host-local `detail` is capped to this many scalars after sanitization. The
/// downstream `status_summary` (§8.4) re-derives a tighter allowlisted label + tail.
pub const DETAIL_MAX_CHARS: usize = 256;

/// The separately-carried `tool_name` is capped to this many scalars after
/// sanitization (tool names are short; the §8.4 `SummaryTail` re-caps to 32 on
/// projection — this is just a transport bound).
pub const TOOL_NAME_MAX_CHARS: usize = 128;

/// The reporter's internal connect+write+validate deadline (§8.3). Distinct from
/// the seconds-valued Claude-side hook `timeout`. The whole operation (stdin read,
/// `realpath`/stat, connect, write) is bounded by this on a detached worker thread.
pub const DEADLINE: Duration = Duration::from_millis(250);

/// Which install mode invoked the reporter — the `--source` argument drives the
/// §8.3 D27 de-duplication (exactly one `HookEvent` per transition when both modes
/// are installed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// Per-invocation injected hook (`--source injected`): **always reports**.
    Injected,
    /// Global-bundle hook (`--source global`): **no-ops when `CRAWMUX_INJECTED_HOOKS`
    /// is set** (a per-invocation hook is also present and already reports).
    Global,
}

impl Source {
    /// Parse a `--source` value; `injected`/`global` only.
    #[must_use]
    pub fn from_value(s: &str) -> Option<Self> {
        match s {
            "injected" => Some(Self::Injected),
            "global" => Some(Self::Global),
            _ => None,
        }
    }

    /// The `--source` argument value for this mode — the inverse of [`from_value`].
    /// The settings-shape generator (§8.3) writes this as the handler's `--source`
    /// arg, so `from_value(source.as_arg()) == Some(source)` always holds.
    ///
    /// [`from_value`]: Self::from_value
    #[must_use]
    pub fn as_arg(self) -> &'static str {
        match self {
            Self::Injected => "injected",
            Self::Global => "global",
        }
    }

    /// Parse the `--source <value>` argument out of the post-`hook-report` args.
    ///
    /// Accepts both `--source injected` and `--source=injected`. A missing or
    /// unrecognized value defaults to [`Source::Injected`] (the always-report
    /// path) — the reporter errs toward reporting; the marker-based de-dup only
    /// ever suppresses the `global` source, and the socket-side backstop merges
    /// an accidental near-duplicate. The reporter is always invoked by crawmux's
    /// own generated settings with a well-formed `--source`, so the default is a
    /// safety net only.
    #[must_use]
    pub fn parse_args<S: AsRef<std::ffi::OsStr>>(args: &[S]) -> Self {
        let mut it = args.iter();
        while let Some(a) = it.next() {
            let a = a.as_ref();
            if a == "--source" {
                if let Some(v) = it.next().and_then(|v| v.as_ref().to_str()) {
                    if let Some(s) = Self::from_value(v) {
                        return s;
                    }
                }
            } else if let Some(v) = a.to_str().and_then(|s| s.strip_prefix("--source=")) {
                if let Some(s) = Self::from_value(v) {
                    return s;
                }
            }
        }
        Self::Injected
    }
}

/// The reporter's env-sourced routing identifiers (§13 — process environment only).
#[derive(Clone, Debug)]
pub struct Env {
    /// `CRAWMUX_STATUS_SOCK` — the per-instance status socket path.
    pub sock: PathBuf,
    /// `CRAWMUX_INSTANCE_ID` — the owning instance id (also the sock basename stem).
    pub instance_id: String,
    /// `CRAWMUX_STATUS_TOKEN` — the per-spawn secret echoed back for §8.6 validation.
    pub token: String,
}

impl Env {
    /// Read the three identifiers from the **process environment only** (§13). Returns
    /// `None` (→ the reporter no-ops) when `CRAWMUX_STATUS_SOCK` is unset/empty, or
    /// when the instance id or token is missing — without all three the event cannot
    /// be attributed, so there is nothing to report.
    #[must_use]
    pub fn from_process_env() -> Option<Self> {
        let sock = std::env::var_os("CRAWMUX_STATUS_SOCK")?;
        if sock.is_empty() {
            return None;
        }
        let instance_id = std::env::var("CRAWMUX_INSTANCE_ID").ok()?;
        let token = std::env::var("CRAWMUX_STATUS_TOKEN").ok()?;
        if instance_id.is_empty() || token.is_empty() {
            return None;
        }
        Some(Self {
            sock: PathBuf::from(sock),
            instance_id,
            token,
        })
    }
}

/// Whether the `CRAWMUX_INJECTED_HOOKS` de-dup marker is set in the environment —
/// i.e. a per-invocation injected hook is also present (§8.3 D27).
#[must_use]
pub fn injected_marker_present() -> bool {
    std::env::var_os("CRAWMUX_INJECTED_HOOKS").is_some()
}

/// The small fields pulled from the hook JSON. The big `PostToolUse` payloads are
/// never materialized (see the module docs).
#[derive(Default, Debug, PartialEq, Eq)]
pub struct Extracted {
    /// The Claude `session_id` (for the §8.6 enforced drop, carried verbatim).
    pub session_id: Option<String>,
    /// `hook_event_name` — without it there is no event to report.
    pub event_name: Option<String>,
    /// `notification_type` (a `Notification` subtype, e.g. `permission_prompt`).
    pub subtype: Option<String>,
    /// The sanitized, length-capped message / tool fields — **host-local** (§13).
    pub detail: Option<String>,
    /// `tool_name`, carried separately as the §8.4 summary-tail source (the
    /// composed `detail` cannot be un-fused without risking message text where
    /// only a tool name belongs). Sanitized + capped like `detail`; treated as
    /// secret-bearing downstream (§8.4).
    pub tool_name: Option<String>,
}

/// The struct the streaming extractor deserializes into. Only these small top-level
/// fields are declared; **every other field** (notably the large `tool_input` /
/// `tool_response`) is skipped by `serde_json`'s default unknown-field handling
/// (`IgnoredAny`) — parsed but never allocated. So the large `PostToolUse` payloads
/// never inflate memory (§8.3 streaming invariant); the declared fields are bounded
/// by the [`MAX_HOOK_STDIN_BYTES`] read cap, and `detail` is then capped to
/// [`DETAIL_MAX_CHARS`].
#[derive(serde::Deserialize)]
struct HookJson {
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    hook_event_name: Option<String>,
    #[serde(default)]
    notification_type: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    tool_name: Option<String>,
}

/// Compose the host-local `detail` from the small tool/message fields, sanitized to
/// printable text and capped (§13). Returns `None` when nothing usable is present.
fn compose_detail(j: &HookJson, cap: usize) -> Option<String> {
    let raw = match (j.tool_name.as_deref(), j.message.as_deref()) {
        (Some(t), Some(m)) if !t.is_empty() && !m.is_empty() => format!("{t}: {m}"),
        (Some(t), _) if !t.is_empty() => t.to_string(),
        (_, Some(m)) if !m.is_empty() => m.to_string(),
        _ => return None,
    };
    let clean = sanitize_to_printable(&raw, cap);
    if clean.is_empty() {
        None
    } else {
        Some(clean)
    }
}

/// Bounded streaming extraction of the hook JSON. Reads at most `max_bytes` from
/// `reader` (the deadline is enforced by the caller's worker thread). A truncated /
/// malformed / empty body yields [`Extracted::default`] — the reporter then sends
/// nothing and exits 0.
#[must_use]
pub fn extract<R: Read>(reader: R, max_bytes: usize, detail_cap: usize) -> Extracted {
    let bounded = reader.take(max_bytes as u64);
    let Ok(j) = serde_json::from_reader::<_, HookJson>(bounded) else {
        return Extracted::default();
    };
    let detail = compose_detail(&j, detail_cap);
    let tool_name = j
        .tool_name
        .as_deref()
        .map(|t| sanitize_to_printable(t, TOOL_NAME_MAX_CHARS))
        .filter(|t| !t.is_empty());
    Extracted {
        session_id: j.session_id.filter(|s| !s.is_empty()),
        event_name: j.hook_event_name.filter(|s| !s.is_empty()),
        subtype: j.notification_type.filter(|s| !s.is_empty()),
        detail,
        tool_name,
    }
}

/// Build the [`HookEvent`] to send, or `None` when there is nothing to report
/// (no recognized `hook_event_name`, or an unparseable instance id).
#[must_use]
pub fn build_event(env: &Env, ex: Extracted, ts_ms: u64) -> Option<HookEvent> {
    let instance_id = InstanceId::parse(&env.instance_id).ok()?;
    let event_name = ex.event_name?;
    Some(HookEvent {
        instance_id,
        token: StatusToken::new(env.token.clone()),
        session_id: ex.session_id,
        event_name,
        subtype: ex.subtype,
        detail: ex.detail,
        ts: ts_ms,
        tool_name: ex.tool_name,
    })
}

/// §13 defensive validation of `CRAWMUX_STATUS_SOCK`: the basename is
/// `<instance_id>.status.sock`, the **immediate parent** directory is a `0700`
/// directory owned by the effective uid, and the leaf itself `lstat`s as a real
/// **socket** (not a symlink) owned by the effective uid. On any deviation the
/// reporter drops + exits 0.
///
/// AIDEV-NOTE: this is a **defensive-coding / correctness measure, NOT a cross-user
/// isolation boundary** (§13): the identifiers are host-injected and trusted; the
/// real isolation is the `0700` runtime dir + the listener's `accept()`-time
/// peer-cred. SEC-3's literal `realpath`/`O_NOFOLLOW` canonicalization is therefore
/// intentionally reduced to a lexical basename check, a parent `metadata` (follow),
/// and a leaf `symlink_metadata` (no-follow) socket/owner check — rather than
/// re-running the host's full per-component anchor walk. A cross-user actor cannot
/// forge a `euid`-owned `0700` parent **and** a `euid`-owned socket, so following a
/// parent symlink is not a cross-user breach; the residual same-uid TOCTOU is the
/// RC-1 actor, out of scope per §13.
fn validate_sock(sock: &Path, instance_id: &str) -> bool {
    let want = format!("{instance_id}.status.sock");
    if sock.file_name().and_then(|s| s.to_str()) != Some(want.as_str()) {
        return false;
    }
    let Some(parent) = sock.parent() else {
        return false;
    };
    let Ok(pmeta) = std::fs::metadata(parent) else {
        return false;
    };
    if !pmeta.is_dir()
        || pmeta.permissions().mode() & 0o777 != 0o700
        || pmeta.uid() != effective_uid()
    {
        return false;
    }
    // lstat the leaf (never follow a final-component symlink): a real socket I own.
    let Ok(lmeta) = std::fs::symlink_metadata(sock) else {
        return false;
    };
    let ft = lmeta.file_type();
    ft.is_socket() && !ft.is_symlink() && lmeta.uid() == effective_uid()
}

/// Read + discard up to `max_bytes` from `reader` (the no-op / dropped paths). Bounded
/// so a large bounded payload completes cleanly without a writer-side broken pipe in
/// the common case; an early pipe close or read error is tolerated (§8.3).
fn drain_bounded<R: Read>(reader: R, max_bytes: usize) {
    let mut bounded = reader.take(max_bytes as u64);
    let mut buf = [0u8; 8192];
    loop {
        match bounded.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
}

/// Connect to `sock`, write `frame`, close — best-effort within `deadline`.
fn connect_and_send(sock: &Path, frame: &[u8], deadline: Duration) -> std::io::Result<()> {
    let mut stream = UnixStream::connect(sock)?;
    stream.set_write_timeout(Some(deadline))?;
    stream.write_all(frame)?;
    stream.flush()
}

/// The synchronous reporter body (no deadline of its own — the caller bounds it).
/// Always best-effort: every failure path just returns (drop + exit 0 upstream).
fn report_once<R: Read>(
    source: Source,
    env: Option<&Env>,
    injected_marker: bool,
    stdin: R,
    max_bytes: usize,
    deadline: Duration,
    ts_ms: u64,
) {
    // De-dup (§8.3 D27): the global hook stays silent when a per-invocation hook is
    // also present; both no-op paths still apply the one bounded read rule.
    if matches!(source, Source::Global) && injected_marker {
        drain_bounded(stdin, max_bytes);
        return;
    }
    let Some(env) = env else {
        drain_bounded(stdin, max_bytes);
        return;
    };
    if !validate_sock(&env.sock, &env.instance_id) {
        drain_bounded(stdin, max_bytes);
        return;
    }
    let ex = extract(stdin, max_bytes, DETAIL_MAX_CHARS);
    let Some(event) = build_event(env, ex, ts_ms) else {
        return;
    };
    let Ok(frame) = encode_status_frame(&event) else {
        return;
    };
    let _ = connect_and_send(&env.sock, &frame, deadline);
}

/// Run the reporter to completion, **always returning `0`** and **never blocking
/// past `deadline`**.
///
/// The work runs on a detached worker thread; the caller waits on it for at most
/// `deadline`. Whether the worker finishes, times out, or panics (its sender is
/// dropped on unwind → `Disconnected`), every arm returns `0`. A timed-out or
/// panicked worker is abandoned — the process exit reaps it — so a stuck stdin read
/// or socket write can never wedge the hook.
///
/// AIDEV-NOTE: panic safety relies on `panic = "unwind"` (the workspace default): a
/// worker panic is contained at the thread boundary, not an abort. The bin also
/// wraps the whole dispatch in `catch_unwind` for the main-thread path (§18
/// always-exit-0 invariant).
#[must_use]
pub fn run<R: Read + Send + 'static>(
    source: Source,
    env: Option<Env>,
    injected_marker: bool,
    stdin: R,
    max_bytes: usize,
    deadline: Duration,
    ts_ms: u64,
) -> i32 {
    let (tx, rx) = mpsc::channel::<()>();
    // Detached: we deliberately do NOT join — a wedged worker must not delay exit.
    let _worker = std::thread::spawn(move || {
        report_once(
            source,
            env.as_ref(),
            injected_marker,
            stdin,
            max_bytes,
            deadline,
            ts_ms,
        );
        let _ = tx.send(());
    });
    // Ok (done) / RecvTimeout (still running) / Disconnected (panicked) → all exit 0.
    let _ = rx.recv_timeout(deadline);
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::os::unix::net::UnixListener;

    fn env_for(sock: &Path) -> Env {
        Env {
            sock: sock.to_path_buf(),
            instance_id: "ABCDEFGH".to_string(),
            token: "secret-spawn-token".to_string(),
        }
    }

    /// A fresh `0o700` temp dir — `tempfile`'s default honours the umask (so it is
    /// `0o755` here), but production `$RT` is exactly `0o700` (via `fsval::ensure_dir`),
    /// which is what `validate_sock` requires.
    fn dir0700() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        d
    }

    // --- extraction ---------------------------------------------------------

    #[test]
    fn extract_pulls_the_small_fields_and_composes_detail() {
        let json = br#"{"hook_event_name":"Notification","notification_type":"permission_prompt",
            "session_id":"11111111-2222-3333-4444-555555555555","tool_name":"Bash",
            "message":"Allow running rm?"}"#;
        let ex = extract(
            Cursor::new(&json[..]),
            MAX_HOOK_STDIN_BYTES,
            DETAIL_MAX_CHARS,
        );
        assert_eq!(ex.event_name.as_deref(), Some("Notification"));
        assert_eq!(ex.subtype.as_deref(), Some("permission_prompt"));
        assert_eq!(
            ex.session_id.as_deref(),
            Some("11111111-2222-3333-4444-555555555555")
        );
        assert_eq!(ex.detail.as_deref(), Some("Bash: Allow running rm?"));
        // The tool name is ALSO carried separately - the SS8.4 summary-tail source.
        assert_eq!(ex.tool_name.as_deref(), Some("Bash"));
    }

    #[test]
    fn extract_skips_a_multi_megabyte_tool_payload_without_leaking_it() {
        // A large `tool_response`/`tool_input` (skipped as unknown fields via serde's
        // `IgnoredAny`) must never end up in `detail`, while the small declared fields
        // still extract. This asserts the observable no-leak proxy for the
        // "never materialized" invariant (a true allocation count isn't observable in
        // a unit test). The whole object is < MAX_HOOK_STDIN_BYTES so it parses cleanly.
        let big = "A".repeat(4 * 1024 * 1024);
        let json = format!(
            r#"{{"hook_event_name":"PostToolUse","tool_name":"Read","session_id":"sid-1",
               "tool_response":"{big}","tool_input":{{"path":"/x"}}}}"#
        );
        let ex = extract(
            Cursor::new(json.into_bytes()),
            MAX_HOOK_STDIN_BYTES,
            DETAIL_MAX_CHARS,
        );
        assert_eq!(ex.event_name.as_deref(), Some("PostToolUse"));
        assert_eq!(ex.session_id.as_deref(), Some("sid-1"));
        assert_eq!(ex.detail.as_deref(), Some("Read"));
        assert!(
            !ex.detail.as_deref().unwrap_or_default().contains('A'),
            "the large tool_response must never reach detail"
        );
    }

    #[test]
    fn extract_caps_the_read_so_an_over_cap_payload_is_dropped() {
        // max_bytes far below the body → the reader is cut off mid-JSON → a parse
        // error → empty extraction (still exit 0 upstream). No unbounded read.
        let big = "B".repeat(64 * 1024);
        let json = format!(r#"{{"hook_event_name":"PostToolUse","tool_response":"{big}"}}"#);
        let ex = extract(Cursor::new(json.into_bytes()), 1024, DETAIL_MAX_CHARS);
        assert_eq!(ex, Extracted::default());
    }

    #[test]
    fn extract_tolerates_garbage_and_empty() {
        assert_eq!(
            extract(
                Cursor::new(&b""[..]),
                MAX_HOOK_STDIN_BYTES,
                DETAIL_MAX_CHARS
            ),
            Extracted::default()
        );
        assert_eq!(
            extract(
                Cursor::new(&b"not json at all"[..]),
                MAX_HOOK_STDIN_BYTES,
                DETAIL_MAX_CHARS
            ),
            Extracted::default()
        );
    }

    #[test]
    fn build_event_carries_the_separate_tool_name_through() {
        // The frame-v2 pass-through: Extracted.tool_name must land on
        // HookEvent.tool_name (the SS8.4 tail source) - not be dropped.
        let env = Env {
            sock: "/run/x/ABCDEFGH.status.sock".into(),
            instance_id: "ABCDEFGH".into(),
            token: "tok".into(),
        };
        let ex = Extracted {
            session_id: Some("sid".into()),
            event_name: Some("Notification".into()),
            subtype: Some("permission_prompt".into()),
            detail: Some("Bash: Allow?".into()),
            tool_name: Some("Bash".into()),
        };
        let ev = build_event(&env, ex, 7).expect("event");
        assert_eq!(ev.tool_name.as_deref(), Some("Bash"));
    }

    #[test]
    fn extract_sanitizes_and_caps_the_separate_tool_name() {
        // Escape bytes are stripped and the transport cap applies; an
        // empty-after-sanitizing tool_name becomes None (like detail).
        let json = format!(
            "{{\"hook_event_name\":\"Notification\",\"notification_type\":\"permission_prompt\",\"tool_name\":\"mcp\\u001b[2J__{}\"}}",
            "x".repeat(TOOL_NAME_MAX_CHARS * 2)
        );
        let ex = extract(json.as_bytes(), MAX_HOOK_STDIN_BYTES, DETAIL_MAX_CHARS);
        let tool = ex.tool_name.expect("tool_name present");
        assert!(!tool.contains('\u{1b}'), "ESC stripped: {tool:?}");
        assert_eq!(tool.chars().count(), TOOL_NAME_MAX_CHARS, "capped");

        let json = br#"{"hook_event_name":"Stop","tool_name":""}"#;
        let ex = extract(&json[..], MAX_HOOK_STDIN_BYTES, DETAIL_MAX_CHARS);
        assert_eq!(ex.tool_name, None, "empty after sanitizing -> None");
    }

    #[test]
    fn extract_sanitizes_escape_bytes_out_of_detail() {
        let json = br#"{"hook_event_name":"Notification","message":"hi\u001b[2Jthere\u0007"}"#;
        let ex = extract(
            Cursor::new(&json[..]),
            MAX_HOOK_STDIN_BYTES,
            DETAIL_MAX_CHARS,
        );
        let detail = ex.detail.unwrap();
        assert!(!detail.contains('\u{1b}'), "ESC stripped: {detail:?}");
        assert!(!detail.contains('\u{07}'), "BEL stripped: {detail:?}");
        assert!(detail.contains("there"));
    }

    // --- source / de-dup ----------------------------------------------------

    #[test]
    fn source_parses_both_forms_and_defaults_to_injected() {
        // Space form and equals form, each parsed to the NON-default variant so the
        // assertion is load-bearing (Injected is the default, so `--source=injected`
        // alone would pass even if the equals form were ignored).
        assert_eq!(Source::parse_args(&["--source", "global"]), Source::Global);
        assert_eq!(Source::parse_args(&["--source=global"]), Source::Global);
        assert_eq!(
            Source::parse_args(&["--source", "injected"]),
            Source::Injected
        );
        // Missing / unrecognized → the always-report default.
        assert_eq!(Source::parse_args(&["--source", "bogus"]), Source::Injected);
        assert_eq!(Source::parse_args::<&str>(&[]), Source::Injected);
    }

    #[test]
    fn source_as_arg_round_trips_through_from_value() {
        for s in [Source::Injected, Source::Global] {
            assert_eq!(Source::from_value(s.as_arg()), Some(s));
        }
        assert_eq!(Source::Injected.as_arg(), "injected");
        assert_eq!(Source::Global.as_arg(), "global");
    }

    // --- sock validation ----------------------------------------------------

    #[test]
    fn validate_sock_accepts_a_correct_socket_in_a_0700_dir() {
        let dir = dir0700();
        let sock = dir.path().join("ABCDEFGH.status.sock");
        let _l = UnixListener::bind(&sock).unwrap();
        assert!(validate_sock(&sock, "ABCDEFGH"));
    }

    #[test]
    fn validate_sock_rejects_a_wrong_basename() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("WRONGNAME.status.sock");
        let _l = UnixListener::bind(&sock).unwrap();
        assert!(!validate_sock(&sock, "ABCDEFGH"));
        // The attach socket name (not `.status.sock`) is also rejected.
        let attach = dir.path().join("ABCDEFGH.sock");
        let _l2 = UnixListener::bind(&attach).unwrap();
        assert!(!validate_sock(&attach, "ABCDEFGH"));
    }

    #[test]
    fn validate_sock_rejects_a_parent_that_is_not_exactly_0700() {
        // Any group/other bits are refused — both group-accessible (0o750) and
        // genuinely group-writable (0o770) parents fail the exact-0700 check.
        for mode in [0o750, 0o770] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode)).unwrap();
            let sock = dir.path().join("ABCDEFGH.status.sock");
            let _l = UnixListener::bind(&sock).unwrap();
            assert!(
                !validate_sock(&sock, "ABCDEFGH"),
                "mode {mode:o} must be rejected"
            );
        }
    }

    #[test]
    fn validate_sock_rejects_a_non_socket_and_a_symlink() {
        // A 0700 parent so the check reaches the *leaf* (socket/symlink) logic.
        let dir = dir0700();
        // A regular file with the right name is not a socket.
        let file = dir.path().join("ABCDEFGH.status.sock");
        std::fs::write(&file, b"x").unwrap();
        assert!(!validate_sock(&file, "ABCDEFGH"));
        std::fs::remove_file(&file).unwrap();
        // A symlink (even to a real socket) is refused.
        let real_dir = tempfile::tempdir().unwrap();
        let real = real_dir.path().join("real.sock");
        let _l = UnixListener::bind(&real).unwrap();
        std::os::unix::fs::symlink(&real, &file).unwrap();
        assert!(!validate_sock(&file, "ABCDEFGH"));
    }

    // --- report_once / run() against a real status socket -------------------
    //
    // AIDEV-NOTE: the socket *delivery* end-to-end (a decodable frame, de-dup,
    // basename reject, large-payload, the exit-code invariants) is asserted
    // against the REAL `crawmux hook-report` binary in `crawmux/tests/hook_report.rs`
    // — the exact process boundary the installed Claude hook uses. The host lib
    // tests stay pure + non-blocking (no in-process accept loop), exercising the
    // pure extraction/validation/de-dup logic and the `run()` always-0 / deadline
    // invariants directly.

    /// Bind a status socket in a fresh 0700 dir and return (dir, sock, listener),
    /// so `validate_sock` passes for the `run()` deadline test.
    fn listener() -> (tempfile::TempDir, PathBuf, UnixListener) {
        let dir = dir0700();
        let sock = dir.path().join("ABCDEFGH.status.sock");
        let l = UnixListener::bind(&sock).unwrap();
        (dir, sock, l)
    }

    // --- run(): always 0, never blocks past the deadline --------------------

    struct PanicReader;
    impl Read for PanicReader {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("reader blew up");
        }
    }

    #[test]
    fn run_returns_zero_even_when_the_worker_panics() {
        let code = run(
            Source::Injected,
            None,
            false,
            PanicReader,
            MAX_HOOK_STDIN_BYTES,
            DEADLINE,
            1,
        );
        assert_eq!(code, 0);
    }

    /// A reader that blocks well past the deadline before EOF — exercises the
    /// deadline-bounded exit. Bounded (not an infinite loop) so the detached
    /// worker self-terminates instead of lingering as a zombie thread.
    struct BlockingReader;
    impl Read for BlockingReader {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            std::thread::sleep(Duration::from_secs(2));
            Ok(0) // EOF, long after the test's short deadline has elapsed
        }
    }

    #[test]
    fn run_returns_zero_when_the_socket_path_is_absent() {
        // SS18 "socket absent ... always exits 0": validation fails (no leaf),
        // the event is dropped, exit 0.
        let (dir, sock, l) = listener();
        drop(l);
        std::fs::remove_file(&sock).unwrap();
        let code = run(
            Source::Injected,
            Some(env_for(&sock)),
            false,
            &b"{\"hook_event_name\":\"Stop\"}"[..],
            MAX_HOOK_STDIN_BYTES,
            DEADLINE,
            1,
        );
        assert_eq!(code, 0);
        drop(dir);
    }

    #[test]
    fn run_returns_zero_when_the_connect_is_refused() {
        // SS18 "socket ... refusing": the leaf is still a socket (passes the
        // defensive validation) but nobody is accepting -> connect fails ->
        // drop -> exit 0.
        let (_dir, sock, l) = listener();
        drop(l); // the bound socket file remains; connections are refused
        let code = run(
            Source::Injected,
            Some(env_for(&sock)),
            false,
            &b"{\"hook_event_name\":\"Stop\"}"[..],
            MAX_HOOK_STDIN_BYTES,
            DEADLINE,
            1,
        );
        assert_eq!(code, 0);
    }

    #[test]
    fn run_returns_zero_within_the_deadline_for_a_stuck_reader() {
        let (_dir, sock, _l) = listener();
        let start = std::time::Instant::now();
        let code = run(
            Source::Injected,
            Some(env_for(&sock)),
            false,
            BlockingReader,
            MAX_HOOK_STDIN_BYTES,
            Duration::from_millis(80),
            1,
        );
        assert_eq!(code, 0);
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "must not block past the deadline: {:?}",
            start.elapsed()
        );
    }
}
