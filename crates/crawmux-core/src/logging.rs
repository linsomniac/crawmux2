//! Per-process file logging (spec §16/§13).
//!
//! Each long-lived daemon initializes a `tracing` subscriber writing to a **0600
//! per-process file** under `${XDG_STATE_HOME}/crawmux/logs/`, env-filtered, with
//! every line tagged `role`/`host_id`/`instance_id` — **never** to a TUI-owned
//! stdout. A field-redaction backstop masks the **never-log** field set so a stray
//! `token`/`detail`/`argv`/secret field cannot leak even if a call site forgets to
//! use [`crate::redact`].
//!
//! **Call-site contract:** the backstop masks structured field *values* by name,
//! but CANNOT touch the event **message** itself. Never interpolate a raw body /
//! secret into the message or a format argument — log `x.redact()` (or a safe
//! summary) and put any identifying token in a safely-named structured field.
//!
//! Unix-only (uses [`crate::fsval`]).
#![cfg(unix)]

use std::fmt;
use std::fs::File;
use std::io;
use std::path::Path;

use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::{Format, FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;

use crate::fsval;

/// Field-name **words** whose value is masked in any log line (defense-in-depth
/// for §13). The field name is lower-cased and split on non-alphanumeric
/// boundaries, and masked if **any segment** is one of these words. Word-boundary
/// (not substring) matching catches `tool_input`/`status_token`/`session_id`/
/// `screen_delta` without false-positiving on benign names like `context`
/// (would match a bare `text` substring) or `keymap`. This is only a backstop —
/// the primary defense is [`crate::redact`]; callers must never interpolate a raw
/// body into the event **message** either (the message channel is un-redacted).
const NEVER_LOG_WORDS: &[&str] = &[
    // secrets
    "token",
    "secret",
    "password",
    "passwd",
    "credential",
    "key",
    "apikey",
    // raw session / hook content. (NB: NOT "message" — tracing's event message is
    // a field literally named `message`; denylisting it would erase all log text.
    // Secrets must never be interpolated into the message — that is the call-site
    // `redact()` contract, which the field backstop cannot enforce.)
    "detail",
    "prompt",
    "input",
    "output",
    "response",
    "session",
    "body",
    "text",
    "title",
    // wire bodies / argv
    "argv",
    "args",
    "cells",
    "paste",
    "snapshot",
    "delta",
    "glyph",
];

/// Whether a field with this name must have its value redacted (any name segment
/// is a never-log word).
fn is_never_log(name: &str) -> bool {
    name.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|seg| NEVER_LOG_WORDS.contains(&seg))
}

/// A `FormatFields` that masks the value of any [`is_never_log`] field.
struct RedactingFields;

impl<'writer> FormatFields<'writer> for RedactingFields {
    fn format_fields<R: tracing_subscriber::field::RecordFields>(
        &self,
        mut writer: Writer<'writer>,
        fields: R,
    ) -> fmt::Result {
        let mut visitor = RedactingVisitor {
            writer: &mut writer,
            result: Ok(()),
            first: true,
        };
        fields.record(&mut visitor);
        visitor.result
    }
}

struct RedactingVisitor<'a, 'writer> {
    writer: &'a mut Writer<'writer>,
    result: fmt::Result,
    first: bool,
}

impl RedactingVisitor<'_, '_> {
    fn sep(&mut self) {
        if self.result.is_ok() {
            if !self.first {
                self.result = write!(self.writer, " ");
            }
            self.first = false;
        }
    }
}

impl tracing::field::Visit for RedactingVisitor<'_, '_> {
    // The typed record_* methods all default to record_debug, so masking here
    // covers every field type.
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn fmt::Debug) {
        self.sep();
        if self.result.is_err() {
            return;
        }
        let name = field.name();
        self.result = if is_never_log(name) {
            write!(self.writer, "{name}=<redacted>")
        } else {
            write!(self.writer, "{name}={value:?}")
        };
    }
}

/// A `FormatEvent` that prefixes EVERY line with the process tags
/// (`role`/`host`/`inst`), so a line emitted on any thread or async task is
/// tagged (§16) — unlike an entered span, which only applies to the initializing
/// thread. Delegates the rest to the default format (whose field rendering uses
/// [`RedactingFields`]).
struct ProcessTaggedFormat {
    prefix: String,
    inner: Format,
}

impl<S, N> FormatEvent<S, N> for ProcessTaggedFormat
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        write!(writer, "{} ", self.prefix)?;
        self.inner.format_event(ctx, writer, event)
    }
}

/// Open the per-process log file `<role>-<pid>.log` under `log_dir`, **truncating**
/// (each process's log is its own) with mode 0600 and `O_NOFOLLOW`; an existing
/// file's mode is then forced to 0600 (`mode()` only applies on create).
/// `log_dir` must already be a validated 0700 dir.
fn open_log_file(log_dir: &Path, role: &str) -> io::Result<File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let name = format!("{role}-{}.log", std::process::id());
    let f = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(log_dir.join(name))?;
    // Force 0600 even if the file pre-existed with a looser mode.
    f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(f)
}

/// Held by the daemon for its lifetime: flushes the non-blocking writer on drop.
#[must_use]
pub struct LogGuard {
    _worker: tracing_appender::non_blocking::WorkerGuard,
}

/// Initialize file logging for this process and set it as the global `tracing`
/// subscriber. `log_dir` is created+validated (0700) first; the log file is 0600.
/// `filter` is a `tracing` env-filter directive (e.g. `info`, `crawmux=debug`).
///
/// Returns an error if the global subscriber is already set (call once).
pub fn init_file_logging(
    log_dir: &Path,
    role: &str,
    host_id: &str,
    instance_id: Option<&str>,
    filter: &str,
) -> io::Result<LogGuard> {
    fsval::ensure_dir(log_dir).map_err(|e| io::Error::other(e.to_string()))?;
    let file = open_log_file(log_dir, role)?;
    let (non_blocking, worker) = tracing_appender::non_blocking(file);

    let env_filter = tracing_subscriber::EnvFilter::try_new(filter)
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));

    // Tags prefix EVERY line regardless of which thread/task emits it (§16).
    let tags = ProcessTaggedFormat {
        prefix: format!(
            "[role={role} host={host_id} inst={}]",
            instance_id.unwrap_or("-")
        ),
        inner: Format::default(),
    };

    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(env_filter)
        .with_writer(non_blocking)
        .with_ansi(false) // a file, not a terminal
        .fmt_fields(RedactingFields)
        .event_format(tags)
        .finish();

    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| io::Error::new(io::ErrorKind::AlreadyExists, e.to_string()))?;

    Ok(LogGuard { _worker: worker })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    fn tmpdir(tag: &str) -> PathBuf {
        let base = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let d = base.join(format!("crawmux-log-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        d
    }

    #[test]
    fn never_log_matches_words_case_insensitively() {
        // Sensitive — any name segment is a never-log word.
        for n in [
            "token",
            "status_token",
            "STATUS_TOKEN",
            "tool_input",
            "tool_response",
            "session_id",
            "api_key",
            "argv",
            "screen_delta",
            "title",
            "paste_text",
            "detail",
        ] {
            assert!(is_never_log(n), "{n} should be masked");
        }
        // Benign — word-boundary matching avoids substring false positives, and
        // the tracing message field must survive.
        for n in [
            "status",
            "status_summary",
            "host_id",
            "instance_id",
            "role",
            "event",
            "message", // the event message itself
            "context", // would match a bare `text` substring
            "keymap",  // would match a bare `key` substring
            "attention_reason",
        ] {
            assert!(!is_never_log(n), "{n} should NOT be masked");
        }
    }

    #[test]
    fn open_log_file_is_0600_and_per_process() {
        let d = tmpdir("file");
        let _f = open_log_file(&d, "host").unwrap();
        let path = d.join(format!("host-{}.log", std::process::id()));
        let meta = std::fs::metadata(&path).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A shared in-memory writer for capturing subscriber output in a test.
    #[derive(Clone)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedBuf {
        type Writer = SharedBufWriter;
        fn make_writer(&'a self) -> Self::Writer {
            SharedBufWriter(self.0.clone())
        }
    }
    struct SharedBufWriter(Arc<Mutex<Vec<u8>>>);
    impl io::Write for SharedBufWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Serializes the two scoped-subscriber capture tests below: tracing's
    /// max-level hint is process-GLOBAL while `with_default` is thread-local,
    /// so a parallel test dropping its subscriber can transiently lower the
    /// hint and short-circuit this thread's event before its live thread-local
    /// subscriber is consulted (the flake class fixed in crawmux-host's
    /// `testutil::capture_lock`). Poison-tolerant so one failing capture test
    /// cannot cascade.
    fn capture_lock() -> std::sync::MutexGuard<'static, ()> {
        static CAPTURE: Mutex<()> = Mutex::new(());
        CAPTURE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    #[test]
    fn redacting_fields_masks_secret_fields() {
        let _capture_guard = capture_lock();
        let buf = SharedBuf(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_ansi(false)
            .fmt_fields(RedactingFields)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(
                token = "supersecret-token",
                detail = "rm -rf /home/secret",
                event = "PreToolUse",
                "a status event"
            );
        });
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(!out.contains("supersecret-token"), "token value masked");
        assert!(!out.contains("rm -rf"), "detail value masked");
        assert!(out.contains("token=<redacted>"));
        assert!(out.contains("detail=<redacted>"));
        // Non-secret fields and the message survive.
        assert!(out.contains("event=\"PreToolUse\""));
        assert!(out.contains("a status event"));
    }

    #[test]
    fn process_tagged_format_prefixes_every_line() {
        let _capture_guard = capture_lock();
        let buf = SharedBuf(Arc::new(Mutex::new(Vec::new())));
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_ansi(false)
            .fmt_fields(RedactingFields)
            .event_format(ProcessTaggedFormat {
                prefix: "[role=host host=HID inst=ABCDEFGH]".to_string(),
                inner: Format::default(),
            })
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!("hello");
        });
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(
            out.contains("[role=host host=HID inst=ABCDEFGH]"),
            "every line carries the process tags: {out}"
        );
        assert!(out.contains("hello"));
    }
}
