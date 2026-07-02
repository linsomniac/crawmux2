//! The `--debug-protocol` frame trace (§13 / §18). When an operator runs a viewer
//! with `--debug-protocol`, each wire frame is logged as a **body-free** one-line
//! summary built on `crawmux-core`'s [`Redact`] primitive — **sizes / metadata only**,
//! never a raw `Input` / `ScreenSnapshot` / `ScreenDelta` / `HookEvent` body, the
//! status token, raw hook `detail`, cell contents, or `argv` values.
//!
//! The framing layers (M4/M5/M6) call this when their `--debug-protocol` flag is set;
//! the redaction itself lives here (and in the P1 `Redact` impls) so the never-log set
//! can never reach a debug trace.

use std::fmt;

use crawmux_core::redact::Redact;

use crate::{ChannelId, CodecId};

/// The wire origin a `--debug-protocol` line is tracing: one of the connection
/// [`ChannelId`]s, or the **connectionless** STATUS frame (which has no `ChannelId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TraceOrigin {
    /// A connection-oriented channel frame.
    Channel(ChannelId),
    /// The §9.4 STATUS frame (no `Hello`, always postcard).
    Status,
}

impl fmt::Display for TraceOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Channel(c) => write!(f, "{c:?}"),
            Self::Status => f.write_str("STATUS"),
        }
    }
}

/// A redacted one-line `--debug-protocol` trace of a frame: the `origin`, the body
/// `codec`, the on-wire byte length, and a [`Redact`] summary of the payload — never
/// the payload's raw body (§13).
///
/// `payload` is the redaction-aware body type (a channel message enum or a
/// `ScreenSnapshot` / `ScreenDelta` / `HookEvent` / `InputEvent`); the summary names
/// its type and reports only sizes/counts/metadata.
pub fn redacted_frame_line<T: Redact>(
    origin: TraceOrigin,
    codec: CodecId,
    wire_len: usize,
    payload: &T,
) -> String {
    format!(
        "[debug-protocol] {origin}/{codec:?} {wire_len}B {}",
        payload.redact()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::hook::{HookEvent, StatusToken};
    use crawmux_core::ids::InstanceId;
    use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
    use crawmux_core::redact::redact_argv;

    #[test]
    fn the_trace_redacts_a_hook_events_secret_body() {
        let event = HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("SUPER-SECRET-TOKEN-VALUE"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: Some("a secret detail body the operator must not see".into()),
            ts: 7,
            tool_name: Some("mcp__srv__secret_bearing_tool".into()),
        };
        // A HookEvent arrives on the connectionless STATUS frame, not a ChannelId.
        let line = redacted_frame_line(TraceOrigin::Status, CodecId::Postcard, 321, &event);
        assert!(line.contains("STATUS"), "{line}");
        // Metadata is present…
        assert!(line.contains("321B"), "{line}");
        assert!(line.contains("event=PreToolUse"), "{line}");
        assert!(
            line.contains("bytes"),
            "detail reduced to a byte count: {line}"
        );
        // …but no secret body ever is.
        assert!(!line.contains("SUPER-SECRET-TOKEN-VALUE"), "{line}");
        assert!(!line.contains("a secret detail body"), "{line}");
        assert!(
            !line.contains("11111111-2222-3333-4444-555555555555"),
            "session_id value must be presence-only: {line}"
        );
    }

    #[test]
    fn the_trace_redacts_paste_text_and_key_codes() {
        let paste = InputEvent::PasteChunk {
            text: "PASTED-PASSWORD".into(),
        };
        let line = redacted_frame_line(
            TraceOrigin::Channel(ChannelId::ViewerHost),
            CodecId::JsonDebug,
            40,
            &paste,
        );
        assert!(line.contains("bytes"), "{line}");
        assert!(!line.contains("PASTED-PASSWORD"), "{line}");

        // A typed key CODE is omitted (a Char could be one character of a secret).
        let key = InputEvent::Key {
            code: KeyCode::Char("Ω".into()),
            mods: Modifiers::CTRL,
            kind: KeyKind::Press,
        };
        let line = redacted_frame_line(
            TraceOrigin::Channel(ChannelId::ViewerHost),
            CodecId::Postcard,
            8,
            &key,
        );
        assert!(line.contains("Key"), "{line}");
        assert!(
            !line.contains('Ω'),
            "the key code must not be echoed: {line}"
        );
    }

    #[test]
    fn the_trace_redacts_a_coord_frames_argv_and_cwd() {
        use crawmux_core::ids::InstanceId;
        use crawmux_core::wire::host_coord::HostToCoord;
        use crawmux_core::wire::{ArgvRepr, AttachEndpoint, HostId};

        // A Register frame on HOST_COORD carrying raw argv (persist-argv on) must still
        // trace body-free — no argument value or cwd path ever (§9.1/§13).
        let register = HostToCoord::Register {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            name: "work".into(),
            description: "desc".into(),
            host_pid: 4242,
            program: "claude".into(),
            argv_repr: ArgvRepr::Full(vec![
                "claude".into(),
                "--api-key".into(),
                "sk-SECRET-KEY".into(),
            ]),
            cwd: "/home/u/secret-project".into(),
            started_at: 1,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
        };
        let line = redacted_frame_line(
            TraceOrigin::Channel(ChannelId::HostCoord),
            CodecId::Postcard,
            200,
            &register,
        );
        assert!(line.contains("HostCoord"), "{line}");
        assert!(!line.contains("sk-SECRET-KEY"), "argv value leaked: {line}");
        assert!(!line.contains("--api-key"), "argv name leaked: {line}");
        assert!(!line.contains("secret-project"), "cwd value leaked: {line}");
        assert!(line.contains("basename=claude"), "{line}");
    }

    #[test]
    fn argv_redaction_never_carries_argument_values() {
        // The companion to the frame trace: an argv is reduced to basename + argc, so
        // a command-line secret never reaches a debug/log line (§9.1/§13).
        let argv = ["/usr/bin/claude", "--api-key", "sk-secret-key-value"];
        let red = redact_argv(&argv);
        assert!(red.contains("basename=claude"), "{red}");
        assert!(red.contains("argc=3"), "{red}");
        assert!(!red.contains("sk-secret-key-value"), "{red}");
        assert!(!red.contains("--api-key"), "{red}");
    }
}
