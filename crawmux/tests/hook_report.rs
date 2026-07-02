//! `crawmux hook-report` process-level invariants (§8.3 / §9.4 / §13 / §18 —
//! M6 line 102). These spawn the **real** `crawmux` binary, so the always-exit-0 /
//! never-exit-2 / env-only / de-dup behaviour is asserted at the exact process
//! boundary the installed Claude hook uses — not a library shim.

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crawmux_core::hook::HookEvent;
use crawmux_proto::status::decode_status_frame;

const BIN: &str = env!("CARGO_BIN_EXE_crawmux");

/// A fresh `0o700` temp dir (the production `$RT` mode the reporter's §13 sock check
/// requires; `tempfile`'s default honours the umask, so it is `0o755` here).
fn dir0700() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    d
}

/// Spawn `crawmux hook-report <extra>` with **exactly** `envs` in its environment
/// (`env_clear` first, so only what we pass is present — proving env-only
/// activation, never an inherited/ambient `CRAWMUX_*`), feed `stdin` then close it,
/// and return the exit status.
fn run_report(extra: &[&str], envs: &[(&str, &str)], stdin: &[u8]) -> ExitStatus {
    let mut cmd = Command::new(BIN);
    cmd.arg("hook-report").args(extra).env_clear();
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().expect("spawn crawmux");
    // Writing then dropping the handle closes stdin (EOF). A broken pipe (the child
    // already exited / stopped reading) is tolerated — that is the §8.3 contract.
    let _ = child.stdin.take().unwrap().write_all(stdin);
    child.wait().expect("wait crawmux")
}

/// Accept the queued connection (the child connected + wrote a frame + closed) and
/// decode the [`HookEvent`]. Call only after the child has exited — the connection
/// is already queued, so the accept returns at once. Both the accept AND the read
/// are bounded, so a regression that exits 0 *without* connecting (or without a
/// clean EOF) makes the test fail fast instead of hanging.
fn recv_frame(listener: &UnixListener) -> Option<HookEvent> {
    let mut conn = accept_within(listener, Duration::from_secs(2))?;
    conn.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut buf = Vec::new();
    conn.read_to_end(&mut buf).ok()?;
    decode_status_frame(&buf).ok()
}

/// `UnixListener::accept` bounded by `deadline` — never blocks forever. On the happy
/// path the connection is already queued (the child has exited) so this returns at
/// once; on a regression with no connection it returns `None` after `deadline`.
fn accept_within(listener: &UnixListener, deadline: Duration) -> Option<UnixStream> {
    listener.set_nonblocking(true).ok()?;
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((conn, _)) => {
                conn.set_nonblocking(false).ok()?;
                return Some(conn);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if start.elapsed() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(_) => return None,
        }
    }
}

/// True when no connection was ever made (the reporter no-op'd / dropped).
fn no_frame(listener: &UnixListener) -> bool {
    listener.set_nonblocking(true).unwrap();
    listener.accept().is_err()
}

fn envs<'a>(sock: &'a str, extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut v = vec![
        ("CRAWMUX_STATUS_SOCK", sock),
        ("CRAWMUX_INSTANCE_ID", "ABCDEFGH"),
        ("CRAWMUX_STATUS_TOKEN", "tok-123"),
    ];
    v.extend_from_slice(extra);
    v
}

#[test]
fn injected_reports_a_decodable_frame_and_exits_zero() {
    let dir = dir0700();
    let sock = dir.path().join("ABCDEFGH.status.sock");
    let l = UnixListener::bind(&sock).unwrap();
    let sp = sock.to_str().unwrap();

    let status = run_report(
        &["--source", "injected"],
        &envs(sp, &[]),
        br#"{"hook_event_name":"Notification","notification_type":"permission_prompt",
            "session_id":"sid-7","tool_name":"Bash","message":"Allow running rm?"}"#,
    );
    assert!(status.success(), "must exit 0: {status:?}");

    let ev = recv_frame(&l).expect("a frame must arrive");
    assert_eq!(ev.event_name, "Notification");
    assert_eq!(ev.subtype.as_deref(), Some("permission_prompt"));
    assert_eq!(ev.session_id.as_deref(), Some("sid-7"));
    assert_eq!(ev.instance_id.as_str(), "ABCDEFGH");
    assert_eq!(ev.token.as_str(), "tok-123");
    assert_eq!(ev.detail.as_deref(), Some("Bash: Allow running rm?"));
    // The frame-v2 field: the tool name rides separately (the §8.4 tail source).
    assert_eq!(ev.tool_name.as_deref(), Some("Bash"));
}

#[test]
fn no_status_sock_env_is_a_silent_no_op_exit_zero() {
    // No CRAWMUX_STATUS_SOCK in the (cleared) env → the reporter no-ops + exits 0.
    let status = run_report(
        &["--source", "injected"],
        &[],
        br#"{"hook_event_name":"Stop"}"#,
    );
    assert!(status.success(), "must exit 0: {status:?}");
}

#[test]
fn an_absent_token_env_sends_nothing_exit_zero() {
    // SS18 "wrong/ABSENT token drop", producer side: a valid status socket but
    // no CRAWMUX_STATUS_TOKEN -> the event cannot be attributed (SS8.6), so the
    // reporter no-ops (no frame) and still exits 0.
    let dir = dir0700();
    let sock = dir.path().join("ABCDEFGH.status.sock");
    let l = UnixListener::bind(&sock).unwrap();
    let sp = sock.to_str().unwrap();

    let status = run_report(
        &["--source", "injected"],
        &[
            ("CRAWMUX_STATUS_SOCK", sp),
            ("CRAWMUX_INSTANCE_ID", "ABCDEFGH"),
            // no CRAWMUX_STATUS_TOKEN
        ],
        br#"{"hook_event_name":"Stop","session_id":"sid-7"}"#,
    );
    assert!(status.success(), "must exit 0: {status:?}");
    assert!(no_frame(&l), "nothing may be attributed without the token");
}

#[test]
fn garbage_and_empty_stdin_never_exit_two() {
    let dir = dir0700();
    let sock = dir.path().join("ABCDEFGH.status.sock");
    let _l = UnixListener::bind(&sock).unwrap();
    let sp = sock.to_str().unwrap();

    for body in [&b"this is not json, just noise"[..], &b""[..]] {
        let status = run_report(&["--source", "injected"], &envs(sp, &[]), body);
        assert!(status.success(), "must exit 0: {status:?}");
        assert_ne!(status.code(), Some(2), "must never emit exit 2");
    }
}

#[test]
fn a_wrong_basename_sends_nothing_exit_zero() {
    let dir = dir0700();
    // The env attributes this to ABCDEFGH, but the socket is named for another id —
    // the §13 basename check fails closed: drop + exit 0, no frame.
    let sock = dir.path().join("ZZZZZZZZ.status.sock");
    let l = UnixListener::bind(&sock).unwrap();
    let sp = sock.to_str().unwrap();

    let status = run_report(
        &["--source", "injected"],
        &envs(sp, &[]),
        br#"{"hook_event_name":"Stop"}"#,
    );
    assert!(status.success(), "must exit 0: {status:?}");
    assert!(no_frame(&l), "a basename mismatch must send nothing");
}

#[test]
fn de_dup_global_silent_under_marker_but_injected_and_global_only_report() {
    let body = br#"{"hook_event_name":"Stop","session_id":"sid"}"#;

    // both-modes: --source global + CRAWMUX_INJECTED_HOOKS set → silent (D27).
    {
        let dir = dir0700();
        let sock = dir.path().join("ABCDEFGH.status.sock");
        let l = UnixListener::bind(&sock).unwrap();
        let sp = sock.to_str().unwrap();
        let status = run_report(
            &["--source", "global"],
            &envs(sp, &[("CRAWMUX_INJECTED_HOOKS", "1")]),
            body,
        );
        assert!(status.success());
        assert!(
            no_frame(&l),
            "global must be silent under the injected marker"
        );
    }
    // both-modes: --source injected + marker → always reports.
    {
        let dir = dir0700();
        let sock = dir.path().join("ABCDEFGH.status.sock");
        let l = UnixListener::bind(&sock).unwrap();
        let sp = sock.to_str().unwrap();
        let status = run_report(
            &["--source", "injected"],
            &envs(sp, &[("CRAWMUX_INJECTED_HOOKS", "1")]),
            body,
        );
        assert!(status.success());
        assert!(recv_frame(&l).is_some(), "injected always reports");
    }
    // global-only (no marker) → the global hook reports normally.
    {
        let dir = dir0700();
        let sock = dir.path().join("ABCDEFGH.status.sock");
        let l = UnixListener::bind(&sock).unwrap();
        let sp = sock.to_str().unwrap();
        let status = run_report(&["--source", "global"], &envs(sp, &[]), body);
        assert!(status.success());
        assert!(
            recv_frame(&l).is_some(),
            "global-only reports without a marker"
        );
    }
}

#[test]
fn a_representative_large_payload_completes_cleanly_exit_zero() {
    // A bounded-but-large `tool_response` (representative — §8.3 tests only bounded
    // payloads): the reporter still extracts the small fields, never lets the big
    // value reach `detail`, and exits 0 with no broken-pipe failure.
    let dir = dir0700();
    let sock = dir.path().join("ABCDEFGH.status.sock");
    let l = UnixListener::bind(&sock).unwrap();
    let sp = sock.to_str().unwrap();

    let big = "A".repeat(256 * 1024);
    let json = format!(
        r#"{{"hook_event_name":"PostToolUse","tool_name":"Read","session_id":"sid",
           "tool_input":{{"path":"/etc/hosts"}},"tool_response":"{big}"}}"#
    );
    let status = run_report(&["--source", "injected"], &envs(sp, &[]), json.as_bytes());
    assert!(status.success(), "must exit 0: {status:?}");

    let ev = recv_frame(&l).expect("a frame must arrive");
    assert_eq!(ev.event_name, "PostToolUse");
    assert_eq!(ev.detail.as_deref(), Some("Read"));
    assert!(
        !ev.detail.unwrap_or_default().contains('A'),
        "the large tool_response must never reach detail"
    );
}
