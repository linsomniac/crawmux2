//! M2 line-55 integration tests for the §4.5 daemonization. They drive the
//! `daemonize_harness` binary (single-threaded — `daemonize` forks, which is only
//! sound outside the multi-threaded test process) and check the launcher's
//! readiness outcome + that the daemon detached via the double-fork.

#![cfg(unix)]

use std::collections::HashMap;
use std::process::Command;

fn run_harness(mode: &str, arg: Option<&str>, timeout_ms: Option<u64>) -> String {
    let exe = env!("CARGO_BIN_EXE_daemonize_harness");
    let mut cmd = Command::new(exe);
    cmd.arg(mode);
    if let Some(a) = arg {
        cmd.arg(a);
    }
    if let Some(t) = timeout_ms {
        cmd.env("HARNESS_TIMEOUT_MS", t.to_string());
    }
    let out = cmd.output().expect("run daemonize harness");
    assert!(
        out.status.success(),
        "harness exited {:?}; stderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn parse_kv(line: &str) -> HashMap<String, i32> {
    line.split_whitespace()
        .filter_map(|tok| tok.split_once('='))
        .filter_map(|(k, v)| v.parse::<i32>().ok().map(|n| (k.to_string(), n)))
        .collect()
}

#[test]
fn daemon_signals_ready_and_is_detached() {
    let out = run_harness("ready", None, None);
    assert!(out.contains("READY"), "launcher should see READY: {out}");
    let kv = parse_kv(&out);
    // The daemon's pid/sid/pgid/ppid all round-tripped through the pipe payload.
    for key in ["lpid", "lsid", "dpid", "dsid", "dpgid", "dppid", "dtty"] {
        assert!(kv.contains_key(key), "payload missing {key}: {out}");
    }
    // §18 "terminal close kills only the viewer": the daemon has NO controlling
    // terminal, so a SIGHUP from a closing terminal can never reach it.
    assert_eq!(
        kv["dtty"], 0,
        "daemon must have no controlling terminal: {out}"
    );
    let lsid = kv["lsid"];
    let dpid = kv["dpid"];
    let dsid = kv["dsid"];
    let dpgid = kv["dpgid"];

    // The double-fork worked: the daemon is NOT a session leader (its session id is
    // the now-exited intermediate's, not its own pid).
    assert_ne!(dsid, dpid, "daemon must not be a session leader: {out}");
    // The daemon sits in the session/process group the intermediate's `setsid`
    // created (pgid == sid), confirming it inherited that session, not a leadership
    // of its own.
    assert_eq!(
        dpgid, dsid,
        "daemon's process group must be the setsid session: {out}"
    );
    // The daemon is detached: a different session from the launcher's.
    assert_ne!(dsid, lsid, "daemon must be in a new session: {out}");
}

#[test]
fn daemon_signals_a_structured_error() {
    let out = run_harness("error", Some("startup-broke"), None);
    assert!(out.contains("FAILED startup-broke"), "{out}");
}

#[test]
fn daemon_death_without_a_signal_is_died() {
    let out = run_harness("die", None, None);
    assert!(out.contains("DIED"), "{out}");
}

#[test]
fn daemon_death_with_a_deadline_set_is_still_died_not_timeout() {
    // The production path: the launcher sets a deadline, but a daemon that closes
    // the pipe (dies) must be reported as DIED (poll → POLLHUP → read 0), never as
    // a spurious TIMEOUT. Generous 2s deadline; the daemon closes immediately.
    let out = run_harness("die", None, Some(2000));
    assert!(out.contains("DIED"), "{out}");
}

#[test]
fn launcher_times_out_on_a_hung_daemon() {
    // The daemon holds the pipe (no signal) for 2s; the launcher's 300ms deadline
    // fires first → TIMEOUT (then the daemon self-exits, no leak).
    let out = run_harness("hang", Some("2"), Some(300));
    assert!(out.contains("TIMEOUT"), "{out}");
}

#[test]
fn detached_daemon_spawns_the_child() {
    // §18 DoD "detach before spawn": the child is spawned by the ALREADY-DETACHED
    // daemon, so the daemon is in a new session AND the child's parent is the daemon.
    let out = run_harness("spawn", None, None);
    assert!(out.contains("READY"), "{out}");
    let kv = parse_kv(&out);
    for key in ["lsid", "dpid", "dsid", "cpid", "cppid"] {
        assert!(kv.contains_key(key), "payload missing {key}: {out}");
    }
    // The daemon detached (new session) BEFORE spawning.
    assert_ne!(kv["dsid"], kv["lsid"], "daemon must be detached: {out}");
    // A child was spawned, and its parent is the detached daemon.
    assert!(kv["cpid"] > 0, "a child must have been spawned: {out}");
    assert_eq!(
        kv["cppid"], kv["dpid"],
        "the child's parent must be the detached daemon: {out}"
    );
}
