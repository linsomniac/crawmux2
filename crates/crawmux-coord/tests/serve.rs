//! M4 line-70 integration test: the **detached Coordinator daemon** + the **single
//! accept loop on `coord.sock` demuxed by `Hello.channel`**.
//!
//! It drives the `coord_serve_harness` binary (single-threaded — `detach_and_serve`
//! forks), then, from the test process, connects to the detached daemon's `coord.sock`
//! and proves:
//! - the daemon is genuinely **detached** (a different process from the launcher, in a
//!   new session, reparented away from the launcher, with no controlling terminal);
//! - its accept loop **demuxes by channel**: a `HOST_COORD`/`VIEWER_COORD` `Hello` is
//!   accepted with a Coordinator `HelloAck` carrying the daemon's pid; a misdirected
//!   `VIEWER_HOST` `Hello` gets a typed `UnsupportedChannel` rejection (not a hang);
//! - SIGTERM shuts the daemon down cleanly (it unlinks its socket).

#![cfg(unix)]

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use crawmux_proto::hello::{Hello, HelloAck, HelloError, PeerRole};
use crawmux_proto::{ChannelId, CodecId};

/// A unique 0700 runtime dir under a *validated* `$XDG_RUNTIME_DIR` (the system tempdir
/// is 1777 and fails the §13 ancestor walk now that the daemon validates its runtime dir,
/// so — like the store tests — anchor under `$XDG_RUNTIME_DIR`, skipping if it is absent
/// or not itself secure). Removed on drop.
struct RtGuard {
    root: PathBuf,
}
impl RtGuard {
    fn new(tag: &str) -> Option<Self> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        crawmux_core::fsval::validate_dir(&base).ok()?;
        let root = base.join(format!("crawmux-it-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir(&root).ok()?;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).ok()?;
        Some(Self { root })
    }
    fn path(&self) -> &Path {
        &self.root
    }
}
impl Drop for RtGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

macro_rules! rt_or_skip {
    ($tag:expr) => {
        match RtGuard::new($tag) {
            Some(r) => r,
            None => {
                eprintln!("skip: no secure $XDG_RUNTIME_DIR for the detached-daemon test");
                return;
            }
        }
    };
}

/// SIGKILLs the daemon on drop, so a failing assertion never leaks a serving daemon
/// (belt-and-braces with the harness's `HARNESS_MAX_SECS` self-exit).
struct DaemonGuard(i32);
impl Drop for DaemonGuard {
    fn drop(&mut self) {
        // SAFETY: killing a pid owned by this same uid; ESRCH (already gone) is fine.
        unsafe { libc::kill(self.0, libc::SIGKILL) };
    }
}

struct LauncherOutput {
    lpid: i32,
    lsid: i32,
    sock: PathBuf,
}

/// Run the harness with `coord.sock` bound inside `rt`; parse the launcher's line.
fn run_harness(rt: &Path) -> LauncherOutput {
    let exe = env!("CARGO_BIN_EXE_coord_serve_harness");
    let out = Command::new(exe)
        .env("HARNESS_RT", rt)
        .env("HARNESS_MAX_SECS", "20") // a leaked daemon self-reaps quickly
        .output()
        .expect("run coord_serve_harness");
    assert!(
        out.status.success(),
        "harness exited {:?}; stderr: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        stdout.contains("READY"),
        "launcher must report READY: {stdout}"
    );

    let lpid = field_i32(&stdout, "lpid=").expect("lpid in launcher output");
    let lsid = field_i32(&stdout, "lsid=").expect("lsid in launcher output");
    let sock = stdout
        .split_once("sock=")
        .map(|(_, rest)| rest.trim().to_string())
        .expect("sock= in launcher output");
    LauncherOutput {
        lpid,
        lsid,
        sock: PathBuf::from(sock),
    }
}

fn field_i32(s: &str, key: &str) -> Option<i32> {
    s.split_once(key)
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .and_then(|tok| tok.parse::<i32>().ok())
}

/// Connect to `sock`, send a `Hello` on `channel`/`codec`, and read the framed
/// (length-delimited, u32-BE len + postcard) `HelloAck`. A read timeout guards against
/// a wedged daemon hanging the test.
fn client_handshake(sock: &Path, channel: ChannelId, codec: CodecId) -> HelloAck {
    let mut stream = UnixStream::connect(sock).expect("connect to coord.sock");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(&Hello::new(channel, codec).encode())
        .expect("write Hello prelude");

    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .expect("read HelloAck length");
    let len = u32::from_be_bytes(len_buf) as usize;
    assert!(len < 4096, "a HelloAck frame must be small, got {len}");
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).expect("read HelloAck body");
    HelloAck::decode(&body).expect("decode HelloAck")
}

/// `/proc/<pid>/stat` fields after the `)`: `[state, ppid, pgrp, session, tty_nr, …]`.
/// Returns `(ppid, session, tty_nr)`. Linux-only.
#[cfg(target_os = "linux")]
fn proc_stat(pid: i32) -> Option<(i32, i32, i32)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after = stat.rsplit_once(')').map(|(_, rest)| rest)?;
    let f: Vec<&str> = after.split_whitespace().collect();
    let ppid = f.get(1)?.parse().ok()?;
    let session = f.get(3)?.parse().ok()?;
    let tty_nr = f.get(4)?.parse().ok()?;
    Some((ppid, session, tty_nr))
}

#[test]
fn a_detached_coordinator_serves_and_demuxes_then_shuts_down_on_sigterm() {
    let rt = rt_or_skip!("serve");
    let out = run_harness(rt.path());
    assert!(
        out.sock.exists(),
        "coord.sock must be bound: {:?}",
        out.sock
    );

    // --- A HOST_COORD Hello is accepted and answered by the detached Coordinator. ---
    let ack = client_handshake(&out.sock, ChannelId::HostCoord, CodecId::Postcard);
    assert!(
        ack.ok && ack.error_code.is_none(),
        "host Hello must be accepted"
    );
    assert_eq!(ack.peer_role, PeerRole::Coordinator);
    assert_eq!(ack.live_instance_count, Some(0)); // registry stub (M4 line 71)
    let dpid = i32::try_from(ack.peer_pid).expect("daemon pid fits i32");
    let _guard = DaemonGuard(dpid);

    // The accept loop runs in a genuinely DETACHED process (not the launcher).
    assert_ne!(dpid, out.lpid, "the daemon must be a different process");

    #[cfg(target_os = "linux")]
    {
        let (dppid, dsid, dtty) = proc_stat(dpid).expect("read daemon /proc stat");
        assert_ne!(
            dsid, out.lsid,
            "daemon must be in a NEW session (setsid detach)"
        );
        assert_ne!(
            dppid, out.lpid,
            "daemon must be reparented away from the launcher (double-fork)"
        );
        assert_eq!(dtty, 0, "daemon must have NO controlling terminal");
    }

    // --- A VIEWER_COORD Hello is also demuxed/accepted. ---
    let ack = client_handshake(&out.sock, ChannelId::ViewerCoord, CodecId::Postcard);
    assert!(ack.ok, "viewer Hello must be accepted");
    assert_eq!(ack.peer_role, PeerRole::Coordinator);

    // --- A misdirected VIEWER_HOST Hello gets a typed rejection, not a hang. ---
    let ack = client_handshake(&out.sock, ChannelId::ViewerHost, CodecId::Postcard);
    assert!(
        !ack.ok,
        "a VIEWER_HOST Hello on coord.sock must be rejected"
    );
    assert_eq!(ack.error_code, Some(HelloError::UnsupportedChannel));

    // --- SIGTERM shuts the daemon down cleanly: it unlinks its socket. ---
    // The daemon arms its SIGTERM/SIGINT handlers BEFORE signaling readiness, so this is
    // race-free regardless of the handshakes above (a SIGTERM at any point after READY is
    // caught, not defaulted to an ungraceful terminate).
    // SAFETY: signalling a same-uid pid.
    assert_eq!(
        unsafe { libc::kill(dpid, libc::SIGTERM) },
        0,
        "SIGTERM the daemon"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while out.sock.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert!(
        !out.sock.exists(),
        "the daemon must unlink coord.sock on a clean SIGTERM shutdown"
    );
}
