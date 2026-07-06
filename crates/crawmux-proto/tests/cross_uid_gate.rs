//! §13 SEC-2/SEC-3 — the **HARD peer-credential cross-uid release gate** (§18 "Security").
//!
//! The entire cross-uid defense is the accept-time [`reject_foreign_peer`] check that
//! every crawmux listener runs *before* allocating any protocol state. The live v1
//! sockets that run it, each via the **same** function, are:
//!   - the coordinator socket (`coord.sock`)        — `crawmux-coord/src/serve.rs`
//!   - the viewer/host attach socket (`VIEWER_HOST`) — `crawmux-host/src/viewer_hub/mod.rs`
//!   - the status socket (`<id>.status.sock`)        — `crawmux-host/src/status_listener.rs`
//!   - (the optional §13 debug-log socket is **reserved** in v1 and would use this gate.)
//!
//! Because all sockets share the one [`reject_foreign_peer`], this gate exercises that
//! exact function against a **real second OS uid** on a listener standing in for each
//! socket role, and asserts it is refused fail-closed. This proves the **defense**; the
//! complementary proof that each production accept loop actually *invokes* the gate and
//! *drops* on `Err` (so deleting a call site is caught) lives as a same-uid gate-seam +
//! mutation test in each crate — `crawmux-coord/src/serve.rs`
//! (`a_gate_rejection_drops_the_peer_before_any_protocol_state_and_the_loop_continues`),
//! `crawmux-host/src/viewer_hub` (`a_gate_rejection_drops_the_viewer_before_handshake_and_the_loop_continues`),
//! and `crawmux-host/src/status_listener.rs` (`a_gate_rejection_blocks_the_frame_and_the_loop_continues`).
//!
//! This gate assumes a **single-tenant** privileged runner: the standalone listeners are
//! briefly world-connectable (to take the 0700 dir out of the picture), so a *third* uid
//! racing the accept could perturb it — fine on a dedicated CI security job.
//!
//! Per spec §13 this is a HARD v1 release gate (treated like the libghostty M0/M1 gates,
//! not a soft §20 R-item): "an automated §18 cross-uid test runs on each supported OS in
//! which a second uid attempts to connect to every socket and must be rejected". A
//! genuinely different uid cannot be obtained from an unprivileged unit test, so this is
//! `#[ignore]`d and needs a privileged runner (passwordless `sudo`, a second account such
//! as `nobody`, and `python3`):
//!
//! ```text
//! cargo test -p crawmux-proto --test cross_uid_gate -- --ignored --nocapture
//! ```
//!
//! On macOS the real second-uid rejection is this same gate run on a privileged macOS runner
//! (the test body is `cfg(unix)`, so it also runs on macOS, where `peer_uid` resolves via
//! `getpeereid`/`LOCAL_PEERCRED`); [`macos_getpeereid_path_is_wired_for_same_uid`] is a
//! macOS-only smoke test that the `getpeereid` path compiles and is wired.
#![cfg(unix)]

use std::io::{ErrorKind, Read};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crawmux_proto::handshake::{peer_uid, reject_foreign_peer};

/// The unprivileged second account used as the foreign uid. Its numeric uid differs by
/// OS (65534 on Linux, 4294967294 on macOS), so it is resolved at runtime, never hard-coded.
const FOREIGN_USER: &str = "nobody";

/// The live v1 sockets that run the accept-time peer-cred gate (§13). Each label only
/// names the role; all three bind identical std listeners and run the same gate.
const SOCKET_ROLES: &[&str] = &["coord", "viewer-host", "status"];

fn have_passwordless_sudo() -> bool {
    Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Resolve `nobody`'s numeric uid on this OS (`id -u nobody`).
fn foreign_uid() -> u32 {
    let out = Command::new("id")
        .args(["-u", FOREIGN_USER])
        .output()
        .expect("run `id -u nobody`");
    assert!(
        out.status.success(),
        "`id -u {FOREIGN_USER}` failed — no such account?"
    );
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .expect("parse nobody uid")
}

/// The absolute `python3` path (resolved as the *current* user so `sudo`'s reset PATH
/// cannot lose it).
fn python3_path() -> String {
    let out = Command::new("sh")
        .args(["-c", "command -v python3"])
        .output()
        .expect("locate python3");
    let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
    assert!(
        !p.is_empty(),
        "python3 not found — required by the cross-uid gate"
    );
    p
}

/// Removes the temp dir (and its world-connectable sockets) even if the test panics.
struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn unique_tmp_dir() -> DirGuard {
    // Must live under a WORLD-TRAVERSABLE root so `nobody` can reach the socket — the point
    // of the gate is to take the filesystem out of the picture and prove the *peer-cred*
    // layer refuses a foreign uid even when the socket is reachable. `env::temp_dir()` is
    // NOT safe here: it honors `$TMPDIR`, which on macOS (and CI under `PrivateTmp` / a 0700
    // job tmp) is a 0700 per-user dir `nobody` cannot traverse — the foreign `connect()`
    // would then fail with `EACCES` and masquerade as a peer-cred failure. Pin to the classic
    // 1777 `/tmp` (a `/private/tmp` symlink on macOS) and verify it is world-traversable.
    let root = Path::new("/tmp");
    assert_world_traversable(root);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = root.join(format!("crawmux-xuid-{}-{}", std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    DirGuard(dir)
}

/// Fail loudly — and *distinctly* from a peer-cred failure — if `dir` or any ancestor lacks
/// other-execute, since `nobody` could then not traverse to the socket (the connect would
/// `EACCES` and be misread as a gate failure).
fn assert_world_traversable(dir: &Path) {
    for anc in dir.ancestors() {
        let mode = std::fs::metadata(anc)
            .unwrap_or_else(|e| panic!("stat {}: {e}", anc.display()))
            .permissions()
            .mode();
        assert!(
            mode & 0o001 != 0,
            "temp root not world-traversable: {} is mode {:o} — a second uid cannot reach the \
             socket; run the gate on a host with a 1777 /tmp",
            anc.display(),
            mode & 0o7777
        );
    }
}

/// Make `sock` connectable by another uid (world-writable): connecting to a pathname
/// AF_UNIX socket needs write on the socket inode (Linux) + traversal on its dirs.
fn open_socket_to_foreign(sock: &Path) {
    std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o777)).unwrap();
}

/// Spawn `sudo -n -u nobody python3 <connect>` — connect to `sock` as the foreign uid.
fn spawn_foreign_connect(py: &str, sock: &Path) -> std::process::Child {
    // Just establish the connection (which triggers the server accept + peer-cred check)
    // and close it; the server-side rejection is the defense under test.
    let script = "import socket,sys\n\
                  s=socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)\n\
                  s.connect(sys.argv[1])\n\
                  s.close()\n";
    Command::new("sudo")
        .args(["-n", "-u", FOREIGN_USER, py, "-c", script])
        .arg(sock)
        .stderr(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn `sudo -u nobody python3`")
}

/// Accept the foreign connection without hanging: poll a non-blocking listener until the
/// connection arrives, the child dies without connecting, or a deadline elapses.
fn accept_foreign(
    listener: &UnixListener,
    child: &mut std::process::Child,
    role: &str,
) -> UnixStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match listener.accept() {
            Ok((conn, _)) => {
                conn.set_nonblocking(false).ok();
                return conn;
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if let Some(status) = child.try_wait().unwrap() {
                    if !status.success() {
                        let mut err = String::new();
                        if let Some(mut s) = child.stderr.take() {
                            let _ = s.read_to_string(&mut err);
                        }
                        panic!("[{role}] foreign connect failed before accept: {status:?}: {err}");
                    }
                    // Child connected+exited cleanly; the connection is still queued in the
                    // listen backlog, so keep polling accept for one more short window.
                }
                if Instant::now() > deadline {
                    panic!("[{role}] timed out waiting for the nobody connection");
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(e) => panic!("[{role}] accept: {e}"),
        }
    }
}

/// HARD gate: a real second uid attempting each socket is rejected fail-closed by the
/// exact accept-time gate production runs.
#[test]
#[ignore = "HARD cross-uid peer-cred gate (§13/§18): needs sudo + a second uid + python3; run with --ignored"]
fn a_second_uid_is_rejected_on_every_socket() {
    assert!(
        have_passwordless_sudo(),
        "the cross-uid gate needs passwordless `sudo -n` (a privileged CI/security runner)"
    );
    let foreign = foreign_uid();
    let me = nix::unistd::geteuid().as_raw();
    assert_ne!(
        me, foreign,
        "the gate must run as a normal (non-{FOREIGN_USER}) uid"
    );
    let py = python3_path();
    let base = unique_tmp_dir();

    for role in SOCKET_ROLES {
        let sock = base.0.join(format!("{role}.sock"));
        let _ = std::fs::remove_file(&sock);
        let listener = UnixListener::bind(&sock).unwrap_or_else(|e| panic!("bind {role}: {e}"));
        open_socket_to_foreign(&sock);

        let mut child = spawn_foreign_connect(&py, &sock);
        let conn = accept_foreign(&listener, &mut child, role);

        // The peer's connect-time credential is the foreign uid...
        let peer = peer_uid(&conn).unwrap_or_else(|e| panic!("[{role}] peer_uid: {e}"));
        assert_eq!(
            peer, foreign,
            "[{role}] peer uid must be the foreign uid {foreign}"
        );

        // ...and the exact §13 gate every socket runs at accept() refuses it fail-closed.
        let err = reject_foreign_peer(&conn).expect_err(&format!(
            "[{role}] a second uid ({foreign}) MUST be rejected"
        ));
        assert_eq!(
            err.kind(),
            ErrorKind::PermissionDenied,
            "[{role}] must fail closed with PermissionDenied, got {err:?}"
        );

        // The foreign connect must itself have completed cleanly (it only connects+closes);
        // a nonzero exit would mean the accepted connection came from something OTHER than
        // our `nobody` helper — which would invalidate the peer-uid assertion above.
        let status = child.wait().expect("reap the foreign connect child");
        assert!(
            status.success(),
            "[{role}] the `nobody` connect helper must exit 0 (got {status:?})"
        );
        drop(conn);
        drop(listener);
        let _ = std::fs::remove_file(&sock);
    }
    eprintln!(
        "cross-uid gate PASS: a second uid ({FOREIGN_USER}={foreign}) was rejected on all {} sockets ({})",
        SOCKET_ROLES.len(),
        SOCKET_ROLES.join(", ")
    );
}

/// macOS wiring smoke test (§13): prove the `getpeereid` (`LOCAL_PEERCRED`) path compiles and
/// reports our own euid for a same-uid `socketpair`. This is a `socketpair(2)` — **no
/// `connect()` and no uid transition** — so it deliberately does NOT itself assert the
/// connect-time / effective-vs-real semantics; those are exercised by the real second-uid run
/// of [`a_second_uid_is_rejected_on_every_socket`] on a privileged macOS runner (that test is
/// `cfg(unix)`, so it also runs on macOS, where `peer_uid` resolves via `getpeereid`).
#[cfg(target_os = "macos")]
#[test]
fn macos_getpeereid_path_is_wired_for_same_uid() {
    let (a, _b) = UnixStream::pair().unwrap();
    let me = nix::unistd::geteuid().as_raw();
    assert_eq!(
        peer_uid(&a).unwrap(),
        me,
        "getpeereid must report our own euid for a same-uid pair"
    );
    reject_foreign_peer(&a).expect("a same-uid peer is accepted");
}
