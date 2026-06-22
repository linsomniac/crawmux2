//! Safe AF_UNIX socket binding + peer-credential checks (spec §4.4 / §13).
//!
//! The Session Host binds the instance socket (`$RT/<id>.sock`) and, for a
//! recognized Claude, the status socket (`$RT/<id>.status.sock`). Both use the §13
//! **safe-bind**: validate the path fits `sun_path`, bind a sibling temp, set mode
//! 0600, then atomically `rename` over the well-known name (so a client never sees a
//! half-created socket). At `accept()` the host rejects any connection whose peer is
//! a different OS user **before** any framing — the trust boundary is the user
//! account (§13 SEC-2, a hard v1 gate).

#![cfg(unix)]

use std::io;
use std::os::fd::AsFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};

use crawmux_core::ids::check_unix_socket_path;

/// Owner-only socket mode (it also lives inside the 0700 runtime dir).
const SOCKET_MODE: u32 = 0o600;

/// Bind a Unix listener at `path` via the §13 safe-bind. Returns a *blocking* std
/// listener; the caller converts it to its async runtime's listener when it builds
/// the accept loop.
pub fn safe_bind(path: &Path) -> io::Result<UnixListener> {
    let tmp = temp_sibling(path);
    // Validate BOTH paths fit `sun_path` *before* binding, so an over-long runtime
    // dir is a loud actionable error, not a silent truncation (§13/§10). The temp
    // (`.bind.<pid>` suffix) is the *longer* path and is what `bind` actually uses,
    // so it must be checked too — not just the published name.
    let check = |p: &Path| {
        check_unix_socket_path(p).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
    };
    check(path)?;
    check(&tmp)?;

    let _ = std::fs::remove_file(&tmp); // clear a stale temp from a prior crash
    let listener = UnixListener::bind(&tmp)?;
    // chmod the *unpublished* temp before rename, so the well-known path only ever
    // appears already-0600 (umask-independent); on any failure, don't litter the temp.
    let published = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(SOCKET_MODE))
        .and_then(|()| std::fs::rename(&tmp, path));
    if published.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    published.map(|()| listener)
}

/// The peer's effective uid on a **connected** AF_UNIX socket — `SO_PEERCRED` on
/// Linux, `getpeereid` (`LOCAL_PEERCRED`) on the BSDs/macOS.
///
/// Call only on an accepted connection / connected stream, never a listener (a
/// listener has no peer; the credential would be meaningless).
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn peer_uid<F: AsFd>(conn: &F) -> io::Result<u32> {
    use nix::sys::socket::{getsockopt, sockopt::PeerCredentials};
    getsockopt(conn, PeerCredentials)
        .map(|cred| cred.uid())
        .map_err(|e| io::Error::from_raw_os_error(e as i32))
}

/// The peer's effective uid on a connected AF_UNIX socket — `getpeereid`
/// (`LOCAL_PEERCRED`) on the BSDs/macOS.
#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
))]
pub fn peer_uid<F: AsFd>(conn: &F) -> io::Result<u32> {
    use std::os::fd::AsRawFd;
    let mut uid: libc::uid_t = 0;
    let mut gid: libc::gid_t = 0;
    // SAFETY: a valid connected socket fd; out-params are initialized.
    if unsafe { libc::getpeereid(conn.as_fd().as_raw_fd(), &mut uid, &mut gid) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(uid)
}

// Any other Unix needs an explicit peer-credential implementation (SO_PEERCRED /
// LOCAL_PEERCRED / getpeereid) — fail the build loudly rather than silently miss
// the §13 SEC-2 gate.
#[cfg(all(
    unix,
    not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))
))]
compile_error!(
    "crawmux-host::socket::peer_uid: no peer-credential implementation for this target; \
     add an SO_PEERCRED/LOCAL_PEERCRED/getpeereid path (§13 SEC-2)"
);

/// Reject a connection whose peer is **not the same OS user** (§13 SEC-2). Call this
/// at `accept()` before allocating any framing/protocol state — a different-uid peer
/// (a different local user) is refused, fail-closed.
pub fn reject_foreign_peer<F: AsFd>(conn: &F) -> io::Result<()> {
    let peer = peer_uid(conn)?;
    // SAFETY: `geteuid` is always-succeeds and argument-free.
    let me = unsafe { libc::geteuid() };
    if peer != me {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("peer uid {peer} is not the owner ({me})"),
        ));
    }
    Ok(())
}

fn temp_sibling(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".bind.{}", std::process::id()));
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn safe_bind_creates_a_0600_socket_and_self_peer_is_allowed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.sock");
        let listener = safe_bind(&path).unwrap();

        // The published socket is owner-only.
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "socket must be 0600");
        // No leftover temp.
        assert!(!temp_sibling(&path).exists());

        // Connect to ourselves; the peer is us → allowed.
        let client = UnixStream::connect(&path).unwrap();
        let (server, _) = listener.accept().unwrap();
        // SAFETY: argument-free.
        let me = unsafe { libc::geteuid() };
        assert_eq!(peer_uid(&server).unwrap(), me);
        assert_eq!(peer_uid(&client).unwrap(), me);
        reject_foreign_peer(&server).expect("same-uid peer must be accepted");
    }

    #[test]
    fn safe_bind_validates_the_longer_temp_path_too() {
        let dir = tempfile::tempdir().unwrap();
        let dir_len = dir.path().as_os_str().len();
        let max = crawmux_core::ids::SUN_PATH_MAX;
        // A published name that *fits* (a few bytes under the limit) but whose
        // `.bind.<pid>` temp does not — the bind would otherwise overflow sun_path.
        let target = max.saturating_sub(3);
        if target <= dir_len + 1 {
            return; // tempdir itself too long for this construction; skip
        }
        let path = dir.path().join("x".repeat(target - dir_len - 1));
        assert!(
            crawmux_core::ids::check_unix_socket_path(&path).is_ok(),
            "the published path must itself fit, to prove the temp check is what fires"
        );
        let err = safe_bind(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn safe_bind_rejects_an_oversized_path() {
        let dir = tempfile::tempdir().unwrap();
        // A path whose length exceeds the platform sun_path limit.
        let long = dir.path().join("x".repeat(crawmux_core::ids::SUN_PATH_MAX));
        let err = safe_bind(&long).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
