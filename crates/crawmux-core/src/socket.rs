//! Safe AF_UNIX socket binding (spec §4.4 / §13), shared by every crawmux daemon
//! that publishes a well-known socket — the Session Host (`$RT/<id>.sock`,
//! `$RT/<id>.status.sock`) and the Coordinator (`$RT/coord.sock`).
//!
//! The §13 **safe-bind**: validate the path fits `sun_path`, bind a sibling temp,
//! set mode 0600, then atomically `rename` over the well-known name (so a client
//! never sees a half-created socket). The accept-time peer-credential gate that
//! pairs with this lives in the wire layer (`crawmux_proto::handshake`), so the
//! host/coord/viewer accept loops share one implementation.

#![cfg(unix)]

use std::io;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};

use crate::ids::check_unix_socket_path;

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

fn temp_sibling(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".bind.{}", std::process::id()));
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_bind_creates_a_0600_socket() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.sock");
        let _listener = safe_bind(&path).unwrap();

        // The published socket is owner-only.
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "socket must be 0600");
        // No leftover temp.
        assert!(!temp_sibling(&path).exists());
    }

    #[test]
    fn safe_bind_validates_the_longer_temp_path_too() {
        let dir = tempfile::tempdir().unwrap();
        let dir_len = dir.path().as_os_str().len();
        let max = crate::ids::SUN_PATH_MAX;
        // A published name that *fits* (a few bytes under the limit) but whose
        // `.bind.<pid>` temp does not — the bind would otherwise overflow sun_path.
        let target = max.saturating_sub(3);
        if target <= dir_len + 1 {
            return; // tempdir itself too long for this construction; skip
        }
        let path = dir.path().join("x".repeat(target - dir_len - 1));
        assert!(
            crate::ids::check_unix_socket_path(&path).is_ok(),
            "the published path must itself fit, to prove the temp check is what fires"
        );
        let err = safe_bind(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn safe_bind_rejects_an_oversized_path() {
        let dir = tempfile::tempdir().unwrap();
        // A path whose length exceeds the platform sun_path limit.
        let long = dir.path().join("x".repeat(crate::ids::SUN_PATH_MAX));
        let err = safe_bind(&long).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
