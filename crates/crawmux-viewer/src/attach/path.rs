//! SEC-r7 attach-path re-validation (spec §13): before connecting to an
//! `InstanceInfo.attach_endpoint` (which the Coordinator supplied and could in
//! principle be tampered), re-validate that it really is a socket directly inside
//! the operator's own validated runtime dir, owned by the operator, and not a
//! symlink — so a tampered endpoint can never redirect the connect to a socket
//! outside the operator's control.

#![cfg(unix)]

use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use crawmux_core::fsval::effective_uid;
use crawmux_core::wire::AttachEndpoint;

/// Why an attach endpoint failed SEC-r7 re-validation. All variants fail closed
/// (the viewer refuses to connect).
#[derive(Debug, thiserror::Error)]
pub enum AttachPathError {
    /// The endpoint path is not a direct child of the operator's runtime dir.
    #[error("attach socket {0} is not inside the operator's runtime dir")]
    OutsideRuntimeDir(String),
    /// `lstat` on the socket path failed (missing / unreadable).
    #[error("cannot stat the attach socket: {0}")]
    Stat(std::io::Error),
    /// The final path component is a symlink (refusing to follow it).
    #[error("attach path is a symlink (refusing to follow)")]
    Symlink,
    /// The path is not a socket.
    #[error("attach path is not a socket")]
    NotASocket,
    /// The socket is not owned by the operator (effective uid).
    #[error("attach socket is owned by uid {uid}, not the operator")]
    NotOwned { uid: u32 },
}

/// Re-validate `endpoint` and return the socket path safe to connect to (§13 SEC-r7).
///
/// `runtime_dir` MUST be the operator's own already-validated 0700 runtime dir (the
/// app validates it at startup via `fsval`'s anchor walk). The checks here are the
/// per-attach re-validation: the endpoint is a `LocalSocket` whose path is a
/// **direct child** of `runtime_dir` (so it cannot point outside the operator's
/// control — a `..` or a different directory is refused), and whose final component
/// `lstat`s as a real **socket** (not a symlink) **owned by the effective uid**.
///
/// AIDEV-NOTE: a final-component symlink is rejected by the explicit `is_symlink`
/// check on the `lstat`; a symlinked *parent* is excluded by the
/// `parent == runtime_dir` equality plus the app's startup `$RT` validation (which
/// rejects symlink components in `$RT` itself). The residual same-uid TOCTOU between
/// this check and `connect()` is the RC-1 actor, out of scope per §13.
pub fn validate_attach_endpoint(
    endpoint: &AttachEndpoint,
    runtime_dir: &Path,
) -> Result<PathBuf, AttachPathError> {
    // Single-variant in v1; a future `Forwarded { … }` makes this non-exhaustive,
    // forcing the new transport's validation rule to be added here.
    let path = match endpoint {
        AttachEndpoint::LocalSocket(p) => Path::new(p),
    };

    if path.parent() != Some(runtime_dir) {
        return Err(AttachPathError::OutsideRuntimeDir(
            path.display().to_string(),
        ));
    }

    // lstat (do NOT follow a final-component symlink).
    let meta = std::fs::symlink_metadata(path).map_err(AttachPathError::Stat)?;
    let ft = meta.file_type();
    if ft.is_symlink() {
        return Err(AttachPathError::Symlink);
    }
    if !ft.is_socket() {
        return Err(AttachPathError::NotASocket);
    }
    let owner = meta.uid();
    if owner != effective_uid() {
        return Err(AttachPathError::NotOwned { uid: owner });
    }
    Ok(path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixListener;

    #[test]
    fn a_socket_directly_in_the_runtime_dir_validates() {
        let rt = tempfile::tempdir().unwrap();
        let sock = rt.path().join("AAAAAAAA.sock");
        let _listener = UnixListener::bind(&sock).unwrap();
        let endpoint = AttachEndpoint::LocalSocket(sock.to_str().unwrap().into());
        let validated = validate_attach_endpoint(&endpoint, rt.path()).unwrap();
        assert_eq!(validated, sock);
    }

    #[test]
    fn a_socket_outside_the_runtime_dir_is_refused() {
        let rt = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let sock = other.path().join("x.sock");
        let _listener = UnixListener::bind(&sock).unwrap();
        let endpoint = AttachEndpoint::LocalSocket(sock.to_str().unwrap().into());
        let err = validate_attach_endpoint(&endpoint, rt.path()).unwrap_err();
        assert!(
            matches!(err, AttachPathError::OutsideRuntimeDir(_)),
            "{err:?}"
        );
    }

    #[test]
    fn a_dotdot_escape_is_refused() {
        let rt = tempfile::tempdir().unwrap();
        // `$RT/../escape.sock` has parent `$RT/..`, not `$RT`.
        let escape = rt.path().join("../escape.sock");
        let endpoint = AttachEndpoint::LocalSocket(escape.to_str().unwrap().into());
        let err = validate_attach_endpoint(&endpoint, rt.path()).unwrap_err();
        assert!(
            matches!(err, AttachPathError::OutsideRuntimeDir(_)),
            "{err:?}"
        );
    }

    #[test]
    fn a_regular_file_in_the_runtime_dir_is_not_a_socket() {
        let rt = tempfile::tempdir().unwrap();
        let file = rt.path().join("AAAAAAAA.sock");
        std::fs::write(&file, b"not a socket").unwrap();
        let endpoint = AttachEndpoint::LocalSocket(file.to_str().unwrap().into());
        let err = validate_attach_endpoint(&endpoint, rt.path()).unwrap_err();
        assert!(matches!(err, AttachPathError::NotASocket), "{err:?}");
    }

    #[test]
    fn a_symlinked_endpoint_is_refused() {
        let rt = tempfile::tempdir().unwrap();
        // A real socket elsewhere, and a symlink to it inside $RT.
        let target_dir = tempfile::tempdir().unwrap();
        let real = target_dir.path().join("real.sock");
        let _listener = UnixListener::bind(&real).unwrap();
        let link = rt.path().join("AAAAAAAA.sock");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let endpoint = AttachEndpoint::LocalSocket(link.to_str().unwrap().into());
        let err = validate_attach_endpoint(&endpoint, rt.path()).unwrap_err();
        assert!(matches!(err, AttachPathError::Symlink), "{err:?}");
    }

    #[test]
    fn a_missing_socket_fails_to_stat() {
        let rt = tempfile::tempdir().unwrap();
        let sock = rt.path().join("AAAAAAAA.sock");
        let endpoint = AttachEndpoint::LocalSocket(sock.to_str().unwrap().into());
        let err = validate_attach_endpoint(&endpoint, rt.path()).unwrap_err();
        assert!(matches!(err, AttachPathError::Stat(_)), "{err:?}");
    }
}
