//! The Session Host's AF_UNIX socket setup (spec §4.4 / §13) — thin re-exports of
//! the now-shared primitives.
//!
//! The §13 **safe-bind** (`$RT/<id>.sock`, `$RT/<id>.status.sock`) lives in
//! `crawmux_core::socket` (the Coordinator binds `$RT/coord.sock` the same way), and
//! the accept-time peer-credential gate lives in the wire layer
//! (`crawmux_proto::handshake`); both are re-exported here so the host's own modules
//! (`supervisor`, the M5 `ViewerHub`) keep using `crate::socket::*` unchanged.

#![cfg(unix)]

// The §13 safe-bind (validate sun_path → bind temp → chmod 0600 → atomic rename),
// shared by the host and the Coordinator.
pub use crawmux_core::socket::safe_bind;

// The §13 SEC-2 peer-credential gate (peer_uid + reject_foreign_peer) and the §9
// deadline-bounded `Hello` prelude read — in the shared wire layer so the
// Coordinator/viewer accept loops use the same impl.
pub use crawmux_proto::handshake::{peer_uid, read_hello_within, reject_foreign_peer};

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    /// End-to-end smoke test of the host's re-export wiring: a socket bound via the
    /// re-exported `safe_bind`, connected to, and gated by the re-exported peer-cred
    /// (the moved `safe_bind` path-validation unit tests live in `crawmux_core::socket`).
    #[test]
    fn re_exported_safe_bind_and_peer_cred_interoperate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.sock");
        let listener = safe_bind(&path).unwrap();

        // Connect to ourselves; the peer is us → allowed.
        let client = UnixStream::connect(&path).unwrap();
        let (server, _) = listener.accept().unwrap();
        // SAFETY: argument-free.
        let me = unsafe { libc::geteuid() };
        assert_eq!(peer_uid(&server).unwrap(), me);
        assert_eq!(peer_uid(&client).unwrap(), me);
        reject_foreign_peer(&server).expect("same-uid peer must be accepted");
    }
}
