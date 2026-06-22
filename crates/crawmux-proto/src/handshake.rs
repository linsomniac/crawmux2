//! Accept-time gates that run **before** any framing (spec §13 / §9):
//! - [`reject_foreign_peer`] — the §13 SEC-2 same-uid trust gate: refuse a connection
//!   whose peer is a different OS user, before allocating any protocol state.
//! - [`read_hello_within`] — read the [`Hello`] prelude under a deadline, so a peer
//!   that connects but never sends its `Hello` is dropped rather than held open (§9).

use std::io;
use std::os::fd::AsFd;
use std::time::Duration;

use crate::hello::{Hello, PreludeError, PRELUDE_LEN};

/// The peer's effective uid on a **connected** AF_UNIX socket — `SO_PEERCRED` on
/// Linux, `getpeereid` (`LOCAL_PEERCRED`) on the BSDs/macOS.
///
/// Call only on an accepted connection / connected stream, never a listener.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn peer_uid<F: AsFd>(conn: &F) -> io::Result<u32> {
    use nix::sys::socket::{getsockopt, sockopt::PeerCredentials};
    getsockopt(conn, PeerCredentials)
        .map(|cred| cred.uid())
        .map_err(|e| io::Error::from_raw_os_error(e as i32))
}

/// The peer's effective uid on a connected AF_UNIX socket — `getpeereid`
/// (`LOCAL_PEERCRED`) on the BSDs/macOS.
///
/// Call only on an accepted connection / connected stream, never a listener.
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
    // SAFETY: a valid connected socket fd; the two out-params are initialized.
    #[allow(unsafe_code)]
    let rc = unsafe { libc::getpeereid(conn.as_fd().as_raw_fd(), &mut uid, &mut gid) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(uid)
}

// Any other Unix needs an explicit peer-credential implementation — fail the build
// loudly rather than silently miss the §13 SEC-2 gate.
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
    "crawmux_proto::handshake::peer_uid: no peer-credential implementation for this target; \
     add an SO_PEERCRED/LOCAL_PEERCRED/getpeereid path (§13 SEC-2)"
);

/// Reject a connection whose peer is **not the same OS user** (§13 SEC-2). Call at
/// `accept()` **before** allocating any framing/protocol state — a different-uid peer
/// is refused, fail-closed.
pub fn reject_foreign_peer<F: AsFd>(conn: &F) -> io::Result<()> {
    let peer = peer_uid(conn)?;
    let me = nix::unistd::geteuid().as_raw();
    if peer != me {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("peer uid {peer} is not the owner ({me})"),
        ));
    }
    Ok(())
}

/// Why reading the `Hello` prelude failed at accept.
#[derive(Debug)]
pub enum HandshakeError {
    /// No (complete) `Hello` arrived within the deadline — drop the connection (§9).
    Timeout,
    /// The connection errored / EOF'd before a full prelude.
    Io(io::Error),
    /// The prelude bytes were malformed (bad magic / unknown channel-codec).
    Prelude(PreludeError),
}

impl std::fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => write!(f, "no Hello within the handshake deadline"),
            Self::Io(e) => write!(f, "handshake i/o error: {e}"),
            Self::Prelude(e) => write!(f, "malformed Hello prelude: {e:?}"),
        }
    }
}

impl std::error::Error for HandshakeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

/// Read the [`Hello`] prelude from `reader` within `timeout` (§9). A peer that opens
/// the connection but never sends a full prelude is dropped ([`HandshakeError::Timeout`])
/// rather than held open.
pub async fn read_hello_within<R>(
    reader: &mut R,
    timeout: Duration,
) -> Result<Hello, HandshakeError>
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut buf = [0u8; PRELUDE_LEN];
    match tokio::time::timeout(timeout, reader.read_exact(&mut buf)).await {
        Ok(Ok(_n)) => Hello::decode(&buf).map_err(HandshakeError::Prelude),
        Ok(Err(e)) => Err(HandshakeError::Io(e)),
        Err(_elapsed) => Err(HandshakeError::Timeout),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hello::Hello;
    use crate::{ChannelId, CodecId};
    use std::os::unix::net::UnixStream;

    #[test]
    fn same_uid_peer_is_allowed_foreign_logic_is_fail_closed() {
        let (a, b) = UnixStream::pair().unwrap();
        let me = nix::unistd::geteuid().as_raw();
        assert_eq!(peer_uid(&a).unwrap(), me);
        assert_eq!(peer_uid(&b).unwrap(), me);
        // Our own peer is allowed.
        reject_foreign_peer(&a).expect("same-uid peer must be accepted");
    }

    #[tokio::test]
    async fn reads_a_hello_within_the_deadline() {
        let (mut client, server) = tokio::io::duplex(64);
        let hello = Hello::new(ChannelId::HostCoord, CodecId::Postcard);
        // Write the prelude from the client side.
        use tokio::io::AsyncWriteExt;
        client.write_all(&hello.encode()).await.unwrap();

        let mut server = server;
        let got = read_hello_within(&mut server, Duration::from_secs(1))
            .await
            .expect("hello");
        assert_eq!(got, hello);
    }

    #[tokio::test]
    async fn a_silent_peer_times_out() {
        // The client end is held open but never writes → the read must time out, not
        // hang.
        let (_client, server) = tokio::io::duplex(64);
        let mut server = server;
        let err = read_hello_within(&mut server, Duration::from_millis(100))
            .await
            .unwrap_err();
        assert!(matches!(err, HandshakeError::Timeout), "{err}");
    }

    #[tokio::test]
    async fn an_eof_before_a_full_prelude_is_an_io_error() {
        let (client, server) = tokio::io::duplex(64);
        drop(client); // immediate EOF
        let mut server = server;
        let err = read_hello_within(&mut server, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(matches!(err, HandshakeError::Io(_)), "{err}");
    }
}
