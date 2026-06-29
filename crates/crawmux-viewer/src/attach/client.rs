//! The async `VIEWER_HOST` socket transport to a Session Host (spec §9.3): the
//! `Hello` handshake, the `Attach` request, and length-delimited framing of
//! [`ViewerToHost`]/[`HostToViewer`].
//!
//! Only the wire. The pure [`AttachState`](super::state::AttachState) reconstructs
//! the grid from the [`HostToViewer`] frames `recv` yields and decides what the app
//! sends (`Input`/`Resize`/`RequestSnapshot`/`Detach`); the app event loop (M5 5b-6)
//! pumps the two together, after re-validating the endpoint path with
//! [`validate_attach_endpoint`](super::path::validate_attach_endpoint) (§13 SEC-r7).

#![cfg(unix)]

use std::io;
use std::path::Path;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::time::timeout;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited};
use crawmux_proto::hello::{Hello, HelloAck};
use crawmux_proto::{ChannelId, CodecId};

/// A `VIEWER_HOST` transport error.
#[derive(Debug, thiserror::Error)]
pub enum AttachError {
    /// Socket I/O failed, or the connection closed mid-handshake.
    #[error("host transport: {0}")]
    Transport(#[from] io::Error),
    /// A frame could not be encoded/decoded (codec mismatch / malformed peer).
    #[error("host protocol: {0}")]
    Protocol(String),
    /// The host rejected the `Hello` (unsupported channel/codec/version).
    #[error("host rejected the handshake: {0}")]
    Rejected(String),
}

/// Encode a `ViewerToHost` and preflight the frame cap: an over-cap frame is a
/// local `Protocol` fault (never a `Transport` error from the codec). Shared by the
/// initial `Attach` (in `connect`) and every steady-state `send`.
fn encode_capped(msg: &ViewerToHost, codec: CodecId, cap: usize) -> Result<Bytes, AttachError> {
    let body = encode_body(msg, codec)
        .map_err(|e| AttachError::Protocol(format!("encode {msg:?}: {e}")))?;
    if body.len() > cap {
        return Err(AttachError::Protocol(format!(
            "ViewerToHost frame {} bytes exceeds the {cap}-byte cap",
            body.len()
        )));
    }
    Ok(Bytes::from(body))
}

/// The role + advisory size to request in the `Attach` (§9.3/§6.4). `steal` takes
/// control from the current controller; `viewer_cols`/`viewer_rows` are purely
/// advisory (they never resize the grid — a granted controller sends an explicit
/// `Resize`).
#[derive(Debug, Clone, Copy)]
pub struct AttachRequest {
    pub role: Role,
    pub steal: bool,
    pub viewer_cols: u16,
    pub viewer_rows: u16,
}

/// A connected `VIEWER_HOST` channel to a Session Host (post-`Attach`).
#[derive(Debug)]
pub struct AttachClient {
    framed: Framed<UnixStream, LengthDelimitedCodec>,
    codec: CodecId,
}

impl AttachClient {
    /// Connect to the instance's `<id>.sock`, perform the `VIEWER_HOST` `Hello`
    /// handshake (§9.3), and send the `Attach` request as the first frame. The first
    /// `recv()` then yields the host's `Attached` (and the initial `Snapshot`).
    ///
    /// `socket` MUST be the path returned by [`validate_attach_endpoint`] (§13). The
    /// `max_frame` cap is the grid-derived `VIEWER_HOST` frame budget (a full
    /// snapshot must fit) — the caller passes `config.derived_max_frame_bytes()`.
    ///
    /// [`validate_attach_endpoint`]: super::path::validate_attach_endpoint
    pub async fn connect(
        socket: &Path,
        codec: CodecId,
        hello_deadline: Duration,
        max_frame: usize,
        attach: AttachRequest,
    ) -> Result<Self, AttachError> {
        let stream = UnixStream::connect(socket).await?;
        let mut framed = Self::handshake(stream, codec, hello_deadline, max_frame).await?;
        // The first VIEWER_HOST frame after the handshake MUST be the Attach (§9.3).
        let req = ViewerToHost::Attach {
            role: attach.role,
            steal: attach.steal,
            viewer_cols: attach.viewer_cols,
            viewer_rows: attach.viewer_rows,
        };
        let frame = encode_capped(&req, codec, framed.codec().max_frame_length())?;
        framed.send(frame).await?;
        Ok(Self { framed, codec })
    }

    async fn handshake(
        mut stream: UnixStream,
        codec: CodecId,
        hello_deadline: Duration,
        max_frame: usize,
    ) -> Result<Framed<UnixStream, LengthDelimitedCodec>, AttachError> {
        stream
            .write_all(&Hello::new(ChannelId::ViewerHost, codec).encode())
            .await?;
        let mut framed = Framed::new(stream, length_delimited(max_frame));
        let frame = match timeout(hello_deadline, framed.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            Ok(Some(Err(e))) => return Err(AttachError::Transport(e)),
            Ok(None) => {
                return Err(AttachError::Transport(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "host closed the connection before the HelloAck",
                )))
            }
            Err(_elapsed) => {
                return Err(AttachError::Transport(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out awaiting the host HelloAck",
                )))
            }
        };
        let ack = HelloAck::decode(&frame)
            .map_err(|e| AttachError::Protocol(format!("malformed HelloAck: {e}")))?;
        if !ack.ok {
            return Err(AttachError::Rejected(format!(
                "{:?}{}",
                ack.error_code,
                ack.message.map(|m| format!(" ({m})")).unwrap_or_default()
            )));
        }
        Ok(framed)
    }

    /// The negotiated body codec.
    #[must_use]
    pub fn codec(&self) -> CodecId {
        self.codec
    }

    /// Encode + write one `ViewerToHost` request (`Input`/`Resize`/`RequestSnapshot`/
    /// `Detach`/`RequestNewWindow`). Over-cap frames are a local `Protocol` fault.
    ///
    /// **Not cancel-safe** (like the dashboard `CoordClient::send`): a dropped `send`
    /// may already have buffered the frame; the event loop drives it to completion
    /// outside any cancelling `select!`.
    pub async fn send(&mut self, msg: &ViewerToHost) -> Result<(), AttachError> {
        let frame = encode_capped(msg, self.codec, self.framed.codec().max_frame_length())?;
        self.framed.send(frame).await?;
        Ok(())
    }

    /// Read + decode the next `HostToViewer` frame. `Ok(None)` is a **clean EOF** —
    /// the host unlinked its socket and exited (finalize, §11.4), so the viewer
    /// returns to the dashboard / exits.
    pub async fn recv(&mut self) -> Result<Option<HostToViewer>, AttachError> {
        match self.framed.next().await {
            Some(Ok(bytes)) => {
                let msg = decode_body(&bytes, self.codec)
                    .map_err(|e| AttachError::Protocol(format!("decode HostToViewer: {e}")))?;
                Ok(Some(msg))
            }
            Some(Err(e)) => Err(AttachError::Transport(e)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
    use crawmux_core::screen::ScreenSnapshot;
    use crawmux_proto::hello::{respond_to_hello, PeerRole};
    use tokio::io::AsyncReadExt;
    use tokio::net::UnixListener;

    const MAX_FRAME: usize = 1024 * 1024;

    fn snapshot() -> ScreenSnapshot {
        ScreenSnapshot {
            cols: 2,
            rows: 1,
            cells: vec![Cell::blank(), Cell::blank()],
            cursor: Cursor {
                row: 0,
                col: 0,
                shape: CursorShape::Block,
                visible: true,
            },
            default_fg: Rgb::new(0, 0, 0),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(0, 0, 0),
            title: None,
            seq: 1,
        }
    }

    /// A minimal fake Session Host: handshake on VIEWER_HOST, expect the Attach,
    /// reply `Attached` (granting the requested role) then an initial `Snapshot`.
    async fn fake_host(listener: UnixListener) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
        stream.read_exact(&mut prelude).await.unwrap();
        let hello = Hello::decode(&prelude).unwrap();
        let ack = respond_to_hello(
            &hello,
            PeerRole::Host,
            0,
            None,
            &[ChannelId::ViewerHost],
            &[CodecId::Postcard, CodecId::JsonDebug],
        );
        let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
        framed
            .send(Bytes::from(ack.encode().unwrap()))
            .await
            .unwrap();

        // The first frame from the viewer must be the Attach.
        let bytes = framed.next().await.unwrap().unwrap();
        let req: ViewerToHost = decode_body(&bytes, hello.codec).unwrap();
        let granted = match req {
            ViewerToHost::Attach { role, .. } => role,
            other => panic!("expected Attach, got {other:?}"),
        };
        for reply in [
            HostToViewer::Attached {
                granted_role: granted,
                reason: None,
                cols: 2,
                rows: 1,
                seq: 0,
            },
            HostToViewer::Snapshot(snapshot()),
        ] {
            let body = encode_body(&reply, hello.codec).unwrap();
            framed.send(Bytes::from(body)).await.unwrap();
        }
        // Keep the connection until the viewer hangs up.
        while framed.next().await.transpose().ok().flatten().is_some() {}
    }

    #[tokio::test]
    async fn handshake_attach_then_receive_attached_and_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(fake_host(listener));

        let mut client = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            AttachRequest {
                role: Role::Controller,
                steal: false,
                viewer_cols: 80,
                viewer_rows: 24,
            },
        )
        .await
        .unwrap();
        assert_eq!(client.codec(), CodecId::Postcard);

        match client.recv().await.unwrap().unwrap() {
            HostToViewer::Attached { granted_role, .. } => {
                assert_eq!(granted_role, Role::Controller);
            }
            other => panic!("expected Attached, got {other:?}"),
        }
        match client.recv().await.unwrap().unwrap() {
            HostToViewer::Snapshot(s) => assert_eq!((s.cols, s.rows), (2, 1)),
            other => panic!("expected Snapshot, got {other:?}"),
        }

        // A controller Resize is accepted by the framing.
        client
            .send(&ViewerToHost::Resize {
                cols: 100,
                rows: 40,
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_rejected_handshake_is_typed_not_a_hang() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            // Offer no channels → rejected.
            let ack = respond_to_hello(&hello, PeerRole::Host, 0, None, &[], &[]);
            let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
        });
        let err = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            AttachRequest {
                role: Role::Observer,
                steal: false,
                viewer_cols: 80,
                viewer_rows: 24,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AttachError::Rejected(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn recv_returns_clean_eof_when_the_host_finalizes() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Host,
                0,
                None,
                &[ChannelId::ViewerHost],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
            // Read the Attach, then drop (host finalized + unlinked).
            let _ = framed.next().await;
        });
        let mut client = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            AttachRequest {
                role: Role::Observer,
                steal: false,
                viewer_cols: 80,
                viewer_rows: 24,
            },
        )
        .await
        .unwrap();
        assert!(
            client.recv().await.unwrap().is_none(),
            "finalize → clean EOF"
        );
    }

    fn observer_req() -> AttachRequest {
        AttachRequest {
            role: Role::Observer,
            steal: false,
            viewer_cols: 80,
            viewer_rows: 24,
        }
    }

    #[tokio::test]
    async fn connect_times_out_against_a_silent_host() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            let _ = stream.read_exact(&mut prelude).await;
            futures::future::pending::<()>().await; // never answer the Hello
        });
        let err = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_millis(150),
            MAX_FRAME,
            observer_req(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, AttachError::Transport(e) if e.kind() == io::ErrorKind::TimedOut),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn connect_fails_on_eof_before_the_helloack() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            let _ = stream.read_exact(&mut prelude).await;
            // Drop before sending the HelloAck.
        });
        let err = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            observer_req(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, AttachError::Transport(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn recv_surfaces_a_malformed_frame_as_protocol() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Host,
                0,
                None,
                &[ChannelId::ViewerHost],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
            let _ = framed.next().await; // the Attach
                                         // A bogus body that no HostToViewer variant decodes.
            framed.send(Bytes::from(vec![0xFFu8; 8])).await.unwrap();
            futures::future::pending::<()>().await;
        });
        let mut client = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            observer_req(),
        )
        .await
        .unwrap();
        let err = client.recv().await.unwrap_err();
        assert!(matches!(err, AttachError::Protocol(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn send_rejects_an_over_cap_frame_as_protocol() {
        use crawmux_core::input::InputEvent;
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("i.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(fake_host(listener));
        let mut client = AttachClient::connect(
            &sock,
            CodecId::Postcard,
            Duration::from_secs(2),
            MAX_FRAME,
            observer_req(),
        )
        .await
        .unwrap();
        // A paste chunk larger than the frame cap → local Protocol fault, never wired.
        let oversize = ViewerToHost::Input {
            event: InputEvent::PasteChunk {
                text: "a".repeat(MAX_FRAME + 1),
            },
        };
        let err = client.send(&oversize).await.unwrap_err();
        assert!(matches!(err, AttachError::Protocol(_)), "got {err:?}");
    }
}
