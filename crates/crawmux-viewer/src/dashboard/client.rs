//! The async `VIEWER_COORD` socket transport to the Coordinator (spec §9.2): the
//! `Hello` handshake + length-delimited framing of [`ViewerToCoord`]/[`CoordToViewer`].
//!
//! This is *only* the wire. The pure [`DashboardModel`](super::state::DashboardModel)
//! decides what to send (the request builders) and folds what arrives ([`apply`]),
//! so the protocol logic stays socket-free + unit-testable; the app event loop
//! (M5 5b-6) pumps [`CoordClient::recv`] into `apply` and writes the builder output
//! via [`CoordClient::send`].
//!
//! [`apply`]: super::state::DashboardModel::apply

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

use crawmux_core::wire::viewer_coord::{CoordToViewer, ViewerToCoord};
use crawmux_proto::codec::{decode_body, encode_body, length_delimited, COORD_MAX_FRAME};
use crawmux_proto::hello::{Hello, HelloAck};
use crawmux_proto::{ChannelId, CodecId};

/// A `VIEWER_COORD` transport error.
#[derive(Debug, thiserror::Error)]
pub enum CoordError {
    /// Socket I/O failed (connect/read/write), or the connection closed mid-handshake.
    #[error("coordinator transport: {0}")]
    Transport(#[from] io::Error),
    /// A frame could not be encoded/decoded (codec mismatch / malformed peer).
    #[error("coordinator protocol: {0}")]
    Protocol(String),
    /// The Coordinator rejected the `Hello` (unsupported channel/codec/version) —
    /// carries its typed reason so the failure is actionable, never a hang (§9).
    #[error("coordinator rejected the handshake: {0}")]
    Rejected(String),
}

/// A connected `VIEWER_COORD` channel to the Coordinator.
#[derive(Debug)]
pub struct CoordClient {
    framed: Framed<UnixStream, LengthDelimitedCodec>,
    /// The negotiated body codec (the one this client requested; the Coordinator
    /// accepts both, §9).
    codec: CodecId,
}

impl CoordClient {
    /// Connect to the Coordinator's `coord.sock` and perform the `VIEWER_COORD`
    /// `Hello` handshake (§9.2): write the fixed prelude, read the framed `HelloAck`
    /// under `hello_deadline`, and fail (never hang) if the Coordinator rejected the
    /// channel/codec/version. `codec` is the body codec this client will use.
    pub async fn connect(
        coord_sock: &Path,
        codec: CodecId,
        hello_deadline: Duration,
    ) -> Result<Self, CoordError> {
        let stream = UnixStream::connect(coord_sock).await?;
        let framed = Self::handshake(stream, codec, hello_deadline).await?;
        Ok(Self { framed, codec })
    }

    async fn handshake(
        mut stream: UnixStream,
        codec: CodecId,
        hello_deadline: Duration,
    ) -> Result<Framed<UnixStream, LengthDelimitedCodec>, CoordError> {
        stream
            .write_all(&Hello::new(ChannelId::ViewerCoord, codec).encode())
            .await?;
        let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
        let frame = match timeout(hello_deadline, framed.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            Ok(Some(Err(e))) => return Err(CoordError::Transport(e)),
            Ok(None) => {
                return Err(CoordError::Transport(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "coordinator closed the connection before the HelloAck",
                )))
            }
            Err(_elapsed) => {
                return Err(CoordError::Transport(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out awaiting the coordinator HelloAck",
                )))
            }
        };
        let ack = HelloAck::decode(&frame)
            .map_err(|e| CoordError::Protocol(format!("malformed HelloAck: {e}")))?;
        if !ack.ok {
            return Err(CoordError::Rejected(format!(
                "{:?}{}",
                ack.error_code,
                ack.message.map(|m| format!(" ({m})")).unwrap_or_default()
            )));
        }
        Ok(framed)
    }

    /// The negotiated body codec for this connection.
    #[must_use]
    pub fn codec(&self) -> CodecId {
        self.codec
    }

    /// Encode + write one `ViewerToCoord` request frame.
    ///
    /// **Not cancel-safe** (unlike [`recv`](Self::recv)): a `send` future dropped
    /// mid-flight (e.g. a losing `select!` branch) may already have buffered the
    /// frame, which a later flush can still transmit. The event loop therefore drives
    /// `send` to completion outside any cancelling `select!`, and must not blindly
    /// re-issue a cancelled `send` without dedup.
    pub async fn send(&mut self, msg: &ViewerToCoord) -> Result<(), CoordError> {
        let body = encode_body(msg, self.codec)
            .map_err(|e| CoordError::Protocol(format!("encode ViewerToCoord: {e}")))?;
        // Preflight the frame cap so an over-cap request is a local `Protocol` fault
        // (an oversized edit value), not a `Transport` error from the codec — matching
        // the host's coord_client pattern.
        let cap = self.framed.codec().max_frame_length();
        if body.len() > cap {
            return Err(CoordError::Protocol(format!(
                "ViewerToCoord frame {} bytes exceeds the {cap}-byte cap",
                body.len()
            )));
        }
        self.framed.send(Bytes::from(body)).await?;
        Ok(())
    }

    /// Read + decode the next `CoordToViewer` frame. `Ok(None)` is a **clean EOF**
    /// (the Coordinator closed the connection — e.g. it shut down).
    pub async fn recv(&mut self) -> Result<Option<CoordToViewer>, CoordError> {
        match self.framed.next().await {
            Some(Ok(bytes)) => {
                let msg = decode_body(&bytes, self.codec)
                    .map_err(|e| CoordError::Protocol(format!("decode CoordToViewer: {e}")))?;
                Ok(Some(msg))
            }
            Some(Err(e)) => Err(CoordError::Transport(e)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{Liveness, Status};
    use crawmux_core::wire::viewer_coord::InstanceInfo;
    use crawmux_core::wire::{AttachEndpoint, HostId};
    use crawmux_proto::hello::{respond_to_hello, PeerRole};
    use tokio::io::AsyncReadExt;
    use tokio::net::UnixListener;

    fn info(id: &str) -> InstanceInfo {
        InstanceInfo {
            host_id: HostId::parse("00000000-0000-0000-0000-000000000000").unwrap(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).unwrap(),
            name: "build".into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/p".into(),
            status: Status::Working,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1,
            started_at: 1,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/i.sock".into()),
        }
    }

    /// A minimal fake Coordinator: accept one connection, do the `VIEWER_COORD`
    /// handshake, then answer a `Subscribe` with a `Dashboard` and any mutating
    /// request with a success `Ack`.
    async fn fake_coordinator(listener: UnixListener) {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = stream;
        // Read the 11-byte Hello prelude.
        let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
        stream.read_exact(&mut prelude).await.unwrap();
        let hello = Hello::decode(&prelude).unwrap();
        let ack = respond_to_hello(
            &hello,
            PeerRole::Coordinator,
            0,
            Some(1),
            &[ChannelId::ViewerCoord],
            &[CodecId::Postcard, CodecId::JsonDebug],
        );
        let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
        framed
            .send(Bytes::from(ack.encode().unwrap()))
            .await
            .unwrap();

        // Service requests until the client hangs up.
        while let Some(Ok(bytes)) = framed.next().await {
            let req: ViewerToCoord = decode_body(&bytes, hello.codec).unwrap();
            let reply = match req {
                ViewerToCoord::Subscribe | ViewerToCoord::Query => Some(CoordToViewer::Dashboard {
                    instances: vec![info("AAAAAAAA"), info("BBBBBBBB")],
                }),
                ViewerToCoord::SetName { req_id, .. }
                | ViewerToCoord::Kill { req_id, .. }
                | ViewerToCoord::Dismiss { req_id, .. } => Some(CoordToViewer::Ack {
                    req_id,
                    ok: true,
                    message: None,
                }),
                _ => None,
            };
            if let Some(reply) = reply {
                let body = encode_body(&reply, hello.codec).unwrap();
                framed.send(Bytes::from(body)).await.unwrap();
            }
        }
    }

    /// Drive the full happy path under a given codec, so a regression that
    /// hardcodes one codec in send/recv is caught (the fake answers in the
    /// negotiated codec).
    async fn round_trip(codec: CodecId) {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let server = tokio::spawn(fake_coordinator(listener));

        let mut client = CoordClient::connect(&sock, codec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(client.codec(), codec);

        // Subscribe → one Dashboard snapshot.
        client.send(&ViewerToCoord::Subscribe).await.unwrap();
        match client.recv().await.unwrap().unwrap() {
            CoordToViewer::Dashboard { instances } => assert_eq!(instances.len(), 2),
            other => panic!("expected Dashboard, got {other:?}"),
        }

        // A mutating edit → a correlated Ack.
        let req = ViewerToCoord::SetName {
            req_id: crawmux_core::wire::ReqId(7),
            host_id: HostId::parse("00000000-0000-0000-0000-000000000000").unwrap(),
            instance_id: InstanceId::parse("AAAAAAAA").unwrap(),
            name: "renamed".into(),
        };
        client.send(&req).await.unwrap();
        match client.recv().await.unwrap().unwrap() {
            CoordToViewer::Ack { req_id, ok, .. } => {
                assert_eq!(req_id, crawmux_core::wire::ReqId(7));
                assert!(ok);
            }
            other => panic!("expected Ack, got {other:?}"),
        }

        // Unsubscribe is a no-reply request the fake ignores; then drop the client to
        // end the server loop. (The clean-EOF recv() path has its own test.)
        client.send(&ViewerToCoord::Unsubscribe).await.unwrap();
        drop(client);
        let _ = server.await;
    }

    #[tokio::test]
    async fn round_trip_postcard() {
        round_trip(CodecId::Postcard).await;
    }

    #[tokio::test]
    async fn round_trip_jsondebug() {
        round_trip(CodecId::JsonDebug).await;
    }

    #[tokio::test]
    async fn recv_returns_clean_eof_when_the_coordinator_hangs_up() {
        // Handshake, then the coordinator drops without sending more → recv() = Ok(None).
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Coordinator,
                0,
                Some(0),
                &[ChannelId::ViewerCoord],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
            // Drop immediately after the HelloAck.
        });
        let mut client = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(
            client.recv().await.unwrap().is_none(),
            "EOF must be Ok(None)"
        );
    }

    #[tokio::test]
    async fn recv_surfaces_a_malformed_frame_as_protocol() {
        // Handshake OK, then the coordinator sends a frame that is not a valid
        // CoordToViewer body → recv() = Protocol (not Transport).
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            let ack = respond_to_hello(
                &hello,
                PeerRole::Coordinator,
                0,
                Some(0),
                &[ChannelId::ViewerCoord],
                &[CodecId::Postcard, CodecId::JsonDebug],
            );
            let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
            // A bogus body that no CoordToViewer variant decodes.
            framed.send(Bytes::from(vec![0xFFu8; 8])).await.unwrap();
            // Keep the connection open so the client decodes the bogus frame.
            futures::future::pending::<()>().await;
        });
        let mut client = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
            .await
            .unwrap();
        let err = client.recv().await.unwrap_err();
        assert!(matches!(err, CoordError::Protocol(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn connect_fails_on_eof_before_the_helloack() {
        // The coordinator accepts + reads the prelude, then drops without a HelloAck.
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            let _ = stream.read_exact(&mut prelude).await;
            // Drop → EOF before any HelloAck frame.
        });
        let err = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CoordError::Transport(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn connect_times_out_against_a_silent_coordinator() {
        // The coordinator accepts but never answers the Hello → the deadline fires.
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            let _ = stream.read_exact(&mut prelude).await;
            // Never send a HelloAck; hold the connection open.
            futures::future::pending::<()>().await;
        });
        let err = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_millis(150))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CoordError::Transport(e) if e.kind() == io::ErrorKind::TimedOut),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn send_rejects_an_over_cap_frame_as_protocol() {
        // A request whose encoded body exceeds the frame cap is a local Protocol
        // fault (caught by the preflight), never a Transport error — and the frame
        // is never written. (Connect to a handshaking fake; send() rejects before
        // it would reach the wire.)
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(fake_coordinator(listener));
        let mut client = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
            .await
            .unwrap();

        let oversize = ViewerToCoord::SetName {
            req_id: crawmux_core::wire::ReqId(1),
            host_id: HostId::parse("00000000-0000-0000-0000-000000000000").unwrap(),
            instance_id: InstanceId::parse("AAAAAAAA").unwrap(),
            name: "a".repeat(COORD_MAX_FRAME + 1),
        };
        let err = client.send(&oversize).await.unwrap_err();
        assert!(matches!(err, CoordError::Protocol(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn a_rejected_handshake_fails_fast_not_hangs() {
        // A fake Coordinator that rejects the channel (replies !ok) must surface a
        // typed Rejected error rather than hang.
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut prelude = [0u8; crawmux_proto::hello::PRELUDE_LEN];
            stream.read_exact(&mut prelude).await.unwrap();
            let hello = Hello::decode(&prelude).unwrap();
            // Offer NO channels → respond_to_hello rejects with UnsupportedChannel.
            let ack = respond_to_hello(&hello, PeerRole::Coordinator, 0, Some(0), &[], &[]);
            assert!(!ack.ok);
            let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
            framed
                .send(Bytes::from(ack.encode().unwrap()))
                .await
                .unwrap();
        });

        let err = CoordClient::connect(&sock, CodecId::Postcard, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(err, CoordError::Rejected(_)), "got {err:?}");
    }
}
