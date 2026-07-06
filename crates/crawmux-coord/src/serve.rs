//! The Coordinator's single accept loop on `coord.sock`, demultiplexed by the
//! `Hello.channel` (spec §5.2 / §9).
//!
//! Per connection, **before any framing** (§13): the peer-credential gate
//! ([`reject_foreign_peer`]) refuses a different-uid peer; then the `Hello` prelude is
//! read under the `hello_deadline` (`read_hello_within`) so a peer that connects but
//! never speaks is dropped, not held open. A valid `Hello` is answered with the
//! always-postcard `HelloAck` (accept or a typed rejection), and an accepted
//! connection is routed by channel to the host or viewer handler.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::SinkExt;
use tokio::net::{UnixListener, UnixStream};
use tokio_util::bytes::Bytes;
use tokio_util::codec::Framed;

use crawmux_proto::codec::{length_delimited, COORD_MAX_FRAME};
use crawmux_proto::handshake::{read_hello_within, reject_foreign_peer, HandshakeError};
use crawmux_proto::hello::{respond_to_hello, HelloError, PeerRole};
use crawmux_proto::{ChannelId, CodecId};

use crate::context::{CoordContext, ACCEPTED_CODECS, COORD_CHANNELS};
use crate::handlers::{self, CoordFramed};

/// Backoff after an accept error, so a persistent failure (e.g. fd exhaustion /
/// EMFILE) cannot busy-spin the loop or flood the log.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// An accepted connection, tagged by the channel it opened and carrying the **body
/// codec negotiated at `Hello`** — the handler decodes/encodes its post-`HelloAck`
/// frames with this (§9: the accepted codec takes effect for subsequent frames). The
/// Coordinator accepts both postcard and json-debug, so this is not always postcard.
pub enum Routed {
    /// A `HOST_COORD` control connection (a Session Host).
    Host { framed: CoordFramed, codec: CodecId },
    /// A `VIEWER_COORD` dashboard connection (a viewer).
    Viewer { framed: CoordFramed, codec: CodecId },
}

/// The result of the per-connection `Hello`/`HelloAck` handshake.
pub enum HandshakeOutcome {
    /// Accepted: the framed connection, routed by channel.
    Routed(Routed),
    /// A typed rejection was sent in the `HelloAck` (bad version / unserved channel /
    /// unaccepted codec). The connection is closed.
    Rejected(HelloError),
    /// No usable `HelloAck` could be exchanged (deadline elapsed, i/o error, or a
    /// malformed prelude) — the connection is dropped (§9).
    Failed(HandshakeError),
}

/// Read the `Hello`, send the `HelloAck`, and — on accept — return the framed
/// connection tagged by channel. The §13 peer-credential gate is applied by the
/// caller (the accept loop) **before** this, so no protocol state is allocated for a
/// foreign peer.
pub async fn handshake(mut stream: UnixStream, ctx: &CoordContext) -> HandshakeOutcome {
    // 1) The Hello prelude under the deadline — a silent peer is dropped, not held.
    let hello = match read_hello_within(&mut stream, ctx.config().hello_deadline()).await {
        Ok(h) => h,
        Err(e) => return HandshakeOutcome::Failed(e),
    };

    // 2) Validate against our identity (§9): the Coordinator's role, pid, live-instance
    //    count, the channels it serves, and the codecs it accepts.
    let ack = respond_to_hello(
        &hello,
        PeerRole::Coordinator,
        ctx.pid(),
        Some(ctx.live_instance_count()),
        COORD_CHANNELS,
        ACCEPTED_CODECS,
    );

    // 3) Switch to length-delimited framing and send the (always-postcard) HelloAck as
    //    the first frame — even a rejection, so the peer learns *why* (§9).
    let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));
    let ack_bytes = match ack.encode() {
        Ok(b) => b,
        // Encoding a tiny fixed HelloAck cannot realistically fail; surface it as an
        // i/o-class handshake failure rather than panicking the accept task.
        Err(e) => {
            return HandshakeOutcome::Failed(HandshakeError::Io(std::io::Error::other(format!(
                "HelloAck encode failed: {e}"
            ))))
        }
    };
    if let Err(e) = framed.send(Bytes::from(ack_bytes)).await {
        return HandshakeOutcome::Failed(HandshakeError::Io(e));
    }

    // 4) Route (or report the rejection).
    if !ack.ok {
        return HandshakeOutcome::Rejected(
            ack.error_code
                .expect("a rejected HelloAck always carries an error_code"),
        );
    }
    let codec = hello.codec;
    match hello.channel {
        ChannelId::HostCoord => HandshakeOutcome::Routed(Routed::Host { framed, codec }),
        ChannelId::ViewerCoord => HandshakeOutcome::Routed(Routed::Viewer { framed, codec }),
        // Unreachable for an accepted Hello: `respond_to_hello` rejects every channel
        // not in COORD_CHANNELS, so `ack.ok` implies HostCoord|ViewerCoord. Treat a
        // surprise as a rejection rather than mis-routing.
        other => {
            tracing::error!(
                channel = ?other,
                "accepted a Hello on an unserved channel — handshake invariant violated"
            );
            HandshakeOutcome::Rejected(HelloError::UnsupportedChannel)
        }
    }
}

/// Drive one accepted connection through the handshake and into its channel handler.
/// (The in-flight-connection accounting that feeds the idle watchdog is taken
/// **synchronously in the accept loop** before this task is spawned — see
/// [`serve_accept_loop`] — so an already-accepted connection is never observed as idle.)
async fn serve_connection(stream: UnixStream, ctx: &CoordContext) {
    match handshake(stream, ctx).await {
        HandshakeOutcome::Routed(Routed::Host { framed, codec }) => {
            handlers::run_host(framed, codec, ctx).await
        }
        HandshakeOutcome::Routed(Routed::Viewer { framed, codec }) => {
            handlers::run_viewer(framed, codec, ctx).await
        }
        HandshakeOutcome::Rejected(err) => {
            tracing::info!(error = ?err, "Coordinator rejected a Hello")
        }
        HandshakeOutcome::Failed(err) => {
            tracing::debug!(error = %err, "Coordinator handshake failed before HelloAck")
        }
    }
}

/// The single accept loop (§5.2). Each accepted connection is peer-cred-gated (§13)
/// **before** being handed to a per-connection task; the loop runs until `shutdown`
/// resolves (e.g. SIGTERM, or the M4-line-75 idle-shutdown). A foreign peer or a
/// transient accept error is logged and skipped — neither tears down the loop.
pub async fn serve_accept_loop<S>(listener: UnixListener, ctx: Arc<CoordContext>, shutdown: S)
where
    S: Future<Output = ()>,
{
    // The §13 SEC-2 peer-cred check is the production gate; `serve_accept_loop_with_gate`
    // takes it as a seam so a test can inject a rejecting gate and prove THIS loop enforces
    // it (drops the peer before any protocol state) — a same-uid unit test can never make
    // `reject_foreign_peer` itself fail. The real cross-uid rejection against a second OS
    // uid is the dedicated §13/§18 gate (`crawmux-proto/tests/cross_uid_gate.rs`).
    serve_accept_loop_with_gate(listener, ctx, shutdown, reject_foreign_peer).await
}

/// [`serve_accept_loop`] with the peer-cred gate abstracted as `gate` — it runs
/// synchronously at accept, **before** any protocol state is allocated; a gate error drops
/// the connection (no per-connection task spawned).
async fn serve_accept_loop_with_gate<S, G>(
    listener: UnixListener,
    ctx: Arc<CoordContext>,
    shutdown: S,
    gate: G,
) where
    S: Future<Output = ()>,
    G: Fn(&UnixStream) -> std::io::Result<()>,
{
    tracing::info!(coord_pid = ctx.pid(), "Coordinator accept loop started");
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                tracing::info!(coord_pid = ctx.pid(), "Coordinator accept loop shutting down");
                break;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _addr)) => {
                    // §13 SEC-2: refuse a different-uid peer before allocating any
                    // protocol state.
                    if let Err(e) = gate(&stream) {
                        tracing::warn!(error = %e, "Coordinator rejected a foreign peer at accept");
                        continue;
                    }
                    // Account this connection for the idle watchdog (§5.3/§14)
                    // SYNCHRONOUSLY, before spawning its task — so `active_connections`
                    // rises before the loop returns to the `select!` and the watchdog can
                    // never observe an already-accepted connection as idle.
                    // AIDEV-TODO(M4 line 75/77): track these per-connection tasks in a
                    // JoinSet and drain them on shutdown — once the real Host/Viewer
                    // handlers do mutating work, an abrupt `exit` mid-request is unwanted.
                    let conn_ctx = Arc::clone(&ctx);
                    let guard = conn_ctx.connection_guard();
                    tokio::spawn(async move {
                        let _guard = guard; // decrements when the handler returns
                        serve_connection(stream, &conn_ctx).await
                    });
                }
                Err(e) => {
                    // A persistent accept error (e.g. EMFILE under fd exhaustion) must
                    // neither kill the loop nor busy-spin/flood the log; back off briefly
                    // and keep accepting. The backoff is short so shutdown stays prompt.
                    tracing::warn!(error = %e, "Coordinator accept error; backing off");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::config::Config;
    use crawmux_proto::hello::{Hello, HelloAck};
    use crawmux_proto::CodecId;
    use futures::StreamExt; // `.next()` on the framed client connection
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;

    fn test_ctx() -> Arc<CoordContext> {
        Arc::new(CoordContext::new(Config::default()))
    }

    /// The client half of a handshake: write the raw `Hello` prelude, then read the
    /// first length-delimited frame and decode it as a `HelloAck`.
    async fn client_handshake(mut client: UnixStream, hello: Hello) -> HelloAck {
        client.write_all(&hello.encode()).await.unwrap();
        let mut framed = Framed::new(client, length_delimited(COORD_MAX_FRAME));
        let frame = framed
            .next()
            .await
            .expect("a HelloAck frame")
            .expect("a readable HelloAck frame");
        HelloAck::decode(&frame).expect("decode HelloAck")
    }

    async fn run_handshake(hello: Hello) -> (HandshakeOutcome, HelloAck) {
        let (client, server) = UnixStream::pair().unwrap();
        let ctx = test_ctx();
        let server_fut = handshake(server, &ctx);
        let client_fut = client_handshake(client, hello);
        tokio::join!(server_fut, client_fut)
    }

    #[tokio::test]
    async fn a_host_coord_hello_is_routed_to_the_host_handler() {
        let hello = Hello::new(ChannelId::HostCoord, CodecId::Postcard);
        let (outcome, ack) = run_handshake(hello).await;
        assert!(matches!(
            outcome,
            HandshakeOutcome::Routed(Routed::Host {
                codec: CodecId::Postcard,
                ..
            })
        ));
        assert!(ack.ok && ack.error_code.is_none());
        assert_eq!(ack.peer_role, PeerRole::Coordinator);
        assert_eq!(ack.peer_pid, std::process::id());
        assert_eq!(ack.live_instance_count, Some(0));
    }

    #[tokio::test]
    async fn a_viewer_coord_hello_is_routed_to_the_viewer_handler() {
        let hello = Hello::new(ChannelId::ViewerCoord, CodecId::Postcard);
        let (outcome, ack) = run_handshake(hello).await;
        assert!(matches!(
            outcome,
            HandshakeOutcome::Routed(Routed::Viewer {
                codec: CodecId::Postcard,
                ..
            })
        ));
        assert!(ack.ok);
        assert_eq!(ack.peer_role, PeerRole::Coordinator);
    }

    #[tokio::test]
    async fn a_json_debug_viewer_is_accepted_with_its_codec_preserved() {
        // The Coordinator accepts both codecs (a --debug-protocol viewer interoperates),
        // and the negotiated codec must reach the handler seam so it decodes subsequent
        // frames as json-debug, not postcard (§9).
        let hello = Hello::new(ChannelId::ViewerCoord, CodecId::JsonDebug);
        let (outcome, ack) = run_handshake(hello).await;
        assert!(
            matches!(
                outcome,
                HandshakeOutcome::Routed(Routed::Viewer {
                    codec: CodecId::JsonDebug,
                    ..
                })
            ),
            "a json-debug Hello must route with CodecId::JsonDebug preserved"
        );
        assert!(ack.ok, "json-debug must be accepted on coord.sock");
    }

    #[tokio::test]
    async fn a_viewer_host_hello_on_coord_sock_is_a_typed_rejection() {
        // VIEWER_HOST belongs on an instance's <id>.sock, never coord.sock → rejected
        // with a typed actionable HelloAck, not an opaque close (§9).
        let hello = Hello::new(ChannelId::ViewerHost, CodecId::Postcard);
        let (outcome, ack) = run_handshake(hello).await;
        assert!(matches!(
            outcome,
            HandshakeOutcome::Rejected(HelloError::UnsupportedChannel)
        ));
        assert!(!ack.ok);
        assert_eq!(ack.error_code, Some(HelloError::UnsupportedChannel));
        assert_eq!(ack.peer_role, PeerRole::Coordinator);
        assert!(ack.message.is_some(), "the rejection must be actionable");
    }

    #[tokio::test]
    async fn a_version_mismatch_is_a_typed_rejection() {
        let hello = Hello {
            channel: ChannelId::HostCoord,
            proto_major: crawmux_proto::PROTO_MAJOR + 1,
            proto_minor: 0,
            codec: CodecId::Postcard,
        };
        let (outcome, ack) = run_handshake(hello).await;
        assert!(matches!(
            outcome,
            HandshakeOutcome::Rejected(HelloError::UnsupportedProtocol)
        ));
        assert!(!ack.ok);
        // The rejection surfaces the Coordinator's version + pid so the peer can act.
        assert_eq!(ack.peer_proto_major, crawmux_proto::PROTO_MAJOR);
        assert_eq!(ack.peer_pid, std::process::id());
    }

    #[tokio::test]
    async fn a_silent_peer_times_out_rather_than_hanging() {
        // A client that connects but never sends a Hello must be dropped at the
        // hello_deadline (§9), not held open. A zero-second deadline makes the test
        // fast while exercising the real `handshake` deadline path.
        let (_client, server) = UnixStream::pair().unwrap();
        let cfg = Config {
            hello_deadline_secs: 0,
            ..Config::default()
        };
        let ctx = Arc::new(CoordContext::new(cfg));
        let outcome = tokio::time::timeout(Duration::from_secs(2), handshake(server, &ctx))
            .await
            .expect("handshake must return, not hang");
        assert!(matches!(
            outcome,
            HandshakeOutcome::Failed(HandshakeError::Timeout)
        ));
        // `_client` stays open (silent) until dropped here, so the server side really
        // does time out rather than seeing an EOF.
    }

    #[tokio::test]
    async fn accept_loop_handshakes_a_real_connection_then_shuts_down() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let std_listener = crawmux_core::socket::safe_bind(&sock).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let ctx = test_ctx();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(serve_accept_loop(listener, ctx, async {
            let _ = rx.await;
        }));

        // Connect as a host and complete the handshake.
        let client = UnixStream::connect(&sock).await.unwrap();
        let hello = Hello::new(ChannelId::HostCoord, CodecId::Postcard);
        let ack = client_handshake(client, hello).await;
        assert!(ack.ok);
        assert_eq!(ack.peer_role, PeerRole::Coordinator);

        // Shut the loop down cleanly.
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("loop must stop on shutdown")
            .expect("loop task joined");
    }

    /// Like [`client_handshake`] but fallible: `None` if the peer was dropped (EOF) or the
    /// HelloAck never arrived within a short deadline — the observable signature of an
    /// accept-time gate rejection (no per-connection task, nothing written back).
    async fn try_client_handshake(mut client: UnixStream, hello: Hello) -> Option<HelloAck> {
        client.write_all(&hello.encode()).await.ok()?;
        let mut framed = Framed::new(client, length_delimited(COORD_MAX_FRAME));
        match tokio::time::timeout(Duration::from_secs(2), framed.next()).await {
            Ok(Some(Ok(frame))) => HelloAck::decode(&frame).ok(),
            _ => None,
        }
    }

    #[tokio::test]
    async fn a_gate_rejection_drops_the_peer_before_any_protocol_state_and_the_loop_continues() {
        // §13/§18 call-site wiring proof (mirrors `status_listener`'s gate-seam test): a
        // same-uid unit test can never make `reject_foreign_peer` itself fail, so inject a
        // gate that REJECTS the first connection and accepts the rest, and prove:
        //   (a) the gate is ENFORCED — a rejected peer gets NO HelloAck (catches the
        //       "gate deleted / Err ignored" regression, where the handshake WOULD complete);
        //   (b) the loop CONTINUES past a rejection — a later peer handshakes normally.
        // (The real cross-uid rejection against a second OS uid is the dedicated §13/§18
        // gate, `crawmux-proto/tests/cross_uid_gate.rs`.)
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let std_listener = crawmux_core::socket::safe_bind(&sock).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let reject_next = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&reject_next);
        let gate = move |_s: &UnixStream| {
            if flag.swap(false, Ordering::SeqCst) {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "test reject",
                ))
            } else {
                Ok(())
            }
        };

        let ctx = test_ctx();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(serve_accept_loop_with_gate(
            listener,
            ctx,
            async {
                let _ = rx.await;
            },
            gate,
        ));

        // (a) First connection is gate-rejected → dropped before any handshake.
        let c1 = UnixStream::connect(&sock).await.unwrap();
        let ack1 =
            try_client_handshake(c1, Hello::new(ChannelId::HostCoord, CodecId::Postcard)).await;
        assert!(
            ack1.is_none(),
            "a gate-rejected peer must receive NO HelloAck (the loop must drop it, not handshake it)"
        );

        // (b) The loop continues → a later same-uid peer handshakes.
        let c2 = UnixStream::connect(&sock).await.unwrap();
        let ack2 =
            try_client_handshake(c2, Hello::new(ChannelId::HostCoord, CodecId::Postcard)).await;
        assert!(
            ack2.is_some_and(|a| a.ok),
            "the loop must keep accepting peers after a rejection"
        );

        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("loop must stop on shutdown")
            .expect("loop task joined");
    }
}
