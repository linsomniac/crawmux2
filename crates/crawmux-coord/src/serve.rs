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
use tokio::sync::watch;
use tokio::task::JoinSet;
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

/// The bounded deadline for draining in-flight per-connection tasks on shutdown (§5.3). Once
/// the accept loop breaks, each connection task is signalled ([`watch`] flag → `true`) and
/// this loop waits for them to finish, but no longer than this — so shutdown stays PROMPT and
/// a wedged handler (blocked in a write to a stalled peer, past the §14 per-viewer write
/// deadline) cannot pin the daemon open. Bounding matters because a Coordinator must exit
/// quickly enough that a `crawmux serve --replace`/`--force` successor can bind `coord.sock`
/// (§5.4); the spec fixes no numeric drain budget, so this is a small internal constant.
/// (A cooperating host/viewer session observes the flag on its next `select!` poll and ends
/// well within this, so the deadline is only reached by a genuinely-wedged connection.)
///
/// COUPLING (§5.4): this delays flock release by up to `DRAIN_DEADLINE` — the draining
/// Coordinator only unlinks `coord.sock` + drops `coord.lock` AFTER the drain returns. A
/// non-force `serve --replace` successor waits `config.kill_grace()` for that release, so its
/// wait budget MUST include this deadline or it could `ElectionError::DrainTimeout` on an owner
/// that is legitimately still draining (`kill_grace_secs` is operator-settable and unvalidated,
/// e.g. `1`). [`crate::election::take_over`] therefore adds `DRAIN_DEADLINE` to its grace budget.
/// `pub(crate)` so that computation can reference the single source of truth.
pub(crate) const DRAIN_DEADLINE: Duration = Duration::from_secs(3);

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
async fn serve_connection(stream: UnixStream, ctx: &CoordContext, shutdown: watch::Receiver<bool>) {
    match handshake(stream, ctx).await {
        HandshakeOutcome::Routed(Routed::Host { framed, codec }) => {
            // The drain signal reaches the host session so a Coordinator-initiated close ends
            // WITHOUT host-gone reconciliation (the load-bearing invariant on
            // [`handlers::run_host`] / `apply_host_gone`).
            handlers::run_host(framed, codec, ctx, shutdown).await
        }
        HandshakeOutcome::Routed(Routed::Viewer { framed, codec }) => {
            handlers::run_viewer(framed, codec, ctx, shutdown).await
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
/// the connection (no per-connection task spawned). Drains in-flight connection tasks under the
/// production [`DRAIN_DEADLINE`] on shutdown.
///
/// AIDEV-NOTE(M4 line 75/77): the per-connection tasks are owned by a [`JoinSet`] and drained on
/// shutdown, NOT abandoned mid-request. Mechanism: the loop owns a `watch<bool>` shutdown flag;
/// each connection task holds a receiver and its host/viewer session `select!`s on it. On accept-
/// loop break the flag flips to `true`, so every session ends cooperatively — a HOST_COORD
/// session ends as [`crate::handlers`]'s `CoordinatorShutdown` (NOT host-gone, so a live host's
/// instances are NOT falsely reconciled to EXITED — §5.5/§15, the invariant on `apply_host_gone`).
/// The drain then joins the tasks under [`DRAIN_DEADLINE`]; a task still wedged past it (blocked in
/// a write to a stalled peer) is abandoned so shutdown stays prompt for a `--replace` successor
/// (§5.3/§5.4). The deadline bound itself is proved directly against [`drain_connections`].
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
    // The drain signal: `false` while serving, flipped `true` once on shutdown. Each connection
    // task holds a receiver (`select!`ed in its host/viewer session), so a Coordinator-initiated
    // close is OBSERVABLE to the task — the distinction that keeps a graceful drain from looking
    // like a mass host crash (the `apply_host_gone` invariant).
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    // In-flight connection tasks, owned so shutdown can drain (not abandon) them.
    let mut conns: JoinSet<()> = JoinSet::new();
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
                    let conn_ctx = Arc::clone(&ctx);
                    let guard = conn_ctx.connection_guard();
                    let conn_shutdown = shutdown_rx.clone();
                    conns.spawn(async move {
                        let _guard = guard; // decrements when the handler returns
                        serve_connection(stream, &conn_ctx, conn_shutdown).await
                    });
                    // Opportunistically reap already-finished tasks so the `JoinSet` tracks only
                    // still-in-flight connections over a long serve (it is unbounded like the
                    // pre-existing `tokio::spawn`; the reap just keeps its live-set tight).
                    while conns.try_join_next().is_some() {}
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
    drain_connections(&ctx, shutdown_tx, conns, DRAIN_DEADLINE).await;
}

/// Drain the in-flight per-connection tasks (§5.3): signal shutdown (flip the `watch` flag so
/// every host/viewer session ends cooperatively — a HOST_COORD session as `CoordinatorShutdown`,
/// NOT host-gone), then join them under `deadline`. A task still running past the deadline is
/// abandoned (the outstanding `JoinSet` is dropped) so shutdown stays prompt (§5.4). Logs COUNTS
/// only — never a session_id / token / tool name (§13).
async fn drain_connections(
    ctx: &CoordContext,
    shutdown_tx: watch::Sender<bool>,
    mut conns: JoinSet<()>,
    deadline: Duration,
) {
    let inflight = conns.len();
    // Flip the flag; a `send` "error" only means every receiver already dropped (all tasks
    // finished) — nothing left to drain, which the join below observes immediately.
    let _ = shutdown_tx.send(true);
    if inflight == 0 {
        return;
    }
    tracing::info!(
        coord_pid = ctx.pid(),
        inflight,
        "Coordinator draining in-flight connections"
    );
    let drained = tokio::time::timeout(deadline, async {
        // A joined task's own result is ignored; a panicking handler is isolated to its task and
        // does not fail the drain (the connection is ending regardless).
        while conns.join_next().await.is_some() {}
    })
    .await;
    match drained {
        Ok(()) => tracing::info!(coord_pid = ctx.pid(), "Coordinator drain complete"),
        Err(_elapsed) => {
            // `conns` is dropped here → the remaining tasks are aborted so shutdown proceeds.
            let stuck = conns.len();
            tracing::warn!(
                coord_pid = ctx.pid(),
                stuck,
                "Coordinator drain deadline reached; abandoning wedged connections"
            );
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

    // ---- §5.3 graceful per-connection drain (M4 line 75/77) ----

    use crawmux_core::status::Status;
    use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
    use crawmux_core::wire::{ArgvRepr, AttachEndpoint, HostId};
    use crawmux_proto::codec::{decode_body, encode_body};

    /// Bind a real `coord.sock` under a tempdir and return `(dir, sock_path, listener)`. The
    /// tempdir is returned so the caller keeps it alive for the socket's lifetime.
    fn bound_listener() -> (tempfile::TempDir, std::path::PathBuf, UnixListener) {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("coord.sock");
        let std_listener = crawmux_core::socket::safe_bind(&sock).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        (dir, sock, UnixListener::from_std(std_listener).unwrap())
    }

    /// Connect a HOST_COORD client, complete the handshake, and return the open framed
    /// connection (kept open so the drain has an in-flight session to act on).
    async fn connect_host(sock: &std::path::Path) -> CoordFramed {
        let mut client = UnixStream::connect(sock).await.unwrap();
        let hello = Hello::new(ChannelId::HostCoord, CodecId::Postcard);
        client.write_all(&hello.encode()).await.unwrap();
        let mut framed = Framed::new(client, length_delimited(COORD_MAX_FRAME));
        let ack = framed
            .next()
            .await
            .expect("ack frame")
            .expect("readable ack");
        assert!(HelloAck::decode(&ack).expect("decode ack").ok);
        framed
    }

    /// A minimal `Register` for `(host, iid)`.
    fn register_msg(host: HostId) -> HostToCoord {
        HostToCoord::Register {
            host_id: host,
            host_label: "laptop".into(),
            instance_id: crawmux_core::ids::InstanceId::parse("ABCDEFGH").unwrap(),
            name: "build".into(),
            description: "d".into(),
            host_pid: 4242,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 1,
            },
            cwd: "/home/u/proj".into(),
            started_at: 1_700_000_000_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
        }
    }

    /// Send a `HostToCoord` frame (client side).
    async fn send_host(framed: &mut CoordFramed, msg: &HostToCoord) {
        let bytes = encode_body(msg, CodecId::Postcard).unwrap();
        framed.send(Bytes::from(bytes)).await.unwrap();
    }

    /// Read the next `CoordToHost` reply (client side), bounded so a regression fails fast.
    async fn recv_host(framed: &mut CoordFramed) -> CoordToHost {
        let f = tokio::time::timeout(Duration::from_secs(5), framed.next())
            .await
            .expect("a reply within 5s")
            .expect("a reply frame")
            .expect("a readable frame");
        decode_body(&f, CodecId::Postcard).unwrap()
    }

    #[tokio::test]
    async fn coordinator_shutdown_does_not_reconcile_a_registered_hosts_instances_to_exited() {
        // THE INVARIANT (§5.5/§15): a Coordinator-initiated drain must NOT look like a host
        // crash. A Session Host keeps running headless across a Coordinator restart, so its
        // registered instance is still ALIVE — the drain closing its connection must leave the
        // record RUNNING, never reconcile it to EXITED (lingering). This test FAILS if the drain
        // path is ever made to apply host-gone (e.g. `CoordinatorShutdown` classified host-gone).
        let (_dir, sock, listener) = bound_listener();
        let ctx = test_ctx();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let ctx_loop = Arc::clone(&ctx);
        let loop_task = tokio::spawn(serve_accept_loop(listener, ctx_loop, async {
            let _ = rx.await;
        }));

        // A host connects and registers a running instance.
        let host = HostId::generate();
        let key = (
            host,
            crawmux_core::ids::InstanceId::parse("ABCDEFGH").unwrap(),
        );
        let mut c = connect_host(&sock).await;
        send_host(&mut c, &register_msg(host)).await;
        assert!(matches!(
            recv_host(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        // The registration is committed (the accept loop's task processed it).
        assert!(ctx.registry().lock().unwrap().is_registered(&key));

        // Coordinator shuts down while the host is still connected and its instance running.
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), loop_task)
            .await
            .expect("the accept loop + drain must finish")
            .expect("loop task joined");

        // The instance MUST still be RUNNING — a drain is not a host crash.
        let reg = ctx.registry().lock().unwrap();
        let rec = reg
            .get(&key)
            .expect("the instance record survives a Coordinator drain");
        assert_ne!(
            rec.status,
            Status::Exited,
            "a Coordinator-initiated drain must NOT reconcile a live host's instance to EXITED"
        );
    }

    #[tokio::test]
    async fn shutdown_waits_for_an_in_flight_connection_task_to_finish() {
        // The drain actually DRAINS: shutdown does not complete until the in-flight host session
        // has ended. We prove the ordering by observing that the host's connection reaches EOF
        // (the session ended) and the loop task then joins — both within the deadline.
        let (_dir, sock, listener) = bound_listener();
        let ctx = test_ctx();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(serve_accept_loop(listener, ctx, async {
            let _ = rx.await;
        }));

        let host = HostId::generate();
        let mut c = connect_host(&sock).await;
        send_host(&mut c, &register_msg(host)).await;
        assert!(matches!(
            recv_host(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));

        let started = std::time::Instant::now();
        tx.send(()).unwrap();

        // The drain SIGNALS the session to end cooperatively, the server drops its half, and the
        // client sees EOF (`next()` yields `None`) BEFORE the deadline would fire. Bounded by the
        // production `DRAIN_DEADLINE`: if the drain did not signal the session (only abandoned it
        // at the deadline), the socket would stay held until that deadline elapsed. Using the
        // constant itself (not a tight wall-clock guess) distinguishes cooperative-close from
        // deadline-close without flaking on a loaded runner.
        let eof = tokio::time::timeout(DRAIN_DEADLINE, c.next())
            .await
            .expect("the drained session closes our connection before the drain deadline");
        assert!(eof.is_none(), "the server side ended -> clean EOF");
        assert!(
            started.elapsed() < DRAIN_DEADLINE,
            "the drain ends the session cooperatively, not by waiting out the deadline"
        );

        // The loop task (which owns the drain) completes.
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("the drain must complete")
            .expect("loop task joined");
    }

    #[tokio::test]
    async fn the_drain_deadline_bounds_shutdown_when_a_connection_task_refuses_to_end() {
        // The deadline PATH: a task that NEVER ends (a stand-in for a connection wedged in a
        // write to a stalled peer, past the §14 per-viewer write deadline) must not pin the
        // daemon open — `drain_connections` abandons it once the deadline elapses and returns.
        // Driving `drain_connections` directly with a `pending()` task is the tightest proof:
        // it isolates the deadline bound from any cooperating-session behavior, and would HANG
        // (caught by the outer `timeout`) if the deadline were removed.
        let ctx = test_ctx();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut conns: JoinSet<()> = JoinSet::new();
        conns.spawn(async {
            // Ignores the shutdown flag entirely — the worst case for the drain.
            std::future::pending::<()>().await
        });
        // Hold a receiver so the flag has a live subscriber (mirrors a real in-flight task).
        let _held_rx = shutdown_rx;

        let started = std::time::Instant::now();
        // A 150ms deadline; the outer 2s timeout is the "did it hang?" guard.
        tokio::time::timeout(
            Duration::from_secs(2),
            drain_connections(&ctx, shutdown_tx, conns, Duration::from_millis(150)),
        )
        .await
        .expect("the drain must be BOUNDED by its deadline, not hang on a wedged task");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(150),
            "the drain waits up to the deadline before abandoning (waited {elapsed:?})"
        );
        // The outer `timeout(2s)` above is the "did not hang on the wedged task" guard — no
        // fragile wall-clock upper assert here (a loaded runner can add scheduling latency well
        // past the deadline without the bound being broken).
    }
}
