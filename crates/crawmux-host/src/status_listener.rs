//! The §9.4 host STATUS listener — the **consumer** side of the per-instance
//! `<id>.status.sock` (the producer is [`crate::hook_report`]). It accepts the
//! **connectionless** one-frame-per-connection STATUS traffic a `crawmux hook-report`
//! fires: `accept()` → **peer-cred gate (§13 SEC-2) BEFORE the frame is read** →
//! read exactly one bounded frame under a deadline → [`decode_status_frame`] →
//! forward a well-formed [`HookEvent`] to the StatusEngine sink.
//!
//! Scope (M6 line 106): the **transport**. A **version-skewed** frame is logged
//! **distinctly** from a malformed one (§9.4) and dropped; oversized/short/garbage
//! frames are dropped. Token + `session_id` validation (§8.6) and the event→state
//! adapter (§8.2) live in the StatusEngine (M6 lines 107–108) that drains the sink;
//! this module never inspects — and never logs — the per-spawn `token` or the
//! host-local `detail` (§13).

#![cfg(unix)]

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, Semaphore};

use crawmux_core::hook::HookEvent;
use crawmux_proto::status::{decode_status_frame, StatusFrameError, STATUS_MAX_FRAME};

use crate::socket::reject_foreign_peer;

/// The length prefix is a `u32` big-endian (§9.4).
const LEN_PREFIX: usize = 4;

/// Per-connection deadline, measured from `accept()` (i.e. after the peer's `connect`
/// has already completed). It bounds **both** the one-frame read **and** the subsequent
/// sink hand-off (see `handle_connection`), so a per-connection task self-drains rather
/// than wedging. A reporter writes its single frame immediately after connecting within
/// its own ~250 ms budget ([`crate::hook_report::DEADLINE`]); this coarse backstop
/// (§8.3, "1–2 s") is comfortably larger so a legitimate frame is never dropped on
/// scheduling jitter, while a peer that connects and then stalls (or never writes a full
/// frame) is dropped promptly. A fixed const like the reporter's deadline — not an
/// operator-tunable §14 key.
pub const FRAME_READ_DEADLINE: Duration = Duration::from_secs(1);

/// Backoff after a transient `accept()` error, so a wedged listener fd cannot spin
/// the loop (mirrors the ViewerHub accept loop).
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// Hard cap on concurrently-handled STATUS connections. Each `hook-report` opens one
/// short-lived connection; even a bursty Claude fires far fewer than this at once, so
/// the cap is generous headroom that never bites the normal path. It bounds the
/// transport's tasks/fds/memory even under a same-uid connection flood (defense-in-depth
/// within the RC-1 same-uid model): when every slot is busy, a further connection is
/// dropped (the reporter is fire-and-forget and simply fails to deliver that one event)
/// rather than spawned. Paired with the per-connection deadline, in-flight work is
/// hard-bounded and self-draining.
const MAX_INFLIGHT_CONNS: usize = 64;

/// Why a single STATUS connection ended — the classification is what the accept
/// loop logs (distinctly per §9.4) and what the unit tests assert against. Carries
/// only non-sensitive framing metadata (never the `token`/`detail`, §13). Internal:
/// `handle_connection`/`log_outcome` are private, so this stays off the crate API.
#[derive(Debug, PartialEq, Eq)]
enum ConnOutcome {
    /// A well-formed frame was decoded and handed to the sink.
    Forwarded,
    /// A well-formed frame was decoded but the sink is gone (receiver dropped, e.g.
    /// during shutdown) — dropped.
    SinkClosed,
    /// A well-formed frame was decoded but the sink stayed full past the send deadline
    /// (a genuinely-wedged/overloaded StatusEngine) — dropped so the transport task/fd
    /// cannot park forever. Logged distinctly as a degraded-engine signal.
    SinkTimeout,
    /// The `frame_version` did not match — a **skew**, logged distinctly from a
    /// malformed body (§9.4).
    VersionSkew(u8),
    /// The declared length exceeded [`STATUS_MAX_FRAME`] — dropped **without reading
    /// the body**.
    Oversized(usize),
    /// The frame decoded past framing but the postcard `HookEvent` body was garbage,
    /// or the frame was too short — dropped as malformed.
    Malformed,
    /// No complete frame arrived within [`FRAME_READ_DEADLINE`] — dropped.
    ReadTimeout,
    /// The connection errored/EOF'd before a full frame — dropped.
    ReadError,
}

/// How reading the single bounded frame off one connection failed.
enum FrameReadError {
    /// The declared payload length exceeds the cap — reject before allocating/reading
    /// the body (§9.4 "oversized → drop").
    Oversized(usize),
    /// A zero-length payload (no room even for the version byte) — malformed framing.
    Empty,
    /// The socket errored or EOF'd before the whole frame was read.
    Io,
}

/// Serve the STATUS accept loop on `listener` until `shutdown` resolves. Each accepted
/// connection is **peer-cred-gated (§13) before its frame is read**; a well-formed
/// [`HookEvent`] is forwarded to `sink` (the StatusEngine drains it — token/session_id
/// validation and the §8.2 adapter are its job, M6 lines 107–108).
///
/// `listener` is a `tokio` listener (the caller converts the Supervisor's blocking
/// [`std::os::unix::net::UnixListener`] via [`UnixListener::from_std`] after
/// `set_nonblocking(true)`), matching the ViewerHub `serve` convention.
pub async fn serve_status<S>(listener: UnixListener, sink: mpsc::Sender<HookEvent>, shutdown: S)
where
    S: Future<Output = ()>,
{
    // The production gate is the §13 SEC-2 peer-cred check. `serve_status_with_gate` takes
    // it as a seam so tests can inject a rejecting gate and prove the "gate BEFORE read"
    // ordering (a same-uid unit test can never make `reject_foreign_peer` itself fail).
    // `reject_foreign_peer` is generic over `AsFd`; the `G` bound pins it to `UnixStream`.
    serve_status_with_gate(listener, sink, shutdown, reject_foreign_peer).await
}

/// The accept loop with the peer-cred gate abstracted as `gate` (see [`serve_status`]).
/// `gate` runs synchronously at accept, **before** any frame byte is read; a gate error
/// drops the connection (no task spawned, nothing read).
async fn serve_status_with_gate<S, G>(
    listener: UnixListener,
    sink: mpsc::Sender<HookEvent>,
    shutdown: S,
    gate: G,
) where
    S: Future<Output = ()>,
    G: Fn(&UnixStream) -> io::Result<()>,
{
    tracing::info!("STATUS accept loop started");
    // Hard-bounds concurrently-handled connections (§13 defense-in-depth); a permit is
    // held for the whole per-connection task and released when it ends.
    let inflight = Arc::new(Semaphore::new(MAX_INFLIGHT_CONNS));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                tracing::info!("STATUS accept loop shutting down");
                break;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _addr)) => {
                    // AIDEV-NOTE: §13 SEC-2 / §9.4 — the peer-cred `gate` MUST run here, at
                    // accept, BEFORE the per-connection task reads any frame bytes. The
                    // "no Hello" property of STATUS does not exempt the cross-uid check;
                    // the token guard (StatusEngine, L108) is for the same-uid confused-
                    // deputy, a distinct concern. Do not move this into the spawned task.
                    if let Err(e) = gate(&stream) {
                        tracing::warn!(error = %e, "STATUS rejected a peer at accept");
                        continue;
                    }
                    // Acquire a slot without blocking the accept loop; at capacity, drop
                    // this connection rather than spawn an unbounded task (§13).
                    let permit = match Arc::clone(&inflight).try_acquire_owned() {
                        Ok(p) => p,
                        Err(_) => {
                            tracing::warn!("STATUS at capacity; dropping a connection");
                            continue;
                        }
                    };
                    let conn_sink = sink.clone();
                    tokio::spawn(async move {
                        let _permit = permit; // released when the task ends
                        let outcome =
                            handle_connection(stream, &conn_sink, FRAME_READ_DEADLINE).await;
                        log_outcome(&outcome);
                    });
                }
                Err(e) => {
                    tracing::warn!(error = %e, "STATUS accept error; backing off");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }
}

/// Read exactly one bounded frame off `stream` within `deadline`, decode it, and on
/// success forward the [`HookEvent`] to `sink`. Returns the classification for logging
/// and tests. Reads at most one frame then lets the connection close (§9.4:
/// connect → one frame → close). `serve_status` always passes [`FRAME_READ_DEADLINE`];
/// the parameter exists so tests can exercise the timeout without waiting a real second.
async fn handle_connection(
    mut stream: UnixStream,
    sink: &mpsc::Sender<HookEvent>,
    deadline: Duration,
) -> ConnOutcome {
    let frame = match tokio::time::timeout(deadline, read_one_frame(&mut stream)).await {
        Err(_elapsed) => return ConnOutcome::ReadTimeout,
        Ok(Err(FrameReadError::Oversized(n))) => return ConnOutcome::Oversized(n),
        Ok(Err(FrameReadError::Empty)) => return ConnOutcome::Malformed,
        Ok(Err(FrameReadError::Io)) => return ConnOutcome::ReadError,
        Ok(Ok(frame)) => frame,
    };
    // §9.4 is connect → one frame → close (no ack), so the fd is provably unused past the
    // read: close it NOW, before decode/send, so a slow/blocked send can never keep a
    // socket fd alive (it pins only cheap task memory, itself bounded below by `deadline`).
    drop(stream);
    match decode_status_frame(&frame) {
        // AIDEV-NOTE: the send is BOUNDED by `deadline` — `send().await` stays lossless on
        // the normal path (the StatusEngine, L108, is a fast in-process drain applying one
        // cheap state transition per event, so a briefly-behind consumer still receives
        // the event) BUT a genuinely-wedged/full consumer can never park this task or hold
        // the accepted fd forever: the fd is already dropped above and past the deadline the
        // event is dropped (`SinkTimeout`).
        // If the receiver is gone (shutdown) the channel is closed and `send` returns
        // immediately (`SinkClosed`). The channel capacity + overload (drop-oldest vs
        // backpressure) policy belong to the StatusEngine that owns the receiver (L108);
        // this transport only guarantees it does not leak on it.
        Ok(event) => match tokio::time::timeout(deadline, sink.send(event)).await {
            Ok(Ok(())) => ConnOutcome::Forwarded,
            Ok(Err(_closed)) => ConnOutcome::SinkClosed,
            Err(_elapsed) => ConnOutcome::SinkTimeout,
        },
        // §9.4: a version skew is reported DISTINCTLY from a malformed body.
        Err(StatusFrameError::VersionSkew(v)) => ConnOutcome::VersionSkew(v),
        // `Oversized`/`Short` are already handled in `read_one_frame`, but the decoder
        // re-validates as a backstop — fold any remaining decode failure to malformed.
        Err(_other) => ConnOutcome::Malformed,
    }
}

/// Read one whole STATUS frame (`u32` BE length + `u8` version + postcard body) into a
/// buffer, capped at [`STATUS_MAX_FRAME`]. Reads the length prefix first and rejects an
/// oversized declaration **before** allocating or reading the body (§9.4). The returned
/// buffer includes the length prefix so [`decode_status_frame`] can re-validate it whole.
async fn read_one_frame(stream: &mut UnixStream) -> Result<Vec<u8>, FrameReadError> {
    let mut len_buf = [0u8; LEN_PREFIX];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(|_| FrameReadError::Io)?;
    let payload_len = u32::from_be_bytes(len_buf) as usize;
    if payload_len > STATUS_MAX_FRAME {
        return Err(FrameReadError::Oversized(payload_len));
    }
    if payload_len == 0 {
        return Err(FrameReadError::Empty);
    }
    // `payload_len <= STATUS_MAX_FRAME` (64 KiB) — a bounded, attacker-can't-inflate
    // allocation.
    let mut frame = vec![0u8; LEN_PREFIX + payload_len];
    frame[..LEN_PREFIX].copy_from_slice(&len_buf);
    stream
        .read_exact(&mut frame[LEN_PREFIX..])
        .await
        .map_err(|_| FrameReadError::Io)?;
    Ok(frame)
}

/// Log a connection outcome. Never logs the `token`/`detail` (§13); a forwarded event
/// logs only its non-sensitive framing metadata at trace.
fn log_outcome(outcome: &ConnOutcome) {
    match outcome {
        ConnOutcome::Forwarded => tracing::trace!("STATUS frame forwarded to the engine"),
        ConnOutcome::SinkClosed => {
            tracing::debug!("STATUS sink closed; dropping a decoded frame")
        }
        // A wedged/overloaded StatusEngine (full channel past the deadline) — a degraded
        // signal, distinct from a clean shutdown-close.
        ConnOutcome::SinkTimeout => {
            tracing::warn!("STATUS sink full past the deadline; dropping a decoded frame")
        }
        // Distinct from a malformed frame per §9.4 (a reporter/host binary skew after a
        // global-bundle upgrade is diagnosable).
        ConnOutcome::VersionSkew(v) => {
            tracing::warn!(frame_version = v, "STATUS frame version skew; dropping")
        }
        ConnOutcome::Oversized(n) => {
            tracing::warn!(declared_len = n, "STATUS frame oversized; dropping")
        }
        ConnOutcome::Malformed => tracing::warn!("STATUS frame malformed; dropping"),
        ConnOutcome::ReadTimeout => {
            tracing::debug!("STATUS frame read timed out; dropping")
        }
        ConnOutcome::ReadError => tracing::debug!("STATUS connection error before a full frame"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::hook::StatusToken;
    use crawmux_core::ids::InstanceId;
    use crawmux_proto::status::{encode_status_frame, STATUS_FRAME_VERSION};
    use tokio::io::AsyncWriteExt;

    fn sample_event() -> HookEvent {
        HookEvent {
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("a-secret-token"),
            session_id: Some("11111111-2222-3333-4444-555555555555".into()),
            event_name: "PreToolUse".into(),
            subtype: None,
            detail: Some("host-local detail".into()),
            ts: 1_700_000_000_000,
            tool_name: Some("Bash".into()),
        }
    }

    /// Feed `bytes` to `handle_connection` over a connected `UnixStream` pair and collect
    /// the outcome + any forwarded event. The peer writes the bytes then shuts down its
    /// write half (one frame, then close — the connectionless §9.4 shape).
    async fn drive(bytes: Vec<u8>) -> (ConnOutcome, Option<HookEvent>) {
        let (client, server) = UnixStream::pair().unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        let writer = tokio::spawn(async move {
            let mut client = client;
            let _ = client.write_all(&bytes).await;
            let _ = client.shutdown().await; // close the write half → EOF on the reader
        });
        let outcome = handle_connection(server, &tx, FRAME_READ_DEADLINE).await;
        writer.await.unwrap();
        let got = rx.try_recv().ok();
        (outcome, got)
    }

    #[tokio::test]
    async fn a_valid_frame_is_forwarded_to_the_sink() {
        let event = sample_event();
        let frame = encode_status_frame(&event).unwrap();
        let (outcome, got) = drive(frame).await;
        assert_eq!(outcome, ConnOutcome::Forwarded);
        assert_eq!(got, Some(event));
    }

    #[tokio::test]
    async fn a_version_skew_is_distinct_and_not_forwarded() {
        let skew = STATUS_FRAME_VERSION.wrapping_add(7);
        let mut frame = encode_status_frame(&sample_event()).unwrap();
        frame[4] = skew; // an unknown frame version
        let (outcome, got) = drive(frame).await;
        assert_eq!(outcome, ConnOutcome::VersionSkew(skew));
        assert!(got.is_none(), "a skewed frame must not reach the engine");
    }

    #[tokio::test]
    async fn a_corrupt_body_is_malformed_not_a_skew() {
        // Valid length + valid version + a 1-byte garbage body that cannot decode.
        let mut frame = Vec::new();
        frame.extend_from_slice(&2u32.to_be_bytes()); // payload = version(1) + body(1)
        frame.push(STATUS_FRAME_VERSION);
        frame.push(0xff);
        let (outcome, got) = drive(frame).await;
        assert_eq!(outcome, ConnOutcome::Malformed);
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn an_oversized_declaration_is_classified_oversized() {
        // A length prefix over the cap, then the peer closes: proves the CLASSIFICATION.
        // (The stronger "without reading the body / without needing EOF" property is
        // asserted by `an_oversized_prefix_is_rejected_while_the_peer_stays_open`.)
        let huge = (STATUS_MAX_FRAME as u32) + 1;
        let (outcome, got) = drive(huge.to_be_bytes().to_vec()).await;
        assert_eq!(outcome, ConnOutcome::Oversized(huge as usize));
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn an_oversized_prefix_is_rejected_while_the_peer_stays_open() {
        // Send ONLY the oversized length prefix and hold the client open — never send the
        // body, never close. The reader must reject on the prefix alone, returning
        // Oversized WITHOUT awaiting body bytes or EOF. A large internal deadline (30 s)
        // means a regression that read the body first would BLOCK, tripping the small
        // outer 300 ms guard → the `.expect` panics. Correct code returns near-instantly.
        let huge = (STATUS_MAX_FRAME as u32) + 1;
        let (client, server) = UnixStream::pair().unwrap();
        let mut client = client;
        client.write_all(&huge.to_be_bytes()).await.unwrap();
        // Do NOT shut down or drop `client`; hold it open across the call.
        let (tx, mut rx) = mpsc::channel(8);
        let outcome = tokio::time::timeout(
            Duration::from_millis(300),
            handle_connection(server, &tx, Duration::from_secs(30)),
        )
        .await
        .expect("must reject on the oversized prefix WITHOUT reading/awaiting the body");
        assert_eq!(outcome, ConnOutcome::Oversized(huge as usize));
        assert!(rx.try_recv().is_err());
        drop(client);
    }

    #[tokio::test]
    async fn a_zero_length_payload_is_malformed() {
        let (outcome, got) = drive(0u32.to_be_bytes().to_vec()).await;
        assert_eq!(outcome, ConnOutcome::Malformed);
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn a_truncated_body_is_a_read_error() {
        // Declares a 40-byte payload but sends only 10 body bytes, then closes → EOF
        // mid-frame before the deadline.
        let mut frame = Vec::new();
        frame.extend_from_slice(&40u32.to_be_bytes());
        frame.extend_from_slice(&[0u8; 10]);
        let (outcome, got) = drive(frame).await;
        assert_eq!(outcome, ConnOutcome::ReadError);
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn a_short_prefix_then_eof_is_a_read_error() {
        // Only 2 of the 4 length bytes, then close → the length prefix never completes.
        let (outcome, got) = drive(vec![0u8, 0u8]).await;
        assert_eq!(outcome, ConnOutcome::ReadError);
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn a_silent_peer_is_dropped_at_the_deadline() {
        // The peer connects but never writes; the read must time out (not hang). The
        // client end is held open for the whole test so the reader blocks on data, not
        // EOF. A tiny injected deadline keeps the test fast (production uses the 1 s const).
        let (_client_held_open, server) = UnixStream::pair().unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        let outcome = handle_connection(server, &tx, Duration::from_millis(50)).await;
        assert_eq!(outcome, ConnOutcome::ReadTimeout);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_decoded_frame_reports_sink_closed_when_the_receiver_is_gone() {
        let frame = encode_status_frame(&sample_event()).unwrap();
        let (client, server) = UnixStream::pair().unwrap();
        let (tx, rx) = mpsc::channel::<HookEvent>(8);
        drop(rx); // the engine is gone
        let writer = tokio::spawn(async move {
            let mut client = client;
            let _ = client.write_all(&frame).await;
            let _ = client.shutdown().await;
        });
        let outcome = handle_connection(server, &tx, FRAME_READ_DEADLINE).await;
        writer.await.unwrap();
        assert_eq!(outcome, ConnOutcome::SinkClosed);
    }

    #[tokio::test]
    async fn a_full_sink_past_the_deadline_is_dropped_not_parked_forever() {
        // A live-but-wedged StatusEngine: a capacity-1 channel, pre-filled and NEVER
        // drained, with the receiver kept alive. The forward send blocks; the bounded
        // send must give up at the deadline (SinkTimeout), not park the task/fd forever.
        let frame = encode_status_frame(&sample_event()).unwrap();
        let (client, server) = UnixStream::pair().unwrap();
        let (tx, _rx_kept_open) = mpsc::channel::<HookEvent>(1);
        tx.send(sample_event()).await.unwrap(); // occupy the single slot; never drained
        let writer = tokio::spawn(async move {
            let mut client = client;
            let _ = client.write_all(&frame).await;
            let _ = client.shutdown().await;
        });
        // Tiny deadline: the read completes at once (frame present), then the wedged send
        // trips the deadline quickly rather than hanging.
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            handle_connection(server, &tx, Duration::from_millis(50)),
        )
        .await
        .expect("the bounded send must give up, not hang");
        writer.await.unwrap();
        assert_eq!(outcome, ConnOutcome::SinkTimeout);
    }

    #[tokio::test]
    async fn the_concurrency_cap_bounds_in_flight_connections() {
        // Fill every slot with a silent connection (each parks in the read until its
        // deadline), then prove a further connection is dropped — not spawned — so the
        // engine never sees it. Uses the real accept loop over a bound socket.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.status.sock");
        let std_listener = crate::socket::safe_bind(&path).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let (tx, mut rx) = mpsc::channel(MAX_INFLIGHT_CONNS * 2);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(async move {
            serve_status(listener, tx, async {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // Open MAX_INFLIGHT_CONNS silent connections and hold them open (never write) so
        // each occupies a slot for the full 1 s production read deadline.
        let mut held = Vec::new();
        for _ in 0..MAX_INFLIGHT_CONNS {
            held.push(UnixStream::connect(&path).await.unwrap());
        }
        // Give the loop a moment to accept + occupy all slots (generous margin, yet well
        // under the 1 s hold window so no permit frees before the assertion).
        tokio::time::sleep(Duration::from_millis(300)).await;

        // One more connection sends a real frame; at capacity it is dropped, so the
        // engine must NOT receive it within a short window.
        let event = sample_event();
        send_one_frame(&path, &encode_status_frame(&event).unwrap()).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(250), rx.recv())
                .await
                .is_err(),
            "a connection over the concurrency cap must be dropped, not forwarded"
        );

        let _ = shutdown_tx.send(());
        drop(held);
        // The held silent connections drop at their deadline; the loop stops on shutdown.
        tokio::time::timeout(Duration::from_secs(3), loop_task)
            .await
            .expect("the loop must stop on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn serve_accepts_a_real_connection_and_forwards_then_shuts_down() {
        // Full accept-loop e2e over a bound socket: peer-cred gate (same-uid ok) → read
        // → forward; a second version-skewed frame is dropped; shutdown ends the loop.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.status.sock");
        let std_listener = crate::socket::safe_bind(&path).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let (tx, mut rx) = mpsc::channel(8);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(async move {
            serve_status(listener, tx, async {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        // A well-formed frame is delivered.
        let event = sample_event();
        let frame = encode_status_frame(&event).unwrap();
        send_one_frame(&path, &frame).await;
        let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("engine must receive within the deadline")
            .expect("a forwarded event");
        assert_eq!(got, event);

        // A version-skewed frame on a fresh connection is dropped.
        let mut skewed = encode_status_frame(&event).unwrap();
        skewed[4] = 9;
        send_one_frame(&path, &skewed).await;
        // Nothing new should arrive from the skewed frame.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
                .is_err(),
            "a skewed frame must not be forwarded"
        );

        // A THIRD well-formed frame on a fresh connection MUST be received — proving the
        // accept loop is still ALIVE (it accepted a later connection). Because the accept
        // queue is FIFO, this also proves the skewed connection was accepted-and-dropped,
        // not merely left unaccepted in the listen backlog (which would masquerade as a
        // dead loop). Without this, both prior assertions pass even if the loop had exited.
        send_one_frame(&path, &frame).await;
        let got3 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("the loop must still accept a connection after a skew")
            .expect("the third frame must be forwarded");
        assert_eq!(got3, event);

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("the loop must stop on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn a_gate_rejection_blocks_the_frame_and_the_loop_continues() {
        // A same-uid unit test can never make `reject_foreign_peer` itself fail, so inject
        // a gate that REJECTS the first connection and accepts the rest. Prove:
        //   (a) the gate is ENFORCED — a well-formed frame on the REJECTED connection is
        //       never forwarded (catches the "gate deleted / Err ignored" regression, where
        //       the frame WOULD reach the sink);
        //   (b) the loop CONTINUES past a rejection — a frame on a later accepted connection
        //       is forwarded.
        // The strict "gate runs BEFORE the read" micro-ordering is not behaviourally
        // observable in-process (a rejected connection forwards nothing whether the gate
        // runs before or after a read), so it is guaranteed structurally — the gate sits in
        // the accept arm ahead of `tokio::spawn` — and by the AIDEV-NOTE there; the cross-uid
        // REJECTION itself is exercised by the dedicated multi-uid security gate (§13).
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.status.sock");
        let std_listener = crate::socket::safe_bind(&path).unwrap();
        std_listener.set_nonblocking(true).unwrap();
        let listener = UnixListener::from_std(std_listener).unwrap();

        let reject_next = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&reject_next);
        let gate = move |_s: &UnixStream| {
            if flag.swap(false, Ordering::SeqCst) {
                Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "test reject",
                ))
            } else {
                Ok(())
            }
        };

        let (tx, mut rx) = mpsc::channel(8);
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let loop_task = tokio::spawn(async move {
            serve_status_with_gate(
                listener,
                tx,
                async {
                    let _ = shutdown_rx.await;
                },
                gate,
            )
            .await;
        });

        let event = sample_event();
        let frame = encode_status_frame(&event).unwrap();

        // (a) First connection is gate-rejected → its frame must never be forwarded.
        send_one_frame(&path, &frame).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(300), rx.recv())
                .await
                .is_err(),
            "a gate-rejected connection's frame must never be forwarded"
        );

        // (b) Second connection is accepted → forwarded, proving the loop continued.
        send_one_frame(&path, &frame).await;
        let got = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("an accepted connection must forward")
            .expect("event");
        assert_eq!(got, event);

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("the loop must stop on shutdown")
            .unwrap();
    }

    #[tokio::test]
    async fn exactly_one_frame_is_read_per_connection() {
        // §9.4 is connect → ONE frame → close. Two valid frames concatenated on ONE
        // connection: exactly one must be forwarded (a loop-until-EOF regression would
        // forward both).
        let event = sample_event();
        let frame = encode_status_frame(&event).unwrap();
        let mut two = frame.clone();
        two.extend_from_slice(&frame);
        let (client, server) = UnixStream::pair().unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        let writer = tokio::spawn(async move {
            let mut client = client;
            let _ = client.write_all(&two).await;
            let _ = client.shutdown().await;
        });
        let outcome = handle_connection(server, &tx, FRAME_READ_DEADLINE).await;
        writer.await.unwrap();
        assert_eq!(outcome, ConnOutcome::Forwarded);
        assert_eq!(rx.try_recv().ok(), Some(event));
        assert!(
            rx.try_recv().is_err(),
            "only ONE frame per connection — the second must be left unread"
        );
    }

    #[tokio::test]
    async fn a_declared_length_at_the_cap_is_not_oversized() {
        // The gate is `> STATUS_MAX_FRAME`, so a declared length of EXACTLY the cap must be
        // read (not rejected as oversized). We fill a full-cap payload with garbage: it is
        // read past the length check, then fails to DECODE → Malformed — proving `>` not
        // `>=` (a boundary regression would classify this Oversized).
        let payload_len = STATUS_MAX_FRAME;
        let mut bytes = Vec::with_capacity(LEN_PREFIX + payload_len);
        bytes.extend_from_slice(&(payload_len as u32).to_be_bytes());
        bytes.push(STATUS_FRAME_VERSION);
        bytes.resize(LEN_PREFIX + payload_len, 0xff); // version + garbage body, up to the cap
        let (outcome, got) = drive(bytes).await;
        assert_eq!(
            outcome,
            ConnOutcome::Malformed,
            "an at-cap length must be READ then fail to decode, not classified Oversized"
        );
        assert!(got.is_none());
    }

    /// Connect to `path`, write `frame`, close — mimics one `hook-report` invocation.
    async fn send_one_frame(path: &std::path::Path, frame: &[u8]) {
        let mut client = UnixStream::connect(path).await.unwrap();
        client.write_all(frame).await.unwrap();
        client.shutdown().await.unwrap();
    }
}
