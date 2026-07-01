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
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;

use crawmux_core::hook::HookEvent;
use crawmux_proto::status::{decode_status_frame, StatusFrameError, STATUS_MAX_FRAME};

use crate::socket::reject_foreign_peer;

/// The length prefix is a `u32` big-endian (§9.4).
const LEN_PREFIX: usize = 4;

/// Read deadline for one whole STATUS frame, measured from `accept()` (i.e. after
/// the peer's `connect` has already completed). A reporter writes its single frame
/// immediately after connecting within its own ~250 ms budget
/// ([`crate::hook_report::DEADLINE`]); this coarse backstop (§8.3, "1–2 s") is
/// comfortably larger so a legitimate frame is never dropped on scheduling jitter,
/// while a peer that connects and then stalls (or never writes a full frame) is
/// dropped promptly rather than wedging its per-connection task. A fixed const like
/// the reporter's deadline — not an operator-tunable §14 key.
pub const FRAME_READ_DEADLINE: Duration = Duration::from_secs(1);

/// Backoff after a transient `accept()` error, so a wedged listener fd cannot spin
/// the loop (mirrors the ViewerHub accept loop).
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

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
    tracing::info!("STATUS accept loop started");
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
                    // AIDEV-NOTE: §13 SEC-2 / §9.4 — the peer-cred gate MUST run here, at
                    // accept, BEFORE the per-connection task reads any frame bytes. The
                    // "no Hello" property of STATUS does not exempt the cross-uid check;
                    // the token guard (StatusEngine, L108) is for the same-uid confused-
                    // deputy, a distinct concern. Do not move this into the spawned task.
                    if let Err(e) = reject_foreign_peer(&stream) {
                        tracing::warn!(error = %e, "STATUS rejected a foreign peer at accept");
                        continue;
                    }
                    let conn_sink = sink.clone();
                    tokio::spawn(async move {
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
    match decode_status_frame(&frame) {
        // AIDEV-NOTE: `send().await` is lossless on the normal path (the StatusEngine,
        // L108, is a fast in-process drain that applies one cheap state transition per
        // event). If the receiver is gone (shutdown) the channel is closed and `send`
        // returns immediately → `SinkClosed`. The channel capacity and any overload
        // (drop-oldest vs backpressure) policy for a genuinely-wedged consumer belong to
        // the StatusEngine that owns the receiver (L108) — not this transport module.
        Ok(event) => match sink.send(event).await {
            Ok(()) => ConnOutcome::Forwarded,
            Err(_closed) => ConnOutcome::SinkClosed,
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
    async fn an_oversized_declaration_is_dropped_without_the_body() {
        // A length prefix over the cap; we send only the prefix (no body) — the reader
        // must reject on the prefix alone, never awaiting the (unsent) body.
        let huge = (STATUS_MAX_FRAME as u32) + 1;
        let (outcome, got) = drive(huge.to_be_bytes().to_vec()).await;
        assert_eq!(outcome, ConnOutcome::Oversized(huge as usize));
        assert!(got.is_none());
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

        // A version-skewed frame on a fresh connection is dropped, and the loop lives on.
        let mut skewed = encode_status_frame(&event).unwrap();
        skewed[4] = 9;
        send_one_frame(&path, &skewed).await;
        // Nothing new should arrive.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), rx.recv())
                .await
                .is_err(),
            "a skewed frame must not be forwarded"
        );

        let _ = shutdown_tx.send(());
        tokio::time::timeout(Duration::from_secs(2), loop_task)
            .await
            .expect("the loop must stop on shutdown")
            .unwrap();
    }

    /// Connect to `path`, write `frame`, close — mimics one `hook-report` invocation.
    async fn send_one_frame(path: &std::path::Path, frame: &[u8]) {
        let mut client = UnixStream::connect(path).await.unwrap();
        client.write_all(frame).await.unwrap();
        client.shutdown().await.unwrap();
    }
}
