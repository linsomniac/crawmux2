//! Per-channel connection handlers, dispatched after a successful `Hello` handshake.
//!
//! - [`run_host`] — the **HostHandler** (§5.2/§9.1): reserve-id / register / status /
//!   heartbeat / deregister against the in-memory [`Registry`](crate::registry). The
//!   late-`Register` re-check + D17 metadata precedence live in the registry; this loop
//!   is the wire glue (decode with the negotiated codec, route, reply, release the
//!   connection's reservations on EOF). The host-side `CoordinatorClient` that drives it
//!   is M4 line 80.
//! - [`run_viewer`] — the **ViewerHandler** (§5.2/§9.2, M4 line 77): the operator's
//!   mutating `VIEWER_COORD` requests (`SetName`/`SetDescription`/`SetNote`/
//!   `SetManualLabel`/`Kill`/`Dismiss`, each `req_id`-`Ack`'d), `GetHistory`, and the
//!   initial `Subscribe`/`Query` `Dashboard` snapshot. Operator edits are
//!   **Coordinator-authority** (by key, not connection-owned); `Kill`/`Dismiss`/live edits
//!   are delivered to the owning host via the coordinator→host push channel
//!   ([`CoordContext::push_to_host`](crate::context::CoordContext::push_to_host)). The
//!   dashboard **delta fan-out** + AttentionModel are M4 line 78.

use futures::{SinkExt, StreamExt};
use tokio::net::UnixStream;
use tokio::sync::mpsc::{self, Receiver};
use tokio::sync::watch;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::status::Status;
use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
use crawmux_core::wire::viewer_coord::{CoordToViewer, HistoryEvent, InstanceInfo, ViewerToCoord};
use crawmux_core::wire::{ExitReason, HostId, ReqId};
use crawmux_proto::codec::{decode_body, encode_body, BodyError};
use crawmux_proto::CodecId;

use crate::context::CoordContext;
use crate::registry::{
    ConnId, DismissOutcome, InstanceKey, InstanceRecord, LostAction, RegisterFields,
    RegisterOutcome, Registry, ReserveOutcome, StatusFields, StatusOutcome, UNOWNED_CONN,
};
use crate::store_task::StoreCmd;
use crate::{rowmap, viewmap};

/// A `coord.sock` connection framed with the §9 length-delimited codec, after the
/// `Hello`/`HelloAck` handshake has selected the channel.
pub type CoordFramed = Framed<UnixStream, LengthDelimitedCodec>;

/// The bound on each host connection's coordinator→host push queue (operator
/// `ApplyMetadata`/`Terminate`/`FinalizeExited`, M4 line 77). A small generous cap: real
/// operator-edit volume is a trickle, so this is never reached in normal use. It exists so a
/// **wedged** host (connected but not draining its `coord.sock` read side) cannot make queued
/// pushes grow the Coordinator's memory without bound: once full,
/// [`CoordContext::push_to_host`](crate::context::CoordContext::push_to_host) fails fast (a
/// `try_send`), which the `Kill`/`Dismiss` paths surface as a failure `Ack` (so the operator
/// learns the host is unresponsive) while a best-effort `ApplyMetadata` simply drops (the host
/// re-adopts the edit on its next `Register`).
const HOST_PUSH_CHANNEL_BOUND: usize = 64;

/// How a host control session ended (for the trace; none is an error condition the
/// Coordinator caused).
#[derive(Debug)]
enum HostSessionEnd {
    /// The host closed the connection (clean EOF) — deregister-on-EOF + the §5.5 restart
    /// grace are M4 line 76.
    Eof,
    /// The host sent `Deregister` and we removed the registration.
    Deregistered,
    /// A frame-level read error (e.g. an over-budget frame rejected by the codec).
    Frame(std::io::Error),
    /// A message body failed to decode with the negotiated codec — a protocol violation;
    /// the connection is dropped.
    Decode(BodyError),
    /// A reply failed to encode (should-never-happen) — the connection is dropped.
    Encode(BodyError),
    /// Writing a reply failed (the host went away mid-exchange).
    Write(std::io::Error),
    /// The host violated the §9.1 connection contract (e.g. switched `host_id`
    /// mid-connection) — the connection is closed.
    Protocol(&'static str),
    /// The **Coordinator** is shutting down (the accept-loop drain signalled this
    /// connection to end — [`crate::serve`]), NOT the host going away. The distinction is
    /// load-bearing: a Session Host keeps running headless across a Coordinator restart and
    /// its instances are still ALIVE (§5.5/§15), so this end must NOT trigger host-gone
    /// reconciliation ([`host_session_end_is_host_gone`] returns `false` for it) — otherwise
    /// a graceful shutdown would falsely mass-mark every live instance EXITED.
    CoordinatorShutdown,
}

/// The result of applying one `HostToCoord` message.
enum MsgOutcome {
    /// Send these reply frames (possibly none), then continue.
    Reply(Vec<CoordToHost>),
    /// A fatal protocol violation — close the connection with this reason.
    Fatal(&'static str),
}

/// Serve a `HOST_COORD` control connection (§5.2/§9.1). `codec` is the body codec
/// negotiated at `Hello`. `shutdown` is the accept-loop drain signal (§5.3): when it flips
/// `true`, the session ends via `HostSessionEnd::CoordinatorShutdown` WITHOUT applying
/// host-gone (the load-bearing invariant on `apply_host_gone` — a live host's instances must
/// not be reconciled to EXITED on a Coordinator drain, §5.5/§15).
pub async fn run_host(
    mut framed: CoordFramed,
    codec: CodecId,
    ctx: &CoordContext,
    shutdown: watch::Receiver<bool>,
) {
    let conn = ctx.next_conn_id();
    // Register this connection's coordinator→host push channel (M4 line 77) under the same
    // `conn` recorded as the registration owner, so the ViewerHandler can deliver an operator
    // `ApplyMetadata`/`Terminate`/`FinalizeExited` to the host owning the targeted instance.
    // Bounded ([`HOST_PUSH_CHANNEL_BOUND`]) so a wedged host cannot grow the queue unboundedly.
    let (htx, hrx) = mpsc::channel::<CoordToHost>(HOST_PUSH_CHANNEL_BOUND);
    ctx.register_host_sender(conn, htx);
    let end = host_session(&mut framed, codec, conn, hrx, ctx, shutdown).await;
    // Drop the push sender first: no further operator pushes can be enqueued for this
    // connection once its session has ended.
    ctx.unregister_host_sender(conn);

    // On connection end, release this connection's still-unpromoted reservations (§5.2)
    // so a reserved-but-spawn-aborted id frees immediately. A poisoned mutex degrades
    // gracefully (the next op re-locks).
    if let Ok(mut reg) = ctx.registry().lock() {
        reg.release_connection(conn);
    }
    // §5.5 host-gone (operator decision): reconcile the connection's still-registered
    // instances to EXITED (lingering) when the host crashed / was kill-9'd with no clean
    // `Deregister` — see [`host_session_end_is_host_gone`] for which ends qualify (a bare EOF
    // OR a failed write to the now-dead socket).
    if host_session_end_is_host_gone(&end) {
        apply_host_gone(conn, ctx);
    }
    match end {
        HostSessionEnd::Eof => tracing::debug!(conn, "HOST_COORD connection closed (EOF)"),
        HostSessionEnd::Deregistered => tracing::debug!(conn, "HOST_COORD deregistered"),
        HostSessionEnd::Frame(e) => tracing::debug!(conn, error = %e, "HOST_COORD frame error"),
        HostSessionEnd::Decode(e) => {
            tracing::warn!(conn, error = %e, "HOST_COORD message decode failed; dropping")
        }
        HostSessionEnd::Encode(e) => {
            tracing::warn!(conn, error = %e, "HOST_COORD reply encode failed; dropping")
        }
        HostSessionEnd::Write(e) => tracing::debug!(conn, error = %e, "HOST_COORD write failed"),
        HostSessionEnd::Protocol(reason) => {
            tracing::warn!(conn, reason, "HOST_COORD protocol violation; closing")
        }
        HostSessionEnd::CoordinatorShutdown => {
            tracing::debug!(
                conn,
                "HOST_COORD closed for Coordinator shutdown (host still alive)"
            )
        }
    }
}

/// Whether a host control session's end means the **host is gone** — crashed / kill-9'd with
/// no clean `Deregister` — so its still-registered instances must be reconciled to EXITED
/// (lingering, §5.5). True for:
/// - [`HostSessionEnd::Eof`] — the host closed the connection; and
/// - [`HostSessionEnd::Write`] **only when the i/o error kind is genuinely peer-gone**
///   (EPIPE/ECONNRESET/… on the local AF_UNIX socket, [`is_peer_gone`]).
///
/// AIDEV-NOTE: `Write` matters specifically because of the line-77 coordinator→host push
/// channel: when a host has just crashed and a viewer enqueues a `Terminate`/`ApplyMetadata`/
/// `FinalizeExited`, [`host_session`]'s `select!` may take the **outbound** arm and fail the
/// write (surfacing the death as `Write`) before the inbound arm observes the EOF. Both ends
/// must then reconcile, or a host-gone instance would be left owned by a dead connection (and a
/// `Kill` could even have returned a success `Ack`) until the next periodic Reconciler pass.
///
/// But a `Write` failure is **not always** peer-gone: a `LengthDelimitedCodec` rejection of an
/// over-cap outbound frame surfaces as a local `ErrorKind::InvalidInput`, with the host still
/// alive (see [`send_frame`], which now skips over-cap frames before the write so this is
/// belt-and-suspenders). Classifying that as host-gone would falsely reconcile a live host —
/// so only genuine peer-gone kinds qualify. The other ends (`Frame`/`Decode`/`Encode`/
/// `Protocol`) are cases where **we** close on a possibly-still-alive host (a framing/protocol
/// violation), leaving its liveness uncertain — the periodic Reconciler is their safety net —
/// so they do NOT eagerly mark instances EXITED.
fn host_session_end_is_host_gone(end: &HostSessionEnd) -> bool {
    match end {
        HostSessionEnd::Eof => true,
        HostSessionEnd::Write(e) => is_peer_gone(e.kind()),
        // A Coordinator-initiated drain close is explicitly NOT host-gone: the host keeps
        // running headless and reconnects to the next Coordinator (§5.5/§15). Spelled out
        // (not folded into the `_` arm) so the load-bearing invariant is visible at the site
        // that decides it — see [`HostSessionEnd::CoordinatorShutdown`] and [`apply_host_gone`].
        HostSessionEnd::CoordinatorShutdown => false,
        _ => false,
    }
}

/// Whether an i/o error kind from a failed socket write means the **peer is gone** (so the host
/// is gone, §5.5) — EPIPE/ECONNRESET/etc. on the local AF_UNIX control socket — as opposed to a
/// **local** error (e.g. a codec frame-size rejection, `InvalidInput`). Deliberately
/// conservative: an unrecognized kind is treated as **not** peer-gone, so the periodic
/// Reconciler stays the safety net rather than risk reconciling a still-alive host to EXITED.
fn is_peer_gone(kind: std::io::ErrorKind) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset, NotConnected};
    matches!(
        kind,
        BrokenPipe | ConnectionReset | ConnectionAborted | NotConnected
    )
}

/// Apply the §5.5 **host-gone** policy for a control connection that ended because the host is
/// gone ([`host_session_end_is_host_gone`] — a bare EOF, or a peer-gone write failure):
/// reconcile the connection's still-registered instances to EXITED (lingering) in the Registry,
/// then mirror each transition into the durable Store (best-effort — the in-memory Registry is
/// canonical).
///
/// AIDEV-NOTE: This fires only on a genuine per-connection host-gone end — an EOF, or a
/// peer-gone write failure ([`host_session_end_is_host_gone`]). It must NEVER fire for every
/// host at once on Coordinator shutdown, because a Session Host keeps running headless across a
/// Coordinator restart and its instances are still ALIVE (§5.5/§15) — mass-marking them EXITED
/// (and durably writing lingering rows) would be a false reconciliation.
///
/// The graceful per-connection drain (the JoinSet in [`crate::serve`]) preserves that invariant
/// by making the Coordinator-initiated close **observable to the connection task**: the accept
/// loop owns a `tokio::sync::watch<bool>` shutdown flag, each host session `select!`s on it, and
/// when it flips [`host_session`] returns [`HostSessionEnd::CoordinatorShutdown`] — for which
/// [`host_session_end_is_host_gone`] is `false`, so this function is not called. A host that
/// GENUINELY crashes during the drain window still returns `Eof`/`Write` and is reconciled as
/// before (harmless — we are exiting). So the distinction is: shutdown flag flipped → NOT
/// host-gone; socket EOF / peer-gone write → host-gone.
fn apply_host_gone(conn: ConnId, ctx: &CoordContext) {
    let now = ctx.now_ms();
    let count = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return; // poisoned mutex → degrade (the next op re-locks)
        };
        let lost = reg.reconcile_connection_lost(conn, now, ExitReason::Other);
        // Mirror each transition into the durable Store WHILE holding the registry lock so the
        // durable write order matches the canonical mutation order (the store channel is
        // unbounded → `send` is a non-blocking hand-off, never I/O; see `handle_host_msg`). A
        // missing handle (Store open failed / test context) leaves the in-memory transition intact.
        if let Some(store) = ctx.store() {
            for li in &lost {
                match li.action {
                    LostAction::ReconciledExited => {
                        store.send(StoreCmd::Upsert(Box::new(rowmap::lingering_row(
                            &li.record,
                        ))));
                        // The reconcile is a real transition to EXITED → record it in the durable
                        // status history, mirroring the host-reported StatusUpdate(EXITED) path.
                        store.send(StoreCmd::AppendStatus {
                            host_id: li.record.host_id.to_string(),
                            instance_id: li.record.instance_id.as_str().to_string(),
                            ts: i64::try_from(now).unwrap_or(i64::MAX),
                            status: Status::Exited.as_str().to_string(),
                        });
                    }
                    LostAction::Finalized => {
                        store.send(StoreCmd::Finalize {
                            host_id: li.record.host_id.to_string(),
                            instance_id: li.record.instance_id.as_str().to_string(),
                            // Clamp the Coordinator ms-clock into the Store's i64 column (a value
                            // past i64::MAX would need a clock ~292M years past the epoch).
                            finalized_at: i64::try_from(now).unwrap_or(i64::MAX),
                        });
                    }
                }
            }
        }
        lost.len()
    };
    // Log outside the lock (a subscriber write must not stall the registry critical section).
    if count > 0 {
        tracing::info!(
            conn,
            count,
            "host-gone: reconciling the connection's instances to EXITED (lingering)"
        );
    }
}

/// The host control message loop. Reads inbound host requests **and** forwards
/// coordinator→host pushes (operator `ApplyMetadata`/`Terminate`/`FinalizeExited`, M4
/// line 77) enqueued on `hrx` by the ViewerHandler — both over the one framed connection,
/// multiplexed with [`tokio::select!`] (both `Framed::next` and `recv` are cancel-safe).
/// Returns how it ended.
async fn host_session(
    framed: &mut CoordFramed,
    codec: CodecId,
    conn: ConnId,
    mut hrx: Receiver<CoordToHost>,
    ctx: &CoordContext,
    mut shutdown: watch::Receiver<bool>,
) -> HostSessionEnd {
    // `host_id` is bound at the first ReserveId/Register and is the routing context for
    // this connection's subsequent (host_id-less) per-instance messages (§9.1).
    let mut bound_host: Option<HostId> = None;

    loop {
        tokio::select! {
            biased;
            // Coordinator drain (§5.3): the accept loop flipped the shutdown flag. End WITHOUT
            // applying host-gone — the host keeps running headless (§5.5/§15). `biased` + first
            // arm so a pending shutdown wins over an also-ready inbound/outbound arm and the
            // drain resolves promptly. [`coord_shutdown_requested`] resolves on the flag already
            // being `true` (a connection accepted mid-drain) OR the next flip to `true` OR the
            // sender dropping (the accept loop returned) — all mean "Coordinator is going away".
            () = coord_shutdown_requested(&mut shutdown) => {
                // Because this arm is `biased`-first, it can win over an also-ready `hrx.recv()`
                // — so an operator push (`Terminate`/`FinalizeExited`/`ApplyMetadata`) that was
                // already enqueued AND ACK'd to a viewer (`Kill`/`Dismiss` reply `ack_ok`) could
                // otherwise be dropped with the queue, never reaching the headless-surviving
                // host. Flush the queue before ending so an acked command still lands. A wedged
                // host is bounded per-frame ([`send_frame`]'s write) and overall by the outer
                // JoinSet `DRAIN_DEADLINE` backstop ([`crate::serve`]); a send error just stops
                // the flush (the host is gone — nothing to deliver to).
                flush_host_pushes(framed, &mut hrx, codec).await;
                return HostSessionEnd::CoordinatorShutdown;
            }
            // Inbound: a host request frame (or EOF).
            item = framed.next() => {
                let Some(item) = item else { return HostSessionEnd::Eof };
                let bytes = match item {
                    Ok(bytes) => bytes,
                    Err(e) => return HostSessionEnd::Frame(e),
                };
                let msg = match decode_body::<HostToCoord>(&bytes, codec) {
                    Ok(msg) => msg,
                    Err(e) => return HostSessionEnd::Decode(e),
                };
                let deregistered = matches!(msg, HostToCoord::Deregister { .. });

                let replies = match handle_host_msg(&msg, conn, &mut bound_host, ctx) {
                    MsgOutcome::Reply(replies) => replies,
                    MsgOutcome::Fatal(reason) => return HostSessionEnd::Protocol(reason),
                };
                for reply in replies {
                    if let Err(end) = send_frame(framed, &reply, codec).await {
                        return end;
                    }
                }
                if deregistered {
                    return HostSessionEnd::Deregistered;
                }
            }
            // Outbound: an operator push to forward to the host. `recv` yields `None` only
            // once every sender is dropped — but this connection's sender lives in the
            // context until the session ends, so that does not happen mid-loop (the branch
            // simply disables if it ever does, leaving the inbound arm to detect EOF).
            Some(push) = hrx.recv() => {
                if let Err(end) = send_frame(framed, &push, codec).await {
                    return end;
                }
            }
        }
    }
}

/// Resolve once the Coordinator has asked this connection to drain (§5.3): the shutdown flag is
/// already `true` (a connection accepted mid-drain), it flips to `true`, or the `watch::Sender`
/// is dropped (the accept loop returned). Mirrors the host-runtime `shutdown_signal` idiom
/// (`borrow_and_update` first so an already-set flag resolves immediately, without waiting for a
/// further `changed()`). It never resolves while the flag stays `false` — so the [`host_session`]
/// `select!` is driven solely by the inbound/outbound arms until the drain begins.
async fn coord_shutdown_requested(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow_and_update() {
        if shutdown.changed().await.is_err() {
            break; // sender dropped → the accept loop is gone → drain
        }
    }
}

/// On a Coordinator-drain close, flush the already-queued coordinator→host pushes to the host
/// before the session ends — so an operator `Kill`/`Dismiss` that already replied `ack_ok`
/// (having enqueued `Terminate`/`FinalizeExited`) still lands on the headless-surviving host
/// (§5.5/§15). Drains `hrx` non-blockingly (`try_recv`) and writes each with the normal per-frame
/// path ([`send_frame`], which bounds the write and skips an over-cap frame); a send error stops
/// the flush (the host is already gone).
///
/// AIDEV-NOTE: this closes the common race (a push enqueued+acked BEFORE the drain flush) but not
/// a residual one: a push enqueued AFTER the flush drains (the connection's sender is still
/// registered until [`run_host`] calls `unregister_host_sender` after this returns) is still lost.
/// That is acceptable and unchanged from prior semantics — an enqueue-ack has NEVER guaranteed
/// delivery across a Coordinator shutdown (the old code abandoned the entire queue at the process
/// `exit`). The recovery is the operator/successor path: the edit stands in the Registry (D17,
/// re-pushed on the host's next `Register` to the successor Coordinator), and a `Kill`/`Dismiss`
/// the host never received can be re-issued once it reconnects.
async fn flush_host_pushes(
    framed: &mut CoordFramed,
    hrx: &mut Receiver<CoordToHost>,
    codec: CodecId,
) {
    while let Ok(push) = hrx.try_recv() {
        if send_frame(framed, &push, codec).await.is_err() {
            break; // host gone mid-flush — nothing left to deliver to
        }
    }
}

/// Encode a `CoordToHost` with the negotiated codec and write it as one length-delimited
/// frame. Maps an (unrealistic) body-encode failure / a write failure (the host went away
/// mid-exchange) to the matching [`HostSessionEnd`] so the caller closes the connection.
///
/// An **over-cap** frame is skipped (logged), not sent — and the connection is **kept alive**.
/// The `LengthDelimitedCodec` would reject it on write with a local `ErrorKind::InvalidInput`
/// (NOT a peer-gone error), so sending it would either falsely reconcile a live host to EXITED
/// (`Write` → host-gone) or leave its record stuck owned by a dead conn. The only `CoordToHost`
/// frame that can grow is `ApplyMetadata` (operator `name` + `description`); `Terminate`/
/// `FinalizeExited` are tiny. Reachable only with an absurd operator name+description whose
/// combined `ApplyMetadata` overflows the 4 MiB cap — the host simply keeps its current
/// metadata (the operator edit still stands in the Registry, D17).
async fn send_frame(
    framed: &mut CoordFramed,
    msg: &CoordToHost,
    codec: CodecId,
) -> Result<(), HostSessionEnd> {
    let payload = encode_body(msg, codec).map_err(HostSessionEnd::Encode)?;
    let cap = framed.codec().max_frame_length();
    if payload.len() > cap {
        tracing::warn!(
            len = payload.len(),
            cap,
            "skipping an over-cap CoordToHost frame (connection kept alive)"
        );
        return Ok(());
    }
    framed
        .send(Bytes::from(payload))
        .await
        .map_err(HostSessionEnd::Write)?;
    Ok(())
}

/// The `host_id` an id-bearing request carries (`ReserveId`/`Register`); `None` for the
/// per-instance messages that rely on the connection's bound host (§9.1).
fn msg_host_id(msg: &HostToCoord) -> Option<HostId> {
    match msg {
        HostToCoord::ReserveId { host_id, .. } | HostToCoord::Register { host_id, .. } => {
            Some(*host_id)
        }
        _ => None,
    }
}

/// Apply one `HostToCoord` message to the Registry and return what to do with the
/// connection. The registry lock is held only for this synchronous call — never across
/// the caller's `.await` writes.
fn handle_host_msg(
    msg: &HostToCoord,
    conn: ConnId,
    bound_host: &mut Option<HostId>,
    ctx: &CoordContext,
) -> MsgOutcome {
    // Bind the connection's routing host once (§9.1: one persistent connection serves one
    // host). An id-bearing request that switches `host_id` mid-connection is a protocol
    // violation — close, rather than letting a later instance-id-only message be keyed to
    // the wrong host. (Binding is independent of whether the reserve/register is accepted.)
    if let Some(host_id) = msg_host_id(msg) {
        match *bound_host {
            None => *bound_host = Some(host_id),
            Some(bound) if bound != host_id => {
                return MsgOutcome::Fatal("host connection changed host_id mid-session");
            }
            Some(_) => {}
        }
    }

    let now = ctx.now_ms();
    let ttl_ms = u64::try_from(ctx.config().reserve_id_ttl().as_millis()).unwrap_or(u64::MAX);
    // Durable writes are accumulated under the registry lock and flushed **while still holding
    // it** (the store channel is unbounded → `send` is a non-blocking hand-off, so the durable
    // enqueue order tracks the mutation order — see the flush after the match, and the
    // AIDEV-NOTE on `spawn_store_owner`). Only built when persistence is available, so the
    // in-memory-only path stays allocation-free.
    let persisting = ctx.store().is_some();
    let mut persist: Vec<StoreCmd> = Vec::new();
    let mut reg = match ctx.registry().lock() {
        Ok(reg) => reg,
        // A poisoned registry (a prior handler panicked while holding it) is degenerate;
        // drop this message rather than propagate the panic.
        Err(_) => return MsgOutcome::Reply(Vec::new()),
    };

    let replies = match msg {
        HostToCoord::ReserveId {
            host_id,
            instance_id,
        } => {
            let key = (*host_id, instance_id.clone());
            let outcome = reg.reserve_id(&key, conn, now, ttl_ms);
            vec![CoordToHost::IdResult {
                ok: matches!(outcome, ReserveOutcome::Reserved),
                resample: matches!(outcome, ReserveOutcome::Collision),
            }]
        }
        HostToCoord::Register {
            host_id,
            host_label,
            instance_id,
            name,
            description,
            host_pid,
            program,
            argv_repr,
            cwd,
            started_at,
            attach_endpoint,
        } => {
            let key = (*host_id, instance_id.clone());
            let fields = RegisterFields {
                host_label: host_label.clone(),
                name: name.clone(),
                description: description.clone(),
                host_pid: *host_pid,
                program: program.clone(),
                argv_repr: argv_repr.clone(),
                cwd: cwd.clone(),
                started_at: *started_at,
                attach_endpoint: attach_endpoint.clone(),
            };
            match reg.register(&key, conn, fields, now) {
                RegisterOutcome::Accepted { apply_metadata } => {
                    // Persist the (re-)registered instance as a live row so a Coordinator
                    // restart reloads it (awaiting reconnect) with its D17 provenance (§12).
                    if persisting {
                        if let Some(rec) = reg.get(&key) {
                            persist.push(StoreCmd::Upsert(Box::new(rowmap::live_row(rec))));
                        }
                    }
                    let mut replies = vec![CoordToHost::Ack {
                        ok: true,
                        message: None,
                    }];
                    // D17: an operator edit overrode the host's value(s) → tell it to adopt.
                    if let Some(push) = apply_metadata {
                        replies.push(CoordToHost::ApplyMetadata {
                            instance_id: instance_id.clone(),
                            name: push.name,
                            description: push.description,
                        });
                    }
                    replies
                }
                RegisterOutcome::Collision => vec![CoordToHost::Ack {
                    ok: false,
                    message: Some(
                        "id collision: (host_id, instance_id) is registered or reserved by \
                         another connection"
                            .to_string(),
                    ),
                }],
            }
        }
        // Per-instance messages carry only `instance_id`; the key is (bound host, id), and
        // each registry op is **connection-owned** (a foreign connection sharing the
        // host_id cannot mutate this record, §5.2/§13). A message before any
        // ReserveId/Register (no bound host) has no routable key — dropped, no reply.
        HostToCoord::StatusUpdate {
            instance_id,
            status,
            status_summary,
            stall_hint,
            exit_code,
            exit_reason,
            activity_at: _,
        } => {
            if let Some(host_id) = *bound_host {
                let key = (host_id, instance_id.clone());
                let outcome = reg.apply_status(
                    &key,
                    conn,
                    StatusFields {
                        status: *status,
                        status_summary: status_summary.clone(),
                        // The host-supplied stall hint (§8.4) → the AttentionModel derives
                        // `attention_reason` from it on the dashboard tick (M4 line 78).
                        stall_hint: *stall_hint,
                        exit_code: *exit_code,
                        exit_reason: *exit_reason,
                    },
                    now,
                );
                // Persist only an update that actually applied (owned by this connection,
                // §5.2/§13): refresh the durable row, and append a status-history event on a
                // real transition (a same-status refresh does not bloat the history, §12).
                if persisting {
                    if let StatusOutcome::Applied { transitioned } = outcome {
                        if let Some(rec) = reg.get(&key) {
                            persist.push(StoreCmd::Upsert(Box::new(rowmap::live_row(rec))));
                        }
                        if transitioned {
                            persist.push(StoreCmd::AppendStatus {
                                host_id: host_id.to_string(),
                                instance_id: instance_id.as_str().to_string(),
                                ts: i64::try_from(now).unwrap_or(i64::MAX),
                                status: status.as_str().to_string(),
                            });
                        }
                    }
                }
            }
            Vec::new()
        }
        HostToCoord::Heartbeat { instance_id, ts: _ } => {
            if let Some(host_id) = *bound_host {
                reg.touch(&(host_id, instance_id.clone()), conn, now);
            }
            Vec::new()
        }
        HostToCoord::Deregister {
            instance_id,
            exit_code: _,
            reason: _,
        } => {
            if let Some(host_id) = *bound_host {
                let key = (host_id, instance_id.clone());
                // A clean `Deregister` REMOVES the canonical in-memory record (not lingering).
                // Since this slice now persists a live `active` row on Register/StatusUpdate,
                // the durable row must be converged too — else `load_dashboard` would resurrect
                // the finished session as an awaiting-reconnect ghost on the next restart (§12
                // anti-resurrection). Finalize it (mirrors `apply_dismiss`): off the dashboard
                // load-set, while keeping the id-no-reuse tombstone.
                if reg.deregister(&key, conn).is_some() && persisting {
                    persist.push(StoreCmd::Finalize {
                        host_id: host_id.to_string(),
                        instance_id: instance_id.as_str().to_string(),
                        finalized_at: i64::try_from(now).unwrap_or(i64::MAX),
                    });
                }
            }
            Vec::new()
        }
    };
    // Enqueue the durable writes built above while STILL holding the registry lock, so the
    // channel-enqueue order matches the registry-mutation order. The store channel is
    // unbounded, so `send` is a non-blocking hand-off (never I/O) — holding the lock across it
    // is safe and is what prevents a stale row snapshot from a concurrently-mutating handler
    // landing after a newer mutation (§12: the durable order must track the canonical order).
    if let Some(store) = ctx.store() {
        for cmd in persist {
            store.send(cmd);
        }
    }
    drop(reg);
    MsgOutcome::Reply(replies)
}

/// How a viewer dashboard session ended (for the trace).
#[derive(Debug)]
enum ViewerSessionEnd {
    /// The viewer closed the connection (clean EOF).
    Eof,
    /// A one-shot `Query` was answered with a `Dashboard`; the connection is closed (§9.2).
    QueryComplete,
    /// A one-shot `Diag` was answered with the JSON dump; the connection is closed (§16).
    DiagComplete,
    /// A subscribed viewer fell too far behind the dashboard delta stream (the §7.4
    /// slow-viewer-disconnect analog, M4 line 78); the connection is closed so it can reconnect
    /// with a fresh subscription. Two paths reach here: the fan-out hub dropped the viewer because
    /// its bounded queue overflowed (its `next_delta` then yields `None`), or a write to the
    /// viewer stalled past the `per_viewer_write_deadline` ([`send_viewer`]).
    Lagged,
    /// A frame-level read error (e.g. an over-budget frame rejected by the codec).
    Frame(std::io::Error),
    /// A message body failed to decode with the negotiated codec — a protocol violation.
    Decode(BodyError),
    /// A reply failed to encode (should-never-happen) — the connection is dropped.
    Encode(BodyError),
    /// Writing a reply failed (the viewer went away mid-exchange).
    Write(std::io::Error),
}

/// Serve a `VIEWER_COORD` dashboard connection (§5.2/§9.2; M4 lines 77–78). `codec` is the
/// body codec negotiated at `Hello`. Handles the operator's mutating requests (each `req_id`-
/// `Ack`'d), `GetHistory`, the one-shot `Query` `Dashboard`, and a `Subscribe` that streams the
/// **delta fan-out**: one full `Dashboard` snapshot then coalesced `InstanceAdded`/
/// `InstanceUpdated`/`InstanceRemoved` deltas pushed on the Coordinator's dashboard tick (the
/// AttentionModel derives each row's `attention_reason`, §8.4). A viewer is **not** a host:
/// operator edits are **Coordinator-authority** (by key, not connection-owned), so unlike
/// [`run_host`] there is no per-connection ownership to release on end — and the viewer's
/// dashboard subscription is released implicitly when its delta receiver drops (the next tick
/// prunes the closed sender).
pub async fn run_viewer(
    mut framed: CoordFramed,
    codec: CodecId,
    ctx: &CoordContext,
    shutdown: watch::Receiver<bool>,
) {
    let end = viewer_session(&mut framed, codec, ctx, shutdown).await;
    match end {
        ViewerSessionEnd::Eof => {
            tracing::debug!(
                coord_pid = ctx.pid(),
                "VIEWER_COORD connection closed (EOF)"
            )
        }
        ViewerSessionEnd::QueryComplete => {
            tracing::debug!(
                coord_pid = ctx.pid(),
                "VIEWER_COORD one-shot Query complete"
            )
        }
        ViewerSessionEnd::DiagComplete => {
            tracing::debug!(coord_pid = ctx.pid(), "VIEWER_COORD one-shot Diag complete")
        }
        ViewerSessionEnd::Lagged => {
            tracing::debug!(
                coord_pid = ctx.pid(),
                "VIEWER_COORD dashboard delta stream dropped (viewer too slow); closing"
            )
        }
        ViewerSessionEnd::Frame(e) => {
            tracing::debug!(coord_pid = ctx.pid(), error = %e, "VIEWER_COORD frame error")
        }
        ViewerSessionEnd::Decode(e) => {
            tracing::warn!(coord_pid = ctx.pid(), error = %e, "VIEWER_COORD message decode failed; dropping")
        }
        ViewerSessionEnd::Encode(e) => {
            tracing::warn!(coord_pid = ctx.pid(), error = %e, "VIEWER_COORD reply encode failed; dropping")
        }
        ViewerSessionEnd::Write(e) => {
            tracing::debug!(coord_pid = ctx.pid(), error = %e, "VIEWER_COORD write failed")
        }
    }
}

/// What handling one inbound viewer request decided about the session — kept separate from
/// the [`tokio::select!`] loop so the inbound *future* (`framed.next()`) never borrows
/// `deltas`, leaving the delta arm the sole holder of that borrow (no double mutable borrow).
enum ViewerStep {
    /// Keep serving (a request was `Ack`'d / answered).
    Continue,
    /// A `Subscribe` — start streaming the dashboard delta fan-out from this receiver. `None` on
    /// the degraded (poisoned-lock) path: the viewer got its snapshot and keeps serving requests
    /// but receives no live deltas (it is NOT a stream-closed signal).
    Subscribed(Option<Receiver<CoordToViewer>>),
    /// An `Unsubscribe` — stop streaming (drop the delta receiver).
    Unsubscribed,
    /// End the session with this reason (a one-shot `Query`, or a write/encode failure).
    End(ViewerSessionEnd),
}

/// The viewer dashboard message loop (§9.2). Services inbound requests **and** streams the
/// dashboard delta fan-out once subscribed, multiplexed with [`tokio::select!`] (both
/// `Framed::next` and `Receiver::recv` are cancel-safe). The delta receiver is `None` until a
/// `Subscribe` and is dropped on `Unsubscribe`/session end (the next dashboard tick prunes the
/// now-closed sender). Returns how it ended.
async fn viewer_session(
    framed: &mut CoordFramed,
    codec: CodecId,
    ctx: &CoordContext,
    mut shutdown: watch::Receiver<bool>,
) -> ViewerSessionEnd {
    let mut deltas: Option<Receiver<CoordToViewer>> = None;
    // Every write to the viewer is bounded by this deadline (§7.4/§14): a viewer whose socket
    // stalls past it is disconnected even while the handler is blocked *in the write* — the
    // realistic slow-viewer wedge, which the bounded delta queue alone cannot catch. Clamp a
    // pathological zero to a sane floor (mirroring the daemon ticks' `.max(..)` guards) so a
    // misconfigured `per_viewer_write_deadline_secs = 0` cannot `timeout(ZERO)` and disconnect
    // every healthy viewer on their first write.
    let write_deadline = ctx
        .config()
        .per_viewer_write_deadline()
        .max(std::time::Duration::from_secs(1));
    loop {
        tokio::select! {
            biased;
            // Coordinator drain (§5.3): the accept loop flipped the shutdown flag. A viewer has
            // no host-gone hazard (operator edits are Coordinator-authority, not connection-
            // owned — nothing to reconcile on close), so this simply ends the session like an
            // EOF; the viewer reconnects to the next Coordinator with a fresh snapshot (§5.5/
            // §15). `biased` + first arm so the drain resolves promptly even while a delta or
            // frame is also ready.
            () = coord_shutdown_requested(&mut shutdown) => {
                return ViewerSessionEnd::Eof;
            }
            // Inbound: a viewer request frame (or EOF). The future borrows only `framed`; the
            // `deltas` mutation happens in this body, after the delta future below is dropped.
            item = framed.next() => {
                let Some(item) = item else { return ViewerSessionEnd::Eof };
                let bytes = match item {
                    Ok(bytes) => bytes,
                    Err(e) => return ViewerSessionEnd::Frame(e),
                };
                let msg = match decode_body::<ViewerToCoord>(&bytes, codec) {
                    Ok(msg) => msg,
                    Err(e) => return ViewerSessionEnd::Decode(e),
                };
                match handle_viewer_msg(framed, codec, ctx, msg, write_deadline).await {
                    ViewerStep::Continue => {}
                    ViewerStep::Subscribed(rx) => deltas = rx,
                    ViewerStep::Unsubscribed => deltas = None,
                    ViewerStep::End(end) => return end,
                }
            }
            // Outbound: the next dashboard delta to forward to a subscribed viewer. `None`
            // means the fan-out hub dropped us for falling too far behind (§7.4 analog) →
            // close so the viewer reconnects with a fresh subscription. When not subscribed
            // this arm never fires ([`next_delta`] is `pending`).
            delta = next_delta(&mut deltas) => {
                match delta {
                    Some(d) => {
                        if let Err(end) = send_viewer(framed, &d, codec, write_deadline).await {
                            return end;
                        }
                    }
                    None => return ViewerSessionEnd::Lagged,
                }
            }
        }
    }
}

/// Await the next dashboard delta, or never resolve when the viewer is not subscribed — so the
/// [`viewer_session`] `select!` is driven solely by inbound frames until a `Subscribe`.
async fn next_delta(deltas: &mut Option<Receiver<CoordToViewer>>) -> Option<CoordToViewer> {
    match deltas {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// Handle one inbound `VIEWER_COORD` request: compute its reply and send it (each mutating
/// request a `req_id`-`Ack`, §9.2), returning what the session loop should do next. The
/// registry lock is taken only inside the synchronous `apply_*`/snapshot helpers and is
/// **never** held across the `.await` send / the `GetHistory` Store round-trip. Deliberately
/// does **not** take `deltas` — the `Subscribe`/`Unsubscribe` receiver mutation is returned via
/// [`ViewerStep`] and applied by the caller (so the inbound future never borrows it).
async fn handle_viewer_msg(
    framed: &mut CoordFramed,
    codec: CodecId,
    ctx: &CoordContext,
    msg: ViewerToCoord,
    write_deadline: std::time::Duration,
) -> ViewerStep {
    match msg {
        // `Subscribe` → one full snapshot now, then stream deltas (§9.2). The snapshot is taken
        // under the dashboard lock that registers this subscriber, so no delta is missed (see
        // [`crate::dashboard`]); it is sent before any delta because this body runs to
        // completion before the loop re-enters `select!`.
        ViewerToCoord::Subscribe => {
            let (rx, instances) = ctx.subscribe_dashboard();
            let reply = CoordToViewer::Dashboard { instances };
            match send_viewer(framed, &reply, codec, write_deadline).await {
                Ok(()) => ViewerStep::Subscribed(rx),
                Err(end) => ViewerStep::End(end),
            }
        }
        // `Query` → one-shot snapshot, then close (used to resolve `<name|id>`, §9.2). A fresh
        // projection (not a subscription) — `attach`/`kill`/`ls` want current state.
        ViewerToCoord::Query => {
            let reply = CoordToViewer::Dashboard {
                instances: dashboard_snapshot(ctx),
            };
            match send_viewer(framed, &reply, codec, write_deadline).await {
                Ok(()) => ViewerStep::End(ViewerSessionEnd::QueryComplete),
                Err(end) => ViewerStep::End(end),
            }
        }
        ViewerToCoord::SetName {
            req_id,
            host_id,
            instance_id,
            name,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_set_name(ctx, host_id, instance_id, name, req_id),
            )
            .await
        }
        ViewerToCoord::SetDescription {
            req_id,
            host_id,
            instance_id,
            description,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_set_description(ctx, host_id, instance_id, description, req_id),
            )
            .await
        }
        ViewerToCoord::SetNote {
            req_id,
            host_id,
            instance_id,
            note,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_set_note(ctx, host_id, instance_id, note, req_id),
            )
            .await
        }
        ViewerToCoord::SetManualLabel {
            req_id,
            host_id,
            instance_id,
            label,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_set_manual_label(ctx, host_id, instance_id, label, req_id),
            )
            .await
        }
        ViewerToCoord::Kill {
            req_id,
            host_id,
            instance_id,
            force,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_kill(ctx, host_id, instance_id, force, req_id, None),
            )
            .await
        }
        ViewerToCoord::KillGraced {
            req_id,
            host_id,
            instance_id,
            grace_ms,
            force,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_kill(ctx, host_id, instance_id, force, req_id, Some(grace_ms)),
            )
            .await
        }
        ViewerToCoord::Dismiss {
            req_id,
            host_id,
            instance_id,
        } => {
            send_or_end(
                framed,
                codec,
                write_deadline,
                &apply_dismiss(ctx, host_id, instance_id, req_id),
            )
            .await
        }
        ViewerToCoord::GetHistory {
            host_id,
            instance_id,
            limit,
        } => {
            let events = history_events(ctx, host_id, &instance_id, limit).await;
            let reply = CoordToViewer::History {
                host_id,
                instance_id,
                events,
            };
            send_or_end(framed, codec, write_deadline, &reply).await
        }
        // One-shot diagnostics (§16): reply with the JSON dump, then CLOSE (like
        // `Query` — this is not a subscription).
        ViewerToCoord::Diag => {
            let reply = apply_diag(ctx);
            match send_viewer(framed, &reply, codec, write_deadline).await {
                Ok(()) => ViewerStep::End(ViewerSessionEnd::DiagComplete),
                Err(end) => ViewerStep::End(end),
            }
        }
        // `Unsubscribe` carries no `req_id` (no reply) — just stop streaming deltas.
        ViewerToCoord::Unsubscribe => ViewerStep::Unsubscribed,
    }
}

/// Send one reply frame, mapping the outcome to a [`ViewerStep`] (continue on success, end on a
/// write/encode/deadline failure) — the common tail of every request-with-one-reply arm.
async fn send_or_end(
    framed: &mut CoordFramed,
    codec: CodecId,
    write_deadline: std::time::Duration,
    reply: &CoordToViewer,
) -> ViewerStep {
    match send_viewer(framed, reply, codec, write_deadline).await {
        Ok(()) => ViewerStep::Continue,
        Err(end) => ViewerStep::End(end),
    }
}

/// Encode a `CoordToViewer` with the negotiated codec and write it as one length-delimited frame,
/// **bounded by `write_deadline`** (§7.4/§14 per-viewer write deadline). An encode/write failure
/// maps to the matching [`ViewerSessionEnd`]; a write that stalls past the deadline maps to
/// [`ViewerSessionEnd::Lagged`] (the viewer's socket is wedged — disconnect so it reconnects).
/// Bounding the write is what makes the slow-viewer disconnect prompt: a handler blocked here on a
/// wedged socket would otherwise never observe the fan-out hub dropping its (overflowed) queue.
async fn send_viewer(
    framed: &mut CoordFramed,
    msg: &CoordToViewer,
    codec: CodecId,
    write_deadline: std::time::Duration,
) -> Result<(), ViewerSessionEnd> {
    let payload = encode_body(msg, codec).map_err(ViewerSessionEnd::Encode)?;
    match tokio::time::timeout(write_deadline, framed.send(Bytes::from(payload))).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(ViewerSessionEnd::Write(e)),
        Err(_elapsed) => Err(ViewerSessionEnd::Lagged),
    }
}

/// The current dashboard snapshot (every registered instance → its `VIEWER_COORD` row). A
/// poisoned registry mutex degrades to an empty snapshot rather than propagating the panic.
fn dashboard_snapshot(ctx: &CoordContext) -> Vec<InstanceInfo> {
    match ctx.registry().lock() {
        Ok(reg) => reg.records().map(viewmap::instance_info).collect(),
        Err(_) => Vec::new(),
    }
}

/// Assemble the `crawmux diag` JSON dump (§16): the coordinator's pid + on-disk
/// lock marker, the full registry rows (the same redaction-safe `InstanceInfo`
/// as the dashboard — no argv/token/detail), and the active id reservations.
fn apply_diag(ctx: &CoordContext) -> CoordToViewer {
    let now = ctx.now_ms();
    let (instances, reservations) = match ctx.registry().lock() {
        Ok(reg) => (
            reg.records()
                .map(viewmap::instance_info)
                .collect::<Vec<_>>(),
            reg.reservation_diag(now),
        ),
        Err(_) => (Vec::new(), Vec::new()),
    };
    // The on-disk lock marker (passive read; does not touch the flock we hold).
    let lock =
        crate::election::read_lock_marker(&ctx.config().resolve_runtime_dir().join("coord.lock"))
            .ok();
    let reservations_json: Vec<_> = reservations
        .iter()
        .map(|(host, id, expires_at, active)| {
            serde_json::json!({
                "host_id": host.to_string(),
                "instance_id": id.to_string(),
                "expires_at_ms": expires_at,
                "active": active,
            })
        })
        .collect();
    let value = serde_json::json!({
        "now_ms": now,
        "coordinator": {
            "pid": std::process::id(),
            "lock": lock,
        },
        "live_instances": instances.len(),
        "reservations_count": reservations.len(),
        "instances": instances,
        "reservations": reservations_json,
    });
    let json = serde_json::to_string_pretty(&value).unwrap_or_else(|_| "{}".to_string());
    CoordToViewer::Diag { json }
}

/// A success `Ack` echoing `req_id`.
fn ack_ok(req_id: ReqId) -> CoordToViewer {
    CoordToViewer::Ack {
        req_id,
        ok: true,
        message: None,
    }
}

/// A failure `Ack` echoing `req_id`, carrying an operator-facing reason.
fn ack_fail(req_id: ReqId, message: &str) -> CoordToViewer {
    CoordToViewer::Ack {
        req_id,
        ok: false,
        message: Some(message.to_string()),
    }
}

/// `SetName` (D17): set the operator name + provenance, **persist** it (so the rename — and
/// its operator provenance — survives a Coordinator restart, §12/§18), then push
/// `ApplyMetadata` so a live host adopts the rename immediately (a host re-`Register` would
/// adopt it anyway via the registry's [`RegisterOutcome`] push, but a running host needs it now).
fn apply_set_name(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    name: String,
    req_id: ReqId,
) -> CoordToViewer {
    let key = (host_id, instance_id.clone());
    let owner = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        if !reg.set_operator_name(&key, name.clone()) {
            return ack_fail(req_id, "unknown instance");
        }
        // Persist under the lock so the durable enqueue order matches the mutation order (see
        // [`persist_under_lock`]) — a concurrent host StatusUpdate cannot land a stale snapshot
        // after this rename and clobber the operator provenance on disk.
        persist_under_lock(ctx, &reg, &key);
        reg.owner_conn(&key)
    };
    push_apply_metadata(ctx, owner, instance_id, Some(name), None);
    ack_ok(req_id)
}

/// `SetDescription` (D17), the description twin of [`apply_set_name`].
fn apply_set_description(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    description: String,
    req_id: ReqId,
) -> CoordToViewer {
    let key = (host_id, instance_id.clone());
    let owner = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        if !reg.set_operator_description(&key, description.clone()) {
            return ack_fail(req_id, "unknown instance");
        }
        persist_under_lock(ctx, &reg, &key);
        reg.owner_conn(&key)
    };
    push_apply_metadata(ctx, owner, instance_id, None, Some(description));
    ack_ok(req_id)
}

/// Push `ApplyMetadata` to the owning host connection (if any) so it adopts an operator
/// edit. A push to [`UNOWNED_CONN`] or a gone host simply finds no sender — the edit still
/// stands in the Registry and is re-pushed on the host's next `Register`.
fn push_apply_metadata(
    ctx: &CoordContext,
    owner: Option<ConnId>,
    instance_id: crawmux_core::ids::InstanceId,
    name: Option<String>,
    description: Option<String>,
) {
    if let Some(conn) = owner {
        if conn != UNOWNED_CONN {
            // Best-effort: a gone host re-adopts the edit on its next `Register` anyway.
            let _ = ctx.push_to_host(
                conn,
                CoordToHost::ApplyMetadata {
                    instance_id,
                    name,
                    description,
                },
            );
        }
    }
}

/// `SetNote` — a Coordinator-owned field (never pushed to the host). Persisted to the durable
/// `notes` table (§12), so the note reloads after a restart; an **empty** note clears it
/// (deleting the row), matching the registry's empty-clears semantics.
fn apply_set_note(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    note: String,
    req_id: ReqId,
) -> CoordToViewer {
    let key = (host_id, instance_id);
    let updated_at = i64::try_from(ctx.now_ms()).unwrap_or(i64::MAX);
    let existed = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        if reg.set_note(&key, note.clone()) {
            // Persist under the lock (the `notes` write order matches the mutation order).
            if let Some(store) = ctx.store() {
                store.send(StoreCmd::SetNote {
                    host_id: key.0.to_string(),
                    instance_id: key.1.as_str().to_string(),
                    note,
                    updated_at,
                });
            }
            true
        } else {
            false
        }
    };
    if existed {
        ack_ok(req_id)
    } else {
        ack_fail(req_id, "unknown instance")
    }
}

/// `SetManualLabel` — a Coordinator-owned field (§8.5), the note twin of [`apply_set_note`].
/// The label lives on the instance row, so it persists via an `Upsert` (not the `notes` table).
fn apply_set_manual_label(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    label: String,
    req_id: ReqId,
) -> CoordToViewer {
    let key = (host_id, instance_id);
    {
        let Ok(mut reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        if !reg.set_manual_label(&key, label) {
            return ack_fail(req_id, "unknown instance");
        }
        persist_under_lock(ctx, &reg, &key);
    }
    ack_ok(req_id)
}

/// Persist `key`'s current live row to the Store after an operator edit (best-effort). Call
/// **while still holding the registry lock**: the unbounded store channel makes `send` a
/// non-blocking hand-off, so enqueuing here (rather than after releasing the lock) makes the
/// durable write order match the registry-mutation order — a concurrently-mutating handler can
/// never land a stale row snapshot after this edit and clobber it on disk (§12). A `None` row
/// (no persistence / vanished record) is a no-op; the clone is skipped when there is no Store.
fn persist_under_lock(ctx: &CoordContext, reg: &Registry, key: &InstanceKey) {
    let Some(store) = ctx.store() else {
        return; // no persistence → skip the clone
    };
    if let Some(rec) = reg.get(key) {
        store.send(StoreCmd::Upsert(Box::new(rowmap::live_row(rec))));
    }
}

/// `Kill` → `Terminate`: deliver a teardown request to the owning host (which signals the
/// child, escalating to SIGKILL after the grace — the host-side reaction is M4 line 80).
/// A running instance whose host connection is gone, an already-EXITED instance, or an
/// unknown id each yields a failure `Ack` so the operator sees why nothing happened.
fn apply_kill(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    force: bool,
    req_id: ReqId,
    grace_override: Option<u32>,
) -> CoordToViewer {
    let key = (host_id, instance_id.clone());
    let owner = {
        let Ok(reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        match reg.get(&key) {
            None => return ack_fail(req_id, "unknown instance"),
            Some(rec) if rec.status == Status::Exited => {
                return ack_fail(req_id, "instance has already exited; dismiss it instead");
            }
            Some(rec) => rec.owner_conn(),
        }
    };
    if owner == UNOWNED_CONN {
        return ack_fail(req_id, "the instance's host connection is gone");
    }
    // A per-kill `--grace <s>` override (KillGraced), else the §14 configured grace.
    let grace_ms = grace_override.unwrap_or_else(|| {
        u32::try_from(ctx.config().kill_grace().as_millis()).unwrap_or(u32::MAX)
    });
    let delivered = ctx.push_to_host(
        owner,
        CoordToHost::Terminate {
            instance_id,
            grace_ms,
            force,
        },
    );
    if delivered {
        ack_ok(req_id)
    } else {
        // `push_to_host` failed: the host is gone, or connected but wedged (its bounded push
        // queue is full because it is not draining coord.sock).
        ack_fail(
            req_id,
            "could not deliver to the instance's host (gone or not responding)",
        )
    }
}

/// `Dismiss` → `FinalizeExited`: by Coordinator authority, remove an EXITED-lingering
/// instance from the Registry, finalize it in the durable Store (the id-no-reuse tombstone,
/// §12), and notify the still-live host (if any) so it unlinks + exits (host reaction is M4
/// line 80). A running or unknown instance yields a failure `Ack`.
fn apply_dismiss(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: crawmux_core::ids::InstanceId,
    req_id: ReqId,
) -> CoordToViewer {
    let key = (host_id, instance_id);
    let now = ctx.now_ms();
    let removed = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return ack_fail(req_id, "coordinator registry unavailable");
        };
        let record = match reg.dismiss(&key) {
            DismissOutcome::Unknown => return ack_fail(req_id, "unknown instance"),
            DismissOutcome::NotExited => {
                return ack_fail(req_id, "instance is still running; kill it first");
            }
            DismissOutcome::Dismissed(record) => record,
        };
        store_finalize(ctx, &record, now); // under the lock: enqueue in mutation order
        record
    };
    notify_host_finalize(ctx, &removed);
    ack_ok(req_id)
}

/// Enqueue the durable-Store finalize for a just-removed EXITED record (the §12
/// id-no-reuse tombstone; also reaps the operator note atomically). Call **under the
/// held registry lock** so it enqueues in mutation order, after any in-flight upsert
/// for this key (best-effort; the in-memory removal is canonical). Shared by the
/// manual `Dismiss` and the linger sweep.
fn store_finalize(ctx: &CoordContext, record: &InstanceRecord, now: u64) {
    if let Some(store) = ctx.store() {
        store.send(StoreCmd::Finalize {
            host_id: record.host_id.to_string(),
            instance_id: record.instance_id.as_str().to_string(),
            finalized_at: i64::try_from(now).unwrap_or(i64::MAX),
        });
    }
}

/// Notify a just-finalized instance's still-live host (a host-reported linger keeps
/// its connection) so it unlinks its sockets + exits (→ `InstanceRemoved`, host
/// reaction M4 line 80). A host-gone linger is already disowned (`UNOWNED_CONN`), so
/// there is nothing to notify. Best-effort — the in-memory removal + Store finalize
/// are authoritative. Call **after** releasing the registry lock.
fn notify_host_finalize(ctx: &CoordContext, record: &InstanceRecord) {
    if record.owner_conn() != UNOWNED_CONN {
        let _ = ctx.push_to_host(
            record.owner_conn(),
            CoordToHost::FinalizeExited {
                instance_id: record.instance_id.clone(),
            },
        );
    }
}

/// The EXITED **linger-timer sweep** (§11.4, checklist line 121): by Coordinator
/// authority, finalize every EXITED-lingering instance whose configured
/// `exited_linger` has elapsed since it became EXITED (`last_status_change_at`),
/// exactly as a manual `Dismiss` would — remove it from the Registry, finalize it in
/// the durable Store, and notify the still-live host so it unlinks + exits (→
/// `InstanceRemoved`). A `None` linger (the default, keep-until-dismissed) disarms
/// the timer entirely. Driven by the reconciler tick ([`crate::daemon`]); the
/// granularity is the reconciler cadence, which is ample for a linger timeout.
pub fn finalize_expired_lingers(ctx: &CoordContext) {
    let Some(linger) = ctx.config().exited_linger() else {
        return; // keep-until-dismissed: the timer is disarmed
    };
    let now = ctx.now_ms();
    let linger_ms = u64::try_from(linger.as_millis()).unwrap_or(u64::MAX);
    let removed: Vec<Box<InstanceRecord>> = {
        let Ok(mut reg) = ctx.registry().lock() else {
            return;
        };
        // Collect the expired EXITED keys first (this ends the immutable `records()`
        // borrow), then dismiss + Store-finalize each under the same lock.
        let expired: Vec<InstanceKey> = reg
            .records()
            .filter(|r| r.status == Status::Exited)
            .filter(|r| now.saturating_sub(r.last_status_change_at) >= linger_ms)
            .map(|r| (r.host_id, r.instance_id.clone()))
            .collect();
        let mut removed = Vec::with_capacity(expired.len());
        for key in &expired {
            if let DismissOutcome::Dismissed(record) = reg.dismiss(key) {
                store_finalize(ctx, &record, now);
                removed.push(record);
            }
        }
        removed
    };
    for record in &removed {
        notify_host_finalize(ctx, record);
        tracing::info!(
            instance = %record.instance_id,
            coord_pid = ctx.pid(),
            "EXITED linger timer expired: finalized the instance"
        );
    }
}

/// Read an instance's status history from the Store (chronological), mapping each persisted
/// event to a wire [`HistoryEvent`]. A row with an unparseable status is skipped; with no
/// Store (in-memory-only / a test context) the history is empty. Status-event **append** lands
/// on each host `StatusUpdate` transition (M4 line 81 / [`handle_host_msg`]), so this returns
/// the accumulated transitions for a persisted instance.
async fn history_events(
    ctx: &CoordContext,
    host_id: HostId,
    instance_id: &crawmux_core::ids::InstanceId,
    limit: Option<u32>,
) -> Vec<HistoryEvent> {
    let Some(store) = ctx.store() else {
        return Vec::new();
    };
    let events = store
        .get_history(host_id.to_string(), instance_id.as_str().to_string(), limit)
        .await;
    events
        .into_iter()
        .filter_map(|e| {
            Status::parse(&e.status).map(|status| HistoryEvent {
                // A negative persisted ts (never written by us) floors to 0.
                ts: u64::try_from(e.ts).unwrap_or(0),
                status,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::InstanceKey;
    use crawmux_core::config::Config;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::wire::{ArgvRepr, AttachEndpoint};
    use crawmux_proto::codec::{length_delimited, COORD_MAX_FRAME};
    use std::sync::Arc;

    fn iid() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    fn frame(stream: UnixStream) -> CoordFramed {
        Framed::new(stream, length_delimited(COORD_MAX_FRAME))
    }

    /// Run the HostHandler on the **loop-live** path — a shutdown receiver whose flag never
    /// flips (its sender is leaked for the call's lifetime, so `coord_shutdown_requested` never
    /// resolves). This is the normal per-connection path every existing test exercises; the
    /// Coordinator-drain path (flag → `true`) is proved in [`crate::serve`]'s drain tests.
    async fn run_host_live(framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
        let (tx, rx) = watch::channel(false);
        // Keep the sender alive for the whole session so `changed()` never errors (which would
        // itself signal shutdown); it drops when this future completes.
        run_host(framed, codec, ctx, rx).await;
        drop(tx);
    }

    /// Send a `HostToCoord` as a postcard length-delimited frame (the client side).
    async fn send(framed: &mut CoordFramed, msg: &HostToCoord) {
        let bytes = encode_body(msg, CodecId::Postcard).unwrap();
        framed.send(Bytes::from(bytes)).await.unwrap();
    }

    /// Read the next `CoordToHost` reply frame (the client side). Bounded so a
    /// regression that never sends the expected frame FAILS fast instead of hanging CI.
    async fn recv(framed: &mut CoordFramed) -> CoordToHost {
        let f = tokio::time::timeout(std::time::Duration::from_secs(15), framed.next())
            .await
            .expect("a reply frame within 15s (a dropped frame would otherwise hang)")
            .expect("a reply frame")
            .expect("a readable frame");
        decode_body(&f, CodecId::Postcard).unwrap()
    }

    fn register_msg(host: HostId, name: &str) -> HostToCoord {
        HostToCoord::Register {
            host_id: host,
            host_label: "laptop".into(),
            instance_id: iid(),
            name: name.into(),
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

    #[tokio::test]
    async fn reserve_register_status_then_deregister_round_trips_through_the_handler() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);

        // ReserveId -> IdResult ok.
        send(
            &mut c,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        let r: CoordToHost = recv(&mut c).await;
        assert!(matches!(
            r,
            CoordToHost::IdResult {
                ok: true,
                resample: false
            }
        ));

        // Register -> Ack ok; the registration is committed by the time the Ack lands.
        send(&mut c, &register_msg(host, "build")).await;
        let r: CoordToHost = recv(&mut c).await;
        assert!(matches!(r, CoordToHost::Ack { ok: true, .. }));
        {
            let reg = ctx.registry().lock().unwrap();
            assert!(reg.is_registered(&key));
            assert_eq!(reg.get(&key).unwrap().name(), "build");
        }

        // StatusUpdate (no reply) updates the record.
        send(
            &mut c,
            &HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: crawmux_core::status::Status::Working,
                status_summary: None,
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
                activity_at: 1_700_000_000_500,
            },
        )
        .await;

        // Deregister (no reply) removes it, then the handler returns.
        send(
            &mut c,
            &HostToCoord::Deregister {
                instance_id: iid(),
                exit_code: Some(0),
                reason: "done".into(),
            },
        )
        .await;
        drop(c); // EOF after the buffered frames
        handler.await.unwrap();
        assert!(!ctx.registry().lock().unwrap().is_registered(&key));
        assert_eq!(ctx.registry().lock().unwrap().live_instance_count(), 0);
    }

    #[tokio::test]
    async fn a_skewed_host_timestamp_on_the_wire_never_reaches_the_dashboard() {
        // §79/D39b + §18 end-to-end: the host sends a wildly skewed `started_at` (far-future
        // `u64::MAX`) on `Register` and a skewed `activity_at` (`1`) on `StatusUpdate`. The
        // projected dashboard row must carry the **Coordinator's** wall clock for both
        // `started_at` and `last_activity_at`, never the host-authored values — so a skewed
        // host clock cannot corrupt the displayed/ordered dashboard.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);

        let t0 = ctx.now_ms();

        // Register with a far-future host `started_at`.
        send(
            &mut c,
            &HostToCoord::Register {
                host_id: host,
                host_label: "laptop".into(),
                instance_id: iid(),
                name: "build".into(),
                description: "d".into(),
                host_pid: 4242,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 1,
                },
                cwd: "/home/u/proj".into(),
                started_at: u64::MAX, // skewed far-future host clock
                attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));

        // A StatusUpdate (no reply) with a skewed host `activity_at`.
        send(
            &mut c,
            &HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: crawmux_core::status::Status::Working,
                status_summary: None,
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
                activity_at: 1, // skewed past host clock
            },
        )
        .await;

        // Sync barrier: a `ReserveId` for a DIFFERENT id replies, and frames are processed in
        // order, so by the time its `IdResult` lands the prior StatusUpdate has been applied.
        // (A 2nd id never touches the registered instance's record.)
        send(
            &mut c,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: InstanceId::parse("23456789").unwrap(),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::IdResult { ok: true, .. }
        ));

        let t1 = ctx.now_ms();

        // Project the dashboard row and assert the Coordinator clock, never the host values.
        let info = {
            let reg = ctx.registry().lock().unwrap();
            crate::viewmap::instance_info(reg.get(&key).expect("registered"))
        };
        assert!(
            (t0..=t1).contains(&info.started_at),
            "started_at must be the Coordinator clock ({t0}..={t1}), got {}",
            info.started_at
        );
        assert!(
            (t0..=t1).contains(&info.last_activity_at),
            "last_activity_at must be the Coordinator clock ({t0}..={t1}), got {}",
            info.last_activity_at
        );
        assert_ne!(
            info.started_at,
            u64::MAX,
            "the host's far-future started_at must not surface on the dashboard"
        );
        assert_ne!(
            info.last_activity_at, 1,
            "the host's skewed activity_at must not surface on the dashboard"
        );

        drop(c);
        handler.await.unwrap();
    }

    #[tokio::test]
    async fn a_bare_eof_reconciles_a_running_instance_to_exited_lingering() {
        // §5.5 host-gone (operator decision): the host crashed (bare EOF, no Deregister) →
        // its running instance is reconciled to EXITED (lingering) and kept for the operator.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));

        // The host vanishes: drop the client with NO Deregister → a bare EOF.
        drop(c);
        handler.await.unwrap();

        let reg = ctx.registry().lock().unwrap();
        let rec = reg
            .get(&key)
            .expect("a host-gone running instance is kept (lingering)");
        assert_eq!(rec.status, crawmux_core::status::Status::Exited);
        assert_eq!(rec.exit_reason, Some(ExitReason::Other));
        assert_eq!(rec.liveness, crawmux_core::status::Liveness::Stale);
    }

    #[tokio::test]
    async fn a_bare_eof_removes_an_already_lingering_instance() {
        // A host that crashes while its instance is ALREADY EXITED-lingering → the linger
        // ends (the host kept it alive); the record is removed (finalized in the Store).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        // The program exits → EXITED-lingering (the host keeps the control connection).
        send(
            &mut c,
            &HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: crawmux_core::status::Status::Exited,
                status_summary: None,
                stall_hint: None,
                exit_code: Some(0),
                exit_reason: Some(ExitReason::NonzeroExit),
                activity_at: 1_700_000_000_500,
            },
        )
        .await;
        // Now the host itself crashes (bare EOF after the buffered StatusUpdate).
        drop(c);
        handler.await.unwrap();

        assert!(
            !ctx.registry().lock().unwrap().is_registered(&key),
            "an already-lingering instance is removed when its host vanishes"
        );
    }

    #[tokio::test]
    async fn a_second_connection_reserving_the_same_id_is_told_to_resample() {
        // The reservation is connection-bound (§5.2): a different control connection
        // reserving the same live id is a collision -> resample.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();

        let (client1, server1) = UnixStream::pair().unwrap();
        let ctx_a = Arc::clone(&ctx);
        let h1 =
            tokio::spawn(
                async move { run_host_live(frame(server1), CodecId::Postcard, &ctx_a).await },
            );
        let mut c1 = frame(client1);
        send(
            &mut c1,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c1).await,
            CoordToHost::IdResult { ok: true, .. }
        ));

        // A second connection reserves the SAME id while the first's reservation is live.
        let (client2, server2) = UnixStream::pair().unwrap();
        let ctx_b = Arc::clone(&ctx);
        let h2 =
            tokio::spawn(
                async move { run_host_live(frame(server2), CodecId::Postcard, &ctx_b).await },
            );
        let mut c2 = frame(client2);
        send(
            &mut c2,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(
            matches!(
                recv(&mut c2).await,
                CoordToHost::IdResult {
                    ok: false,
                    resample: true
                }
            ),
            "the second reservation of a live id must be told to resample"
        );

        // When the FIRST connection drops, its reservation is released, so the id frees.
        drop(c1);
        h1.await.unwrap();
        send(
            &mut c2,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(
            matches!(recv(&mut c2).await, CoordToHost::IdResult { ok: true, .. }),
            "after the holder disconnects, the id is reservable again"
        );
        drop(c2);
        h2.await.unwrap();
    }

    #[tokio::test]
    async fn operator_rename_then_host_reregister_pushes_apply_metadata() {
        // D17 end-to-end through the handler: an operator rename (simulated directly on
        // the registry, as the ViewerHandler will do at line 77) wins over a host
        // re-register, and the host is told to adopt it via ApplyMetadata.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);

        send(&mut c, &register_msg(host, "host-name")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        // Operator renames it.
        assert!(ctx
            .registry()
            .lock()
            .unwrap()
            .set_operator_name(&key, "operator-name".into()));

        // The host re-registers (e.g. after a reconnect) with its own name.
        send(&mut c, &register_msg(host, "host-name")).await;
        // First the Ack...
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        // ...then the ApplyMetadata telling the host to adopt the operator's name.
        match recv(&mut c).await {
            CoordToHost::ApplyMetadata {
                name, description, ..
            } => {
                assert_eq!(name.as_deref(), Some("operator-name"));
                assert_eq!(description, None);
            }
            other => panic!("expected ApplyMetadata, got {other:?}"),
        }
        assert_eq!(
            ctx.registry().lock().unwrap().get(&key).unwrap().name(),
            "operator-name"
        );
        drop(c);
        handler.await.unwrap();
    }

    #[tokio::test]
    async fn a_foreign_connection_cannot_deregister_another_connections_instance() {
        // §5.2/§13 regression: a host_id is shared by every instance on a machine, so a
        // SECOND connection (same host_id) must NOT be able to deregister the first
        // connection's live instance by key alone.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate(); // the shared machine host_id
        let key: InstanceKey = (host, iid());

        // conn1 registers the instance.
        let (client1, server1) = UnixStream::pair().unwrap();
        let ctx_a = Arc::clone(&ctx);
        let h1 =
            tokio::spawn(
                async move { run_host_live(frame(server1), CodecId::Postcard, &ctx_a).await },
            );
        let mut c1 = frame(client1);
        send(&mut c1, &register_msg(host, "owned")).await;
        assert!(matches!(
            recv(&mut c1).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        assert!(ctx.registry().lock().unwrap().is_registered(&key));

        // conn2 (same host_id) reserves the same id — it collides (binding conn2 to the
        // host) — then tries to deregister conn1's instance.
        let (client2, server2) = UnixStream::pair().unwrap();
        let ctx_b = Arc::clone(&ctx);
        let h2 =
            tokio::spawn(
                async move { run_host_live(frame(server2), CodecId::Postcard, &ctx_b).await },
            );
        let mut c2 = frame(client2);
        send(
            &mut c2,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c2).await,
            CoordToHost::IdResult { ok: false, .. }
        ));
        send(
            &mut c2,
            &HostToCoord::Deregister {
                instance_id: iid(),
                exit_code: None,
                reason: "not mine to drop".into(),
            },
        )
        .await;
        drop(c2); // EOF after the (no-reply) Deregister; h2 processes it then returns
        h2.await.unwrap();

        // conn1's registration MUST survive the foreign deregister attempt.
        assert!(
            ctx.registry().lock().unwrap().is_registered(&key),
            "a foreign connection must not deregister the owner's instance"
        );
        drop(c1);
        h1.await.unwrap();
    }

    #[tokio::test]
    async fn a_connection_that_switches_host_id_is_closed() {
        // §9.1: one persistent connection serves one host. Switching host_id mid-session
        // is a protocol violation → the connection is closed (no reply).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host1 = HostId::generate();
        let host2 = HostId::generate();

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);

        send(
            &mut c,
            &HostToCoord::ReserveId {
                host_id: host1,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::IdResult { ok: true, .. }
        ));

        // A Register on a DIFFERENT host_id must close the connection without a reply.
        send(&mut c, &register_msg(host2, "switched")).await;
        assert!(
            c.next().await.is_none(),
            "the connection must be closed after a host_id switch (no reply)"
        );
        handler.await.unwrap();
    }

    #[test]
    fn host_session_end_is_host_gone_distinguishes_peer_gone_from_local_write_errors() {
        use std::io::{Error, ErrorKind};
        // A bare EOF is host-gone → the §5.5 reconcile fires (the line-77 push channel can also
        // surface a host crash as a Write instead of an EOF, depending on which select! arm
        // fires first).
        assert!(host_session_end_is_host_gone(&HostSessionEnd::Eof));
        // A write failure is host-gone ONLY for genuinely peer-gone error kinds.
        for kind in [
            ErrorKind::BrokenPipe,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::NotConnected,
        ] {
            assert!(
                host_session_end_is_host_gone(&HostSessionEnd::Write(Error::from(kind))),
                "{kind:?} means the peer is gone"
            );
        }
        // A LOCAL framing error — the codec rejecting an over-cap outbound frame with
        // InvalidInput — is NOT host-gone: it must never reconcile a still-alive host to EXITED.
        assert!(!host_session_end_is_host_gone(&HostSessionEnd::Write(
            Error::from(ErrorKind::InvalidInput)
        )));
        // The ends where WE close on a possibly-still-alive host are NOT host-gone (the
        // periodic Reconciler is their safety net).
        assert!(!host_session_end_is_host_gone(
            &HostSessionEnd::Deregistered
        ));
        assert!(!host_session_end_is_host_gone(&HostSessionEnd::Protocol(
            "x"
        )));
        assert!(!host_session_end_is_host_gone(&HostSessionEnd::Frame(
            Error::from(ErrorKind::InvalidData)
        )));
        assert!(!host_session_end_is_host_gone(&HostSessionEnd::Decode(
            BodyError::TrailingBytes(0)
        )));
    }

    #[tokio::test]
    async fn a_push_racing_a_host_crash_still_reconciles_the_instance() {
        // Regression (line 77): when the host has crashed, the session may end via the
        // outbound push branch (HostSessionEnd::Write) instead of a bare EOF, depending on
        // which select! arm fires first. BOTH are host-gone, so whichever ends the session the
        // instance must be reconciled to EXITED (lingering) and disowned — never left owned by
        // a dead conn (which would also have let a Kill return a success Ack with no effect).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handle =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        let conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();

        // The host vanishes, then an operator Kill enqueues a Terminate push at the dead conn.
        drop(c);
        let _ = ctx.push_to_host(
            conn,
            CoordToHost::Terminate {
                instance_id: iid(),
                grace_ms: 5000,
                force: false,
            },
        );
        handle.await.unwrap();

        let reg = ctx.registry().lock().unwrap();
        let rec = reg
            .get(&key)
            .expect("a host-gone instance is kept (lingering), not left owned by a dead conn");
        assert_eq!(rec.status, Status::Exited);
        assert_eq!(rec.exit_reason, Some(ExitReason::Other));
        assert_eq!(
            rec.owner_conn(),
            UNOWNED_CONN,
            "the dead connection is disowned"
        );
    }

    #[tokio::test]
    async fn a_coordinator_drain_flushes_an_already_queued_push_to_the_host_before_ending() {
        // Review finding (Codex): a viewer Kill/Dismiss enqueues a Terminate/FinalizeExited via
        // push_to_host AND replies ack_ok to the operator; if the Coordinator then drains, the
        // biased shutdown arm can win over the ready hrx.recv() and drop the queue — so the acked
        // command never reaches the headless-surviving host (§5.5/§15). The drain must FLUSH the
        // queue first: the queued frame ARRIVES on the host socket before the connection closes.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        let (client, server) = UnixStream::pair().unwrap();
        // A controllable drain signal (unlike `run_host_live`, whose flag never flips).
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ctx2 = Arc::clone(&ctx);
        let handle = tokio::spawn(async move {
            run_host(frame(server), CodecId::Postcard, &ctx2, shutdown_rx).await
        });
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        let conn = ctx.registry().lock().unwrap().owner_conn(&key).unwrap();

        // An operator Kill enqueues a Terminate via the PRODUCTION push path (as apply_kill does),
        // then the Coordinator drains. The client does not read yet, so the frame sits queued.
        assert!(ctx.push_to_host(
            conn,
            CoordToHost::Terminate {
                instance_id: iid(),
                grace_ms: 5000,
                force: false,
            },
        ));
        shutdown_tx.send(true).unwrap();

        // The flush delivers the queued Terminate BEFORE the session closes: the client reads the
        // Terminate frame, then observes EOF.
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), c.next())
            .await
            .expect("the queued push must be flushed within the drain, not dropped")
            .expect("a frame, not EOF (the flush sends the queued Terminate first)")
            .expect("a readable frame");
        let msg: CoordToHost = decode_body(&frame, CodecId::Postcard).unwrap();
        assert!(
            matches!(
                msg,
                CoordToHost::Terminate {
                    grace_ms: 5000,
                    force: false,
                    ..
                }
            ),
            "the drained session flushed the already-queued Terminate to the host"
        );
        // After the flush the session ends (EOF).
        assert!(
            c.next().await.is_none(),
            "the session closes after the flush"
        );
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn an_over_cap_apply_metadata_is_skipped_and_keeps_the_host_connection_alive() {
        // Confirm-round regression (Codex): a combined ApplyMetadata{name+description} from very
        // large operator edits can exceed the 4 MiB frame cap even though each field was accepted
        // independently. send_frame must SKIP it (a LOCAL framing limit, NOT a peer-gone error)
        // and keep the connection alive — never close + reconcile a live host to EXITED, and
        // never leave its record stuck owned by a dead conn.
        use crawmux_proto::codec::COORD_MAX_FRAME;
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handle =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));

        // Each field fits the cap alone (3/4), but the combined ApplyMetadata overflows it.
        let huge = "n".repeat(COORD_MAX_FRAME * 3 / 4);
        {
            let mut reg = ctx.registry().lock().unwrap();
            assert!(reg.set_operator_name(&key, huge.clone()));
            assert!(reg.set_operator_description(&key, huge));
        }

        // The host re-registers → the Coordinator would push ApplyMetadata{name+description},
        // which is over-cap and is skipped. The host still gets its register Ack...
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));

        // ...and the connection is still alive: a follow-up request gets its reply (the over-cap
        // ApplyMetadata was skipped, not sent, so it is not sitting in the stream either).
        let other = InstanceId::parse("BBBBBBBB").unwrap();
        send(
            &mut c,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: other,
            },
        )
        .await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::IdResult { ok: true, .. }
        ));

        // The instance is intact — NOT reconciled to EXITED, NOT disowned.
        {
            let reg = ctx.registry().lock().unwrap();
            let rec = reg
                .get(&key)
                .expect("the live instance survives the over-cap push");
            assert_ne!(
                rec.status,
                Status::Exited,
                "a live host must not be reconciled to EXITED by an over-cap frame"
            );
            assert_ne!(
                rec.owner_conn(),
                UNOWNED_CONN,
                "the live connection still owns its record"
            );
        }
        drop(c);
        handle.await.unwrap();
    }

    // ----- ViewerHandler (M4 line 77) -----

    /// Send a `ViewerToCoord` as a postcard length-delimited frame (the viewer side).
    async fn vsend(framed: &mut CoordFramed, msg: &ViewerToCoord) {
        let bytes = encode_body(msg, CodecId::Postcard).unwrap();
        framed.send(Bytes::from(bytes)).await.unwrap();
    }

    /// Read the next `CoordToViewer` reply frame (the viewer side).
    async fn vrecv(framed: &mut CoordFramed) -> CoordToViewer {
        let f = tokio::time::timeout(std::time::Duration::from_secs(15), framed.next())
            .await
            .expect("a reply frame within 15s (a dropped frame would otherwise hang)")
            .expect("a reply frame")
            .expect("a readable frame");
        decode_body(&f, CodecId::Postcard).unwrap()
    }

    fn reg_fields(name: &str) -> RegisterFields {
        RegisterFields {
            host_label: "laptop".into(),
            name: name.into(),
            description: "desc".into(),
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

    /// Spawn a ViewerHandler against `ctx` on the loop-live path (a shutdown receiver whose
    /// flag never flips — its sender is held for the task's lifetime); returns the viewer
    /// client + its join handle.
    fn spawn_viewer(ctx: &Arc<CoordContext>) -> (CoordFramed, tokio::task::JoinHandle<()>) {
        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(ctx);
        let (tx, rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            let _tx = tx; // keep the sender alive so `changed()` never errors (a false shutdown)
            run_viewer(frame(server), CodecId::Postcard, &ctx2, rx).await
        });
        (frame(client), handle)
    }

    /// Spawn a HostHandler that has registered `iid()` under a fresh host. Returns the host
    /// client (to assert coordinator→host pushes), the join handle, and the host id.
    async fn spawn_registered_host(
        ctx: &Arc<CoordContext>,
    ) -> (CoordFramed, tokio::task::JoinHandle<()>, HostId) {
        let host = HostId::generate();
        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(ctx);
        let handle =
            tokio::spawn(
                async move { run_host_live(frame(server), CodecId::Postcard, &ctx2).await },
            );
        let mut c = frame(client);
        send(&mut c, &register_msg(host, "build")).await;
        assert!(matches!(
            recv(&mut c).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        (c, handle, host)
    }

    #[tokio::test]
    async fn subscribe_streams_the_initial_dashboard_snapshot() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (h1, h2) = (HostId::generate(), HostId::generate());
        {
            let mut reg = ctx.registry().lock().unwrap();
            reg.register(&(h1, iid()), 1, reg_fields("alpha"), 1000);
            reg.register(&(h2, iid()), 2, reg_fields("beta"), 1000);
        }
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        match vrecv(&mut v).await {
            CoordToViewer::Dashboard { instances } => {
                assert_eq!(instances.len(), 2);
                let names: Vec<&str> = instances.iter().map(|i| i.name.as_str()).collect();
                assert!(names.contains(&"alpha") && names.contains(&"beta"));
                // Freshly-registered (STARTING + live, no stall hint) → no derived attention (§8.4).
                assert!(instances.iter().all(|i| i.attention_reason.is_none()));
            }
            other => panic!("expected Dashboard, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn query_returns_one_dashboard_then_closes_the_connection() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        ctx.registry().lock().unwrap().register(
            &(HostId::generate(), iid()),
            1,
            reg_fields("solo"),
            1000,
        );
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Query).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { instances } if instances.len() == 1
        ));
        // One-shot: the handler closes after the snapshot, so the next frame is EOF.
        assert!(
            v.next().await.is_none(),
            "Query closes the connection after one Dashboard"
        );
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn set_note_and_manual_label_are_acked_and_stored_coordinator_side() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("n"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);

        vsend(
            &mut v,
            &ViewerToCoord::SetNote {
                req_id: ReqId(1),
                host_id: host,
                instance_id: iid(),
                note: "flaky".into(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(1),
                ok: true,
                ..
            }
        ));
        assert_eq!(
            ctx.registry()
                .lock()
                .unwrap()
                .get(&key)
                .unwrap()
                .note
                .as_deref(),
            Some("flaky")
        );

        vsend(
            &mut v,
            &ViewerToCoord::SetManualLabel {
                req_id: ReqId(2),
                host_id: host,
                instance_id: iid(),
                label: "blocked".into(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(2),
                ok: true,
                ..
            }
        ));
        assert_eq!(
            ctx.registry()
                .lock()
                .unwrap()
                .get(&key)
                .unwrap()
                .manual_label
                .as_deref(),
            Some("blocked")
        );

        // An edit to an unknown instance is a failure Ack (req_id echoed).
        vsend(
            &mut v,
            &ViewerToCoord::SetName {
                req_id: ReqId(3),
                host_id: HostId::generate(),
                instance_id: iid(),
                name: "x".into(),
            },
        )
        .await;
        match vrecv(&mut v).await {
            CoordToViewer::Ack {
                req_id,
                ok,
                message,
            } => {
                assert_eq!(req_id, ReqId(3));
                assert!(!ok, "an unknown instance is a failure Ack");
                assert!(message.is_some());
            }
            other => panic!("expected Ack, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn set_name_acks_and_pushes_apply_metadata_to_the_owning_host() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let (mut v, vhandle) = spawn_viewer(&ctx);

        vsend(
            &mut v,
            &ViewerToCoord::SetName {
                req_id: ReqId(7),
                host_id: host,
                instance_id: iid(),
                name: "renamed".into(),
            },
        )
        .await;
        // The viewer is acked...
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(7),
                ok: true,
                ..
            }
        ));
        // ...and the owning host is pushed ApplyMetadata for live adoption (D17).
        match recv(&mut host_c).await {
            CoordToHost::ApplyMetadata {
                name, description, ..
            } => {
                assert_eq!(name.as_deref(), Some("renamed"));
                assert_eq!(description, None);
            }
            other => panic!("expected ApplyMetadata, got {other:?}"),
        }
        assert_eq!(
            ctx.registry()
                .lock()
                .unwrap()
                .get(&(host, iid()))
                .unwrap()
                .name(),
            "renamed"
        );

        drop(v);
        vhandle.await.unwrap();
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn set_description_acks_and_pushes_apply_metadata_to_the_owning_host() {
        // The description twin of `set_name_acks_*` (the one mutating-edit route without a
        // dedicated Ack+ApplyMetadata test): a `SetDescription` is acked and the owning host is
        // pushed `ApplyMetadata` carrying only the description (D17 live adoption).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let (mut v, vhandle) = spawn_viewer(&ctx);

        vsend(
            &mut v,
            &ViewerToCoord::SetDescription {
                req_id: ReqId(8),
                host_id: host,
                instance_id: iid(),
                description: "redescribed".into(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(8),
                ok: true,
                ..
            }
        ));
        match recv(&mut host_c).await {
            CoordToHost::ApplyMetadata {
                name, description, ..
            } => {
                assert_eq!(description.as_deref(), Some("redescribed"));
                assert_eq!(name, None, "only the description was edited");
            }
            other => panic!("expected ApplyMetadata, got {other:?}"),
        }
        assert_eq!(
            ctx.registry()
                .lock()
                .unwrap()
                .get(&(host, iid()))
                .unwrap()
                .description(),
            "redescribed"
        );

        drop(v);
        vhandle.await.unwrap();
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn kill_acks_and_routes_terminate_to_the_owning_host() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let (mut v, vhandle) = spawn_viewer(&ctx);

        vsend(
            &mut v,
            &ViewerToCoord::Kill {
                req_id: ReqId(1),
                host_id: host,
                instance_id: iid(),
                force: false,
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(1),
                ok: true,
                ..
            }
        ));
        match recv(&mut host_c).await {
            CoordToHost::Terminate {
                instance_id,
                grace_ms,
                force,
            } => {
                assert_eq!(instance_id, iid());
                assert!(!force);
                assert_eq!(grace_ms, 5000, "default kill_grace is 5s");
            }
            other => panic!("expected Terminate, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn kill_graced_routes_the_override_grace_not_the_config_default() {
        let ctx = Arc::new(CoordContext::new(Config::default())); // config kill_grace = 5s
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let (mut v, vhandle) = spawn_viewer(&ctx);

        vsend(
            &mut v,
            &ViewerToCoord::KillGraced {
                req_id: ReqId(2),
                host_id: host,
                instance_id: iid(),
                grace_ms: 2500,
                force: false,
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(2),
                ok: true,
                ..
            }
        ));
        match recv(&mut host_c).await {
            CoordToHost::Terminate { grace_ms, .. } => {
                assert_eq!(
                    grace_ms, 2500,
                    "the per-kill --grace override wins over the 5s config"
                );
            }
            other => panic!("expected Terminate, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn kill_of_an_exited_instance_is_rejected() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        {
            let mut reg = ctx.registry().lock().unwrap();
            reg.register(&key, 1, reg_fields("x"), 1000);
            reg.apply_status(
                &key,
                1,
                StatusFields {
                    status: Status::Exited,
                    status_summary: None,
                    stall_hint: None,
                    exit_code: Some(0),
                    exit_reason: Some(ExitReason::NonzeroExit),
                },
                1500,
            );
        }
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(
            &mut v,
            &ViewerToCoord::Kill {
                req_id: ReqId(9),
                host_id: host,
                instance_id: iid(),
                force: true,
            },
        )
        .await;
        match vrecv(&mut v).await {
            CoordToViewer::Ack {
                req_id,
                ok,
                message,
            } => {
                assert_eq!(req_id, ReqId(9));
                assert!(!ok, "killing an already-exited instance fails");
                assert!(message.unwrap().contains("exited"));
            }
            other => panic!("expected Ack, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn dismiss_finalizes_an_exited_instance_and_notifies_the_live_host() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let key: InstanceKey = (host, iid());
        // Drive it to EXITED-lingering, owned by its (still live) host connection.
        {
            let mut reg = ctx.registry().lock().unwrap();
            let conn = reg.owner_conn(&key).unwrap();
            reg.apply_status(
                &key,
                conn,
                StatusFields {
                    status: Status::Exited,
                    status_summary: None,
                    stall_hint: None,
                    exit_code: Some(0),
                    exit_reason: Some(ExitReason::NonzeroExit),
                },
                1500,
            );
        }
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(
            &mut v,
            &ViewerToCoord::Dismiss {
                req_id: ReqId(3),
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(3),
                ok: true,
                ..
            }
        ));
        // The host is told to finalize (unlink + exit — the host reaction is line 80).
        match recv(&mut host_c).await {
            CoordToHost::FinalizeExited { instance_id } => assert_eq!(instance_id, iid()),
            other => panic!("expected FinalizeExited, got {other:?}"),
        }
        assert!(
            !ctx.registry().lock().unwrap().is_registered(&key),
            "a dismissed instance is removed from the Registry"
        );
        drop(v);
        vhandle.await.unwrap();
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn dismiss_of_a_running_instance_is_rejected() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("running"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(
            &mut v,
            &ViewerToCoord::Dismiss {
                req_id: ReqId(4),
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        match vrecv(&mut v).await {
            CoordToViewer::Ack { req_id, ok, .. } => {
                assert_eq!(req_id, ReqId(4));
                assert!(!ok, "a running instance cannot be dismissed");
            }
            other => panic!("expected Ack, got {other:?}"),
        }
        assert!(
            ctx.registry().lock().unwrap().is_registered(&key),
            "a running instance survives a dismiss"
        );
        drop(v);
        vhandle.await.unwrap();
    }

    /// The EXITED-status fields a host reports on a clean exit.
    fn exited_status() -> StatusFields {
        StatusFields {
            status: Status::Exited,
            status_summary: None,
            stall_hint: None,
            exit_code: Some(0),
            exit_reason: Some(ExitReason::NonzeroExit),
        }
    }

    #[tokio::test]
    async fn linger_timer_finalizes_an_expired_exited_instance() {
        // A 1 s linger; the instance became EXITED near the epoch, so vs the real
        // wall clock its linger is long expired.
        let ctx = Arc::new(CoordContext::new(Config {
            exited_linger_secs: Some(1),
            ..Config::default()
        }));
        let (mut host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let key: InstanceKey = (host, iid());
        {
            let mut reg = ctx.registry().lock().unwrap();
            let conn = reg.owner_conn(&key).unwrap();
            reg.apply_status(&key, conn, exited_status(), 1500);
        }
        finalize_expired_lingers(&ctx);
        // The still-live host is told to finalize (unlink + exit), exactly as a Dismiss.
        match recv(&mut host_c).await {
            CoordToHost::FinalizeExited { instance_id } => assert_eq!(instance_id, iid()),
            other => panic!("expected FinalizeExited, got {other:?}"),
        }
        assert!(
            !ctx.registry().lock().unwrap().is_registered(&key),
            "an expired EXITED instance is finalized by the linger timer"
        );
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn linger_timer_leaves_an_exited_instance_within_its_window() {
        // A 1 h linger; the instance just exited → far from expiry.
        let ctx = Arc::new(CoordContext::new(Config {
            exited_linger_secs: Some(3600),
            ..Config::default()
        }));
        let (host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let key: InstanceKey = (host, iid());
        let now = ctx.now_ms();
        {
            let mut reg = ctx.registry().lock().unwrap();
            let conn = reg.owner_conn(&key).unwrap();
            reg.apply_status(&key, conn, exited_status(), now);
        }
        finalize_expired_lingers(&ctx);
        assert!(
            ctx.registry().lock().unwrap().is_registered(&key),
            "an EXITED instance within its linger window keeps lingering"
        );
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn linger_timer_disarmed_keeps_exited_until_dismissed() {
        // The default config has no linger → keep-until-dismissed; even a long-exited
        // instance is never auto-finalized.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (host_c, host_handle, host) = spawn_registered_host(&ctx).await;
        let key: InstanceKey = (host, iid());
        {
            let mut reg = ctx.registry().lock().unwrap();
            let conn = reg.owner_conn(&key).unwrap();
            reg.apply_status(&key, conn, exited_status(), 1500);
        }
        finalize_expired_lingers(&ctx);
        assert!(
            ctx.registry().lock().unwrap().is_registered(&key),
            "with no linger configured, an EXITED instance is kept until dismissed"
        );
        drop(host_c);
        host_handle.await.unwrap();
    }

    #[tokio::test]
    async fn linger_timer_never_finalizes_a_running_instance() {
        // Even with a tiny linger, the sweep only touches EXITED — a running instance
        // is untouched regardless of age.
        let ctx = Arc::new(CoordContext::new(Config {
            exited_linger_secs: Some(1),
            ..Config::default()
        }));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("running"), 1500);
        finalize_expired_lingers(&ctx);
        assert!(
            ctx.registry().lock().unwrap().is_registered(&key),
            "the linger sweep never finalizes a RUNNING instance"
        );
    }

    #[tokio::test]
    async fn linger_timer_finalizes_a_host_gone_exited_instance() {
        // A host-crash linger: reconciled to EXITED + disowned (UNOWNED_CONN). The
        // sweep finalizes it with NO host push (there is no live host to notify).
        let ctx = Arc::new(CoordContext::new(Config {
            exited_linger_secs: Some(1),
            ..Config::default()
        }));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());
        {
            let mut reg = ctx.registry().lock().unwrap();
            reg.register(&key, 1, reg_fields("running"), 1000);
            reg.reconcile_to_exited(&key, 1500, ExitReason::Other); // → EXITED + UNOWNED_CONN
        }
        finalize_expired_lingers(&ctx);
        assert!(
            !ctx.registry().lock().unwrap().is_registered(&key),
            "a host-gone (disowned) EXITED linger is finalized"
        );
    }

    #[tokio::test]
    async fn linger_timer_finalizes_every_expired_instance_in_one_sweep() {
        // Multiple expired EXITED instances (distinct hosts) are all finalized in one
        // sweep — exercises the collect-keys-then-dismiss loop.
        let ctx = Arc::new(CoordContext::new(Config {
            exited_linger_secs: Some(1),
            ..Config::default()
        }));
        let keys: Vec<InstanceKey> = (0..3).map(|_| (HostId::generate(), iid())).collect();
        {
            let mut reg = ctx.registry().lock().unwrap();
            for key in &keys {
                reg.register(key, 1, reg_fields("running"), 1000);
                reg.reconcile_to_exited(key, 1500, ExitReason::Other);
            }
        }
        finalize_expired_lingers(&ctx);
        let reg = ctx.registry().lock().unwrap();
        for key in &keys {
            assert!(
                !reg.is_registered(key),
                "every expired EXITED instance is finalized in one sweep"
            );
        }
    }

    /// Poll the registry until `key`'s status is `want` (bounded) — a host
    /// `StatusUpdate` has no reply, so this synchronizes the driving-through-the-handler
    /// steps of the end-to-end test.
    async fn wait_for_status(ctx: &Arc<CoordContext>, key: &InstanceKey, want: Status) {
        for _ in 0..400 {
            if ctx.registry().lock().unwrap().get(key).map(|r| r.status) == Some(want) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("status did not reach {want:?} within the timeout");
    }

    /// The M7 Definition-of-Done end-to-end test (§18 / checklist line 122), COORDINATOR
    /// control plane: one host + one subscribed viewer driven through the whole lifecycle
    /// — (Hello implicit) → ReserveId → Register → StatusUpdate → Subscribe (Dashboard +
    /// deltas) → operator metadata edit (SetName precedence + ApplyMetadata push) → Kill
    /// (Terminate) → EXITED → Dismiss (FinalizeExited) → InstanceRemoved. (The attach-grid
    /// snapshot/deltas are the VIEWER_HOST channel — covered by the M5 attach tests and
    /// the real-binary `run_cli` end-to-end.)
    #[tokio::test]
    async fn m7_dod_lifecycle_end_to_end_through_the_coordinator() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        // --- Host: (Hello implicit in the connection) ReserveId → Register → Working ---
        let (hc, hs) = UnixStream::pair().unwrap();
        let ctxh = Arc::clone(&ctx);
        let hhandle =
            tokio::spawn(async move { run_host_live(frame(hs), CodecId::Postcard, &ctxh).await });
        let mut h = frame(hc);

        send(
            &mut h,
            &HostToCoord::ReserveId {
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            recv(&mut h).await,
            CoordToHost::IdResult {
                ok: true,
                resample: false
            }
        ));
        send(&mut h, &register_msg(host, "host-name")).await;
        assert!(matches!(
            recv(&mut h).await,
            CoordToHost::Ack { ok: true, .. }
        ));
        send(
            &mut h,
            &HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: Status::Working,
                status_summary: None,
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
                activity_at: 1_700_000_000_500,
            },
        )
        .await;
        wait_for_status(&ctx, &key, Status::Working).await;

        // --- Viewer: Subscribe → the initial Dashboard snapshot ---
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        match vrecv(&mut v).await {
            CoordToViewer::Dashboard { instances } => {
                assert_eq!(instances.len(), 1);
                assert_eq!(instances[0].name, "host-name");
                assert_eq!(instances[0].status, Status::Working);
            }
            other => panic!("expected Dashboard, got {other:?}"),
        }

        // --- Metadata precedence: operator SetName → Ack + ApplyMetadata to the host;
        //     the dashboard now shows the OPERATOR name (not the host-reported one) ---
        vsend(
            &mut v,
            &ViewerToCoord::SetName {
                req_id: ReqId(1),
                host_id: host,
                instance_id: iid(),
                name: "operator-name".into(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(1),
                ok: true,
                ..
            }
        ));
        match recv(&mut h).await {
            CoordToHost::ApplyMetadata {
                instance_id, name, ..
            } => {
                assert_eq!(instance_id, iid());
                assert_eq!(name.as_deref(), Some("operator-name"));
            }
            other => panic!("expected ApplyMetadata, got {other:?}"),
        }
        ctx.dashboard_broadcast(ctx.now_ms(), crate::dashboard::LAST_ACTIVITY_REFRESH_MS);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceUpdated { info } => assert_eq!(info.name, "operator-name"),
            other => panic!("expected InstanceUpdated(name), got {other:?}"),
        }

        // --- Kill → Ack + Terminate to the host (grace→force is the host's policy) ---
        vsend(
            &mut v,
            &ViewerToCoord::Kill {
                req_id: ReqId(2),
                host_id: host,
                instance_id: iid(),
                force: false,
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(2),
                ok: true,
                ..
            }
        ));
        match recv(&mut h).await {
            CoordToHost::Terminate { instance_id, .. } => assert_eq!(instance_id, iid()),
            other => panic!("expected Terminate, got {other:?}"),
        }

        // --- The host reports the child EXITED → the instance goes EXITED-lingering ---
        send(
            &mut h,
            &HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: Status::Exited,
                status_summary: None,
                stall_hint: None,
                exit_code: Some(0),
                exit_reason: Some(ExitReason::NonzeroExit),
                activity_at: 1_700_000_001_000,
            },
        )
        .await;
        wait_for_status(&ctx, &key, Status::Exited).await;
        ctx.dashboard_broadcast(ctx.now_ms(), crate::dashboard::LAST_ACTIVITY_REFRESH_MS);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceUpdated { info } => assert_eq!(info.status, Status::Exited),
            other => panic!("expected InstanceUpdated(exited), got {other:?}"),
        }

        // --- Dismiss the EXITED instance → Ack + FinalizeExited to the host →
        //     the instance leaves the Registry → InstanceRemoved delta ---
        vsend(
            &mut v,
            &ViewerToCoord::Dismiss {
                req_id: ReqId(3),
                host_id: host,
                instance_id: iid(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(3),
                ok: true,
                ..
            }
        ));
        match recv(&mut h).await {
            CoordToHost::FinalizeExited { instance_id } => assert_eq!(instance_id, iid()),
            other => panic!("expected FinalizeExited, got {other:?}"),
        }
        assert!(
            !ctx.registry().lock().unwrap().is_registered(&key),
            "the instance is removed from the Registry after dismiss"
        );
        ctx.dashboard_broadcast(ctx.now_ms(), crate::dashboard::LAST_ACTIVITY_REFRESH_MS);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceRemoved {
                host_id,
                instance_id,
            } => {
                assert_eq!(host_id, host);
                assert_eq!(instance_id, iid());
            }
            other => panic!("expected InstanceRemoved, got {other:?}"),
        }

        drop(v);
        vhandle.await.unwrap();
        drop(h);
        hhandle.await.unwrap();
    }

    #[tokio::test]
    async fn get_history_replies_with_an_empty_history_without_a_store() {
        // With no durable Store (in-memory-only / test context) GetHistory is wired
        // end-to-end but returns empty (status-event *append* is M4 line 80).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        ctx.registry()
            .lock()
            .unwrap()
            .register(&(host, iid()), 1, reg_fields("x"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(
            &mut v,
            &ViewerToCoord::GetHistory {
                host_id: host,
                instance_id: iid(),
                limit: Some(50),
            },
        )
        .await;
        match vrecv(&mut v).await {
            CoordToViewer::History {
                host_id: h,
                instance_id,
                events,
            } => {
                assert_eq!(h, host);
                assert_eq!(instance_id, iid());
                assert!(events.is_empty(), "no Store → empty history");
            }
            other => panic!("expected History, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    // --- M4 line 78: dashboard delta fan-out (§9.2). The daemon's periodic tick is not
    //     running in these unit tests, so each drives one tick explicitly via
    //     `ctx.dashboard_broadcast(..)` for determinism (no real timers). A subscriber is
    //     registered by the time its initial `Dashboard` snapshot is received, so a tick driven
    //     after that snapshot always observes it.

    const REFRESH: u64 = crate::dashboard::LAST_ACTIVITY_REFRESH_MS;

    fn status_fields(
        status: Status,
        stall_hint: Option<crawmux_core::wire::StallHint>,
    ) -> StatusFields {
        StatusFields {
            status,
            status_summary: None,
            stall_hint,
            exit_code: None,
            exit_reason: None,
        }
    }

    #[tokio::test]
    async fn subscribe_then_a_registration_streams_instance_added() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        // The initial snapshot is empty (nothing registered yet) — and confirms we are now
        // subscribed (the snapshot is sent after `subscribe_dashboard` registers us).
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { instances } if instances.is_empty()
        ));

        // Register an instance, then drive one dashboard tick → an InstanceAdded delta.
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceAdded { info } => assert_eq!(info.name, "alpha"),
            other => panic!("expected InstanceAdded, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn a_burst_of_changes_between_ticks_coalesces_to_one_update() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { instances } if instances.len() == 1
        ));

        // Two status changes BETWEEN ticks (Starting → Working → Idle); one tick must collapse
        // them to a single InstanceUpdated carrying the LATEST state (§9.2 coalescing).
        {
            let mut reg = ctx.registry().lock().unwrap();
            reg.apply_status(&key, 1, status_fields(Status::Working, None), 2000);
            reg.apply_status(&key, 1, status_fields(Status::Idle, None), 2100);
        }
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceUpdated { info } => {
                assert_eq!(
                    info.status,
                    Status::Idle,
                    "the latest state, not the intermediate Working"
                );
                assert_eq!(
                    info.attention_reason,
                    Some(crawmux_core::status::AttentionReason::Idle),
                    "the AttentionModel derivation flows into the delta"
                );
            }
            other => panic!("expected one InstanceUpdated, got {other:?}"),
        }

        // No SECOND delta was queued by the burst: a following request's `Ack` is the next frame
        // (a stray InstanceUpdated would arrive before it).
        vsend(
            &mut v,
            &ViewerToCoord::SetNote {
                req_id: ReqId(1),
                host_id: key.0,
                instance_id: iid(),
                note: "n".into(),
            },
        )
        .await;
        assert!(
            matches!(
                vrecv(&mut v).await,
                CoordToViewer::Ack {
                    req_id: ReqId(1),
                    ok: true,
                    ..
                }
            ),
            "the burst coalesced to exactly one update (no duplicate before the Ack)"
        );
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn a_stall_hint_streams_an_attention_change() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        // Make it WORKING first so the only change driving the next update is the stall hint.
        ctx.registry().lock().unwrap().apply_status(
            &key,
            1,
            status_fields(Status::Working, None),
            1500,
        );
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { .. }
        ));

        // A `denied` stall hint arrives → attention_reason becomes `denied` (§8.4) → InstanceUpdated.
        ctx.registry().lock().unwrap().apply_status(
            &key,
            1,
            status_fields(Status::Working, Some(crawmux_core::wire::StallHint::Denied)),
            2000,
        );
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceUpdated { info } => {
                assert_eq!(info.status, Status::Working);
                assert_eq!(
                    info.attention_reason,
                    Some(crawmux_core::status::AttentionReason::Denied)
                );
            }
            other => panic!("expected InstanceUpdated, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn deregistering_an_instance_streams_instance_removed() {
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { instances } if instances.len() == 1
        ));

        // The instance leaves the Registry → an InstanceRemoved delta on the next tick.
        ctx.registry().lock().unwrap().deregister(&key, 1);
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceRemoved {
                host_id,
                instance_id,
            } => {
                assert_eq!(host_id, key.0);
                assert_eq!(instance_id, iid());
            }
            other => panic!("expected InstanceRemoved, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn a_subscribed_viewer_still_services_requests() {
        // The delta stream and the request/reply path coexist on the one connection.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { .. }
        ));

        // A mutating request is still Ack'd while subscribed...
        vsend(
            &mut v,
            &ViewerToCoord::SetNote {
                req_id: ReqId(7),
                host_id: key.0,
                instance_id: iid(),
                note: "flaky".into(),
            },
        )
        .await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Ack {
                req_id: ReqId(7),
                ok: true,
                ..
            }
        ));
        // ...and the edit then surfaces as a delta on the next tick.
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);
        match vrecv(&mut v).await {
            CoordToViewer::InstanceUpdated { info } => {
                assert_eq!(info.note.as_deref(), Some("flaky"))
            }
            other => panic!("expected InstanceUpdated, got {other:?}"),
        }
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn last_activity_only_churn_is_not_streamed_within_the_window() {
        // §9.2: a heartbeat that bumps only `last_activity_at` must not stream an update within
        // the refresh window (it would otherwise drive a per-tick storm at the ≥50-session scale).
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("alpha"), 1000);
        let (mut v, vhandle) = spawn_viewer(&ctx);
        vsend(&mut v, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut v).await,
            CoordToViewer::Dashboard { .. }
        ));

        // A heartbeat bumps `last_seen` (→ last_activity_at) only; a tick a moment later (well
        // within REFRESH) must suppress it.
        ctx.registry().lock().unwrap().touch(&key, 1, 9_999_999);
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);

        // Prove nothing was streamed: a following request's Ack is the next frame.
        vsend(
            &mut v,
            &ViewerToCoord::SetNote {
                req_id: ReqId(3),
                host_id: key.0,
                instance_id: iid(),
                note: "x".into(),
            },
        )
        .await;
        assert!(
            matches!(
                vrecv(&mut v).await,
                CoordToViewer::Ack {
                    req_id: ReqId(3),
                    ok: true,
                    ..
                }
            ),
            "a last_activity-only bump within the refresh window must not stream a delta"
        );
        drop(v);
        vhandle.await.unwrap();
    }

    #[tokio::test]
    async fn a_late_joiner_does_not_get_a_phantom_row() {
        // Dual-review regression (MAJOR): a late joiner (Subscribe while another viewer is
        // already subscribed) must receive deltas against a baseline that EQUALS its snapshot, so
        // an instance added-then-removed across its subscribe still yields an InstanceRemoved.
        // The bug was: the late joiner's snapshot was a fresh projection but its diffs ran against
        // the stale global baseline, so a revert-to-baseline produced no delta → a phantom row.
        let ctx = Arc::new(CoordContext::new(Config::default()));

        // Viewer A subscribes first, to an empty dashboard.
        let (mut va, vah) = spawn_viewer(&ctx);
        vsend(&mut va, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut va).await,
            CoordToViewer::Dashboard { instances } if instances.is_empty()
        ));

        // An instance appears — but NO tick runs yet, so the global baseline still lacks it.
        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("ghost"), 1000);

        // Viewer B subscribes now (a late joiner). Its snapshot includes the instance, and the
        // fix advances the baseline to current (so A also gets InstanceAdded).
        let (mut vb, vbh) = spawn_viewer(&ctx);
        vsend(&mut vb, &ViewerToCoord::Subscribe).await;
        match vrecv(&mut vb).await {
            CoordToViewer::Dashboard { instances } => {
                assert_eq!(
                    instances.len(),
                    1,
                    "B's snapshot includes the late-added instance"
                );
            }
            other => panic!("expected Dashboard, got {other:?}"),
        }

        // The instance is removed before any further tick.
        ctx.registry().lock().unwrap().deregister(&key, 1);
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);

        // B MUST receive InstanceRemoved (no phantom). With the pre-fix baseline asymmetry B's
        // diff would have been absent-vs-absent → nothing, leaving B's snapshot row forever.
        match vrecv(&mut vb).await {
            CoordToViewer::InstanceRemoved {
                host_id,
                instance_id,
            } => {
                assert_eq!(host_id, key.0);
                assert_eq!(instance_id, iid());
            }
            other => panic!("late joiner must get InstanceRemoved, not a phantom; got {other:?}"),
        }
        drop(va);
        drop(vb);
        vah.await.unwrap();
        vbh.await.unwrap();
    }

    #[tokio::test]
    async fn two_subscribers_both_receive_a_delta() {
        // §9.2 'broadcasts to EVERY subscriber' end-to-end: two live viewers each receive the
        // same InstanceAdded after one tick.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let (mut va, vah) = spawn_viewer(&ctx);
        let (mut vb, vbh) = spawn_viewer(&ctx);
        vsend(&mut va, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut va).await,
            CoordToViewer::Dashboard { .. }
        ));
        vsend(&mut vb, &ViewerToCoord::Subscribe).await;
        assert!(matches!(
            vrecv(&mut vb).await,
            CoordToViewer::Dashboard { .. }
        ));

        let key: InstanceKey = (HostId::generate(), iid());
        ctx.registry()
            .lock()
            .unwrap()
            .register(&key, 1, reg_fields("shared"), 1000);
        ctx.dashboard_broadcast(ctx.now_ms(), REFRESH);

        for v in [&mut va, &mut vb] {
            match vrecv(v).await {
                CoordToViewer::InstanceAdded { info } => assert_eq!(info.name, "shared"),
                other => panic!("each subscriber must receive InstanceAdded, got {other:?}"),
            }
        }
        drop(va);
        drop(vb);
        vah.await.unwrap();
        vbh.await.unwrap();
    }

    #[tokio::test]
    async fn send_viewer_times_out_on_a_wedged_socket() {
        // Dual-review regression (MAJOR): a viewer whose socket is wedged (peer not reading) must
        // be disconnected even while the handler is blocked IN the write — the per-viewer write
        // deadline. A large (in-cap) frame the unread client cannot absorb stalls the write past a
        // short deadline → Lagged.
        let (client, server) = UnixStream::pair().unwrap();
        let mut sv = frame(server);
        let big = "x".repeat(3 * 1024 * 1024); // ~3 MiB < COORD_MAX_FRAME, but >> the socket buffer
        let msg = CoordToViewer::Ack {
            req_id: ReqId(1),
            ok: true,
            message: Some(big),
        };
        // The client never reads → the write cannot complete → the deadline fires → Lagged.
        let r = send_viewer(
            &mut sv,
            &msg,
            CodecId::Postcard,
            std::time::Duration::from_millis(100),
        )
        .await;
        assert!(
            matches!(r, Err(ViewerSessionEnd::Lagged)),
            "a write stalled past the deadline closes the viewer (got {r:?})"
        );
        drop(client);
    }

    // ----- durable-persistence wiring (line 81; needs a real on-disk Store) -----

    /// A secure 0700 state dir under `$XDG_RUNTIME_DIR` (the system tempdir is 1777 and fails
    /// the §13 ancestor walk), removed on drop. `None` → skip (no secure base). The `label`
    /// keeps concurrent same-process tests from sharing a directory.
    struct SecureState {
        root: std::path::PathBuf,
    }
    impl SecureState {
        fn new(label: &str) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            let base = std::path::PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
            // Skip (not panic) if the base fails the §13 secure-dir check — `Store::open`'s
            // anchor walk would otherwise reject it. Mirrors the store tests' `secure_base`.
            crawmux_core::fsval::validate_dir(&base).ok()?;
            let root = base.join(format!("crawmux-handlers-{}-{label}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).ok()?;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).ok()?;
            Some(Self { root })
        }
        fn state_dir(&self) -> std::path::PathBuf {
            self.root.join("crawmux")
        }
    }
    impl Drop for SecureState {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn status_update(status: Status) -> HostToCoord {
        HostToCoord::StatusUpdate {
            instance_id: iid(),
            status,
            status_summary: None,
            stall_hint: None,
            exit_code: None,
            exit_reason: None,
            activity_at: 1_700_000_000_500,
        }
    }

    #[test]
    fn the_handler_persists_register_status_history_and_operator_edits() {
        // The §18 durable-persistence wiring, end-to-end through the real handler entrypoints
        // into a real Store: a Register + status transitions + operator edits must all be
        // durable, the status history must dedup same-status refreshes, the operator name must
        // carry D17 provenance, and the note must reload — all surviving a Store reopen.
        use crate::store::{Lifecycle, Store};
        use crate::store_task::spawn_store_owner;

        let Some(secure) = SecureState::new("persist-wiring") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk handler test");
            return;
        };
        let state = secure.state_dir();
        let (handle, join) = spawn_store_owner(Store::open(&state).unwrap()).unwrap();
        let ctx = CoordContext::with_store(Config::default(), handle);

        let host = HostId::generate();
        let conn: ConnId = 1;
        let mut bound: Option<HostId> = None;

        // Register (status Starting) → persisted as a live row; binds the routing host.
        handle_host_msg(&register_msg(host, "host-name"), conn, &mut bound, &ctx);
        assert_eq!(bound, Some(host));
        // Working is a transition (Starting→Working) → one history event; a repeat is a
        // same-status refresh → no second event (§12 append-only is transitions only).
        handle_host_msg(&status_update(Status::Working), conn, &mut bound, &ctx);
        handle_host_msg(&status_update(Status::Working), conn, &mut bound, &ctx);
        // Operator edits: a rename (D17 provenance) + a note (separate `notes` table).
        apply_set_name(&ctx, host, iid(), "operator-name".into(), ReqId(1));
        apply_set_note(&ctx, host, iid(), "remember this".into(), ReqId(2));

        // Drop the ctx (the sole StoreHandle) so the owner thread drains its queue then exits;
        // joining proves every queued write was applied before we reopen.
        drop(ctx);
        join.join().unwrap();

        let store = Store::open(&state).unwrap();
        let dash = store.load_dashboard().unwrap();
        assert_eq!(dash.len(), 1, "the registered instance is on the dashboard");
        let row = &dash[0];
        assert_eq!(row.lifecycle, Lifecycle::Active, "running → active");
        assert_eq!(
            row.name.as_deref(),
            Some("operator-name"),
            "the operator rename persisted (D17)"
        );
        assert!(row.name_operator_set, "operator provenance persisted");
        assert!(!row.description_operator_set);
        assert_eq!(row.last_status, "working");

        let hist: Vec<String> = store
            .get_history(&host.to_string(), iid().as_str(), None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        assert_eq!(
            hist,
            vec!["working"],
            "one event per transition — the same-status refresh did not duplicate"
        );

        assert_eq!(
            store.load_notes().unwrap(),
            vec![(
                host.to_string(),
                iid().as_str().to_string(),
                "remember this".to_string()
            )],
            "the operator note persisted to the notes table"
        );
    }

    #[test]
    fn the_handler_persists_an_exit_as_a_lingering_row() {
        // A host-reported EXITED status persists `lingering` (not `active`), so a restart
        // reloads it EXITED-lingering — and the EXITED transition lands in the history.
        use crate::store::{Lifecycle, Store};
        use crate::store_task::spawn_store_owner;

        let Some(secure) = SecureState::new("persist-exit") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk handler test");
            return;
        };
        let state = secure.state_dir();
        let (handle, join) = spawn_store_owner(Store::open(&state).unwrap()).unwrap();
        let ctx = CoordContext::with_store(Config::default(), handle);

        let host = HostId::generate();
        let conn: ConnId = 1;
        let mut bound: Option<HostId> = None;

        handle_host_msg(&register_msg(host, "n"), conn, &mut bound, &ctx);
        handle_host_msg(&status_update(Status::Exited), conn, &mut bound, &ctx);

        drop(ctx);
        join.join().unwrap();

        let store = Store::open(&state).unwrap();
        let dash = store.load_dashboard().unwrap();
        assert_eq!(dash.len(), 1);
        assert_eq!(
            dash[0].lifecycle,
            Lifecycle::Lingering,
            "an EXITED record persists lingering"
        );
        assert_eq!(dash[0].last_status, "exited");
        let hist: Vec<String> = store
            .get_history(&host.to_string(), iid().as_str(), None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        assert_eq!(hist, vec!["exited"]);
    }

    #[test]
    fn a_clean_deregister_does_not_resurrect_as_a_ghost_on_restart() {
        // §12 anti-resurrection: a host that Registers (persisting a live row) then cleanly
        // `Deregister`s must NOT reappear on the dashboard after a Coordinator restart. The
        // Deregister finalizes the durable row (off the dashboard, id-no-reuse tombstone kept).
        use crate::store::Store;
        use crate::store_task::spawn_store_owner;

        let Some(secure) = SecureState::new("deregister-ghost") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk handler test");
            return;
        };
        let state = secure.state_dir();
        let (handle, join) = spawn_store_owner(Store::open(&state).unwrap()).unwrap();
        let ctx = CoordContext::with_store(Config::default(), handle);

        let host = HostId::generate();
        let conn: ConnId = 1;
        let mut bound: Option<HostId> = None;

        handle_host_msg(&register_msg(host, "n"), conn, &mut bound, &ctx);
        handle_host_msg(&status_update(Status::Working), conn, &mut bound, &ctx);
        handle_host_msg(
            &HostToCoord::Deregister {
                instance_id: iid(),
                exit_code: Some(0),
                reason: "done".into(),
            },
            conn,
            &mut bound,
            &ctx,
        );

        drop(ctx);
        join.join().unwrap();

        let store = Store::open(&state).unwrap();
        assert!(
            store.load_dashboard().unwrap().is_empty(),
            "a cleanly-deregistered session must not reappear on the dashboard"
        );
        assert!(
            store
                .contains_instance(&host.to_string(), iid().as_str())
                .unwrap(),
            "but its id stays reserved (the finalized tombstone)"
        );
    }

    #[test]
    fn a_coordinator_restart_reloads_metadata_notes_history_and_d17_precedence() {
        // The headline §18 durable-persistence DoD, end-to-end across a real Coordinator
        // restart: drive a full instance lifecycle + every operator edit through the handlers
        // into a Store, then REOPEN a fresh Coordinator from the same Store dir (replicating the
        // daemon restart-load) and assert the metadata, note, manual label, status history, and
        // D17 provenance all reload — and that a host re-`Register` does not clobber the
        // operator name (D17 survives the restart).
        use crate::store::Store;
        use crate::store_task::spawn_store_owner;

        let Some(secure) = SecureState::new("restart-reload") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk handler test");
            return;
        };
        let state = secure.state_dir();
        let host = HostId::generate();
        let conn: ConnId = 1;

        // --- First Coordinator: persist a register + two status transitions + every edit. ---
        {
            let (handle, join) = spawn_store_owner(Store::open(&state).unwrap()).unwrap();
            let ctx = CoordContext::with_store(Config::default(), handle);
            let mut bound: Option<HostId> = None;
            handle_host_msg(&register_msg(host, "host-name"), conn, &mut bound, &ctx);
            handle_host_msg(&status_update(Status::Working), conn, &mut bound, &ctx);
            handle_host_msg(&status_update(Status::Idle), conn, &mut bound, &ctx);
            apply_set_name(&ctx, host, iid(), "operator-name".into(), ReqId(1));
            apply_set_description(&ctx, host, iid(), "operator-desc".into(), ReqId(2));
            apply_set_note(&ctx, host, iid(), "remember this".into(), ReqId(3));
            apply_set_manual_label(&ctx, host, iid(), "BLOCKED".into(), ReqId(4));
            drop(ctx); // close the sole StoreHandle → owner drains then exits
            join.join().unwrap();
        }

        // --- Coordinator restart: reopen the Store + run the daemon restart-load (load the
        //     dashboard + notes, rebuild the seeds, attach notes by key, seed a fresh ctx). ---
        let store2 = Store::open(&state).unwrap();
        let rows = store2.load_dashboard().unwrap();
        let notes = store2.load_notes().unwrap();
        let history: Vec<String> = store2
            .get_history(&host.to_string(), iid().as_str(), None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        // Build the seeds via the SAME helper the daemon restart-load uses (no copy-drift).
        let (persisted, skipped) = rowmap::seeds_from_persistence(rows, notes);
        assert_eq!(skipped, 0, "no row should fail to map");

        let (handle2, join2) = spawn_store_owner(store2).unwrap();
        let ctx2 = CoordContext::with_store(Config::default(), handle2);
        assert_eq!(ctx2.seed_persisted(persisted), 1, "the instance reloaded");

        // --- Assert the full reload. ---
        {
            let reg = ctx2.registry().lock().unwrap();
            let rec = reg.get(&(host, iid())).unwrap();
            assert_eq!(rec.name(), "operator-name", "operator name reloaded");
            assert_eq!(rec.description(), "operator-desc", "description reloaded");
            assert_eq!(rec.note.as_deref(), Some("remember this"), "note reloaded");
            assert_eq!(
                rec.manual_label.as_deref(),
                Some("BLOCKED"),
                "label reloaded"
            );
            assert_eq!(rec.status, Status::Idle, "last status reloaded");
            assert!(
                rec.name_operator_set() && rec.description_operator_set(),
                "D17 provenance reloaded"
            );
            assert!(
                rec.awaiting_reconnect(),
                "a seeded record awaits its host's reconnect (§5.5)"
            );
        }
        assert_eq!(
            history,
            vec!["working", "idle"],
            "status history reloaded — one event per transition (Starting is not appended)"
        );

        // --- D17 survives: the host re-Registers with its OWN name; the operator name wins. ---
        let mut bound2: Option<HostId> = None;
        handle_host_msg(
            &register_msg(host, "host-name-after-restart"),
            7,
            &mut bound2,
            &ctx2,
        );
        {
            let reg = ctx2.registry().lock().unwrap();
            let rec = reg.get(&(host, iid())).unwrap();
            assert_eq!(
                rec.name(),
                "operator-name",
                "D17: the persisted operator name survived the restart + host re-register"
            );
            assert_eq!(rec.description(), "operator-desc");
            assert!(!rec.awaiting_reconnect(), "the host has reconnected");
        }

        drop(ctx2);
        join2.join().unwrap();

        // D17 must also survive DURABLY: the re-register's Upsert must not have written the
        // host's name back to disk (a regression that the in-memory check above would miss
        // until a second restart). Reopen the Store and assert the row still holds the operator
        // values + provenance.
        let store3 = Store::open(&state).unwrap();
        let dash = store3.load_dashboard().unwrap();
        assert_eq!(dash.len(), 1);
        assert_eq!(
            dash[0].name.as_deref(),
            Some("operator-name"),
            "the durable row keeps the operator name after a host re-register (D17)"
        );
        assert_eq!(dash[0].description.as_deref(), Some("operator-desc"));
        assert!(dash[0].name_operator_set && dash[0].description_operator_set);
    }
}
