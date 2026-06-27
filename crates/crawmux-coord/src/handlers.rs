//! Per-channel connection handlers, dispatched after a successful `Hello` handshake.
//!
//! - [`run_host`] — the **HostHandler** (§5.2/§9.1): reserve-id / register / status /
//!   heartbeat / deregister against the in-memory [`Registry`](crate::registry). The
//!   late-`Register` re-check + D17 metadata precedence live in the registry; this loop
//!   is the wire glue (decode with the negotiated codec, route, reply, release the
//!   connection's reservations on EOF). The host-side `CoordinatorClient` that drives it
//!   is M4 line 80.
//! - [`run_viewer`] — the **ViewerHandler** is still a STUB; the subscribe/query
//!   dashboard fan-out + mutating metadata requests land at M4 line 77. Until then the
//!   connection drains to EOF so a connected viewer is not abruptly reset.

use futures::{SinkExt, StreamExt};
use tokio::net::UnixStream;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
use crawmux_core::wire::{ExitReason, HostId};
use crawmux_proto::codec::{decode_body, encode_body, BodyError};
use crawmux_proto::CodecId;

use crate::context::CoordContext;
use crate::registry::{
    ConnId, LostAction, RegisterFields, RegisterOutcome, ReserveOutcome, StatusFields,
};
use crate::rowmap;
use crate::store_task::StoreCmd;

/// A `coord.sock` connection framed with the §9 length-delimited codec, after the
/// `Hello`/`HelloAck` handshake has selected the channel.
pub type CoordFramed = Framed<UnixStream, LengthDelimitedCodec>;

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
}

/// The result of applying one `HostToCoord` message.
enum MsgOutcome {
    /// Send these reply frames (possibly none), then continue.
    Reply(Vec<CoordToHost>),
    /// A fatal protocol violation — close the connection with this reason.
    Fatal(&'static str),
}

/// Serve a `HOST_COORD` control connection (§5.2/§9.1). `codec` is the body codec
/// negotiated at `Hello`.
pub async fn run_host(mut framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
    let conn = ctx.next_conn_id();
    let end = host_session(&mut framed, codec, conn, ctx).await;

    // On connection end, release this connection's still-unpromoted reservations (§5.2)
    // so a reserved-but-spawn-aborted id frees immediately. A poisoned mutex degrades
    // gracefully (the next op re-locks).
    if let Ok(mut reg) = ctx.registry().lock() {
        reg.release_connection(conn);
    }
    // §5.5 host-gone (operator decision): a **bare EOF** with no clean `Deregister` means
    // the host crashed / was kill-9'd → reconcile its still-registered instances to EXITED
    // (lingering). The other abnormal ends (Frame/Decode/Encode/Write/Protocol) leave the
    // host's liveness uncertain — the periodic Reconciler is their safety net — so they do
    // NOT eagerly mark instances EXITED here.
    if matches!(end, HostSessionEnd::Eof) {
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
    }
}

/// Apply the §5.5 **host-gone** policy for a control connection that ended with a bare EOF
/// (the host crashed / was kill-9'd, no clean `Deregister`): reconcile the connection's
/// still-registered instances to EXITED (lingering) in the Registry, then mirror each
/// transition into the durable Store (best-effort — the in-memory Registry is canonical).
///
/// AIDEV-NOTE: This fires only on a genuine per-connection EOF while the accept loop is
/// live. On Coordinator shutdown the process `exit`s and **abandons** the connection tasks
/// at their `.await` points, so this never runs for every host at once and cannot mass-mark
/// live instances EXITED. When the graceful per-connection drain (the JoinSet AIDEV-TODO in
/// [`crate::serve`]) lands, it MUST keep distinguishing a Coordinator-initiated close from a
/// host crash so that invariant survives.
fn apply_host_gone(conn: ConnId, ctx: &CoordContext) {
    let now = ctx.now_ms();
    // Take the transition list under the registry lock, then release it before any Store
    // I/O (the lock is never held across the channel send).
    let lost = match ctx.registry().lock() {
        Ok(mut reg) => reg.reconcile_connection_lost(conn, now, ExitReason::Other),
        Err(_) => return, // poisoned mutex → degrade (the next op re-locks)
    };
    if lost.is_empty() {
        return;
    }
    tracing::info!(
        conn,
        count = lost.len(),
        "host-gone (EOF): reconciling the connection's instances to EXITED (lingering)"
    );
    // Mirror each transition into the durable Store, if persistence is available. A missing
    // handle (Store open failed / test context) leaves the in-memory transition intact.
    let Some(store) = ctx.store() else {
        return;
    };
    for li in &lost {
        match li.action {
            LostAction::ReconciledExited => {
                store.send(StoreCmd::Upsert(Box::new(rowmap::lingering_row(
                    &li.record,
                ))));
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

/// The host control message loop. Returns how it ended.
async fn host_session(
    framed: &mut CoordFramed,
    codec: CodecId,
    conn: ConnId,
    ctx: &CoordContext,
) -> HostSessionEnd {
    // `host_id` is bound at the first ReserveId/Register and is the routing context for
    // this connection's subsequent (host_id-less) per-instance messages (§9.1).
    let mut bound_host: Option<HostId> = None;

    while let Some(item) = framed.next().await {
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
            let payload = match encode_body(&reply, codec) {
                Ok(payload) => payload,
                Err(e) => return HostSessionEnd::Encode(e),
            };
            if let Err(e) = framed.send(Bytes::from(payload)).await {
                return HostSessionEnd::Write(e);
            }
        }
        if deregistered {
            return HostSessionEnd::Deregistered;
        }
    }
    HostSessionEnd::Eof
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
            stall_hint: _,
            exit_code,
            exit_reason,
            activity_at: _,
        } => {
            if let Some(host_id) = *bound_host {
                let key = (host_id, instance_id.clone());
                reg.apply_status(
                    &key,
                    conn,
                    StatusFields {
                        status: *status,
                        status_summary: status_summary.clone(),
                        exit_code: *exit_code,
                        exit_reason: *exit_reason,
                    },
                    now,
                );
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
                reg.deregister(&(host_id, instance_id.clone()), conn);
            }
            Vec::new()
        }
    };
    MsgOutcome::Reply(replies)
}

/// Serve a `VIEWER_COORD` dashboard connection (STUB — see the module docs). `codec` is
/// the body codec negotiated at `Hello`; the real ViewerHandler decodes its frames with
/// it (M4 line 77).
pub async fn run_viewer(mut framed: CoordFramed, codec: CodecId, ctx: &CoordContext) {
    // AIDEV-TODO(M4 line 77): the ViewerHandler — Subscribe/Query dashboard fan-out +
    // SetName/SetDescription/SetNote/SetManualLabel/Kill/Dismiss (req_id-Ack'd), decoding
    // frames with `codec`.
    let mut frames: u64 = 0;
    while let Some(item) = framed.next().await {
        match item {
            Ok(_frame) => frames += 1,
            Err(e) => {
                tracing::debug!(coord_pid = ctx.pid(), ?codec, frames, error = %e, "VIEWER_COORD frame error");
                return;
            }
        }
    }
    tracing::debug!(
        coord_pid = ctx.pid(),
        ?codec,
        frames,
        "VIEWER_COORD connection closed (EOF)"
    );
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

    /// Send a `HostToCoord` as a postcard length-delimited frame (the client side).
    async fn send(framed: &mut CoordFramed, msg: &HostToCoord) {
        let bytes = encode_body(msg, CodecId::Postcard).unwrap();
        framed.send(Bytes::from(bytes)).await.unwrap();
    }

    /// Read the next `CoordToHost` reply frame (the client side).
    async fn recv(framed: &mut CoordFramed) -> CoordToHost {
        let f = framed
            .next()
            .await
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
            tokio::spawn(async move { run_host(frame(server), CodecId::Postcard, &ctx2).await });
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
    async fn a_bare_eof_reconciles_a_running_instance_to_exited_lingering() {
        // §5.5 host-gone (operator decision): the host crashed (bare EOF, no Deregister) →
        // its running instance is reconciled to EXITED (lingering) and kept for the operator.
        let ctx = Arc::new(CoordContext::new(Config::default()));
        let host = HostId::generate();
        let key: InstanceKey = (host, iid());

        let (client, server) = UnixStream::pair().unwrap();
        let ctx2 = Arc::clone(&ctx);
        let handler =
            tokio::spawn(async move { run_host(frame(server), CodecId::Postcard, &ctx2).await });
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
            tokio::spawn(async move { run_host(frame(server), CodecId::Postcard, &ctx2).await });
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
            tokio::spawn(async move { run_host(frame(server1), CodecId::Postcard, &ctx_a).await });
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
            tokio::spawn(async move { run_host(frame(server2), CodecId::Postcard, &ctx_b).await });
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
            tokio::spawn(async move { run_host(frame(server), CodecId::Postcard, &ctx2).await });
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
            tokio::spawn(async move { run_host(frame(server1), CodecId::Postcard, &ctx_a).await });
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
            tokio::spawn(async move { run_host(frame(server2), CodecId::Postcard, &ctx_b).await });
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
            tokio::spawn(async move { run_host(frame(server), CodecId::Postcard, &ctx2).await });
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
}
