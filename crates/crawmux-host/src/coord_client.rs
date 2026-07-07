//! The **real** socket-backed [`CoordinatorClient`] (spec §4.2/§5/§9.1; M4 line 80).
//!
//! [`crate::coordinator`] defines the *seam* — a trait + an in-process fake — so the M2
//! launch ordering runs with no socket. This module is the M4 swap-in: a
//! [`CoordinatorConn`] over the Coordinator's `coord.sock` (the **`HOST_COORD`** channel),
//! framing [`HostToCoord`]/[`CoordToHost`] with the negotiated codec.
//!
//! **One connection, one instance (§5.5):** a Session Host opens exactly one persistent
//! control connection for its single instance, so the connection itself identifies the
//! instance — a Coordinator→Host push always targets *this* instance, and there is no
//! routing ambiguity to resolve here.
//!
//! **Bidirectional, but asymmetric (§9.1):** only `ReserveId`→`IdResult` and
//! `Register`→`Ack` are request/reply; `StatusUpdate`/`Heartbeat`/`Deregister` are
//! **write-only** (the Coordinator sends no reply). Independently, the Coordinator
//! **pushes** `ApplyMetadata`/`Terminate`/`FinalizeExited` at any time. The reply-readers
//! (`request`) therefore buffer any push that interleaves a reply into a `pending` queue,
//! which the steady-state loop (`run_session`, M4 line 80c) drains before reading fresh
//! pushes off the wire with [`CoordinatorConn::next_control`].
//!
//! **Reconnect (§5.5):** a Coordinator restart is **not** instance death —
//! [`CoordinatorConn::reconnect`] re-dials, redoes the handshake, and re-`Register`s the
//! retained [`Registration`] with exponential backoff. The steady-state loop calls it out
//! of band (not inside its `select!`) so the backoff sleep is never cancelled.

#![cfg(unix)]

use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::time::timeout;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::ids::InstanceId;
use crawmux_core::status::{Status, StatusSummary};
use crawmux_core::wire::host_coord::{CoordToHost, HostToCoord};
use crawmux_core::wire::{ExitReason, HostId, StallHint};
use crawmux_proto::codec::{decode_body, encode_body, length_delimited, COORD_MAX_FRAME};
use crawmux_proto::hello::{Hello, HelloAck};
use crawmux_proto::{ChannelId, CodecId};

use crate::coordinator::{CoordinatorClient, CoordinatorError, Registration, ReserveOutcome};

/// Reconnect backoff bounds (§5.5; no §14 config key exists for the per-instance reconnect,
/// so these are module constants). A Coordinator restart does **not** imply instance death:
/// the host re-dials with exponential backoff and re-`Register`s, never marking itself dead.
const RECONNECT_BACKOFF_MIN: Duration = Duration::from_millis(100);
/// The backoff ceiling — doubling stops here so a long Coordinator outage settles into a
/// steady ~5 s retry rather than growing unbounded.
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(5);
/// A generous cap on reconnect attempts so a *permanently* gone Coordinator eventually frees
/// the host instead of wedging forever (~4 min at the capped interval). A live instance's
/// viewers attach to its own socket directly, independent of the Coordinator.
// AIDEV-NOTE: deterministic backoff (no jitter) — fine for one host; if the ≥50-session
// scale gate (checklist line 116/123) shows a thundering herd re-dialing a restarted
// Coordinator, add per-host jitter here.
const RECONNECT_MAX_ATTEMPTS: u32 = 50;

/// Build the `Register` frame for a [`Registration`] (shared by the initial register and the
/// reconnect re-`Register`, §5.5).
fn register_frame(reg: &Registration) -> HostToCoord {
    HostToCoord::Register {
        host_id: reg.host_id,
        host_label: reg.host_label.clone(),
        instance_id: reg.instance_id.clone(),
        name: reg.name.clone(),
        description: reg.description.clone(),
        host_pid: reg.host_pid,
        program: reg.program.clone(),
        argv_repr: reg.argv_repr.clone(),
        cwd: reg.cwd.clone(),
        started_at: reg.started_at,
        attach_endpoint: reg.attach_endpoint.clone(),
    }
}

/// A Coordinator→Host control push the host must act on (§9.1), with the wire
/// `instance_id` dropped — the connection already identifies the single instance (§5.5).
/// The host's reaction (adopt edits / run teardown / unlink+exit) is wired by the
/// steady-state loop at M4 line 80c.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostControl {
    /// Adopt an operator metadata edit (D17): a `Some` field overrides the host's value,
    /// a `None` field means "keep the current one".
    ApplyMetadata {
        name: Option<String>,
        description: Option<String>,
    },
    /// Run the §4.5 process-group teardown: `SIGTERM`→`grace_ms`→`SIGKILL`. `force`
    /// (a re-issued `Kill` during the grace) escalates straight to `SIGKILL`.
    Terminate { grace_ms: u32, force: bool },
    /// Finalize an EXITED-lingering instance (operator `Dismiss` or the Coordinator's
    /// linger-timeout): unlink the descriptor + sockets and exit (§11.4).
    FinalizeExited,
}

/// A host status transition to report (§9.1 `StatusUpdate`), minus the `instance_id` the
/// connection already knows. At M4 line 80 the host authors only the `EXITED` transition
/// (from a child reap) + the initial `STARTING`; the hook-driven states (`WORKING`/`IDLE`/
/// `WAITING_INPUT`) are M6. `activity_at` is host-authored and **diagnostics-only** on the
/// Coordinator (§79) — the Coordinator stamps its own clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusReport {
    pub status: Status,
    pub status_summary: Option<StatusSummary>,
    pub stall_hint: Option<StallHint>,
    pub exit_code: Option<i32>,
    pub exit_reason: Option<ExitReason>,
    pub activity_at: u64,
}

/// One inbound `CoordToHost` frame, sorted into a request/reply vs. an asynchronous push.
enum Inbound {
    /// A reply to an outstanding request (`IdResult`/`Ack`).
    Reply(CoordToHost),
    /// An asynchronous control push (`ApplyMetadata`/`Terminate`/`FinalizeExited`).
    Control(HostControl),
}

/// Sort an inbound `CoordToHost` frame. The pushes shed their `instance_id` (the
/// connection identifies the instance, §5.5).
fn classify(msg: CoordToHost) -> Inbound {
    match msg {
        CoordToHost::IdResult { .. } | CoordToHost::Ack { .. } => Inbound::Reply(msg),
        CoordToHost::ApplyMetadata {
            name, description, ..
        } => Inbound::Control(HostControl::ApplyMetadata { name, description }),
        CoordToHost::Terminate {
            grace_ms, force, ..
        } => Inbound::Control(HostControl::Terminate { grace_ms, force }),
        CoordToHost::FinalizeExited { .. } => Inbound::Control(HostControl::FinalizeExited),
    }
}

/// The real `coord.sock`-backed Coordinator client for one Session Host instance.
///
/// Constructed by [`CoordinatorConn::connect`] (which performs the `HOST_COORD` `Hello`
/// handshake), then driven through the §4.4 launch ordering via the [`CoordinatorClient`]
/// trait (so [`crate::supervisor::launch`] uses it unchanged) plus the inherent
/// steady-state methods [`status_update`](Self::status_update) /
/// [`deregister`](Self::deregister) / [`next_control`](Self::next_control).
pub struct CoordinatorConn {
    framed: Framed<UnixStream, LengthDelimitedCodec>,
    /// The negotiated body codec (the one this client requested in its `Hello`; the
    /// Coordinator accepts both, §9).
    codec: CodecId,
    /// Where to dial — retained for [`reconnect`](Self::reconnect).
    coord_sock: PathBuf,
    /// The `Hello`/first-frame read deadline, reused on reconnect.
    hello_deadline: Duration,
    /// The last successful [`Registration`], retained so [`reconnect`](Self::reconnect) can
    /// re-`Register` the instance without the host treating it as dead (§5.5).
    registration: Option<Registration>,
    /// Pushes that interleaved a request/reply read, awaiting the steady-state loop. Drained
    /// by [`next_control`](Self::next_control) (and [`take_pending`](Self::take_pending)).
    pending: VecDeque<HostControl>,
}

impl CoordinatorConn {
    /// Connect to the Coordinator's `coord.sock` and perform the **`HOST_COORD`** `Hello`
    /// handshake (§9): write the fixed prelude, read the framed `HelloAck` under
    /// `hello_deadline`, and fail if the Coordinator rejected the channel/codec/version.
    /// `codec` is the body codec this client will use (the Coordinator accepts both).
    pub async fn connect(
        coord_sock: &Path,
        codec: CodecId,
        hello_deadline: Duration,
    ) -> Result<Self, CoordinatorError> {
        let stream = UnixStream::connect(coord_sock)
            .await
            .map_err(CoordinatorError::Transport)?;
        let framed = Self::handshake(stream, codec, hello_deadline).await?;
        Ok(Self {
            framed,
            codec,
            coord_sock: coord_sock.to_path_buf(),
            hello_deadline,
            registration: None,
            pending: VecDeque::new(),
        })
    }

    /// Drive the client half of the handshake on an open `stream`: write the raw `Hello`
    /// prelude, then read the first length-delimited frame (the `HelloAck`) under the
    /// deadline. Shared by [`connect`](Self::connect) and the reconnect path (M4 line 80b).
    async fn handshake(
        mut stream: UnixStream,
        codec: CodecId,
        hello_deadline: Duration,
    ) -> Result<Framed<UnixStream, LengthDelimitedCodec>, CoordinatorError> {
        stream
            .write_all(&Hello::new(ChannelId::HostCoord, codec).encode())
            .await
            .map_err(CoordinatorError::Transport)?;
        let mut framed = Framed::new(stream, length_delimited(COORD_MAX_FRAME));

        let frame = match timeout(hello_deadline, framed.next()).await {
            Ok(Some(Ok(bytes))) => bytes,
            Ok(Some(Err(e))) => return Err(CoordinatorError::Transport(e)),
            Ok(None) => {
                return Err(CoordinatorError::Transport(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "coordinator closed the connection before the HelloAck",
                )))
            }
            Err(_elapsed) => {
                return Err(CoordinatorError::Transport(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "timed out awaiting the coordinator HelloAck",
                )))
            }
        };
        let ack = HelloAck::decode(&frame)
            .map_err(|e| CoordinatorError::Protocol(format!("malformed HelloAck: {e}")))?;
        if !ack.ok {
            // A rejected handshake (unsupported channel/codec/version) — surface the
            // Coordinator's typed reason, never hang (§9/D38).
            return Err(CoordinatorError::Rejected(format!(
                "coordinator rejected the HOST_COORD handshake: {:?}{}",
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

    /// Pop one buffered push that interleaved a prior request/reply read (§9.1), or `None`
    /// when the buffer is empty — a synchronous drain the steady-state loop can use to flush
    /// the (launch-phase) buffer without an `.await`. (It is a convenience, not a
    /// cancel-safety guard: [`next_control`](Self::next_control) is already cancel-safe.)
    pub fn take_pending(&mut self) -> Option<HostControl> {
        self.pending.pop_front()
    }

    /// Await the next Coordinator→Host control push (§9.1). Yields a buffered push first,
    /// then reads frames off the wire — skipping any stray reply (an `IdResult`/`Ack` with
    /// no outstanding request is a Coordinator bug, dropped rather than mis-delivered) —
    /// until a control push arrives. `Ok(None)` is a **clean EOF** (the Coordinator closed
    /// the connection).
    ///
    /// **Cancel-safe in a `select!`.** The leading `pending.pop_front()` returns `Ready` with
    /// no intervening `.await`, and `select!` never *discards* a branch it polled to `Ready`
    /// (it returns the first ready branch), so a buffered push is never lost; the subsequent
    /// wire read is itself cancel-safe (`Framed::next` buffers a partial frame). **Invariant
    /// to preserve:** keep the side-effecting `pop_front()` and its `Ready` return adjacent —
    /// never insert an `.await` between them, or a cancelled poll would drop the popped push.
    pub async fn next_control(&mut self) -> Result<Option<HostControl>, CoordinatorError> {
        if let Some(control) = self.pending.pop_front() {
            return Ok(Some(control));
        }
        loop {
            let Some(bytes) = self.read_frame().await? else {
                return Ok(None); // clean EOF
            };
            let msg: CoordToHost = decode_body(&bytes, self.codec)
                .map_err(|e| CoordinatorError::Protocol(format!("malformed CoordToHost: {e}")))?;
            match classify(msg) {
                Inbound::Control(control) => return Ok(Some(control)),
                // A reply with no outstanding request — unexpected in steady state; skip it
                // rather than treat it as a control (it is not actionable).
                Inbound::Reply(_) => {}
            }
        }
    }

    /// Send `instance_id`/`ts` liveness `Heartbeat` (§5.5) — write-only (no reply). The
    /// host keeps heartbeating **while EXITED-lingering** (§11.4), so this is callable for
    /// the life of the connection.
    pub async fn send_heartbeat(
        &mut self,
        instance_id: InstanceId,
        ts: u64,
    ) -> Result<(), CoordinatorError> {
        self.write_frame(&HostToCoord::Heartbeat { instance_id, ts })
            .await
    }

    /// Send a `StatusUpdate` (§9.1) — write-only (no reply). At M4 line 80 this carries the
    /// `EXITED` transition (from a child reap) with its `exit_code`/`exit_reason`.
    pub async fn status_update(
        &mut self,
        instance_id: InstanceId,
        report: StatusReport,
    ) -> Result<(), CoordinatorError> {
        self.write_frame(&HostToCoord::StatusUpdate {
            instance_id,
            status: report.status,
            status_summary: report.status_summary,
            stall_hint: report.stall_hint,
            exit_code: report.exit_code,
            exit_reason: report.exit_reason,
            activity_at: report.activity_at,
        })
        .await
    }

    /// Send a `Deregister` (§5.5) — write-only (no reply). The host going away cleanly
    /// (a graceful shutdown of a still-running instance) deregisters before closing.
    pub async fn deregister(
        &mut self,
        instance_id: InstanceId,
        exit_code: Option<i32>,
        reason: String,
    ) -> Result<(), CoordinatorError> {
        self.write_frame(&HostToCoord::Deregister {
            instance_id,
            exit_code,
            reason,
        })
        .await
    }

    /// The last [`Registration`] this connection committed (set on a successful
    /// [`register`](CoordinatorClient::register)), or `None` if not yet registered — the
    /// reconnect path re-`Register`s it (M4 line 80b).
    #[must_use]
    pub fn registration(&self) -> Option<&Registration> {
        self.registration.as_ref()
    }

    /// Adopt an operator metadata edit (D17) into the stored [`Registration`], so a later
    /// reconnect re-`Register`s with the operator's value (not the host's original), and
    /// the host never clobbers a rename. A `None` field keeps the current value. No-op if
    /// not yet registered.
    pub fn adopt_metadata(&mut self, name: Option<String>, description: Option<String>) {
        if let Some(reg) = self.registration.as_mut() {
            if let Some(name) = name {
                reg.name = name;
            }
            if let Some(description) = description {
                reg.description = description;
            }
        }
    }

    /// Re-establish the control connection after a Coordinator restart (§5.5), **without**
    /// the host treating its instance as dead. Re-dials `coord.sock`, redoes the `HOST_COORD`
    /// handshake, and re-`Register`s the stored [`Registration`] (re-establishing the record,
    /// COMP-r7), with exponential backoff between attempts.
    ///
    /// The caller (the steady-state loop, M4 line 80c) invokes this **out of band** — not
    /// inside its `select!` — when a connection op returns [`CoordinatorError::Transport`] or
    /// a clean EOF, so the bounded backoff sleep is never cancelled mid-flight. Only a
    /// `Transport` failure (the Coordinator is still down/restarting) retries; a re-`Register`
    /// **rejection** ([`CoordinatorError::Rejected`] — the id was re-taken by another host) or
    /// a deterministic **protocol** fault ([`CoordinatorError::Protocol`] — e.g. an over-cap
    /// re-`Register`) is terminal and surfaced immediately, never burning the retry budget.
    /// Exhausting the bounded budget (`RECONNECT_MAX_ATTEMPTS`) of transport failures
    /// surfaces the last error. Returns `Err` if called before the first successful
    /// [`register`](CoordinatorClient::register) (nothing to re-establish).
    pub async fn reconnect(&mut self) -> Result<(), CoordinatorError> {
        let registration = self.registration.clone().ok_or_else(|| {
            CoordinatorError::Protocol("cannot reconnect before a successful register".into())
        })?;
        let mut backoff = RECONNECT_BACKOFF_MIN;
        for attempt in 1..=RECONNECT_MAX_ATTEMPTS {
            tokio::time::sleep(backoff).await;
            match self.try_reconnect(&registration).await {
                Ok(()) => return Ok(()),
                // Terminal — retrying cannot recover either: a re-taken id (`Rejected`, §5.2
                // collision) or a deterministic local/protocol fault (`Protocol` — an over-cap
                // re-`Register`, a malformed `HelloAck`, an unexpected reply). Only a genuine
                // `Transport` failure (the Coordinator is still down/restarting) is retryable,
                // so neither of these may burn the backoff budget.
                Err(e @ (CoordinatorError::Rejected(_) | CoordinatorError::Protocol(_))) => {
                    return Err(e)
                }
                // A transport failure — back off and retry, until the cap.
                Err(e) => {
                    if attempt == RECONNECT_MAX_ATTEMPTS {
                        return Err(e);
                    }
                    backoff = (backoff * 2).min(RECONNECT_BACKOFF_MAX);
                }
            }
        }
        // Unreachable (the loop returns on the final attempt), but keep the type honest.
        Err(CoordinatorError::Transport(io::Error::new(
            io::ErrorKind::TimedOut,
            "exhausted coordinator reconnect attempts",
        )))
    }

    /// A SINGLE reconnect attempt (dial + handshake + re-`Register`) with **no** backoff loop —
    /// for the §15 headless-survival retry timer, which polls this from its own `select!` tick so
    /// the loop stays responsive to the child exiting (unlike the bounded [`Self::reconnect`] budget,
    /// whose backoff sleeps would stall the arm). `Err(Transport)` = the Coordinator is still down
    /// (retry next tick); `Err(Rejected/Protocol)` = terminal (the id was re-taken / a local
    /// fault). Returns `Err(Protocol)` if called before the first successful `register`.
    pub async fn reconnect_once(&mut self) -> Result<(), CoordinatorError> {
        let registration = self.registration.clone().ok_or_else(|| {
            CoordinatorError::Protocol("cannot reconnect before a successful register".into())
        })?;
        self.try_reconnect(&registration).await
    }

    /// One reconnect attempt: dial + handshake + re-`Register`. On success the new framed
    /// connection replaces the dead one and any stale buffered pushes are dropped.
    async fn try_reconnect(&mut self, registration: &Registration) -> Result<(), CoordinatorError> {
        let stream = UnixStream::connect(&self.coord_sock)
            .await
            .map_err(CoordinatorError::Transport)?;
        let framed = Self::handshake(stream, self.codec, self.hello_deadline).await?;
        // Swap in the fresh connection before the re-`Register` round-trip; pushes buffered on
        // the dead connection are void (the Coordinator re-sends what still applies).
        self.framed = framed;
        self.pending.clear();
        match self.request(register_frame(registration)).await? {
            CoordToHost::Ack { ok: true, .. } => Ok(()),
            CoordToHost::Ack { ok: false, message } => {
                Err(CoordinatorError::Rejected(message.unwrap_or_else(|| {
                    "coordinator rejected the re-registration".into()
                })))
            }
            other => Err(CoordinatorError::Protocol(format!(
                "expected an Ack for the reconnect Register, got {other:?}"
            ))),
        }
    }

    /// Write one `HostToCoord` frame with the negotiated codec. A body that will not encode,
    /// **or one that exceeds the frame cap**, is a [`CoordinatorError::Protocol`] — a local,
    /// un-retryable fault; only a genuine socket failure is a [`CoordinatorError::Transport`].
    /// This matters because the reconnect path keys on `Transport`: classifying an over-cap
    /// frame as `Protocol` keeps it from spinning the backoff budget on a deterministic local
    /// error. An over-cap frame is essentially unreachable for the host's own messages (argv
    /// is `ARG_MAX`-bounded, the rest config-capped), but a combined `Register` (e.g. operator
    /// name+description accumulated via `adopt_metadata`) could in principle reach it, so it
    /// is classified rather than silently retried.
    async fn write_frame(&mut self, msg: &HostToCoord) -> Result<(), CoordinatorError> {
        let payload = encode_body(msg, self.codec).map_err(|e| {
            CoordinatorError::Protocol(format!("encoding a HostToCoord frame: {e}"))
        })?;
        let cap = self.framed.codec().max_frame_length();
        if payload.len() > cap {
            return Err(CoordinatorError::Protocol(format!(
                "a {}-byte HostToCoord frame exceeds the {cap}-byte frame cap (not sent)",
                payload.len()
            )));
        }
        self.framed
            .send(Bytes::from(payload))
            .await
            .map_err(CoordinatorError::Transport)
    }

    /// Read one length-delimited frame: `Some(bytes)` = a frame; `None` = clean EOF; `Err`
    /// = a transport failure.
    async fn read_frame(&mut self) -> Result<Option<Bytes>, CoordinatorError> {
        match self.framed.next().await {
            Some(Ok(bytes)) => Ok(Some(bytes.freeze())),
            Some(Err(e)) => Err(CoordinatorError::Transport(e)),
            None => Ok(None),
        }
    }

    /// Write a request and read frames until its reply (`IdResult`/`Ack`), buffering any
    /// control push that interleaves into [`pending`](Self::pending). A clean EOF before the
    /// reply is a transport failure; so is a **silent peer** — the **whole round-trip** (the
    /// write and the reply read) is bounded by `hello_deadline`, so a Coordinator that
    /// completes the handshake then wedges (never reads, never answers) hangs neither
    /// `reserve_id`/`register` at launch nor a reconnect attempt (one wedged attempt would
    /// otherwise defeat the bounded retry budget). The reconnect path keys on the resulting
    /// `Transport` error.
    async fn request(&mut self, msg: HostToCoord) -> Result<CoordToHost, CoordinatorError> {
        let deadline = self.hello_deadline;
        let round_trip = async {
            self.write_frame(&msg).await?;
            loop {
                let Some(bytes) = self.read_frame().await? else {
                    return Err(CoordinatorError::Transport(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "coordinator closed the connection before replying",
                    )));
                };
                let msg: CoordToHost = decode_body(&bytes, self.codec).map_err(|e| {
                    CoordinatorError::Protocol(format!("malformed CoordToHost: {e}"))
                })?;
                match classify(msg) {
                    Inbound::Reply(reply) => return Ok(reply),
                    Inbound::Control(control) => self.pending.push_back(control),
                }
            }
        };
        match timeout(deadline, round_trip).await {
            Ok(result) => result,
            // Phase-agnostic: the deadline now covers the write as well as the reply read.
            Err(_elapsed) => Err(CoordinatorError::Transport(io::Error::new(
                io::ErrorKind::TimedOut,
                "timed out on the coordinator request round-trip",
            ))),
        }
    }
}

impl CoordinatorClient for CoordinatorConn {
    async fn reserve_id(
        &mut self,
        host_id: HostId,
        instance_id: InstanceId,
    ) -> Result<ReserveOutcome, CoordinatorError> {
        let reply = self
            .request(HostToCoord::ReserveId {
                host_id,
                instance_id,
            })
            .await?;
        match reply {
            CoordToHost::IdResult { ok: true, .. } => Ok(ReserveOutcome::Accepted),
            CoordToHost::IdResult {
                ok: false,
                resample: true,
            } => Ok(ReserveOutcome::Resample),
            CoordToHost::IdResult {
                ok: false,
                resample: false,
            } => Err(CoordinatorError::Rejected(
                "coordinator refused the id reservation (no resample)".into(),
            )),
            other => Err(CoordinatorError::Protocol(format!(
                "expected an IdResult for ReserveId, got {other:?}"
            ))),
        }
    }

    async fn register(&mut self, registration: Registration) -> Result<(), CoordinatorError> {
        let reply = self.request(register_frame(&registration)).await?;
        match reply {
            CoordToHost::Ack { ok: true, .. } => {
                // Retain it for the reconnect re-`Register` (§5.5; M4 line 80b).
                self.registration = Some(registration);
                Ok(())
            }
            CoordToHost::Ack { ok: false, message } => {
                Err(CoordinatorError::Rejected(message.unwrap_or_else(|| {
                    "coordinator rejected the registration".into()
                })))
            }
            other => Err(CoordinatorError::Protocol(format!(
                "expected an Ack for Register, got {other:?}"
            ))),
        }
    }

    async fn heartbeat(
        &mut self,
        instance_id: InstanceId,
        ts: u64,
    ) -> Result<(), CoordinatorError> {
        self.send_heartbeat(instance_id, ts).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::wire::{ArgvRepr, AttachEndpoint};

    fn iid() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    #[test]
    fn classify_sorts_replies_from_control_pushes() {
        // Replies.
        assert!(matches!(
            classify(CoordToHost::IdResult {
                ok: true,
                resample: false
            }),
            Inbound::Reply(_)
        ));
        assert!(matches!(
            classify(CoordToHost::Ack {
                ok: true,
                message: None
            }),
            Inbound::Reply(_)
        ));
        // Pushes (the instance_id is shed — the connection identifies the instance).
        assert!(matches!(
            classify(CoordToHost::ApplyMetadata {
                instance_id: iid(),
                name: Some("n".into()),
                description: None,
            }),
            Inbound::Control(HostControl::ApplyMetadata {
                name: Some(_),
                description: None
            })
        ));
        assert!(matches!(
            classify(CoordToHost::Terminate {
                instance_id: iid(),
                grace_ms: 5000,
                force: true,
            }),
            Inbound::Control(HostControl::Terminate {
                grace_ms: 5000,
                force: true
            })
        ));
        assert!(matches!(
            classify(CoordToHost::FinalizeExited { instance_id: iid() }),
            Inbound::Control(HostControl::FinalizeExited)
        ));
    }

    fn registration() -> Registration {
        Registration {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id: iid(),
            name: "build".into(),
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

    /// `adopt_metadata` mutates the stored registration so a reconnect re-`Register`s the
    /// operator's value (D17). It needs a registered connection; build one over a dummy
    /// pair without a live Coordinator by stashing the registration directly.
    #[tokio::test]
    async fn adopt_metadata_updates_the_stored_registration() {
        let (client, _server) = UnixStream::pair().unwrap();
        let mut conn = CoordinatorConn {
            framed: Framed::new(client, length_delimited(COORD_MAX_FRAME)),
            codec: CodecId::Postcard,
            coord_sock: PathBuf::from("/unused"),
            hello_deadline: Duration::from_secs(5),
            registration: Some(registration()),
            pending: VecDeque::new(),
        };
        // A `None` field keeps the current value; a `Some` overrides.
        conn.adopt_metadata(Some("operator-name".into()), None);
        assert_eq!(conn.registration().unwrap().name, "operator-name");
        assert_eq!(conn.registration().unwrap().description, "desc");
        conn.adopt_metadata(None, Some("operator-desc".into()));
        assert_eq!(conn.registration().unwrap().name, "operator-name");
        assert_eq!(conn.registration().unwrap().description, "operator-desc");
    }

    #[tokio::test]
    async fn take_pending_drains_in_fifo_order() {
        let (client, _server) = UnixStream::pair().unwrap();
        let mut conn = CoordinatorConn {
            framed: Framed::new(client, length_delimited(COORD_MAX_FRAME)),
            codec: CodecId::Postcard,
            coord_sock: PathBuf::from("/unused"),
            hello_deadline: Duration::from_secs(5),
            registration: None,
            pending: VecDeque::new(),
        };
        conn.pending.push_back(HostControl::FinalizeExited);
        conn.pending.push_back(HostControl::Terminate {
            grace_ms: 1,
            force: false,
        });
        assert_eq!(conn.take_pending(), Some(HostControl::FinalizeExited));
        assert_eq!(
            conn.take_pending(),
            Some(HostControl::Terminate {
                grace_ms: 1,
                force: false
            })
        );
        assert_eq!(conn.take_pending(), None);
    }

    fn conn_over(client: UnixStream, hello_deadline: Duration) -> CoordinatorConn {
        CoordinatorConn {
            framed: Framed::new(client, length_delimited(COORD_MAX_FRAME)),
            codec: CodecId::Postcard,
            coord_sock: PathBuf::from("/unused"),
            hello_deadline,
            registration: None,
            pending: VecDeque::new(),
        }
    }

    #[tokio::test]
    async fn an_over_cap_frame_is_a_protocol_error_not_transport() {
        // An over-cap frame is a LOCAL, un-retryable fault: it must be `Protocol`, never
        // `Transport` (which the reconnect path would spin its backoff budget on). A
        // `Deregister` with a > 4 MiB reason overflows the cap; the preflight rejects it
        // before any socket write, so the peer is irrelevant.
        let (client, _server) = UnixStream::pair().unwrap();
        let mut conn = conn_over(client, Duration::from_secs(5));
        let huge = "x".repeat(COORD_MAX_FRAME + 1);
        let err = conn.deregister(iid(), None, huge).await.unwrap_err();
        assert!(
            matches!(err, CoordinatorError::Protocol(_)),
            "over-cap must be Protocol, not Transport: {err:?}"
        );
    }

    #[tokio::test]
    async fn a_silent_coordinator_times_out_the_request_rather_than_hanging() {
        // A peer that accepts the connection but never replies (no reply, no EOF) must not
        // hang `reserve_id`/`register` — the reply read is bounded by `hello_deadline`. Keep
        // `_server` alive so the client's write buffers and the read blocks (not an EOF).
        let (client, _server) = UnixStream::pair().unwrap();
        let mut conn = conn_over(client, Duration::from_millis(150));
        let start = std::time::Instant::now();
        let err = conn
            .reserve_id(HostId::generate(), iid())
            .await
            .unwrap_err();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "the request must be bounded, not hang on a silent peer"
        );
        assert!(
            matches!(err, CoordinatorError::Transport(_)),
            "a silent peer must time out to Transport: {err:?}"
        );
    }
}
