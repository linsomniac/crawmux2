//! The **ViewerHub** (§4.2): the per-instance server on `$RT/<id>.sock` (the
//! `VIEWER_HOST` channel, §9.3). It accepts viewer connections, runs the §13 peer-cred
//! gate + the `Hello` handshake, arbitrates the single-controller policy (§6.4) —
//! including `steal` and longest-attached-observer handoff — and (in later M5 slices)
//! fans out the snapshot/delta screen stream and encodes controller input.
//!
//! **This module is slice 1 of the ViewerHub** (checklist M5 line 86): the accept loop,
//! the `Hello` handshake, controller/observer arbitration, and handoff. The per-viewer
//! snapshot/delta fan-out (line 87), the `Bell`/clamp/`RequestNewWindow` surface (line
//! 88), and the InputEncoder (line 89) are the following slices. Until they land, an
//! attached connection holds its arbitrated role and is steered only by
//! `Detach`/disconnect and out-of-band role changes; `Input`, `Resize`,
//! `RequestSnapshot`, and `RequestNewWindow` frames are accepted and deferred (the
//! connection stays attached).
//!
//! AIDEV-NOTE: the live grid (a `VtBackend` fed by `PtyIo`) is not yet wired in — the
//! authoritative size is carried explicitly. The M7 daemon converts the bound
//! `RunningSession::instance_listener` (std) to a tokio listener and calls
//! [`ViewerHub::serve`].

pub mod registry;

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::config::{Config, Size};
use crawmux_core::redact::Redact;
use crawmux_core::wire::viewer_host::{HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited, BodyError};
use crawmux_proto::hello::{respond_to_hello, PeerRole};
use crawmux_proto::{ChannelId, CodecId};

use crate::socket::{read_hello_within, reject_foreign_peer};
use registry::{ViewerId, ViewerRegistry};

/// Backoff after an accept error so a persistent failure (e.g. fd exhaustion / EMFILE)
/// cannot busy-spin the loop or flood the log — mirrors the Coordinator accept loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// The host accepts both body codecs so a `--debug-protocol` viewer interoperates
/// (mirrors the Coordinator's `ACCEPTED_CODECS`, §9).
const ACCEPTED_CODECS: &[CodecId] = &[CodecId::Postcard, CodecId::JsonDebug];

type HostFramed = Framed<UnixStream, LengthDelimitedCodec>;

/// The authoritative per-connection control state the hub publishes to a connection
/// task (its current role + the size to report on a role change). It rides a
/// `tokio::sync::watch` so delivery of the **latest** state is lossless and infallible:
/// `send_modify` cannot fail and a burst of role flaps coalesces to the final role, so
/// a viewer's belief always converges to the registry's truth — a queue can never fill
/// and silently strand a viewer with a stale role (the registry committed the change).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ConnState {
    role: Role,
    /// The authoritative (controller-sized) grid size to report alongside a role change
    /// (§6.4 `ControllerChanged { cols, rows }`); the host never auto-resizes.
    cols: u16,
    rows: u16,
}

/// The hub's shared mutable state. The roster and the per-connection notifier map are
/// mutated under the **same** lock, so they never diverge (a notify only ever targets a
/// still-registered viewer). No `.await` is ever held across this lock.
struct HubInner {
    registry: ViewerRegistry,
    notifiers: HashMap<ViewerId, watch::Sender<ConnState>>,
    /// The instance's single authoritative (controller-sized) grid size (§6.4), read
    /// into `Attached`/`ControllerChanged`. A controller `Resize` updates it in a later
    /// M5 slice (line 87/88); the host never auto-resizes on attach/handoff/steal.
    size: Size,
}

struct HubShared {
    inner: Mutex<HubInner>,
    config: Config,
    host_pid: u32,
}

/// The per-instance ViewerHub. Cheap to clone-share via the internal `Arc`.
pub struct ViewerHub {
    shared: Arc<HubShared>,
}

impl ViewerHub {
    /// Create a hub for one instance. `initial_size` is the instance's launch size (the
    /// authoritative grid size until a controller resizes); `host_pid` is surfaced in
    /// the `HelloAck` (which process to look at, §9).
    #[must_use]
    pub fn new(config: Config, initial_size: Size, host_pid: u32) -> Self {
        let shared = Arc::new(HubShared {
            inner: Mutex::new(HubInner {
                registry: ViewerRegistry::new(),
                notifiers: HashMap::new(),
                size: initial_size,
            }),
            config,
            host_pid,
        });
        Self { shared }
    }

    /// Run the accept loop on `listener` until `shutdown` resolves. Each accepted
    /// connection is peer-cred-gated (§13) **before** any protocol state, then handed to
    /// a per-connection task.
    pub async fn serve<S>(&self, listener: UnixListener, shutdown: S)
    where
        S: Future<Output = ()>,
    {
        accept_loop(listener, Arc::clone(&self.shared), shutdown).await;
    }

    /// The number of attached viewers — test/diagnostic visibility into the roster.
    #[must_use]
    pub fn viewer_count(&self) -> usize {
        self.shared
            .inner
            .lock()
            .expect("hub lock poisoned")
            .registry
            .viewer_count()
    }
}

async fn accept_loop<S>(listener: UnixListener, shared: Arc<HubShared>, shutdown: S)
where
    S: Future<Output = ()>,
{
    tracing::info!(host_pid = shared.host_pid, "ViewerHub accept loop started");
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => {
                tracing::info!("ViewerHub accept loop shutting down");
                break;
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, _addr)) => {
                    // §13 SEC-2: refuse a different-uid peer before allocating any
                    // protocol state.
                    if let Err(e) = reject_foreign_peer(&stream) {
                        tracing::warn!(error = %e, "ViewerHub rejected a foreign peer at accept");
                        continue;
                    }
                    let conn_shared = Arc::clone(&shared);
                    tokio::spawn(async move { serve_connection(stream, conn_shared).await });
                }
                Err(e) => {
                    tracing::warn!(error = %e, "ViewerHub accept error; backing off");
                    tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }
}

async fn serve_connection(stream: UnixStream, shared: Arc<HubShared>) {
    let Some((mut framed, codec)) = handshake(stream, &shared).await else {
        return; // handshake logged why (dropped or typed rejection)
    };
    let deadline = shared.config.hello_deadline();
    let Some((role, steal)) = read_attach(&mut framed, codec, deadline).await else {
        return;
    };
    run_attached(framed, codec, shared, role, steal).await;
}

/// Read the `Hello`, send the always-postcard `HelloAck`, and on accept return the
/// framed connection + the negotiated body codec. Mirrors the Coordinator handshake
/// (§9): the peer-cred gate already ran in the accept loop.
async fn handshake(mut stream: UnixStream, shared: &HubShared) -> Option<(HostFramed, CodecId)> {
    let hello = match read_hello_within(&mut stream, shared.config.hello_deadline()).await {
        Ok(h) => h,
        Err(e) => {
            tracing::debug!(error = %e, "ViewerHub handshake failed before HelloAck");
            return None;
        }
    };
    // A ViewerHub serves only VIEWER_HOST; `None` live-instance-count (host, not coord).
    let ack = respond_to_hello(
        &hello,
        PeerRole::Host,
        shared.host_pid,
        None,
        &[ChannelId::ViewerHost],
        ACCEPTED_CODECS,
    );
    let mut framed = Framed::new(
        stream,
        length_delimited(shared.config.derived_max_frame_bytes()),
    );
    let ack_bytes = match ack.encode() {
        Ok(b) => b,
        Err(e) => {
            tracing::error!(error = %e, "ViewerHub HelloAck encode failed");
            return None;
        }
    };
    if let Err(e) = framed.send(Bytes::from(ack_bytes)).await {
        tracing::debug!(error = %e, "ViewerHub failed to send HelloAck");
        return None;
    }
    if !ack.ok {
        tracing::info!(error = ?ack.error_code, "ViewerHub rejected a Hello");
        return None;
    }
    Some((framed, hello.codec))
}

/// The first `VIEWER_HOST` frame after the `HelloAck` must be an `Attach` (§9.3),
/// within the handshake deadline — a peer that completes `Hello` but never attaches is
/// dropped, not held open. Returns `(requested_role, steal)`; the advisory
/// `viewer_cols/rows` are logged but never resize the grid (§6.4).
async fn read_attach(
    framed: &mut HostFramed,
    codec: CodecId,
    deadline: Duration,
) -> Option<(Role, bool)> {
    let frame = match tokio::time::timeout(deadline, framed.next()).await {
        Ok(Some(Ok(bytes))) => bytes,
        Ok(Some(Err(e))) => {
            tracing::debug!(error = %e, "ViewerHub framing error awaiting Attach");
            return None;
        }
        Ok(None) => {
            tracing::debug!("ViewerHub: viewer closed before Attach");
            return None;
        }
        Err(_elapsed) => {
            tracing::debug!("ViewerHub: no Attach within the handshake deadline");
            return None;
        }
    };
    match decode_body::<ViewerToHost>(&frame, codec) {
        Ok(ViewerToHost::Attach {
            role,
            steal,
            viewer_cols,
            viewer_rows,
        }) => {
            tracing::debug!(?role, steal, viewer_cols, viewer_rows, "ViewerHub: attach");
            Some((role, steal))
        }
        Ok(other) => {
            tracing::debug!(msg = %other.redact(), "ViewerHub: first frame was not Attach; dropping");
            None
        }
        Err(e) => {
            tracing::debug!(error = %e, "ViewerHub: undecodable first frame; dropping");
            None
        }
    }
}

/// Register the viewer (arbitration + notifier), reply `Attached`, then run its
/// per-connection loop until `Detach`/disconnect, finally deregister (triggering a
/// handoff if it held control).
async fn run_attached(
    mut framed: HostFramed,
    codec: CodecId,
    shared: Arc<HubShared>,
    requested: Role,
    steal: bool,
) {
    // Register under the lock: arbitrate, publish our control state (a watch seeded with
    // the granted role), snapshot the size, and — for a steal — demote the displaced
    // controller, all atomically so the roster and the notifier map never diverge. The
    // watch receiver is created here (before the lock is released), so a concurrent steal
    // targeting us is serialized after our insert and its `send_modify` is observed by
    // our `changed()` — no lost wakeup.
    let (id, granted, size, mut state_rx) = {
        let mut inner = shared.inner.lock().expect("hub lock poisoned");
        let grant = inner.registry.attach(requested, steal);
        let size = inner.size;
        let (state_tx, state_rx) = watch::channel(ConnState {
            role: grant.granted,
            cols: size.cols,
            rows: size.rows,
        });
        inner.notifiers.insert(grant.id, state_tx);
        if let Some(displaced) = grant.displaced_controller {
            set_role(&inner.notifiers, displaced, Role::Observer, size);
        }
        (grant.id, grant.granted, size, state_rx)
    };

    let attached = HostToViewer::Attached {
        granted_role: granted,
        reason: downgrade_reason(requested, granted),
        cols: size.cols,
        rows: size.rows,
        seq: 0,
    };
    if let Err(e) = send_frame(&mut framed, &attached, codec).await {
        tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send Attached");
        detach(&shared, id);
        return;
    }

    // The role we have most recently communicated to the viewer (`Attached` carried the
    // granted role); we emit `ControllerChanged` only when the published role actually
    // differs from this — coalesced role flaps converge to the latest truth (§6.4).
    let mut last_role = granted;
    loop {
        tokio::select! {
            inbound = framed.next() => match inbound {
                Some(Ok(bytes)) => match decode_body::<ViewerToHost>(&bytes, codec) {
                    Ok(ViewerToHost::Detach) => {
                        tracing::debug!(viewer_id = id, "viewer detached");
                        break;
                    }
                    Ok(msg) => {
                        // M5 line 87/88/89: Input/Resize/RequestSnapshot/RequestNewWindow
                        // are handled by the following slices; until then they are
                        // accepted and ignored (the connection stays attached).
                        tracing::trace!(
                            viewer_id = id,
                            msg = %msg.redact(),
                            "ViewerHub: frame deferred to a later M5 slice"
                        );
                    }
                    Err(e) => {
                        tracing::debug!(viewer_id = id, error = %e, "ViewerHub: undecodable frame; dropping connection");
                        break;
                    }
                },
                Some(Err(e)) => {
                    tracing::debug!(viewer_id = id, error = %e, "ViewerHub framing error; dropping connection");
                    break;
                }
                None => {
                    tracing::debug!(viewer_id = id, "viewer connection closed");
                    break;
                }
            },
            changed = state_rx.changed() => match changed {
                Ok(()) => {
                    let state = *state_rx.borrow_and_update();
                    // AIDEV-NOTE: the emit gate keys on `role` only — every current
                    // `set_role` caller changes the target's role, so this is correct
                    // here. When the M5 line-87/88 controller-`Resize` path lands, a pure
                    // size change must NOT ride this watch with an unchanged role (it would
                    // be suppressed); push size via the snapshot fan-out, or extend this
                    // gate to compare `(role, cols, rows)`.
                    if state.role != last_role {
                        last_role = state.role;
                        let cc = HostToViewer::ControllerChanged {
                            you_are_now: state.role,
                            cols: state.cols,
                            rows: state.rows,
                        };
                        if let Err(e) = send_frame(&mut framed, &cc, codec).await {
                            tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send ControllerChanged; dropping");
                            break;
                        }
                    }
                }
                // The hub dropped our `watch::Sender` — only reachable once we are already
                // being detached; exit defensively.
                Err(_closed) => break,
            }
        }
    }

    detach(&shared, id);
}

/// Deregister a viewer: drop its `watch::Sender` and remove it from the roster. If it
/// held control, the registry promotes the longest-attached observer and we publish its
/// new controller role (§6.4).
fn detach(shared: &HubShared, id: ViewerId) {
    let mut inner = shared.inner.lock().expect("hub lock poisoned");
    inner.notifiers.remove(&id);
    if let Some(promoted) = inner.registry.detach(id) {
        let size = inner.size;
        set_role(&inner.notifiers, promoted, Role::Controller, size);
    }
}

/// Publish a role change to one connection's `watch` (§6.4). Infallible and lossless for
/// the latest value: `send_modify` always applies, and there is always a live receiver
/// (the target's entry is in `notifiers`, removed only under this same lock at its own
/// detach), so the change cannot be lost or strand the viewer with a stale role.
fn set_role(
    notifiers: &HashMap<ViewerId, watch::Sender<ConnState>>,
    id: ViewerId,
    role: Role,
    size: Size,
) {
    if let Some(tx) = notifiers.get(&id) {
        tx.send_modify(|state| {
            state.role = role;
            state.cols = size.cols;
            state.rows = size.rows;
        });
    }
}

/// The host's note when a `Controller` request is downgraded to observer because a
/// controller already holds the session (§6.4).
fn downgrade_reason(requested: Role, granted: Role) -> Option<String> {
    if requested == Role::Controller && granted == Role::Observer {
        Some("a controller is already attached; joined as observer".to_string())
    } else {
        None
    }
}

#[derive(Debug)]
enum SendError {
    Encode(BodyError),
    Io(std::io::Error),
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Encode(e) => write!(f, "frame encode error: {e}"),
            Self::Io(e) => write!(f, "frame i/o error: {e}"),
        }
    }
}

async fn send_frame(
    framed: &mut HostFramed,
    msg: &HostToViewer,
    codec: CodecId,
) -> Result<(), SendError> {
    let bytes = encode_body(msg, codec).map_err(SendError::Encode)?;
    framed.send(Bytes::from(bytes)).await.map_err(SendError::Io)
}

#[cfg(test)]
mod tests;
