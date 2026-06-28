//! The **ViewerHub** (§4.2): the per-instance server on `$RT/<id>.sock` (the
//! `VIEWER_HOST` channel, §9.3). It accepts viewer connections, runs the §13 peer-cred
//! gate + the `Hello` handshake, arbitrates the single-controller policy (§6.4) —
//! including `steal` and longest-attached-observer handoff — and fans out the per-viewer
//! snapshot/delta screen stream off a shared [`ScreenWatch`] (§7.4).
//!
//! Covered here (checklist M5 lines 86–88): the accept loop, the `Hello` handshake,
//! controller/observer arbitration + handoff, the per-viewer fan-out (initial snapshot
//! then coalesced deltas on a ≤16.6ms tick; the dirty-fraction snapshot resync; the
//! per-viewer write-deadline disconnect; `RequestSnapshot`), and the event/control
//! surface: `Bell` (one per BEL-counter increase), `Exited` (after the final grid, then
//! read-only, §6.2), `RequestNewWindow`→`Denied{Unsupported}` (G10 reserved), and a
//! controller `Resize` clamped to the caps (`Config::clamp_to_caps`) and forwarded to the
//! producer ([`HubCommand`]). Each viewer diffs the latest published [`ScreenState`]
//! snapshot against **its own** last-sent baseline, which advances only after a successful
//! write (§7.4). The `ControllerChanged` size + `Bell`/`Exited` derive from the producer
//! [`ScreenState`]; screen frames are identical for controllers and observers (the
//! read-only distinction is about input).
//!
//! The InputEncoder (semantic `InputEvent`→PTY bytes) is the following slice (line 89);
//! `Input` frames are accepted and deferred for now, and the oversize-**paste** truncation
//! (§7.3/§9.3) lands with it (it needs the paste-accumulation plumbing).
//!
//! AIDEV-NOTE: the live grid producer (a `VtBackend` fed by `PtyIo` publishing
//! [`ScreenState`] + draining controller `Resize`/input from the [`HubControl`] channel)
//! is wired by the M7 daemon, which also converts the bound
//! `RunningSession::instance_listener` (std) to a tokio listener and calls
//! [`ViewerHub::serve`].

pub mod registry;

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;
use tokio_util::bytes::Bytes;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crawmux_core::config::{Config, Size};
use crawmux_core::redact::Redact;
use crawmux_core::screen::{DeltaOp, ScreenDelta, ScreenSnapshot, TitleDelta};
use crawmux_core::wire::viewer_host::{DeniedReason, HostToViewer, ViewerToHost};
use crawmux_core::wire::Role;
use crawmux_proto::codec::{decode_body, encode_body, length_delimited, BodyError};
use crawmux_proto::hello::{respond_to_hello, PeerRole};
use crawmux_proto::{ChannelId, CodecId};
use crawmux_vt::neutral::full_diff;

use crate::socket::{read_hello_within, reject_foreign_peer};
use registry::{ViewerId, ViewerRegistry};

/// How the program ended (§6.2): `code` is `None` for a signal-killed process (matching
/// the host's `ExitOutcome.exit_code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Exit {
    pub code: Option<i32>,
}

/// The producer→hub state: the live grid plus the two out-of-band signals the hub must
/// surface to viewers. The producer (the PTY→VtEngine loop, wired by the M7 daemon)
/// publishes a fresh value on each change; the hub fans the grid out (§7.4) and derives
/// `Bell`/`Exited`. Bundling them keeps the **final** snapshot and its exit code
/// **atomic** — a viewer never sees `Exited` without the screen it exited on.
#[derive(Debug, Clone)]
pub struct ScreenState {
    /// The authoritative grid (the sole source of `cols,rows`, D24/D27).
    pub snapshot: Arc<ScreenSnapshot>,
    /// A monotonic bell counter: the hub emits **one** `Bell` per observed increase, so a
    /// flurry of BELs between ticks coalesces to a single notification (§9.3).
    pub bell: u64,
    /// `None` while running; `Some` once the program exited — the grid is then final and
    /// the hub sends `Exited` and goes read-only (§6.2).
    pub exited: Option<Exit>,
}

/// The shared, read-only producer→hub channel. The watch holds only the latest value, so
/// a slow viewer that misses intermediate frames simply coalesces them — "at most one
/// pending frame per viewer" falls out for free (§7.4).
pub type ScreenWatch = watch::Receiver<Arc<ScreenState>>;

/// A hub→producer control message. Exactly one producer (the PTY loop) consumes these.
///
/// AIDEV-NOTE: wire-internal, not on any socket. The M5 line-89 InputEncoder will add an
/// `Input(Vec<u8>)` variant (encoded controller bytes); for now only the controller
/// `Resize` (already clamped to the caps) flows here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HubCommand {
    /// Resize the PTY + VtEngine to this (cap-clamped) size; the producer then republishes
    /// a fresh snapshot, which fans out as a dimension-change `Snapshot` (§6.4/§7.4).
    Resize { cols: u16, rows: u16 },
}

/// The hub→producer control sender (bounded; the producer is the sole consumer).
pub type HubControl = mpsc::Sender<HubCommand>;

/// Backoff after an accept error so a persistent failure (e.g. fd exhaustion / EMFILE)
/// cannot busy-spin the loop or flood the log — mirrors the Coordinator accept loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// The per-viewer frame cadence (§7.4): dirty cells flush on a ≤16.6ms tick (≤60fps);
/// bursts between ticks coalesce (the watch keeps only the latest snapshot).
const FRAME_TICK: Duration = Duration::from_micros(16_666);

/// The floor on the per-viewer write deadline (§7.4/§14): a misconfigured
/// `per_viewer_write_deadline_secs = 0` must not `timeout(ZERO)` and disconnect every
/// viewer instantly — mirrors the Coordinator's 1s clamp.
const MIN_WRITE_DEADLINE: Duration = Duration::from_secs(1);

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
}

struct HubShared {
    inner: Mutex<HubInner>,
    /// The live grid source. The authoritative `cols,rows` are carried **only** inside a
    /// [`ScreenSnapshot`] (D24/D27), so `Attached`/`ControllerChanged` read their size
    /// from the latest snapshot here rather than a separate field — one source of truth.
    screen: ScreenWatch,
    /// The hub→producer control channel (a controller `Resize` forwards here, §6.4).
    control: HubControl,
    host_pid: u32,
    /// Per-viewer write deadline (§7.4), floored at [`MIN_WRITE_DEADLINE`].
    write_deadline: Duration,
    /// Send a full snapshot instead of a delta when the per-frame dirty fraction reaches
    /// this (§7.4, `Config::delta_dirty_fraction`) — the resync path for a far-behind
    /// viewer (a snapshot, never an unbounded/incomplete delta).
    dirty_fraction: f64,
    /// Config (the grid caps for `Resize` clamping, the accepted codecs, the deadlines).
    config: Config,
}

/// The per-instance ViewerHub. Cheap to clone-share via the internal `Arc`.
pub struct ViewerHub {
    shared: Arc<HubShared>,
}

impl ViewerHub {
    /// Create a hub for one instance. `screen` is the live grid source (snapshot + bell +
    /// exit; a fresh value is published on each change); `control` forwards controller
    /// resizes to the producer; `host_pid` is surfaced in the `HelloAck` (§9).
    #[must_use]
    pub fn new(config: Config, screen: ScreenWatch, control: HubControl, host_pid: u32) -> Self {
        let write_deadline = config.per_viewer_write_deadline().max(MIN_WRITE_DEADLINE);
        let dirty_fraction = config.delta_dirty_fraction;
        let shared = Arc::new(HubShared {
            inner: Mutex::new(HubInner {
                registry: ViewerRegistry::new(),
                notifiers: HashMap::new(),
            }),
            screen,
            control,
            host_pid,
            write_deadline,
            dirty_fraction,
            config,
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

/// Register the viewer (arbitration + notifier), reply `Attached` + the initial
/// snapshot, then run its per-connection loop — fanning out screen deltas on the frame
/// tick and reacting to role changes / inbound frames — until `Detach`/disconnect,
/// finally deregistering (triggering a handoff if it held control).
async fn run_attached(
    mut framed: HostFramed,
    codec: CodecId,
    shared: Arc<HubShared>,
    requested: Role,
    steal: bool,
) {
    // Our own receiver on the live grid. Capture the current state as the initial baseline
    // and mark it seen, so the fan-out tick only fires for *newer* frames.
    let mut screen_rx = shared.screen.clone();
    let initial_state = screen_rx.borrow_and_update().clone();
    let initial = initial_state.snapshot.clone();
    let deadline = shared.write_deadline;

    // Register under the lock: arbitrate, publish our control state (a watch seeded with
    // the granted role), and — for a steal — demote the displaced controller, all
    // atomically so the roster and the notifier map never diverge. The watch receiver is
    // created here (before the lock is released), so a concurrent steal targeting us is
    // serialized after our insert and its `send_modify` is observed by our `changed()` —
    // no lost wakeup.
    let (id, granted, mut state_rx) = {
        let mut inner = shared.inner.lock().expect("hub lock poisoned");
        let grant = inner.registry.attach(requested, steal);
        let (state_tx, state_rx) = watch::channel(ConnState {
            role: grant.granted,
            cols: initial.cols,
            rows: initial.rows,
        });
        inner.notifiers.insert(grant.id, state_tx);
        if let Some(displaced) = grant.displaced_controller {
            set_role(
                &inner.notifiers,
                displaced,
                Role::Observer,
                initial.cols,
                initial.rows,
            );
        }
        (grant.id, grant.granted, state_rx)
    };

    let attached = HostToViewer::Attached {
        granted_role: granted,
        reason: downgrade_reason(requested, granted),
        cols: initial.cols,
        rows: initial.rows,
        seq: 0,
    };
    if let Err(e) = send_frame(&mut framed, &attached, codec, deadline).await {
        tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send Attached");
        detach(&shared, id);
        return;
    }

    // The full grid follows the handshake (§7.4): a fresh snapshot establishes the
    // viewer's baseline. `seq` is this connection's monotonic frame counter — `Attached`
    // carried seq 0, so the first screen frame is seq 1.
    let mut baseline = initial.clone();
    let mut seq: u64 = 0;
    if let Err(e) = send_snapshot(
        &mut framed,
        codec,
        deadline,
        &mut baseline,
        &mut seq,
        initial,
    )
    .await
    {
        tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send the initial snapshot");
        detach(&shared, id);
        return;
    }

    // The role we have most recently communicated to the viewer (`Attached` carried the
    // granted role); we emit `ControllerChanged` only when the published role actually
    // differs from this — coalesced role flaps converge to the latest truth (§6.4).
    let mut last_role = granted;
    // Bell baseline (the viewer is not notified of BELs that rang before it attached) and
    // the once-only `Exited` latch (also the read-only flag — no `Resize` after exit).
    let mut last_bell = initial_state.bell;
    let mut exit_sent = false;
    // A viewer attaching to an *already-exited* instance gets the final grid (above) then
    // `Exited` immediately, read-only (§6.2).
    let mut screen_live = true;
    if let Some(exit) = initial_state.exited {
        exit_sent = true;
        screen_live = false;
        let exited = HostToViewer::Exited {
            exit_code: exit.code,
        };
        if let Err(e) = send_frame(&mut framed, &exited, codec, deadline).await {
            tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send Exited");
            detach(&shared, id);
            return;
        }
    }
    let mut ticker = tokio::time::interval(FRAME_TICK);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            inbound = framed.next() => match inbound {
                Some(Ok(bytes)) => match decode_body::<ViewerToHost>(&bytes, codec) {
                    Ok(ViewerToHost::Detach) => {
                        tracing::debug!(viewer_id = id, "viewer detached");
                        break;
                    }
                    Ok(ViewerToHost::RequestSnapshot { last_seen_seq }) => {
                        // Always reply with a fresh full snapshot that resets the baseline;
                        // `last_seen_seq` is advisory/diagnostics only (§7.4). Use `borrow`
                        // (NOT `borrow_and_update`): marking the state seen here would
                        // swallow a pending `Bell`/`Exited` (the next tick's `has_changed`
                        // would be false). The baseline reset makes that tick's grid diff a
                        // no-op, so `deliver_state` still surfaces the event without a
                        // duplicate frame.
                        tracing::debug!(viewer_id = id, ?last_seen_seq, "ViewerHub: RequestSnapshot");
                        let current = snapshot_for_request(&screen_rx);
                        if let Err(e) = send_snapshot(&mut framed, codec, deadline, &mut baseline, &mut seq, current).await {
                            tracing::debug!(viewer_id = id, error = %e, "ViewerHub snapshot send failed; dropping");
                            break;
                        }
                    }
                    Ok(ViewerToHost::Resize { cols, rows }) => {
                        // Only the controller may resize, and not after exit (read-only,
                        // §6.4/§6.2). Gate on the AUTHORITATIVE current state via `borrow`
                        // (the local `last_role`/`exit_sent` latches lag — a just-demoted
                        // controller or one whose program just exited could otherwise slip a
                        // resize through). `borrow` does not mark either watch seen, so it
                        // never swallows a pending role change / Bell / Exited. Clamp to the
                        // caps (preserve width, shrink height — no error, §7.3) and forward
                        // to the producer, which resizes the PTY + VtEngine and republishes a
                        // fresh snapshot (a dimension-change Snapshot). The host never
                        // auto-resizes.
                        let role = state_rx.borrow().role;
                        let exited = screen_rx.borrow().exited;
                        if resize_allowed(role, exited) {
                            let clamped = shared.config.clamp_to_caps(Size { cols, rows });
                            if let Err(e) = shared.control.try_send(HubCommand::Resize {
                                cols: clamped.cols,
                                rows: clamped.rows,
                            }) {
                                tracing::debug!(viewer_id = id, error = %e, "ViewerHub could not forward a resize");
                            }
                        } else {
                            tracing::trace!(viewer_id = id, "ViewerHub: ignoring Resize from a non-controller / exited session");
                        }
                    }
                    Ok(ViewerToHost::RequestNewWindow) => {
                        // G10 reserved — unsupported in v1 (§11.6). A typed no-op reply, not
                        // a disconnect.
                        let denied = HostToViewer::Denied {
                            reason: DeniedReason::Unsupported,
                        };
                        if let Err(e) = send_frame(&mut framed, &denied, codec, deadline).await {
                            tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send Denied; dropping");
                            break;
                        }
                    }
                    Ok(msg @ ViewerToHost::Input { .. }) => {
                        // M5 line 89 (InputEncoder): accepted and ignored for now (observers
                        // and EXITED sessions are already read-only).
                        tracing::trace!(viewer_id = id, msg = %msg.redact(), "ViewerHub: Input deferred to line 89");
                    }
                    Ok(ViewerToHost::Attach { .. }) => {
                        // A repeat Attach on an established connection is not part of the
                        // protocol; ignore it.
                        tracing::debug!(viewer_id = id, "ViewerHub: ignoring a repeat Attach");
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
                    // here. When the M5 line-88 controller-`Resize` path lands, a pure size
                    // change must NOT ride this watch with an unchanged role (it would be
                    // suppressed); a resize re-publishes the grid (a fresh snapshot fans out
                    // below), or extend this gate to compare `(role, cols, rows)`.
                    if state.role != last_role {
                        last_role = state.role;
                        let cc = HostToViewer::ControllerChanged {
                            you_are_now: state.role,
                            cols: state.cols,
                            rows: state.rows,
                        };
                        if let Err(e) = send_frame(&mut framed, &cc, codec, deadline).await {
                            tracing::debug!(viewer_id = id, error = %e, "ViewerHub failed to send ControllerChanged; dropping");
                            break;
                        }
                    }
                }
                // The hub dropped our `watch::Sender` — only reachable once we are already
                // being detached; exit defensively.
                Err(_closed) => break,
            },
            _ = ticker.tick(), if screen_live => {
                // Decide whether to fan out a frame this tick. `has_changed()` returns
                // `Err` once the producer drops, **even if its final value is still
                // unseen** — so on close we must drain that retained value ONE more time
                // (it may be the program's last screen) before disabling the tick, rather
                // than silently dropping it. `borrow_and_update` still yields the last
                // value after the sender is gone; a no-op diff is simply skipped.
                let drain = match screen_rx.has_changed() {
                    Ok(changed) => changed,
                    Err(_gone) => {
                        // No more updates after this final drain — stop polling so the tick
                        // does not spin (Exited delivery is the M5 line-88 slice).
                        screen_live = false;
                        true
                    }
                };
                if drain {
                    let state = screen_rx.borrow_and_update().clone();
                    match deliver_state(
                        &mut framed,
                        codec,
                        deadline,
                        shared.dirty_fraction,
                        &mut baseline,
                        &mut seq,
                        &mut last_bell,
                        &mut exit_sent,
                        &state,
                    )
                    .await
                    {
                        // The program exited — stop the fan-out tick; the connection lingers
                        // read-only on the final grid (§6.2/§11.4).
                        Ok(true) => screen_live = false,
                        Ok(false) => {}
                        Err(e) => {
                            tracing::debug!(viewer_id = id, error = %e, "ViewerHub fan-out write failed; dropping");
                            break;
                        }
                    }
                }
            }
        }
    }

    detach(&shared, id);
}

/// Deliver one producer [`ScreenState`] to a viewer: fan out the grid delta (§7.4), then
/// surface `Bell` (one per observed counter increase, §9.3) and — once — `Exited` after
/// the final grid (§6.2). Returns `Ok(true)` when the program has now exited (the caller
/// stops the fan-out tick), `Ok(false)` while running, `Err` to disconnect.
#[allow(clippy::too_many_arguments)]
async fn deliver_state(
    framed: &mut HostFramed,
    codec: CodecId,
    deadline: Duration,
    dirty_fraction: f64,
    baseline: &mut Arc<ScreenSnapshot>,
    seq: &mut u64,
    last_bell: &mut u64,
    exit_sent: &mut bool,
    state: &ScreenState,
) -> Result<bool, SendError> {
    // 1) The grid first, so the viewer has the screen the program exited on (§6.2).
    send_update(
        framed,
        codec,
        deadline,
        dirty_fraction,
        baseline,
        seq,
        state.snapshot.clone(),
    )
    .await?;
    // 2) Bell — one notification per observed increase (a BEL flurry coalesces, §9.3).
    if state.bell > *last_bell {
        *last_bell = state.bell;
        send_frame(framed, &HostToViewer::Bell, codec, deadline).await?;
    }
    // 3) Exited — once, after the final grid (§6.2).
    if let Some(exit) = state.exited {
        if !*exit_sent {
            *exit_sent = true;
            let exited = HostToViewer::Exited {
                exit_code: exit.code,
            };
            send_frame(framed, &exited, codec, deadline).await?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Deregister a viewer: drop its `watch::Sender` and remove it from the roster. If it
/// held control, the registry promotes the longest-attached observer and we publish its
/// new controller role with the current authoritative size (§6.4).
fn detach(shared: &HubShared, id: ViewerId) {
    let mut inner = shared.inner.lock().expect("hub lock poisoned");
    inner.notifiers.remove(&id);
    if let Some(promoted) = inner.registry.detach(id) {
        let (cols, rows) = current_dims(&shared.screen);
        set_role(&inner.notifiers, promoted, Role::Controller, cols, rows);
    }
}

/// The current authoritative grid size, read from the latest snapshot (the snapshot is
/// the single source of truth for `cols,rows`, D24/D27).
fn current_dims(screen: &ScreenWatch) -> (u16, u16) {
    let s = screen.borrow();
    (s.snapshot.cols, s.snapshot.rows)
}

/// The snapshot to send in reply to a `RequestSnapshot`: the current grid, read with
/// `borrow` (NOT `borrow_and_update`) so the watch is **not** marked seen — a pending
/// `Bell`/`Exited` still fires on the next fan-out tick (§7.4/§9.3).
///
/// AIDEV-NOTE: taking `&ScreenWatch` (a *shared* receiver) makes this load-bearing
/// property a **compile-time** guarantee — `borrow_and_update` needs `&mut`, so it cannot
/// be called here. `request_snapshot_must_not_consume_the_watch` additionally asserts the
/// runtime behavior.
fn snapshot_for_request(screen: &ScreenWatch) -> Arc<ScreenSnapshot> {
    screen.borrow().snapshot.clone()
}

/// Whether a controller `Resize` is honored (§6.4/§6.2): only the controller may resize,
/// and not after the program exited (read-only). Both arguments are read from the
/// **authoritative** current watches by the caller — the local `last_role`/`exit_sent`
/// latches lag (a just-demoted controller, or one whose program just exited, must not slip
/// a resize through).
fn resize_allowed(role: Role, exited: Option<Exit>) -> bool {
    role == Role::Controller && exited.is_none()
}

/// Publish a role change to one connection's `watch` (§6.4). Infallible and lossless for
/// the latest value: `send_modify` always applies, and there is always a live receiver
/// (the target's entry is in `notifiers`, removed only under this same lock at its own
/// detach), so the change cannot be lost or strand the viewer with a stale role.
fn set_role(
    notifiers: &HashMap<ViewerId, watch::Sender<ConnState>>,
    id: ViewerId,
    role: Role,
    cols: u16,
    rows: u16,
) {
    if let Some(tx) = notifiers.get(&id) {
        tx.send_modify(|state| {
            state.role = role;
            state.cols = cols;
            state.rows = rows;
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
    /// The socket write did not complete within the per-viewer write deadline (§7.4): the
    /// viewer is disconnected (it reconnects → fresh snapshot). The per-viewer baseline
    /// advances only after a *successful* write, so a stalled write never corrupts it.
    Timeout,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Encode(e) => write!(f, "frame encode error: {e}"),
            Self::Io(e) => write!(f, "frame i/o error: {e}"),
            Self::Timeout => write!(f, "write deadline exceeded"),
        }
    }
}

/// Send one frame, bounded by the per-viewer write deadline (§7.4): a viewer whose socket
/// write stalls past the deadline is disconnected rather than pinning a frame forever.
/// Generic over the IO so the deadline mechanism is unit-testable over an in-memory pipe.
async fn send_frame<S>(
    framed: &mut Framed<S, LengthDelimitedCodec>,
    msg: &HostToViewer,
    codec: CodecId,
    deadline: Duration,
) -> Result<(), SendError>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    let bytes = encode_body(msg, codec).map_err(SendError::Encode)?;
    match tokio::time::timeout(deadline, framed.send(Bytes::from(bytes))).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(SendError::Io(e)),
        Err(_elapsed) => Err(SendError::Timeout),
    }
}

/// Send a full snapshot (the initial attach, a `RequestSnapshot`, a dimension change, or
/// the dirty-fraction resync), re-stamping the per-connection `seq` and resetting the
/// viewer's baseline. The baseline advances **only after** the write succeeds (§7.4).
async fn send_snapshot(
    framed: &mut HostFramed,
    codec: CodecId,
    deadline: Duration,
    baseline: &mut Arc<ScreenSnapshot>,
    seq: &mut u64,
    current: Arc<ScreenSnapshot>,
) -> Result<(), SendError> {
    let next = *seq + 1;
    let mut snap = (*current).clone();
    snap.seq = next;
    send_frame(framed, &HostToViewer::Snapshot(snap), codec, deadline).await?;
    *seq = next;
    *baseline = current;
    Ok(())
}

/// Diff `current` against this viewer's baseline and send the appropriate frame (§7.4): a
/// fresh snapshot on a dimension change **or** when the dirty fraction reaches the
/// threshold (the resync path — a snapshot, never an unbounded/incomplete delta);
/// otherwise a delta. A no-op delta is skipped (the baseline still advances). The baseline
/// advances **only after** a successful write.
async fn send_update(
    framed: &mut HostFramed,
    codec: CodecId,
    deadline: Duration,
    dirty_fraction: f64,
    baseline: &mut Arc<ScreenSnapshot>,
    seq: &mut u64,
    current: Arc<ScreenSnapshot>,
) -> Result<(), SendError> {
    // A dimension change is communicated by a fresh snapshot, never a delta (§7.4).
    if (baseline.cols, baseline.rows) != (current.cols, current.rows) {
        return send_snapshot(framed, codec, deadline, baseline, seq, current).await;
    }
    let delta = full_diff(baseline.as_ref(), current.as_ref());
    if !delta_has_visible_change(&delta, baseline.as_ref()) {
        // Nothing the viewer can see changed; advance the baseline without a frame.
        *baseline = current;
        return Ok(());
    }
    // Resync a far-behind viewer with a snapshot when the delta would re-send most of the
    // grid (the dirty fraction reaches the threshold) — never an oversized delta.
    let total = u64::from(current.cols) * u64::from(current.rows);
    let changed = delta_changed_cells(&delta);
    if total > 0 && changed as f64 >= total as f64 * dirty_fraction {
        return send_snapshot(framed, codec, deadline, baseline, seq, current).await;
    }
    let next = *seq + 1;
    let mut d = delta;
    d.seq = next;
    send_frame(framed, &HostToViewer::Delta(d), codec, deadline).await?;
    *seq = next;
    *baseline = current;
    Ok(())
}

/// Whether a `full_diff` delta carries any change a viewer would render — non-empty cell
/// ops, a title change, a default-color change, or a cursor move. (`full_diff` always
/// copies `current.cursor`, so a cursor-only move yields empty `ops` but a differing
/// cursor — still worth a frame.)
fn delta_has_visible_change(d: &ScreenDelta, baseline: &ScreenSnapshot) -> bool {
    !d.ops.is_empty()
        || d.title != TitleDelta::Unchanged
        || d.default_fg.is_some()
        || d.default_bg.is_some()
        || d.cursor_color.is_some()
        || d.cursor != baseline.cursor
}

/// The number of grid cells a delta repaints — the numerator of the §7.4 dirty fraction.
/// A `Scroll` repaints many cells but encodes in a few bytes, so it never forces a
/// snapshot fallback (counted as 0).
fn delta_changed_cells(d: &ScreenDelta) -> u64 {
    d.ops
        .iter()
        .map(|op| match op {
            DeltaOp::PutCells { cells, .. } => cells.len() as u64,
            DeltaOp::ClearRegion { rows, cols, .. } => u64::from(*rows) * u64::from(*cols),
            DeltaOp::Scroll { .. } => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests;
