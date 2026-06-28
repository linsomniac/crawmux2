//! Shared Coordinator state handed to every connection handler.
//!
//! At M4 line 70/71 this is the process identity + config + the served-channel/codec
//! allow-lists + the in-memory [`Registry`]. The SQLite Store, AttentionModel, and
//! Reconciler (M4 lines 72–78) hang off [`CoordContext`] as they land.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc::{self, Receiver, Sender};

use crawmux_core::config::Config;
use crawmux_core::wire::host_coord::CoordToHost;
use crawmux_core::wire::viewer_coord::{CoordToViewer, InstanceInfo};
use crawmux_proto::{ChannelId, CodecId};

use crate::dashboard::{DashboardState, DASHBOARD_SUBSCRIBER_BOUND};
use crate::registry::{ConnId, InstanceKey, PersistedInstance, Registry};
use crate::store_task::StoreHandle;
use crate::viewmap;

/// The channels the Coordinator serves on `coord.sock` (§5.2): host control
/// (`HOST_COORD`) and the viewer dashboard (`VIEWER_COORD`). A `Hello` on any other
/// channel — e.g. a `VIEWER_HOST` connection that belongs on an instance's `<id>.sock`
/// — is a misdirected client and is rejected at the handshake with
/// [`crawmux_proto::hello::HelloError::UnsupportedChannel`] (§9, an actionable
/// rejection rather than an opaque close).
pub const COORD_CHANNELS: &[ChannelId] = &[ChannelId::HostCoord, ChannelId::ViewerCoord];

/// The body codecs the Coordinator accepts. It can decode both, so a `--debug-protocol`
/// (json-debug) viewer interoperates with a postcard host on the same `coord.sock`
/// (§9 "exact codec agreement" — the codec is fixed per connection by the client's
/// `Hello`, and the Coordinator obliges either).
pub const ACCEPTED_CODECS: &[CodecId] = &[CodecId::Postcard, CodecId::JsonDebug];

/// Shared Coordinator state.
///
/// `pid` is captured at construction — which, on the detached-daemon path, happens
/// **after** the double-fork (so it is the daemon's pid, the one surfaced in every
/// `HelloAck` for "which process to look at" diagnostics, §9). The [`Registry`] is
/// behind a `std::sync::Mutex`: every registry operation is a short, synchronous
/// critical section (no `.await` is held across the lock), so a blocking mutex is the
/// right choice over an async one.
#[derive(Debug)]
pub struct CoordContext {
    pid: u32,
    /// The Coordinator's own wall-clock start time (ms since the Unix epoch), stamped at
    /// construction. The liveness tick measures the §5.5 **restart grace** for records
    /// seeded from persistence from this instant (a seeded host has until
    /// `started_at_ms + restart_grace` to reconnect before it goes `Stale`).
    started_at_ms: u64,
    config: Config,
    registry: Mutex<Registry>,
    /// Monotonic source of per-connection ids (see [`Self::next_conn_id`]).
    next_conn: AtomicU64,
    /// In-flight accepted connections (host + viewer), tracked by [`OwnedConnectionGuard`]
    /// so the idle-shutdown watchdog (§5.3/§14, M4 line 75) does not self-exit while a peer
    /// is connected — a connected viewer or a host mid-spawn keeps the Coordinator alive.
    active_connections: AtomicU64,
    /// A handle to the durable Store's owner thread (§12), or `None` when persistence is
    /// unavailable (the Store failed to open — the Coordinator degrades to in-memory-only)
    /// or in tests. The dead-host paths enqueue EXITED-lingering upserts / finalizes here;
    /// the in-memory [`Registry`] is always canonical, so a missing handle never blocks an
    /// operation (see the AIDEV-NOTE on [`crate::store::Store`]: the `!Sync` connection is
    /// confined to that one thread, never shared as `&Store`).
    store: Option<StoreHandle>,
    /// The **coordinator→host push channel** registry (M4 line 77): for each live
    /// `HOST_COORD` connection, the sender its handler ([`crate::handlers::run_host`])
    /// drains and forwards to the host. Keyed by the connection's [`ConnId`] — the same id
    /// recorded on the [`Registry`] record's owner — so the ViewerHandler can deliver an
    /// operator `ApplyMetadata`/`Terminate`/`FinalizeExited` to *the host that owns the
    /// targeted instance*. A handler registers its sender on start and removes it on end;
    /// [`UNOWNED_CONN`](crate::registry::UNOWNED_CONN) is never a key (no host owns a
    /// seeded/disowned record), so a push to a host-gone instance simply finds no sender. The
    /// channel is **bounded**
    /// ([`HOST_PUSH_CHANNEL_BOUND`](crate::handlers::HOST_PUSH_CHANNEL_BOUND)) so a wedged host
    /// cannot make queued pushes grow unbounded — [`Self::push_to_host`] `try_send`s and fails
    /// fast when the queue is full.
    host_senders: Mutex<HashMap<ConnId, Sender<CoordToHost>>>,
    /// The **dashboard delta fan-out** state (§9.2, M4 line 78): the single global
    /// last-broadcast baseline + the live `VIEWER_COORD` subscriber senders. The dashboard
    /// tick ([`crate::daemon`]) diffs the Registry projection against the baseline and
    /// broadcasts coalesced `InstanceAdded`/`InstanceUpdated`/`InstanceRemoved` deltas here;
    /// a subscribing viewer ([`Self::subscribe_dashboard`]) registers its sender. **Lock
    /// order is dashboard → registry** (both [`Self::dashboard_broadcast`] and
    /// [`Self::subscribe_dashboard`] project the Registry while holding this lock, so a
    /// subscribe never interleaves with a broadcast and the two can never deadlock).
    dashboard: Mutex<DashboardState>,
}

impl CoordContext {
    /// Capture this process's identity + the resolved config, with an empty Registry and
    /// **no** durable Store (in-memory-only — the default for tests and the persistence-
    /// disabled fallback). The daemon uses [`Self::with_store`] when a Store is available.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self::build(config, None)
    }

    /// As [`Self::new`], but wired to the durable Store's owner thread (§12), so the
    /// dead-host paths can persist EXITED-lingering transitions / finalizes.
    #[must_use]
    pub fn with_store(config: Config, store: StoreHandle) -> Self {
        Self::build(config, Some(store))
    }

    fn build(config: Config, store: Option<StoreHandle>) -> Self {
        Self {
            pid: std::process::id(),
            started_at_ms: current_wall_ms(),
            config,
            registry: Mutex::new(Registry::new()),
            next_conn: AtomicU64::new(1),
            active_connections: AtomicU64::new(0),
            store,
            host_senders: Mutex::new(HashMap::new()),
            dashboard: Mutex::new(DashboardState::default()),
        }
    }

    /// This Coordinator process's pid (surfaced in every `HelloAck`).
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The Coordinator's wall-clock start time (ms since the Unix epoch), the origin of the
    /// §5.5 restart grace for records seeded from persistence ([`Self::started_at_ms`]).
    #[must_use]
    pub fn started_at_ms(&self) -> u64 {
        self.started_at_ms
    }

    /// The resolved configuration (frame caps, `hello_deadline`, `reserve_id_ttl`, …).
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The shared in-memory Registry (§5.2). Lock it for the duration of a single
    /// synchronous operation only — never across an `.await`.
    #[must_use]
    pub fn registry(&self) -> &Mutex<Registry> {
        &self.registry
    }

    /// A handle to the durable Store's owner thread, or `None` when persistence is
    /// unavailable (Store open failed, or a test context). Callers enqueue best-effort
    /// writes; the in-memory Registry is always canonical.
    #[must_use]
    pub fn store(&self) -> Option<&StoreHandle> {
        self.store.as_ref()
    }

    /// Register a `HOST_COORD` connection's outbound push sender (M4 line 77), so the
    /// ViewerHandler can deliver an operator `ApplyMetadata`/`Terminate`/`FinalizeExited` to
    /// the host that owns the targeted instance. Called by [`crate::handlers::run_host`] on
    /// start with the same [`ConnId`] it records as the registration owner. A poisoned mutex
    /// degrades gracefully (the push simply won't find a sender — the in-memory transition
    /// still stands).
    pub fn register_host_sender(&self, conn: ConnId, tx: Sender<CoordToHost>) {
        if let Ok(mut map) = self.host_senders.lock() {
            map.insert(conn, tx);
        }
    }

    /// Remove a host connection's push sender when its handler ends (EOF/abort). After this,
    /// a push to `conn` finds no sender (the host is gone).
    pub fn unregister_host_sender(&self, conn: ConnId) {
        if let Ok(mut map) = self.host_senders.lock() {
            map.remove(&conn);
        }
    }

    /// Deliver a `CoordToHost` message to the host connection `conn` owns, if it is still
    /// live (M4 line 77). Returns `true` iff a live sender accepted it; `false` when no host
    /// connection owns `conn` (gone / never connected /
    /// [`UNOWNED_CONN`](crate::registry::UNOWNED_CONN)) **or its bounded push queue is full**
    /// (the host is connected but wedged / not draining `coord.sock`) — the caller turns that
    /// into a failure `Ack` for the operator. Non-blocking (a `try_send`): it never awaits on a
    /// slow host, so a wedged host cannot stall the ViewerHandler nor grow the queue without
    /// bound. The host *reacting* to the message is its own concern (M4 line 80).
    #[must_use]
    pub fn push_to_host(&self, conn: ConnId, msg: CoordToHost) -> bool {
        let Ok(map) = self.host_senders.lock() else {
            return false;
        };
        match map.get(&conn) {
            Some(tx) => tx.try_send(msg).is_ok(),
            None => false,
        }
    }

    /// Project the current Registry into dashboard rows, keyed by `(host_id, instance_id)` —
    /// the source for both the initial `Subscribe` snapshot and each dashboard-tick diff (§9.2).
    /// Applies the §8.4 AttentionModel + §79 clock via [`viewmap::instance_info`]. A poisoned
    /// registry mutex degrades to an empty projection.
    fn current_dashboard_infos(&self) -> BTreeMap<InstanceKey, InstanceInfo> {
        match self.registry.lock() {
            Ok(reg) => reg
                .records()
                .map(|r| {
                    (
                        (r.host_id, r.instance_id.clone()),
                        viewmap::instance_info(r),
                    )
                })
                .collect(),
            Err(_) => BTreeMap::new(),
        }
    }

    /// Subscribe a viewer to the dashboard delta stream (§9.2, M4 line 78). Returns the receiver
    /// the viewer drains onto its socket (or `None` on a degraded path — the viewer then still
    /// serves requests but gets no live deltas) **and** the initial `Dashboard` snapshot to send
    /// first.
    ///
    /// The **same** `current` projection is used to (a) advance the fan-out baseline (emitting the
    /// catch-up deltas to the already-subscribed viewers) and (b) form this viewer's snapshot — so
    /// the snapshot equals the baseline that will drive its subsequent diffs, for **every**
    /// subscriber (not just the first). That is the no-miss invariant ([`crate::dashboard`]): it is
    /// why a late joiner can never be left with a phantom row from a change that reverts to the
    /// baseline value before the next tick. All of this happens under the dashboard lock (held
    /// across the registry projection — lock order dashboard → registry, matching
    /// [`Self::dashboard_broadcast`]) so no broadcast interleaves. A poisoned dashboard mutex
    /// degrades to `(None, empty snapshot)`.
    pub fn subscribe_dashboard(&self) -> (Option<Receiver<CoordToViewer>>, Vec<InstanceInfo>) {
        let now = self.now_ms();
        let Ok(mut dash) = self.dashboard.lock() else {
            // Degrade: no live deltas, and signal "not subscribed" (return `None`) rather than a
            // pre-closed receiver — the viewer keeps serving requests (the documented contract).
            // Still hand back a current one-shot snapshot: the projection needs only the registry
            // lock, independent of the (poisoned) dashboard lock.
            return (None, self.current_dashboard_infos().into_values().collect());
        };
        // Reap any senders whose viewer already vanished before they receive the catch-up below.
        dash.prune_closed();
        // Lock order dashboard → registry: projecting while holding the dashboard lock serializes
        // this against the tick's broadcast.
        let current = self.current_dashboard_infos();
        // Bring the baseline (and the existing subscribers) EXACTLY up to `current` before
        // admitting the newcomer, so its snapshot equals the baseline driving its diffs. The
        // newcomer is pushed AFTER the broadcast, so it gets the snapshot — not the catch-up.
        // `refresh_min_ms = 0` forces a full advance (no last_activity rate-limit at subscribe).
        let deltas = dash.compute_deltas(&current, now, 0);
        dash.broadcast(&deltas);
        let (tx, rx) = mpsc::channel(DASHBOARD_SUBSCRIBER_BOUND);
        dash.push_subscriber(tx);
        (Some(rx), current.into_values().collect())
    }

    /// The dashboard tick (§9.2, M4 line 78): diff the current Registry projection against the
    /// fan-out baseline and broadcast the coalesced deltas to every subscriber, advancing the
    /// baseline. Reaps disconnected viewers first, then a no-op when no viewer remains subscribed
    /// (the registry projection is skipped). `refresh_min_ms` rate-limits `last_activity_at`-only
    /// churn. Driven by [`crate::daemon`] every [`DASHBOARD_TICK`](crate::dashboard::DASHBOARD_TICK).
    pub fn dashboard_broadcast(&self, now: u64, refresh_min_ms: u64) {
        let Ok(mut dash) = self.dashboard.lock() else {
            return;
        };
        // Reap closed senders BEFORE the idle check — without this a viewer that disconnects during
        // a quiet dashboard (no deltas to trigger `broadcast`'s prune) would keep the tick busy
        // forever and leak a `Sender` per connect/disconnect cycle.
        dash.prune_closed();
        if dash.is_idle() {
            return; // no live subscribers → skip the projection + diff entirely
        }
        // Lock order dashboard → registry (registry held only for the projection below).
        let current = self.current_dashboard_infos();
        let deltas = dash.compute_deltas(&current, now, refresh_min_ms);
        dash.broadcast(&deltas);
    }

    /// Seed the Registry from durable persistence at startup (§12/§5.5 restart-load),
    /// locking the registry for the synchronous insert. Returns how many records were
    /// seeded. A poisoned registry mutex (a handler panicked while holding it) is degenerate
    /// at startup — treated as zero seeded.
    pub fn seed_persisted(&self, rows: impl IntoIterator<Item = PersistedInstance>) -> usize {
        match self.registry.lock() {
            Ok(mut reg) => reg.seed_persisted(rows),
            Err(_) => 0,
        }
    }

    /// Allocate a fresh, unique id for an accepted control connection, so its
    /// reservations/registration can be bound to it (the late-`Register` re-check and
    /// reservation-release-on-EOF, §5.2).
    pub fn next_conn_id(&self) -> ConnId {
        self.next_conn.fetch_add(1, Ordering::Relaxed)
    }

    /// The current wall-clock time in milliseconds since the Unix epoch — the
    /// Coordinator's own clock, from which it stamps reservation expiry and
    /// `first_seen`/`last_seen` (§79 clock domain). A pre-epoch clock saturates to `0`.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        current_wall_ms()
    }

    /// The count of live (registered) instances, advertised in a `HelloAck` (§9 operator
    /// guidance, e.g. the wedged-Coordinator escape hatch). A poisoned registry mutex
    /// (a handler panicked while holding it) degrades to `0` rather than propagating.
    #[must_use]
    pub fn live_instance_count(&self) -> u32 {
        self.registry
            .lock()
            .map_or(0, |reg| reg.live_instance_count())
    }

    /// Account an accepted connection for the lifetime of the returned guard, so the idle
    /// watchdog counts it as activity (§5.3/§14). **Acquire this synchronously in the
    /// accept loop, before spawning the connection task**, then move the guard into that
    /// task — so the count rises before the loop returns to its `select!` and the watchdog
    /// can never observe an already-accepted connection as idle. The owned `Arc` makes the
    /// guard `'static` for the spawned task; it decrements on drop (incl. a panicking
    /// handler).
    #[must_use]
    pub fn connection_guard(self: &Arc<Self>) -> OwnedConnectionGuard {
        self.active_connections.fetch_add(1, Ordering::SeqCst);
        OwnedConnectionGuard {
            ctx: Arc::clone(self),
        }
    }

    /// Whether the Coordinator is **idle** for idle-shutdown purposes (§5.3/§14, operator
    /// decision "no instances AND no viewers"): no in-flight connection **and** the
    /// Registry holds no instance and no still-active reservation. A `lingering`
    /// (EXITED-not-dismissed) instance, an active reservation (a host mid-spawn), or any
    /// connected peer all count as busy. A poisoned registry mutex is treated as **busy**
    /// (never self-exit on a degraded lock).
    ///
    /// This is exactly the operator's definition — there is deliberately **no** "has it
    /// ever served" precondition: a never-connected auto-started Coordinator is genuinely
    /// unused and *should* idle-exit. The narrow window in which an auto-started
    /// Coordinator could self-exit between publishing readiness and its launcher's first
    /// connect (only with an implausibly short `coordinator_idle_shutdown`) is benign and
    /// self-correcting: the launcher's connect then fails and it re-enters the election
    /// (§5.4), rather than leaving a never-reaped daemon holding `coord.lock`.
    #[must_use]
    pub fn is_idle(&self) -> bool {
        if self.active_connections.load(Ordering::SeqCst) != 0 {
            return false;
        }
        let now = self.now_ms();
        self.registry.lock().is_ok_and(|reg| reg.is_quiescent(now))
    }
}

/// Decrements [`CoordContext`]'s in-flight connection count on drop. Owns an `Arc` to the
/// context so it is `'static` (movable into a spawned connection task) and held for the
/// duration of one accepted connection so the idle watchdog cannot self-exit while a peer
/// is connected (§5.3/§14).
#[derive(Debug)]
pub struct OwnedConnectionGuard {
    ctx: Arc<CoordContext>,
}

impl Drop for OwnedConnectionGuard {
    fn drop(&mut self) {
        self.ctx.active_connections.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The current wall-clock time in milliseconds since the Unix epoch (the Coordinator clock,
/// §79). A pre-epoch clock saturates to `0`. Shared by [`CoordContext::new`] (start stamp)
/// and [`CoordContext::now_ms`].
fn current_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
