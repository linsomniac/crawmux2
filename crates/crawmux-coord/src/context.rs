//! Shared Coordinator state handed to every connection handler.
//!
//! At M4 line 70/71 this is the process identity + config + the served-channel/codec
//! allow-lists + the in-memory [`Registry`]. The SQLite Store, AttentionModel, and
//! Reconciler (M4 lines 72–78) hang off [`CoordContext`] as they land.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crawmux_core::config::Config;
use crawmux_proto::{ChannelId, CodecId};

use crate::registry::{ConnId, Registry};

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
    config: Config,
    registry: Mutex<Registry>,
    /// Monotonic source of per-connection ids (see [`Self::next_conn_id`]).
    next_conn: AtomicU64,
}

impl CoordContext {
    /// Capture this process's identity + the resolved config, with an empty Registry.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            pid: std::process::id(),
            config,
            registry: Mutex::new(Registry::new()),
            next_conn: AtomicU64::new(1),
        }
    }

    /// This Coordinator process's pid (surfaced in every `HelloAck`).
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.pid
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
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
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
}
