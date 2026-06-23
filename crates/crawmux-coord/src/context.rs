//! Shared Coordinator state handed to every connection handler.
//!
//! At M4 line 70 this is the process identity + config + the served-channel/codec
//! allow-lists. The Registry, Store, AttentionModel, and Reconciler (M4 lines 71–78)
//! hang off [`CoordContext`] as they land.

use crawmux_core::config::Config;
use crawmux_proto::{ChannelId, CodecId};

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

/// Shared, immutable-for-now Coordinator state.
///
/// `pid` is captured at construction — which, on the detached-daemon path, happens
/// **after** the double-fork (so it is the daemon's pid, the one surfaced in every
/// `HelloAck` for "which process to look at" diagnostics, §9).
#[derive(Debug)]
pub struct CoordContext {
    pid: u32,
    config: Config,
}

impl CoordContext {
    /// Capture this process's identity + the resolved config.
    #[must_use]
    pub fn new(config: Config) -> Self {
        Self {
            pid: std::process::id(),
            config,
        }
    }

    /// This Coordinator process's pid (surfaced in every `HelloAck`).
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// The resolved configuration (frame caps, `hello_deadline`, …).
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The count of live instances to advertise in a `HelloAck` (§9 operator guidance,
    /// e.g. the wedged-Coordinator escape hatch). A stub (always `0`) until the Registry
    /// lands (M4 line 71).
    // AIDEV-TODO(M4 line 71): return the Registry's live `(host_id, instance_id)` count.
    #[must_use]
    pub fn live_instance_count(&self) -> u32 {
        0
    }
}
