//! `crawmux-coord` — the Coordinator: Registry, Store (rusqlite), Host/Viewer
//! handlers, AttentionModel, Reconciler, and election (impl-guide §2; spec §5).
//!
//! M4 so far: the **detached daemon** + the **single accept loop on `coord.sock`**
//! demultiplexed by `Hello.channel` (line 70); the in-memory **Registry** +
//! connection-bound reservations + the real **HostHandler** (line 71); and the durable
//! **SQLite [`store`]** — schema creation + `PRAGMA user_version` migration scaffolding
//! (line 72). Still to come: the lifecycle marker + startup load, store ops, election,
//! liveness/Reconciler, ViewerHandler, AttentionModel, and the host-side
//! `CoordinatorClient`.
//!
//! Unsafe is denied crate-wide; the only exception is the fn-scoped §5.4/§4.5 detach in
//! [`daemon::detach_and_serve`], which calls the `unsafe` double-fork.
#![deny(unsafe_code)]

#[cfg(unix)]
pub mod context;
#[cfg(unix)]
pub mod daemon;
#[cfg(unix)]
pub mod handlers;
#[cfg(unix)]
pub mod registry;
#[cfg(unix)]
pub mod serve;
#[cfg(unix)]
pub mod store;

#[cfg(unix)]
pub use context::{CoordContext, ACCEPTED_CODECS, COORD_CHANNELS};
#[cfg(unix)]
pub use daemon::{detach_and_serve, DetachOutcome};
#[cfg(unix)]
pub use registry::{RegisterOutcome, Registry, ReserveOutcome};
#[cfg(unix)]
pub use serve::{handshake, serve_accept_loop, HandshakeOutcome, Routed};
#[cfg(unix)]
pub use store::{InstanceRow, Lifecycle, Store, StoreError};
