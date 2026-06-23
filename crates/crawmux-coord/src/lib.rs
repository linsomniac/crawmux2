//! `crawmux-coord` — the Coordinator: Registry, Store (rusqlite), Host/Viewer
//! handlers, AttentionModel, Reconciler, and election (impl-guide §2; spec §5).
//!
//! M4 line 70 (current): the **detached daemon** + the **single accept loop on
//! `coord.sock`**, demultiplexed by the `Hello.channel` into the host/viewer handlers
//! (which are stubs until lines 71/77). The Registry, SQLite Store, election, liveness,
//! Reconciler, AttentionModel, and the host-side `CoordinatorClient` land in the
//! following M4 items.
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
pub use context::{CoordContext, ACCEPTED_CODECS, COORD_CHANNELS};
#[cfg(unix)]
pub use daemon::{detach_and_serve, DetachOutcome};
#[cfg(unix)]
pub use registry::{RegisterOutcome, Registry, ReserveOutcome};
#[cfg(unix)]
pub use serve::{handshake, serve_accept_loop, HandshakeOutcome, Routed};
