//! `crawmux-coord` — the Coordinator: Registry, Store (rusqlite), Host/Viewer
//! handlers, AttentionModel, Reconciler, and election (impl-guide §2; spec §5).
//!
//! M4 so far: the **detached daemon** + the **single accept loop on `coord.sock`**
//! demultiplexed by `Hello.channel` (line 70); the in-memory **Registry** +
//! connection-bound reservations + the real **HostHandler** (line 71); and the durable
//! **SQLite [`store`]** — schema creation + `PRAGMA user_version` migration scaffolding
//! (line 72), the **lifecycle marker** (FinalizeExited / restart-load / id-no-reuse, line 73),
//! and the **status-history store ops** (append/GetHistory/retention + persist-detail
//! migration + the network-FS persistence policy, line 74); and the **[`election`]** —
//! the `coord.lock` `flock` held for the serve lifetime, the two-phase `starting → ready`
//! marker, `--replace`/`--replace --force` takeover, and the auto-started-Coordinator
//! idle-shutdown, wired into the detached daemon startup (line 75); and **liveness +
//! reconciliation** (line 76) — the [`Liveness`](crawmux_core::status::Liveness) tick
//! (`liveness ≠ status`, §5.5), the startup **restart-load** that seeds the Registry from
//! the durable [`store`] via a dedicated owner thread ([`store_task`]), the §5.5 host-gone
//! control-connection-EOF reconcile, and the periodic cross-instance [`reconcile`]r that
//! reaps dead-host orphans (§5.2/§4.5); and the **ViewerHandler** (line 77) —
//! [`handlers::run_viewer`] services the operator's mutating `VIEWER_COORD` requests
//! (`SetName`/`SetDescription`/`SetNote`/`SetManualLabel`/`Kill`/`Dismiss`, each `req_id`-
//! `Ack`'d), `GetHistory`, and the initial `Subscribe`/`Query` `Dashboard` snapshot
//! ([`viewmap`]), delivering `ApplyMetadata`/`Terminate`/`FinalizeExited` to the owning host
//! over the new coordinator→host push channel; and the **AttentionModel + dashboard delta
//! fan-out** (line 78) — [`attention::derive`] maps `(status, liveness, stall-hint)` to the
//! closed §8.4 `attention_reason` set, and the [`dashboard`] hub diffs the Registry on the
//! Coordinator's dashboard tick and streams coalesced `InstanceAdded`/`InstanceUpdated`/
//! `InstanceRemoved` deltas to every subscribed viewer. Still to come: the clock-domain
//! formalization (line 79) and the host-side `CoordinatorClient` (line 80).
//!
//! Unsafe is denied crate-wide; the only exception is the fn-scoped §5.4/§4.5 detach in
//! [`daemon::detach_and_serve`], which calls the `unsafe` double-fork.
#![deny(unsafe_code)]

#[cfg(unix)]
pub mod attention;
#[cfg(unix)]
pub mod context;
#[cfg(unix)]
pub mod daemon;
#[cfg(unix)]
pub mod dashboard;
#[cfg(unix)]
pub mod election;
#[cfg(unix)]
pub mod handlers;
#[cfg(unix)]
pub mod reconcile;
#[cfg(unix)]
pub mod registry;
#[cfg(unix)]
pub mod rowmap;
#[cfg(unix)]
pub mod serve;
#[cfg(unix)]
pub mod store;
#[cfg(unix)]
pub mod store_task;
#[cfg(unix)]
pub mod viewmap;

#[cfg(unix)]
pub use context::{CoordContext, ACCEPTED_CODECS, COORD_CHANNELS};
#[cfg(unix)]
pub use daemon::{detach_and_serve, DetachOutcome};
#[cfg(unix)]
pub use election::{CoordLock, ElectionError, LockMarker, LockState, ReplaceMode};
#[cfg(unix)]
pub use reconcile::reconcile_pass;
#[cfg(unix)]
pub use registry::{RegisterOutcome, Registry, ReserveOutcome};
#[cfg(unix)]
pub use serve::{handshake, serve_accept_loop, HandshakeOutcome, Routed};
#[cfg(unix)]
pub use store::{EffectivePersist, InstanceRow, Lifecycle, StatusEvent, Store, StoreError};
#[cfg(unix)]
pub use store_task::{spawn_store_owner, StoreCmd, StoreHandle};
