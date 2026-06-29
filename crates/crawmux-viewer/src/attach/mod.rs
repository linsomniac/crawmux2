//! The AttachClient (spec §6.4, §7.4, §9.3): the `crawmux attach` / live-session view.
//!
//! [`state`] is the pure session core — the reconstructed grid, the role + size, the
//! exit state, and the observer pan. The SEC-r7 attach-path re-validation and the
//! async `VIEWER_HOST` transport are layered on top in later units.

// The SEC-r7 path re-validation + the async transport are Unix-only (they guard /
// speak over an AF_UNIX socket) — gate each module + its re-exports together.
#[cfg(unix)]
pub mod client;
#[cfg(unix)]
pub mod path;
pub mod state;

#[cfg(unix)]
pub use client::{AttachClient, AttachError, AttachRequest};
#[cfg(unix)]
pub use path::{validate_attach_endpoint, AttachPathError};
pub use state::{AttachEvent, AttachState};
