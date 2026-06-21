//! `crawmux-host` — the Session Host: Supervisor, PtyIo, VtEngine, InputEncoder,
//! ViewerHub, StatusEngine, CoordinatorClient, and daemonization (impl-guide §2;
//! spec §4). Compiles against `core`+`vt` at M2; adds `proto` at M4/M5/M6.
//!
//! P0: crate skeleton only.

// The CoordinatorClient seam (trait + in-process fake; M2 / §4.4).
pub mod coordinator;

// The PTY spawn primitive (raw-nix, async-signal-safe pre-exec; M2 / ID9).
#[cfg(unix)]
pub mod pty;
