//! `crawmux-core` — shared types for crawmux: ids, config, the neutral grid model
//! and all wire payload bodies, status enums, errors, runtime-dir resolution and
//! validation, process identity (`start_time`/`boot_id`), and the
//! sanitize-to-printable helper (impl-guide §2; spec §7.3/§8/§13/§14).
//!
//! Unsafe is denied crate-wide; the only exception is the localized,
//! `SAFETY`-documented macOS sysctl FFI in [`process`].
#![deny(unsafe_code)]

pub mod config;
pub mod descriptor;
pub mod fsval;
pub mod grid;
pub mod hash;
pub mod hook;
#[cfg(unix)]
pub mod host_identity;
pub mod ids;
pub mod input;
#[cfg(unix)]
pub mod logging;
pub mod process;
pub mod redact;
pub mod sanitize;
pub mod screen;
pub mod status;
pub mod wire;
