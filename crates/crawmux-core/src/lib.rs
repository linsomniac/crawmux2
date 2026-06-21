//! `crawmux-core` — shared types for crawmux: ids, config, the neutral grid model
//! and all wire payload bodies, status enums, errors, runtime-dir resolution and
//! validation, process identity (`start_time`/`boot_id`), and the
//! sanitize-to-printable helper (impl-guide §2; spec §7.3/§8/§13/§14).
//!
//! P0: crate skeleton only — types land in P1.
#![forbid(unsafe_code)]
