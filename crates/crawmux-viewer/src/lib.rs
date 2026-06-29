//! `crawmux-viewer` — the TUI viewer (ratatui+crossterm): DashboardClient,
//! AttachClient, the neutral-grid widget, input normalization, and the keymap
//! (impl-guide §2; spec §6).
//!
//! Built bottom-up (M5 5b): the pure, render-agnostic pieces first (the §8.4
//! dashboard ranking + §13 sanitization), then the socket clients and the
//! `ratatui` rendering.
#![forbid(unsafe_code)]

pub mod app;
pub mod attach;
pub mod dashboard;
pub mod input;
pub mod render;
