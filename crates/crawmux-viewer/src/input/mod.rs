//! Viewer input handling (spec §6.3): crossterm event normalization into crawmux's
//! own [`InputEvent`](crawmux_core::input::InputEvent), and the detach-prefix state
//! machine. Pure logic — no terminal I/O — so it is exhaustively unit-testable; the
//! app event loop (a later unit) drives crossterm and the [`PREFIX_TIMEOUT`] clock.

pub mod detach;
pub mod normalize;

pub use detach::{parse_chord, parse_detach_chord, DetachFsm, FsmAction, KeyMatch, PREFIX_TIMEOUT};
pub use normalize::{normalize_key, paste_events};
