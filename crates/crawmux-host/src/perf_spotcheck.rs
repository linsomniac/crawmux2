//! §17 performance spot-checks (checklist line 127).
//!
//! These are `#[ignore]`d **measurement** gates, NOT CI-gating hard guarantees — spec §17
//! is explicit: "Targets, validated by §18, not hard real-time guarantees." Each measures
//! the real path, logs the numbers (min/median/max), and asserts only a **generous** ceiling
//! so it catches a gross regression without flaking on wall-clock jitter under CI load. Run:
//!
//! ```text
//! cargo test -p crawmux-host --lib perf_spotcheck -- --ignored --nocapture
//! ```
//!
//! Run under `--release` to see the numbers the §17 targets actually describe (a debug
//! `cargo test` build is unoptimized). Observed on Linux (release): keystroke->PTY median
//! ~1.1us (target <5ms); max-grid scroll full_diff median ~13.7ms (target <=16.6ms). The
//! **precise** max-grid budget is the release `crawmux-vt/benches/vt_diff.rs` criterion bench
//! (`full_diff_max_grid`, statistical sampling); these gated tests measure+log the same path
//! with a generous gross-regression backstop. The §17 "hook overhead is async / does not gate
//! the turn" target is covered by the M6 hook tests (`hook_settings` async:true + the
//! deliberately-stalled-StatusEngine test), and "<=60fps delta coalescing" by the ViewerHub
//! `FRAME_TICK` fan-out tests.

#![cfg(test)]

use std::io::{Read, Write};
use std::time::{Duration, Instant};

use crawmux_core::input::{InputEvent, KeyCode, KeyKind, Modifiers};
use crawmux_core::screen::ScreenSnapshot;
use crawmux_vt::neutral::full_diff;
use crawmux_vt::ModeFlags;

use crate::input_encoder::{encode, EncodeOptions};

/// (min, median, max) of `samples`.
fn stats(mut samples: Vec<Duration>) -> (Duration, Duration, Duration) {
    samples.sort_unstable();
    let min = samples[0];
    let median = samples[samples.len() / 2];
    let max = *samples.last().unwrap();
    (min, median, max)
}

#[test]
#[ignore = "§17 perf spot-check (line 127): a measurement, run with --ignored --nocapture"]
fn keystroke_to_pty_latency_is_well_under_5ms() {
    // §17: "Keystroke-to-PTY latency: target < ~5 ms locally." Measure the real host path —
    // encode a keystroke to bytes (§7.5) and write it to a real PTY master; a drained slave
    // stands in for the child reading its stdin, so the master write never blocks on a full
    // buffer. Assert a GENEROUS 5 ms ceiling on the median (the true cost is microsecond-scale).
    let pty = nix::pty::openpty(None, None).expect("openpty");
    // Put the slave in RAW mode (no echo, no canonical line buffering) before timing — this
    // is what a real terminal program (claude) does, and without it the cooked line discipline
    // would buffer the un-newlined writes (so the drain thread reads nothing) and echo them
    // back to the master, filling both queues and skewing/blocking the loop for larger N.
    {
        use nix::sys::termios::{cfmakeraw, tcgetattr, tcsetattr, SetArg};
        let mut t = tcgetattr(&pty.slave).expect("tcgetattr");
        cfmakeraw(&mut t);
        tcsetattr(&pty.slave, SetArg::TCSANOW, &t).expect("tcsetattr");
    }
    let mut slave = std::fs::File::from(pty.slave);
    let drain = std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = slave.read(&mut buf) {
            if n == 0 {
                break; // master closed → EOF (on Linux the `Err`/EIO also exits the `while let`)
            }
        }
    });
    let mut master = std::fs::File::from(pty.master);

    let event = InputEvent::Key {
        code: KeyCode::Char("a".into()),
        mods: Modifiers::empty(),
        kind: KeyKind::Press,
    };
    let flags = ModeFlags::default();
    let opts = EncodeOptions::default();

    for _ in 0..100 {
        let bytes = encode(&event, flags, opts);
        master.write_all(&bytes).unwrap();
    }
    const N: usize = 2000;
    let mut samples = Vec::with_capacity(N);
    for _ in 0..N {
        let t0 = Instant::now();
        let bytes = encode(&event, flags, opts);
        master.write_all(&bytes).unwrap();
        samples.push(t0.elapsed());
    }
    drop(master); // close → the drain thread sees EOF and exits
    let _ = drain.join();

    let (min, median, max) = stats(samples);
    eprintln!(
        "keystroke->PTY latency (n={N}): min={min:?} median={median:?} max={max:?} (§17 target <5ms)"
    );
    assert!(
        median < Duration::from_millis(5),
        "keystroke->PTY median {median:?} exceeds the ~5ms §17 target"
    );
}

#[test]
#[ignore = "§17 perf spot-check (line 127): a measurement, run with --ignored --nocapture"]
fn max_grid_delta_diff_has_no_gross_regression_vs_the_60fps_tick_budget() {
    // §17: deltas coalesced to ≤60fps (a ≤16.6ms tick). Measure the worst case — a full_diff
    // over the §14 maximum grid (400×160 = 64 000 cells) for the whole-screen SCROLL case
    // (every row changes) and LOG it against the 16.6ms target.
    //
    // NB: `cargo test` builds UNOPTIMIZED, where this runs ~5x slower than the release code the
    // §17 target describes (the release `vt_diff` criterion bench — the precise budget gate —
    // measures ≈13.4ms for this scroll case; this test's own release median is ≈13.7ms). So the
    // assertion here is only a GROSS-regression backstop (e.g. an accidental O(cells^2)); the
    // ceiling is build-mode-aware and generous. Run with `cargo test --release` to measure the
    // optimized number the target actually applies to.
    let base = max_grid(1, 0);
    let scrolled = max_grid(2, 1); // every row shifted up one → a full-screen scroll

    for _ in 0..20 {
        std::hint::black_box(full_diff(
            std::hint::black_box(&base),
            std::hint::black_box(&scrolled),
        ));
    }
    const N: usize = 200;
    let mut samples = Vec::with_capacity(N);
    for _ in 0..N {
        let t0 = Instant::now();
        // `black_box` the inputs too (like `vt_diff.rs`) so a future inline/LICM cannot hoist
        // the loop-invariant diff out of the timed region.
        let delta = full_diff(std::hint::black_box(&base), std::hint::black_box(&scrolled));
        std::hint::black_box(&delta);
        samples.push(t0.elapsed());
    }
    let (min, median, max) = stats(samples);
    // ~4x headroom over each mode's observed baseline (debug ~65ms, release ~13ms) — catches an
    // order-of-magnitude regression without flaking on unoptimized/loaded-CI jitter.
    let ceiling = if cfg!(debug_assertions) {
        Duration::from_millis(250)
    } else {
        Duration::from_millis(50)
    };
    eprintln!(
        "max-grid full_diff scroll (400x160, n={N}): min={min:?} median={median:?} max={max:?} \
         (§17 target 16.6ms; precise budget = release `vt_diff` bench; here ceiling={ceiling:?})"
    );
    assert!(
        median < ceiling,
        "max-grid full_diff median {median:?} exceeds the gross-regression ceiling {ceiling:?}"
    );
}

/// A max-grid (400×160) snapshot; row `r` filled with a per-row char `(r+shift)`, so
/// `max_grid(_, 1)` is `max_grid(_, 0)` scrolled up one row. Mirrors `benches/vt_diff.rs`.
fn max_grid(seq: u64, shift: u16) -> ScreenSnapshot {
    use crawmux_core::grid::{Cell, CellWidth, Color, Cursor, CursorShape, Rgb};
    const COLS: u16 = 400;
    const ROWS: u16 = 160;
    let mut cells = Vec::with_capacity(COLS as usize * ROWS as usize);
    for r in 0..ROWS {
        let ch = (b'!' + ((r + shift) % 90) as u8) as char;
        let cell = Cell {
            glyph: ch.to_string(),
            fg: Color::Default,
            bg: Color::Default,
            attrs: Default::default(),
            width: CellWidth::Single,
        };
        for _ in 0..COLS {
            cells.push(cell.clone());
        }
    }
    ScreenSnapshot {
        cols: COLS,
        rows: ROWS,
        cells,
        cursor: Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        },
        default_fg: Rgb::new(0xcc, 0xcc, 0xcc),
        default_bg: Rgb::new(0, 0, 0),
        cursor_color: Rgb::new(0xff, 0xff, 0xff),
        title: None,
        seq,
    }
}
