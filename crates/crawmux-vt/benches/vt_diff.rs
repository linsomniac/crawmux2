//! Benchmarks for the neutral diff + the VT backends (spec §17/§18 perf gates).
//!
//! `full_diff_max_grid` validates the §7.4 diff at the §14 maximum grid
//! (400×160 = 64 000 cells) against the ≤16.6 ms (60 fps) tick budget for the
//! no-change / one-cell-echo / whole-screen-scroll cases. `backend_snapshot_diff`
//! (with `--features ghostty-vt`) compares libghostty-vt vs alacritty_terminal
//! snapshot+diff CPU — the gate is "libghostty within ~2× of alacritty".
//!
//! Run: `cargo bench -p crawmux-vt` (add `--features ghostty-vt` for the backend
//! comparison).

use std::hint::black_box;

use criterion::{criterion_group, criterion_main, Criterion};

use crawmux_core::grid::{Cell, CellWidth, Color, Cursor, CursorShape, Rgb};
use crawmux_core::screen::ScreenSnapshot;
use crawmux_vt::neutral::full_diff;

const COLS: u16 = 400;
const ROWS: u16 = 160;

/// A max-grid snapshot whose row `r` is filled with a per-row-distinct character
/// determined by `r + shift` — so `grid(_, 1)` is `grid(_, 0)` scrolled up by one.
fn grid(seq: u64, shift: u16) -> ScreenSnapshot {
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

fn full_diff_max_grid(c: &mut Criterion) {
    let base = grid(1, 0);
    let scrolled = grid(2, 1); // every row shifted up by 1 → a scroll
    let mut edited = base.clone();
    edited.seq = 2;
    edited.cells[80 * COLS as usize + 10].glyph = "X".to_string(); // one cell

    let mut g = c.benchmark_group("full_diff_max_grid_400x160");
    g.bench_function("no_change", |b| {
        b.iter(|| full_diff(black_box(&base), black_box(&base)))
    });
    g.bench_function("one_cell_edit", |b| {
        b.iter(|| full_diff(black_box(&base), black_box(&edited)))
    });
    g.bench_function("scroll_by_1", |b| {
        b.iter(|| full_diff(black_box(&base), black_box(&scrolled)))
    });
    g.finish();
}

#[cfg(feature = "ghostty-vt")]
fn backend_snapshot_diff(c: &mut Criterion) {
    use crawmux_vt::{AlacrittyBackend, GhosttyBackend, VtBackend};

    // A scroll-heavy single stream: 200 distinct lines on a 200×60 grid.
    let stream: Vec<Vec<u8>> = (0u8..200)
        .map(|i| {
            let ch = (b'A' + (i % 26)) as char;
            format!("{}\r\n", std::iter::repeat_n(ch, 180).collect::<String>()).into_bytes()
        })
        .collect();

    let run = |b: &mut dyn FnMut() -> Box<dyn VtBackend>, crit: &mut criterion::Bencher| {
        crit.iter_batched(
            b,
            |mut be| {
                let mut prev = be.snapshot();
                for chunk in &stream {
                    be.feed_bytes(chunk);
                    let cur = be.snapshot();
                    black_box(full_diff(&prev, &cur));
                    prev = cur;
                }
            },
            criterion::BatchSize::SmallInput,
        );
    };

    let mut g = c.benchmark_group("backend_snapshot_diff_200x60");
    g.bench_function("libghostty", |bch| {
        run(
            &mut || Box::new(GhosttyBackend::new(200, 60, 64).expect("ghostty")),
            bch,
        )
    });
    g.bench_function("alacritty", |bch| {
        run(&mut || Box::new(AlacrittyBackend::new(200, 60, 64)), bch)
    });
    g.finish();
}

#[cfg(not(feature = "ghostty-vt"))]
criterion_group!(benches, full_diff_max_grid);
#[cfg(feature = "ghostty-vt")]
criterion_group!(benches, full_diff_max_grid, backend_snapshot_diff);
criterion_main!(benches);
