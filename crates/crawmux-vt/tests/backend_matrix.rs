//! Backend-matrix golden tests (spec §18, checklist line 49/50): the **same byte
//! stream** must reconstruct an **identical neutral grid** across backends — the
//! whole point of the `VtBackend` trait. `vt100` and `alacritty_terminal` are
//! compared for full snapshot equality (both pure-Rust, same conventions);
//! `libghostty-vt` (under the `ghostty-vt` feature) is compared on cell content +
//! cursor (its effective default colors are its own, not the host built-ins).

use crawmux_core::grid::{Cell, CellWidth};
use crawmux_core::screen::{DeltaOp, ScreenSnapshot};
use crawmux_vt::neutral::{apply_delta, frame_for, Frame};
use crawmux_vt::{AlacrittyBackend, Vt100Backend, VtBackend};

const COLS: u16 = 40;
const ROWS: u16 = 6;

/// A representative stream: text, bold/italic/underline/inverse, named/indexed/
/// truecolor SGR, a wide CJK pair, blanks, and cursor movement. Avoids
/// strike/hidden (vt100 can't represent them) and OSC/cursor-shape (so the
/// built-in-default backends stay comparable).
const STREAM: &[&[u8]] = &[
    b"Hello, \x1b[1;4mWorld\x1b[0m!\r\n",
    b"\x1b[31mred \x1b[38;5;46mgreen \x1b[38;2;10;20;30mrgb\x1b[0m\r\n",
    "CJK 世界 end\r\n".as_bytes(),
    b"\x1b[7minv\x1b[0m \x1b[3mital\x1b[0m \x1b[2mdim\x1b[0m\r\n",
    // a non-default BACKGROUND (blue bg via index 4) exercises bg resolution.
    b"\x1b[44;97mBG\x1b[0m here",
];

fn run<B: VtBackend>(mut b: B) -> ScreenSnapshot {
    for chunk in STREAM {
        b.feed_bytes(chunk);
    }
    b.snapshot()
}

/// Render a snapshot's grid to text (one row per line, continuation slots and
/// blank glyphs shown as a space) — a readable regression golden.
fn render(s: &ScreenSnapshot) -> String {
    let mut out = String::new();
    for row in 0..s.rows {
        for col in 0..s.cols {
            let cell: &Cell = &s.cells[row as usize * s.cols as usize + col as usize];
            match cell.width {
                CellWidth::Continuation => {}
                _ if cell.glyph.is_empty() => out.push(' '),
                _ => out.push_str(&cell.glyph),
            }
        }
        out.push('\n');
    }
    out
}

/// A bell-mixing stream (§9.3): one genuine ground BEL, an OSC title terminated
/// by BEL (a string terminator, NOT a ring), and a BEL inside a DCS passthrough
/// (payload, NOT a ring). Exactly ONE ring — the same across every backend.
const BELL_STREAM: &[u8] = b"ding\x07\x1b]0;title\x07\x1bPdata\x07more\x1b\\";
const EXPECTED_BELLS: u64 = 1;

/// Feed [`BELL_STREAM`] and return the backend's monotonic ring count.
fn bells_of<B: VtBackend>(mut b: B) -> u64 {
    b.feed_bytes(BELL_STREAM);
    b.bells()
}

#[test]
fn bell_count_is_identical_across_backends() {
    // Guards against a real backend silently dropping its `bells()` override (the
    // trait default of 0 would otherwise pass unnoticed): every enabled backend
    // must report the SAME explicit count for the same mixed stream, excluding the
    // OSC-terminator and DCS-payload BELs.
    assert_eq!(
        bells_of(Vt100Backend::new(COLS, ROWS, 64)),
        EXPECTED_BELLS,
        "vt100 counts exactly the one genuine ring"
    );
    assert_eq!(
        bells_of(AlacrittyBackend::new(COLS, ROWS, 64)),
        EXPECTED_BELLS,
        "alacritty counts exactly the one genuine ring"
    );
    #[cfg(feature = "ghostty-vt")]
    {
        use crawmux_vt::GhosttyBackend;
        assert_eq!(
            bells_of(GhosttyBackend::new(COLS, ROWS, 64).expect("ghostty backend")),
            EXPECTED_BELLS,
            "libghostty counts exactly the one genuine ring"
        );
    }
}

#[test]
fn vt100_and_alacritty_reconstruct_identically() {
    let vt = run(Vt100Backend::new(COLS, ROWS, 64));
    let al = run(AlacrittyBackend::new(COLS, ROWS, 64));
    // Full snapshot equality (cells, cursor, all effective default colors, title,
    // and seq — both feed the same chunk count and use the host built-in defaults).
    assert_eq!(
        vt, al,
        "vt100 and alacritty produce an identical neutral snapshot"
    );
}

#[test]
fn canonical_grid_golden() {
    // The regression golden of the reconstructed grid (same across backends).
    let al = run(AlacrittyBackend::new(COLS, ROWS, 64));
    insta::assert_snapshot!("canonical_grid", render(&al));
    // The other pure-Rust backend renders identically.
    assert_eq!(render(&run(Vt100Backend::new(COLS, ROWS, 64))), render(&al));
}

/// Scroll-heavy reconstruction (§7.4/§18): feed many lines so the terminal scrolls
/// repeatedly; reconstruct the grid purely from per-frame deltas and assert it
/// stays **bit-identical** to a fresh snapshot at every step — and that the
/// `Scroll` optimization actually fires.
fn scroll_heavy_bit_identical<B: VtBackend>(mut b: B) -> bool {
    let mut recon = b.snapshot();
    let mut saw_scroll = false;
    for i in 0u8..40 {
        // Each line is a distinct repeated character, so a scrolled row differs
        // from its neighbour in EVERY cell — making the Scroll encoding cheaper
        // than a per-row diff (which is what exercises the Scroll path).
        let ch = (b'A' + (i % 26)) as char;
        let line: String = std::iter::repeat_n(ch, 28).collect();
        b.feed_bytes(format!("{line}\r\n").as_bytes());
        let cur = b.snapshot();
        match frame_for(&recon, &cur) {
            Frame::Snapshot(s) => recon = s,
            Frame::Delta(d) => {
                if d.ops.iter().any(|o| matches!(o, DeltaOp::Scroll { .. })) {
                    saw_scroll = true;
                }
                apply_delta(&mut recon, &d);
            }
        }
        assert_eq!(
            recon.cells, cur.cells,
            "step {i}: delta reconstruction is bit-identical to the snapshot"
        );
    }
    saw_scroll
}

#[test]
fn scroll_heavy_reconstruction_bit_identical_vt100() {
    // 5-row grid → the terminal scrolls on nearly every line.
    assert!(
        scroll_heavy_bit_identical(Vt100Backend::new(30, 5, 64)),
        "the Scroll op fires during a scroll-heavy stream"
    );
}

#[test]
fn scroll_heavy_reconstruction_bit_identical_alacritty() {
    assert!(scroll_heavy_bit_identical(AlacrittyBackend::new(30, 5, 64)));
}

#[cfg(feature = "ghostty-vt")]
#[test]
fn scroll_heavy_reconstruction_bit_identical_libghostty() {
    use crawmux_vt::GhosttyBackend;
    assert!(scroll_heavy_bit_identical(
        GhosttyBackend::new(30, 5, 64).expect("ghostty backend")
    ));
}

#[cfg(feature = "ghostty-vt")]
#[test]
fn libghostty_matches_alacritty() {
    use crawmux_vt::GhosttyBackend;
    let gh = run(GhosttyBackend::new(COLS, ROWS, 64).expect("ghostty backend"));
    let al = run(AlacrittyBackend::new(COLS, ROWS, 64));
    // The v1 default backend now also uses the host built-in palette + default
    // colors, so cells, cursor, AND the effective default colors all match.
    assert_eq!(gh.cols, al.cols);
    assert_eq!(gh.rows, al.rows);
    for (i, (g, a)) in gh.cells.iter().zip(al.cells.iter()).enumerate() {
        assert_eq!(
            g,
            a,
            "first cell divergence at index {i} (row {}, col {})",
            i / gh.cols as usize,
            i % gh.cols as usize
        );
    }
    assert_eq!(gh.cursor, al.cursor, "cursor");
    assert_eq!(gh.default_fg, al.default_fg, "effective default fg");
    assert_eq!(gh.default_bg, al.default_bg, "effective default bg");
    assert_eq!(gh.cursor_color, al.cursor_color, "effective cursor color");
}
