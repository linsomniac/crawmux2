//! M0 de-risking harness (checklist line 41 / spec §7.2): proves the
//! `libghostty-vt` crate actually **links** against the Zig-built static lib AND
//! **runs** — it parses a real grid cell (§7.2a, full-grid read) and round-trips a
//! device-query response (§7.2c, the `on_pty_write` effect). Header-only symbol
//! inspection is explicitly NOT enough; this executes the C ABI.
//!
//! Compiled only with `--features ghostty-vt` (the Zig/Ghostty build). It is the
//! G2 release-gate evidence that the runtime-default backend is viable.

#[cfg(test)]
mod tests {
    use libghostty_vt::render::{RenderState, RowIterator};
    use libghostty_vt::terminal::{Options, Point, PointCoordinate};
    use libghostty_vt::Terminal;
    use std::cell::RefCell;
    use std::rc::Rc;

    fn opts() -> Options {
        Options {
            cols: 80,
            rows: 24,
            max_scrollback: 100,
        }
    }

    /// One render pass: update the render state from the terminal, count the rows
    /// it reports dirty, and mark each clean (`set_dirty(false)`) — the render-state
    /// delta contract: `update` re-dirties only rows the terminal changed since the
    /// consumer last marked them clean.
    fn render_pass_dirty_count<'a>(rs: &mut RenderState<'a>, term: &Terminal<'a, '_>) -> usize {
        let snap = rs.update(term).expect("render_state update");
        let mut iter = RowIterator::new().expect("RowIterator::new");
        let mut rows = iter.update(&snap).expect("row iterator update");
        let mut n = 0;
        while let Some(row) = rows.next() {
            if row.dirty().expect("row dirty") {
                n += 1;
                row.set_dirty(false).expect("mark row clean");
            }
        }
        n
    }

    /// §7.2(a) — full-grid read: feed text, then read the cell's grapheme back
    /// out of the live grid.
    #[test]
    fn ghostty_links_and_reads_a_grid_cell() {
        let mut term = Terminal::new(opts()).expect("Terminal::new links + runs");
        term.vt_write(b"Hi");

        let gref = term
            .grid_ref(Point::Active(PointCoordinate { x: 0, y: 0 }))
            .expect("grid_ref(0,0)");
        let mut buf = ['\0'; 8];
        let n = gref.graphemes(&mut buf).expect("graphemes");
        assert_eq!(n, 1, "exactly one codepoint in the first cell");
        assert_eq!(buf[0], 'H', "the cell holds the glyph we wrote");

        // Second cell too, to be sure the grid coordinates resolve.
        let g1 = term
            .grid_ref(Point::Active(PointCoordinate { x: 1, y: 0 }))
            .expect("grid_ref(1,0)");
        let mut b1 = ['\0'; 8];
        assert_eq!(g1.graphemes(&mut b1).expect("graphemes"), 1);
        assert_eq!(b1[0], 'i');
    }

    /// §7.2(c) — device-query round-trip: a DECRQM mode query (`ESC [ ? 7 $ p`)
    /// must produce a DECRPM report back through the `on_pty_write` effect (the
    /// path crawmux uses to answer queries without a real PTY response loop).
    #[test]
    fn ghostty_device_query_round_trips_via_on_pty_write() {
        let mut term = Terminal::new(opts()).expect("Terminal::new");

        let resp = Rc::new(RefCell::new(Vec::<u8>::new()));
        let sink = resp.clone();
        term.on_pty_write(move |_t, data| sink.borrow_mut().extend_from_slice(data))
            .expect("register on_pty_write effect");

        // DECRQM: request the state of mode 7 (autowrap).
        term.vt_write(b"\x1b[?7$p");

        let got = resp.borrow().clone();
        assert!(!got.is_empty(), "the device query produced a response");
        // DECRPM report shape: ESC [ ? 7 ; <state> $ y
        assert!(
            got.starts_with(b"\x1b[?7") && got.windows(2).any(|w| w == b"$y"),
            "expected a DECRPM report for mode 7, got {got:?}",
        );
    }

    /// Query DECRQM for a private `mode`, returning the DECRPM value
    /// (1 = set, 2 = reset, 0 = unknown/unparsed).
    fn query_private_mode(term: &mut Terminal, mode: u16) -> u8 {
        let resp = Rc::new(RefCell::new(Vec::<u8>::new()));
        let sink = resp.clone();
        term.on_pty_write(move |_t, d| sink.borrow_mut().extend_from_slice(d))
            .expect("on_pty_write");
        let q = format!("\x1b[?{mode}$p");
        term.vt_write(q.as_bytes());
        // DECRPM: ESC [ ? <mode> ; <value> $ y — read the value after the ';'.
        let got = resp.borrow().clone();
        let after_semi = got.split(|&b| b == b';').nth(1);
        after_semi
            .and_then(|tail| tail.iter().find(|b| b.is_ascii_digit()))
            .map(|d| d - b'0')
            .unwrap_or(0)
    }

    /// Resolves the spec §7.1 vs review question EMPIRICALLY: does the real
    /// backend scope input modes to the alt screen (DECSET 1049)? If a mode set
    /// inside the alt screen reverts on leave, 1049 scopes modes; if it persists,
    /// it does not. The side mode-tracker's "1049 does not scope modes" decision
    /// must match whatever this proves.
    #[test]
    fn ghostty_1049_does_not_scope_input_modes() {
        let mut term = Terminal::new(opts()).expect("Terminal::new");
        term.vt_write(b"\x1b[?1049h"); // enter alt screen
        term.vt_write(b"\x1b[?1h"); // set DECCKM (cursor-keys app) inside alt
        term.vt_write(b"\x1b[?1049l"); // leave alt screen
        assert_eq!(
            query_private_mode(&mut term, 1),
            1,
            "DECCKM set inside the alt screen persists after 1049l — input modes \
             are NOT screen-scoped, so the side mode-tracker must not restore on 1049",
        );
    }

    /// §7.2(d) — render-state **dirty-row tracking** (the delta path crawmux uses
    /// instead of a full-grid rescan): writes mark rows dirty; a no-write update
    /// consumes that state (zero dirty); a fresh write re-dirties.
    #[test]
    fn ghostty_render_state_tracks_dirty_rows_for_deltas() {
        let mut term = Terminal::new(opts()).expect("Terminal::new");
        let mut rs = RenderState::new().expect("RenderState::new");

        // Initial pass: paints + clears the whole screen.
        let _baseline = render_pass_dirty_count(&mut rs, &term);

        // A localized 2-line write dirties only those rows — NOT the whole grid
        // (this is the delta property: tracking, not a full rescan).
        term.vt_write(b"hello\r\nworld\r\n");
        let after_write = render_pass_dirty_count(&mut rs, &term);
        assert!(
            after_write >= 1,
            "writes mark rows dirty (got {after_write})"
        );
        assert!(
            after_write < opts().rows as usize,
            "only changed rows are dirty, not all {} (got {after_write})",
            opts().rows
        );

        // No new writes → zero dirty rows (the prior pass marked them clean).
        let after_idle = render_pass_dirty_count(&mut rs, &term);
        assert_eq!(
            after_idle, 0,
            "no new writes → no dirty rows after a render pass"
        );

        // A fresh write at row 10 re-dirties (a bounded number of rows).
        term.vt_write(b"\x1b[10;1Hmore");
        let after_more = render_pass_dirty_count(&mut rs, &term);
        assert!(
            after_more >= 1,
            "a fresh write re-dirties (got {after_more})"
        );
        assert!(
            after_more < opts().rows as usize,
            "still a delta, not a rescan"
        );
    }
}
