//! The AttachClient's pure session state (spec §6.4, §7.4, §9.3): the reconstructed
//! neutral grid, the viewer's role + the authoritative grid size, the exit state,
//! and the observer viewport pan. No I/O — the transport feeds inbound
//! [`HostToViewer`] frames into [`AttachState::apply`], the `ratatui` layer reads
//! [`AttachState::grid`] + [`AttachState::pan`], and the app event loop carries out
//! the [`AttachEvent`]s `apply` reports (notably sending the mandatory `Resize` on
//! every controller grant, §6.4).

use crawmux_core::reconstruct::apply_delta;
use crawmux_core::screen::ScreenSnapshot;
use crawmux_core::wire::viewer_host::{DeniedReason, HostToViewer};
use crawmux_core::wire::Role;

/// What applying one [`HostToViewer`] frame means for the app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttachEvent {
    /// The attach was granted in `role`. `must_resize` is `true` for a controller
    /// grant — the app **must** send an immediate `Resize` (the host never
    /// auto-resizes, §6.4). `reason` is the host's note when the granted role differs
    /// from the requested one (e.g. "controller held" on a downgrade) — surfaced so
    /// the app can show it on the status line.
    Attached {
        role: Role,
        reason: Option<String>,
        must_resize: bool,
    },
    /// The grid changed (the app should re-render).
    GridChanged,
    /// The program rang the terminal bell.
    Bell,
    /// The viewer's control role changed (steal / handoff). `must_resize` per §6.4.
    ControllerChanged { role: Role, must_resize: bool },
    /// The session's program exited; the view is read-only from now on (§6.2).
    Exited { exit_code: Option<i32> },
    /// An attach / request was refused (§9.3).
    Denied { reason: DeniedReason },
    /// A host-authored notice for the operator (e.g. a truncated paste, §9.3).
    Warning { text: String },
    /// The viewer's baseline is unusable for the arriving `Delta` — no grid yet, or a
    /// `seq` gap (a frame was missed). The app must `RequestSnapshot { last_seen_seq }`
    /// to resync (§7.4); the grid + `last_seq` are left unchanged so the resync
    /// snapshot is authoritative. (A reliable AF_UNIX stream never gaps; this is the
    /// §18 "injected seq-gap → snapshot" defensive path.)
    NeedsResync,
    /// A frame that needs no app reaction — e.g. a stale/duplicate `Delta` whose `seq`
    /// is already applied.
    Ignored,
}

/// The pure attach-session state.
#[derive(Debug, Clone)]
pub struct AttachState {
    /// The reconstructed grid — `None` until the first `Snapshot`.
    grid: Option<ScreenSnapshot>,
    /// The viewer's current role (defaults to `Observer` — read-only — until the
    /// host's `Attached` grants one).
    role: Role,
    /// The authoritative (controller-sized) grid dimensions (§6.4).
    cols: u16,
    rows: u16,
    /// `Some(exit_code)` once the program exited (the outer `Option` = "has exited").
    exited: Option<Option<i32>>,
    /// The last applied frame's seq (for `RequestSnapshot { last_seen_seq }`).
    last_seq: u64,
    /// Observer viewport pan offset (top-left origin), clamped to the grid (§6.4).
    pan_col: u16,
    pan_row: u16,
    /// The viewer's own terminal size, used to clamp the pan.
    view_cols: u16,
    view_rows: u16,
}

impl AttachState {
    /// A fresh state for a viewer whose terminal is `view_cols`×`view_rows`. The role
    /// is `Observer` (read-only) until the host's `Attached` grants one.
    #[must_use]
    pub fn new(view_cols: u16, view_rows: u16) -> Self {
        Self {
            grid: None,
            role: Role::Observer,
            cols: 0,
            rows: 0,
            exited: None,
            last_seq: 0,
            pan_col: 0,
            pan_row: 0,
            view_cols,
            view_rows,
        }
    }

    /// Apply one inbound `HostToViewer` frame, mutating the state and reporting the
    /// effect the app should act on.
    pub fn apply(&mut self, msg: HostToViewer) -> AttachEvent {
        match msg {
            HostToViewer::Attached {
                granted_role,
                reason,
                cols,
                rows,
                seq,
            } => {
                self.role = granted_role;
                self.cols = cols;
                self.rows = rows;
                self.last_seq = seq;
                self.reset_or_clamp_pan();
                AttachEvent::Attached {
                    role: granted_role,
                    reason,
                    must_resize: granted_role == Role::Controller,
                }
            }
            HostToViewer::Snapshot(s) => {
                // Defense-in-depth: the host is the operator's own euid process (SEC-r7),
                // but a buggy/malformed snapshot whose `cells` length disagrees with
                // `cols*rows` would later panic `apply_delta`'s direct cell indexing.
                // Reject it (resync) rather than store a corrupt grid.
                if s.cells.len() != s.cols as usize * s.rows as usize {
                    return AttachEvent::NeedsResync;
                }
                self.cols = s.cols;
                self.rows = s.rows;
                self.last_seq = s.seq;
                self.grid = Some(s);
                self.clamp_pan();
                AttachEvent::GridChanged
            }
            HostToViewer::Delta(d) => {
                // A delta applies only to the immediately-preceding frame: its `seq`
                // must be exactly `last_seq + 1` (§7.4). No baseline, or a forward gap
                // (a missed frame) → resync via a fresh snapshot; a stale/duplicate
                // (`seq <= last_seq`) is dropped so it can't corrupt the grid.
                if self.grid.is_none() {
                    return AttachEvent::NeedsResync;
                }
                if self.last_seq.checked_add(1) == Some(d.seq) {
                    let grid = self.grid.as_mut().expect("grid present (checked above)");
                    apply_delta(grid, &d);
                    self.last_seq = d.seq;
                    // A delta never changes the dimensions (a resize is a fresh
                    // snapshot), so the pan stays valid; no re-clamp needed.
                    AttachEvent::GridChanged
                } else if d.seq <= self.last_seq {
                    AttachEvent::Ignored
                } else {
                    AttachEvent::NeedsResync
                }
            }
            HostToViewer::Bell => AttachEvent::Bell,
            HostToViewer::ControllerChanged {
                you_are_now,
                cols,
                rows,
            } => {
                self.role = you_are_now;
                self.cols = cols;
                self.rows = rows;
                self.reset_or_clamp_pan();
                AttachEvent::ControllerChanged {
                    role: you_are_now,
                    must_resize: you_are_now == Role::Controller,
                }
            }
            HostToViewer::Exited { exit_code } => {
                self.exited = Some(exit_code);
                AttachEvent::Exited { exit_code }
            }
            HostToViewer::Denied { reason } => AttachEvent::Denied { reason },
            HostToViewer::Warning { text } => AttachEvent::Warning { text },
        }
    }

    /// The reconstructed grid, or `None` before the first `Snapshot`.
    #[must_use]
    pub fn grid(&self) -> Option<&ScreenSnapshot> {
        self.grid.as_ref()
    }

    /// The viewer's current role.
    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    /// The authoritative grid size `(cols, rows)`.
    #[must_use]
    pub fn size(&self) -> (u16, u16) {
        (self.cols, self.rows)
    }

    /// Whether the session has exited (the view is read-only).
    #[must_use]
    pub fn is_exited(&self) -> bool {
        self.exited.is_some()
    }

    /// The exit code, if the session exited (`Some(None)` = exited without a code).
    #[must_use]
    pub fn exit_code(&self) -> Option<Option<i32>> {
        self.exited
    }

    /// The last applied frame's sequence number (for `RequestSnapshot`).
    #[must_use]
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    /// The observer viewport pan offset `(col, row)` (top-left origin).
    #[must_use]
    pub fn pan(&self) -> (u16, u16) {
        (self.pan_col, self.pan_row)
    }

    /// Update the viewer's terminal size (on a `Resize` event), re-clamping the pan.
    pub fn set_view_size(&mut self, view_cols: u16, view_rows: u16) {
        self.view_cols = view_cols;
        self.view_rows = view_rows;
        self.clamp_pan();
    }

    /// Pan the observer viewport by `(d_col, d_row)`, clamped to the grid edges
    /// (§6.4). A **controller never pans** (it resizes), so this is a no-op unless the
    /// viewer is an observer — the state enforces the §6.4 rule even if the app slips.
    pub fn pan_by(&mut self, d_col: i32, d_row: i32) {
        if self.role != Role::Observer {
            return;
        }
        self.pan_col = clamp_add(self.pan_col, d_col, self.max_pan_col());
        self.pan_row = clamp_add(self.pan_row, d_row, self.max_pan_row());
    }

    fn max_pan_col(&self) -> u16 {
        self.cols.saturating_sub(self.view_cols)
    }

    fn max_pan_row(&self) -> u16 {
        self.rows.saturating_sub(self.view_rows)
    }

    /// Re-clamp the pan offset to the current grid/view sizes — called whenever the
    /// grid or the view shrinks, so the origin never sits past the grid edge (§6.4).
    fn clamp_pan(&mut self) {
        self.pan_col = self.pan_col.min(self.max_pan_col());
        self.pan_row = self.pan_row.min(self.max_pan_row());
    }

    /// On a controller grant, reset the pan to the origin (a controller never pans —
    /// it sees the whole grid, §6.4); for an observer, re-clamp to the new size.
    fn reset_or_clamp_pan(&mut self) {
        if self.role == Role::Controller {
            self.pan_col = 0;
            self.pan_row = 0;
        } else {
            self.clamp_pan();
        }
    }
}

/// Add a signed delta to an unsigned offset, clamped to `[0, max]`. Uses `i64` so a
/// pathological `delta` (e.g. `i32::MAX`) cannot overflow the intermediate sum.
fn clamp_add(value: u16, delta: i32, max: u16) -> u16 {
    let clamped = (i64::from(value) + i64::from(delta)).clamp(0, i64::from(max));
    // `clamped` is within `[0, max] ⊆ u16`, so the cast is lossless.
    clamped as u16
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::grid::{Cell, Cursor, CursorShape, Rgb};
    use crawmux_core::screen::{DeltaOp, ScreenDelta, TitleDelta};

    fn cursor() -> Cursor {
        Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    fn snapshot(cols: u16, rows: u16, fill: char, seq: u64) -> ScreenSnapshot {
        ScreenSnapshot {
            cols,
            rows,
            cells: (0..(cols as usize * rows as usize))
                .map(|_| Cell {
                    glyph: fill.to_string(),
                    ..Cell::blank()
                })
                .collect(),
            cursor: cursor(),
            default_fg: Rgb::new(200, 200, 200),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(255, 255, 255),
            title: None,
            seq,
        }
    }

    fn glyph_at(s: &ScreenSnapshot, col: u16, row: u16) -> &str {
        &s.cells[row as usize * s.cols as usize + col as usize].glyph
    }

    #[test]
    fn a_controller_grant_demands_an_immediate_resize() {
        let mut st = AttachState::new(80, 24);
        let ev = st.apply(HostToViewer::Attached {
            granted_role: Role::Controller,
            reason: None,
            cols: 100,
            rows: 40,
            seq: 1,
        });
        assert_eq!(
            ev,
            AttachEvent::Attached {
                role: Role::Controller,
                reason: None,
                must_resize: true
            }
        );
        assert_eq!(st.role(), Role::Controller);
        assert_eq!(st.size(), (100, 40));
        assert_eq!(st.last_seq(), 1);
    }

    #[test]
    fn an_observer_grant_does_not_demand_a_resize_and_surfaces_the_reason() {
        let mut st = AttachState::new(80, 24);
        let ev = st.apply(HostToViewer::Attached {
            granted_role: Role::Observer,
            reason: Some("controller held".into()),
            cols: 100,
            rows: 40,
            seq: 1,
        });
        assert_eq!(
            ev,
            AttachEvent::Attached {
                role: Role::Observer,
                reason: Some("controller held".into()),
                must_resize: false
            }
        );
    }

    #[test]
    fn snapshot_sets_the_grid_then_a_delta_reconstructs_it() {
        let mut st = AttachState::new(80, 24);
        assert_eq!(
            st.apply(HostToViewer::Snapshot(snapshot(3, 1, '.', 5))),
            AttachEvent::GridChanged
        );
        assert_eq!(st.size(), (3, 1));
        assert_eq!(st.last_seq(), 5);
        assert_eq!(glyph_at(st.grid().unwrap(), 1, 0), ".");

        let delta = ScreenDelta {
            ops: vec![DeltaOp::PutCells {
                row: 0,
                col: 1,
                cells: vec![Cell {
                    glyph: "X".into(),
                    ..Cell::blank()
                }],
            }],
            cursor: cursor(),
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Unchanged,
            seq: 6,
        };
        assert_eq!(
            st.apply(HostToViewer::Delta(delta)),
            AttachEvent::GridChanged
        );
        assert_eq!(glyph_at(st.grid().unwrap(), 1, 0), "X");
        assert_eq!(st.last_seq(), 6);
    }

    fn delta(seq: u64) -> ScreenDelta {
        ScreenDelta {
            ops: vec![],
            cursor: cursor(),
            default_fg: None,
            default_bg: None,
            cursor_color: None,
            title: TitleDelta::Unchanged,
            seq,
        }
    }

    #[test]
    fn a_delta_before_the_first_snapshot_needs_resync() {
        let mut st = AttachState::new(80, 24);
        assert_eq!(
            st.apply(HostToViewer::Delta(delta(1))),
            AttachEvent::NeedsResync
        );
        assert!(st.grid().is_none());
    }

    #[test]
    fn a_delta_seq_gap_triggers_resync_and_leaves_the_grid_untouched() {
        let mut st = AttachState::new(80, 24);
        st.apply(HostToViewer::Snapshot(snapshot(2, 1, '.', 5))); // last_seq = 5
                                                                  // A delta with seq 7 (gap: expected 6) → resync, grid + last_seq unchanged.
        assert_eq!(
            st.apply(HostToViewer::Delta(delta(7))),
            AttachEvent::NeedsResync
        );
        assert_eq!(st.last_seq(), 5, "last_seq unchanged on a gap");
        assert_eq!(glyph_at(st.grid().unwrap(), 0, 0), ".", "grid untouched");
        // The contiguous next delta (seq 6) applies.
        assert_eq!(
            st.apply(HostToViewer::Delta(delta(6))),
            AttachEvent::GridChanged
        );
        assert_eq!(st.last_seq(), 6);
    }

    #[test]
    fn a_stale_or_duplicate_delta_is_ignored() {
        let mut st = AttachState::new(80, 24);
        st.apply(HostToViewer::Snapshot(snapshot(2, 1, '.', 5)));
        st.apply(HostToViewer::Delta(delta(6))); // last_seq = 6
                                                 // A delta whose seq is already applied (6) or older (3) → dropped.
        assert_eq!(
            st.apply(HostToViewer::Delta(delta(6))),
            AttachEvent::Ignored
        );
        assert_eq!(
            st.apply(HostToViewer::Delta(delta(3))),
            AttachEvent::Ignored
        );
        assert_eq!(st.last_seq(), 6);
    }

    #[test]
    fn a_malformed_snapshot_is_rejected_rather_than_stored() {
        let mut st = AttachState::new(80, 24);
        // cells shorter than cols*rows → would panic apply_delta later; reject.
        let bad = ScreenSnapshot {
            cells: vec![Cell::blank()], // 1 cell for a 3x1 grid
            ..snapshot(3, 1, '.', 1)
        };
        assert_eq!(
            st.apply(HostToViewer::Snapshot(bad)),
            AttachEvent::NeedsResync
        );
        assert!(st.grid().is_none(), "a malformed snapshot is not stored");
    }

    #[test]
    fn controller_changed_to_controller_demands_a_resize() {
        let mut st = AttachState::new(80, 24);
        st.apply(HostToViewer::Attached {
            granted_role: Role::Observer,
            reason: None,
            cols: 100,
            rows: 40,
            seq: 1,
        });
        let ev = st.apply(HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            cols: 100,
            rows: 40,
        });
        assert_eq!(
            ev,
            AttachEvent::ControllerChanged {
                role: Role::Controller,
                must_resize: true
            }
        );
        assert_eq!(st.role(), Role::Controller);
    }

    #[test]
    fn exit_marks_read_only_and_carries_the_code() {
        let mut st = AttachState::new(80, 24);
        assert!(!st.is_exited());
        let ev = st.apply(HostToViewer::Exited {
            exit_code: Some(42),
        });
        assert_eq!(
            ev,
            AttachEvent::Exited {
                exit_code: Some(42)
            }
        );
        assert!(st.is_exited());
        assert_eq!(st.exit_code(), Some(Some(42)));
    }

    #[test]
    fn bell_denied_and_warning_are_reported() {
        let mut st = AttachState::new(80, 24);
        assert_eq!(st.apply(HostToViewer::Bell), AttachEvent::Bell);
        assert_eq!(
            st.apply(HostToViewer::Denied {
                reason: DeniedReason::Unauthorized
            }),
            AttachEvent::Denied {
                reason: DeniedReason::Unauthorized
            }
        );
        assert_eq!(
            st.apply(HostToViewer::Warning {
                text: "paste truncated".into()
            }),
            AttachEvent::Warning {
                text: "paste truncated".into()
            }
        );
    }

    #[test]
    fn observer_pan_clamps_at_the_grid_edges() {
        // A 10x10 grid in a 4x4 view → max pan offset is (6,6).
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        assert_eq!(st.pan(), (0, 0));

        // Pan right/down past the edge → clamped to (6,6).
        st.pan_by(100, 100);
        assert_eq!(st.pan(), (6, 6));

        // Pan left/up past the origin → clamped to (0,0).
        st.pan_by(-100, -100);
        assert_eq!(st.pan(), (0, 0));

        // A partial pan lands exactly.
        st.pan_by(3, 2);
        assert_eq!(st.pan(), (3, 2));
    }

    #[test]
    fn a_grid_or_view_shrink_re_clamps_the_pan() {
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        st.pan_by(6, 6); // at the far corner (6,6)
        assert_eq!(st.pan(), (6, 6));

        // A fresh snapshot shrinks the grid to 5x5 → max pan is now (1,1).
        st.apply(HostToViewer::Snapshot(snapshot(5, 5, '.', 2)));
        assert_eq!(st.pan(), (1, 1), "pan re-clamped to the smaller grid");

        // Enlarging the view also re-clamps (view 5x5 over a 5x5 grid → no pan).
        st.set_view_size(5, 5);
        assert_eq!(st.pan(), (0, 0));
    }

    #[test]
    fn a_grid_smaller_than_the_view_pins_pan_to_origin() {
        let mut st = AttachState::new(80, 24);
        st.apply(HostToViewer::Snapshot(snapshot(10, 5, '.', 1)));
        st.pan_by(50, 50);
        assert_eq!(st.pan(), (0, 0), "no pan when the grid fits the view");
    }

    #[test]
    fn a_controller_grant_resets_the_observer_pan() {
        // Observer pans into a large grid, then is promoted to controller → pan resets.
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        st.pan_by(6, 6);
        assert_eq!(st.pan(), (6, 6));
        st.apply(HostToViewer::ControllerChanged {
            you_are_now: Role::Controller,
            cols: 10,
            rows: 10,
        });
        assert_eq!(st.pan(), (0, 0), "a controller sees the whole grid (§6.4)");
    }

    #[test]
    fn an_attached_controller_grant_zeroes_a_nonzero_observer_pan() {
        // An observer pans into a large grid, then a re-Attach grants Controller →
        // the pan resets (exercises the reset via the Attached arm specifically).
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Attached {
            granted_role: Role::Observer,
            reason: None,
            cols: 10,
            rows: 10,
            seq: 0,
        });
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        st.pan_by(6, 6);
        assert_eq!(st.pan(), (6, 6));
        st.apply(HostToViewer::Attached {
            granted_role: Role::Controller,
            reason: None,
            cols: 10,
            rows: 10,
            seq: 2,
        });
        assert_eq!(st.pan(), (0, 0));
    }

    #[test]
    fn pan_by_is_a_no_op_for_a_controller() {
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Attached {
            granted_role: Role::Controller,
            reason: None,
            cols: 10,
            rows: 10,
            seq: 0,
        });
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        st.pan_by(5, 5); // a controller never pans
        assert_eq!(st.pan(), (0, 0));
    }

    #[test]
    fn pan_by_does_not_overflow_on_an_extreme_delta() {
        // A pathological delta must clamp to the edge, not panic (debug) or wrap to 0.
        let mut st = AttachState::new(4, 4);
        st.apply(HostToViewer::Snapshot(snapshot(10, 10, '.', 1)));
        st.pan_by(i32::MAX, i32::MAX);
        assert_eq!(st.pan(), (6, 6), "extreme delta clamps to the far edge");
        st.pan_by(i32::MIN, i32::MIN);
        assert_eq!(st.pan(), (0, 0), "extreme negative delta clamps to origin");
    }
}
