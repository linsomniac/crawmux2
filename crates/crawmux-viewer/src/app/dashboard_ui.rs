//! The pure §6.5 dashboard interaction controller.
//!
//! This owns the dashboard's *local* UI state — the selection cursor, the detail-pane
//! toggle, and the transient metadata-edit / kill-confirm modes — and the keymap that
//! turns a `crossterm` key into a [`UiEffect`] the event loop carries out (an attach,
//! a metadata edit, a kill, a refresh, a quit, …). It holds **no** model and does
//! **no** I/O, so the whole §6.5 keymap is unit-testable without a socket or a
//! terminal: the loop feeds it keys + the current [`RenderRow`]s and performs the
//! [`UiEffect`]s it returns (building the actual `ViewerToCoord` requests via
//! [`DashboardModel`](crate::dashboard::DashboardModel)).
//!
//! Modes are keyed by the target instance [`Key`], not the selection index, so a
//! dashboard re-sort under an open edit/confirm prompt never retargets it.

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use crate::dashboard::{Key, RenderRow};

/// The longest metadata value the edit buffer accepts, in characters — a defensive
/// bound on the local buffer (the Coordinator enforces the authoritative field caps
/// on commit, and the render truncates to the column width). Generous: ordinary
/// names/notes/labels are far shorter.
const EDIT_BUFFER_CAP: usize = 4096;

/// Whether a key carries no command-chord modifier, so it is a "plain" key — a bare
/// single-letter command (`k`/`S`/…) or printable text. `Shift` is allowed (it is
/// already encoded in the glyph case, so `S`/`K` arrive as the uppercase char);
/// `Ctrl`/`Alt`/`Super`/`Meta`/`Hyper` all mark a distinct chord. One predicate
/// shared by the normal-mode keymap, the text-insert path, and the kill-confirm so
/// the three never disagree on what counts as a plain key (e.g. so a destructive
/// `Ctrl+Y` can never confirm a kill, and a `Super+glyph` can never insert as text).
fn is_plain(mods: KeyModifiers) -> bool {
    !mods.intersects(
        KeyModifiers::CONTROL
            | KeyModifiers::ALT
            | KeyModifiers::SUPER
            | KeyModifiers::META
            | KeyModifiers::HYPER,
    )
}

/// Which metadata field an [`UiEffect::Commit`] sets (§6.5 `n`/`d`/`t`/`l`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditField {
    Name,
    Description,
    Note,
    /// The operator manual label — the only non-Claude status affordance (§8.5).
    Label,
}

impl EditField {
    /// The prompt label shown while editing this field.
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            EditField::Name => "name",
            EditField::Description => "description",
            EditField::Note => "note",
            EditField::Label => "label",
        }
    }
}

/// A side effect the event loop must carry out after feeding a key to
/// [`DashboardUi::on_key`]. Pure navigation/mode changes mutate the controller in
/// place and yield **no** effect (the loop re-renders every key); only an action that
/// needs I/O — a socket request, an attach, or a quit — surfaces here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UiEffect {
    /// Attach to the selected session (`Enter` → `steal:false`; `S` → `steal:true`).
    Attach { key: Key, steal: bool },
    /// Quit the viewer (`q`).
    Quit,
    /// Re-query the dashboard (`r`).
    Refresh,
    /// Load the selected row's status history for the detail pane (on opening the
    /// detail pane or moving the selection while it is open).
    LoadHistory { key: Key },
    /// Commit a metadata edit (`Enter` in an edit prompt).
    Commit {
        field: EditField,
        key: Key,
        value: String,
    },
    /// Kill the selected running session (`y` in the kill-confirm prompt).
    Kill { key: Key },
    /// Dismiss the selected EXITED session (`x`).
    Dismiss { key: Key },
}

/// The current input mode — `Normal` navigation, a text-entry `Editing` prompt, or a
/// `KillConfirm` yes/no prompt. The non-normal modes capture their target [`Key`] (and
/// a display `name`) up front so a re-sort cannot retarget them.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Mode {
    Normal,
    Editing {
        field: EditField,
        key: Key,
        buffer: String,
    },
    KillConfirm {
        key: Key,
        name: String,
    },
}

/// The pure dashboard UI controller (§6.5).
#[derive(Debug)]
pub struct DashboardUi {
    /// The selected row index (clamped to the current row count).
    selected: usize,
    /// Whether the detail pane is shown (`Tab`).
    show_detail: bool,
    mode: Mode,
    /// A transient one-line status message (an edit result, a hint) shown when no
    /// prompt is active.
    status: Option<String>,
}

impl Default for DashboardUi {
    fn default() -> Self {
        Self {
            selected: 0,
            show_detail: false,
            mode: Mode::Normal,
            status: None,
        }
    }
}

impl DashboardUi {
    /// A fresh controller (selection at the top, detail pane closed).
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The selected row index, clamped into `[0, row_count)` against the row count
    /// last seen by [`on_key`](Self::on_key) / [`on_rows_changed`](Self::on_rows_changed).
    /// **Caveat:** on an *empty* dashboard this is `0`, which is not a valid index — a
    /// caller must guard the empty case (use [`get`](slice::get), not `rows[..]`).
    #[must_use]
    pub fn selected(&self) -> usize {
        self.selected
    }

    /// Whether the detail pane is shown.
    #[must_use]
    pub fn show_detail(&self) -> bool {
        self.show_detail
    }

    /// The active edit / kill-confirm prompt text, if any (rendered on the status
    /// line, taking precedence over a transient [`status`](Self::status) message).
    #[must_use]
    pub fn prompt(&self) -> Option<String> {
        match &self.mode {
            Mode::Normal => None,
            Mode::Editing { field, buffer, .. } => Some(format!("{}: {}", field.label(), buffer)),
            Mode::KillConfirm { name, .. } => Some(format!("kill \"{name}\"? [y/N]")),
        }
    }

    /// The transient status message, if any (shown when no [`prompt`](Self::prompt)
    /// is active).
    #[must_use]
    pub fn status(&self) -> Option<&str> {
        self.status.as_deref()
    }

    /// Set the transient status line (e.g. an edit `Ack` result the loop surfaces).
    pub fn set_status(&mut self, msg: impl Into<String>) {
        self.status = Some(msg.into());
    }

    /// Clear the transient status line.
    pub fn clear_status(&mut self) {
        self.status = None;
    }

    /// Re-clamp the selection after the row set changed (a row added/removed/re-sorted)
    /// so it never indexes past the end. Modes are left intact (they target a captured
    /// [`Key`], not the index), so an edit/confirm prompt survives a re-sort.
    pub fn on_rows_changed(&mut self, row_count: usize) {
        self.clamp_selection(row_count);
    }

    /// Feed one `crossterm` key and return the [`UiEffect`] the loop must perform (or
    /// `None` for a purely-local navigation/mode change). `rows` is the current
    /// (already §8.4-sorted) row set — the controller reads the selected row from it.
    ///
    /// Key releases (which the kitty keyboard protocol surfaces) are ignored, so a
    /// press+release pair never double-acts.
    pub fn on_key(&mut self, ev: KeyEvent, rows: &[RenderRow]) -> Option<UiEffect> {
        // Re-clamp first (the row set may have shrunk since the last call) so
        // `selected()` is valid for `rows` even when this event is a no-op release.
        self.clamp_selection(rows.len());
        if matches!(ev.kind, KeyEventKind::Release) {
            return None;
        }
        match self.mode {
            Mode::Normal => self.on_key_normal(ev, rows),
            Mode::Editing { .. } => self.on_key_editing(ev),
            Mode::KillConfirm { .. } => self.on_key_kill_confirm(ev),
        }
    }

    // ---- normal-mode keymap (§6.5) -----------------------------------------

    fn on_key_normal(&mut self, ev: KeyEvent, rows: &[RenderRow]) -> Option<UiEffect> {
        // A single-letter command must not fire under a command-chord modifier
        // (Ctrl/Alt/Super/Meta/Hyper); Shift is allowed (the glyph is already cased).
        let plain = is_plain(ev.modifiers);
        match ev.code {
            KeyCode::Up => self.move_selection(rows, -1),
            KeyCode::Down => self.move_selection(rows, 1),
            KeyCode::Char('k') if plain => self.move_selection(rows, -1),
            KeyCode::Char('j') if plain => self.move_selection(rows, 1),
            KeyCode::Enter => self
                .selected_key(rows)
                .map(|key| UiEffect::Attach { key, steal: false }),
            KeyCode::Char('S') if plain => self
                .selected_key(rows)
                .map(|key| UiEffect::Attach { key, steal: true }),
            KeyCode::Char('n') if plain => self.begin_edit(EditField::Name, rows),
            KeyCode::Char('d') if plain => self.begin_edit(EditField::Description, rows),
            KeyCode::Char('t') if plain => self.begin_edit(EditField::Note, rows),
            KeyCode::Char('l') if plain => self.begin_edit(EditField::Label, rows),
            KeyCode::Char('K') if plain => self.begin_kill(rows),
            KeyCode::Char('x') if plain => self.dismiss(rows),
            KeyCode::Tab => self.toggle_detail(rows),
            KeyCode::Char('r') if plain => {
                self.set_status("refreshing…");
                Some(UiEffect::Refresh)
            }
            KeyCode::Char('q') if plain => Some(UiEffect::Quit),
            KeyCode::Esc => {
                self.status = None;
                None
            }
            _ => None,
        }
    }

    /// Move the selection by `delta` (clamped), and — if the detail pane is open —
    /// load the newly-selected row's history.
    fn move_selection(&mut self, rows: &[RenderRow], delta: i32) -> Option<UiEffect> {
        let len = rows.len();
        if len == 0 {
            return None;
        }
        let max = len - 1;
        let next = (self.selected as i64 + i64::from(delta)).clamp(0, max as i64) as usize;
        self.selected = next;
        if self.show_detail {
            self.selected_key(rows)
                .map(|key| UiEffect::LoadHistory { key })
        } else {
            None
        }
    }

    fn begin_edit(&mut self, field: EditField, rows: &[RenderRow]) -> Option<UiEffect> {
        let row = rows.get(self.selected)?;
        let key = (row.host_id, row.instance_id.clone());
        // Pre-seed the buffer with the field's current (already-§13-sanitized) value so
        // the operator edits rather than retypes. Re-sending an already-sanitized value
        // is safe — the §13 boundary is the viewer's own render-time `RenderRow::project`
        // (the type-enforced `Sanitized`), which re-sanitizes idempotently on display
        // (the Coordinator stores operator text verbatim, it does not sanitize).
        let buffer = match field {
            EditField::Name => row.name.as_str().to_string(),
            EditField::Description => row.description.as_str().to_string(),
            EditField::Note => row
                .note
                .as_ref()
                .map(|n| n.as_str())
                .unwrap_or("")
                .to_string(),
            EditField::Label => row
                .manual_label
                .as_ref()
                .map(|l| l.as_str())
                .unwrap_or("")
                .to_string(),
        };
        self.status = None;
        self.mode = Mode::Editing { field, key, buffer };
        None
    }

    fn begin_kill(&mut self, rows: &[RenderRow]) -> Option<UiEffect> {
        let row = rows.get(self.selected)?;
        if row.status == crawmux_core::status::Status::Exited {
            self.set_status("already exited — press x to dismiss");
            return None;
        }
        self.mode = Mode::KillConfirm {
            key: (row.host_id, row.instance_id.clone()),
            name: display_name(row),
        };
        None
    }

    fn dismiss(&mut self, rows: &[RenderRow]) -> Option<UiEffect> {
        let row = rows.get(self.selected)?;
        if row.status != crawmux_core::status::Status::Exited {
            self.set_status("only an exited session can be dismissed");
            return None;
        }
        Some(UiEffect::Dismiss {
            key: (row.host_id, row.instance_id.clone()),
        })
    }

    fn toggle_detail(&mut self, rows: &[RenderRow]) -> Option<UiEffect> {
        self.show_detail = !self.show_detail;
        if self.show_detail {
            self.selected_key(rows)
                .map(|key| UiEffect::LoadHistory { key })
        } else {
            None
        }
    }

    // ---- editing-mode keymap -----------------------------------------------

    fn on_key_editing(&mut self, ev: KeyEvent) -> Option<UiEffect> {
        match ev.code {
            KeyCode::Enter => {
                if let Mode::Editing { field, key, buffer } =
                    std::mem::replace(&mut self.mode, Mode::Normal)
                {
                    return Some(UiEffect::Commit {
                        field,
                        key,
                        value: buffer,
                    });
                }
                None
            }
            KeyCode::Esc => {
                self.mode = Mode::Normal;
                self.set_status("edit cancelled");
                None
            }
            KeyCode::Backspace => {
                if let Mode::Editing { buffer, .. } = &mut self.mode {
                    buffer.pop();
                }
                None
            }
            KeyCode::Char(c) => {
                // A chord-modified char is not text — ignore it (so e.g. Ctrl-c does
                // not insert a literal 'c', and a Super+glyph is not captured either).
                // Same predicate the normal-mode keymap uses, so the two never diverge.
                if !is_plain(ev.modifiers) {
                    return None;
                }
                if let Mode::Editing { buffer, .. } = &mut self.mode {
                    if buffer.chars().count() < EDIT_BUFFER_CAP {
                        buffer.push(c);
                    }
                }
                None
            }
            _ => None,
        }
    }

    // ---- kill-confirm-mode keymap ------------------------------------------

    fn on_key_kill_confirm(&mut self, ev: KeyEvent) -> Option<UiEffect> {
        match ev.code {
            // A *plain* y/Y confirms. A modified `Ctrl+Y`/`Alt+Y`/`Super+Y` is a chord,
            // NOT a confirmation — it must never fire this destructive action, so it
            // falls through to the cancel arm (`is_plain` matches the rest of the keymap).
            KeyCode::Char('y') | KeyCode::Char('Y') if is_plain(ev.modifiers) => {
                if let Mode::KillConfirm { key, .. } =
                    std::mem::replace(&mut self.mode, Mode::Normal)
                {
                    self.set_status("kill requested");
                    return Some(UiEffect::Kill { key });
                }
                None
            }
            // Any other key (incl. `n`/`Esc`/a modified `y`) cancels (the prompt is "[y/N]").
            _ => {
                self.mode = Mode::Normal;
                self.set_status("kill cancelled");
                None
            }
        }
    }

    // ---- helpers -----------------------------------------------------------

    fn selected_key(&self, rows: &[RenderRow]) -> Option<Key> {
        rows.get(self.selected)
            .map(|r| (r.host_id, r.instance_id.clone()))
    }

    fn clamp_selection(&mut self, len: usize) {
        if len == 0 {
            self.selected = 0;
        } else if self.selected >= len {
            self.selected = len - 1;
        }
    }
}

/// A row's display name for a prompt — the operator name, or the instance id when no
/// (visible) name is set.
fn display_name(row: &RenderRow) -> String {
    if row.name.is_blank() {
        row.instance_id.as_str().to_string()
    } else {
        row.name.as_str().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::{Liveness, Status};
    use crawmux_core::wire::viewer_coord::InstanceInfo;
    use crawmux_core::wire::{AttachEndpoint, HostId};

    fn hid() -> HostId {
        HostId::parse("00000000-0000-0000-0000-000000000000").unwrap()
    }

    fn info(id: &str, name: &str, status: Status) -> InstanceInfo {
        InstanceInfo {
            host_id: hid(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).unwrap(),
            name: name.into(),
            description: "the desc".into(),
            note: Some("the note".into()),
            manual_label: Some("the label".into()),
            program: "claude".into(),
            cwd: "/p".into(),
            status,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1,
            started_at: 1,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/i.sock".into()),
        }
    }

    /// Build the sorted rows the loop would render. Statuses are chosen so the §8.4
    /// rank matches the construction order (caller relies on a known order).
    fn rows(items: &[(&str, &str, Status)]) -> Vec<RenderRow> {
        let infos: Vec<InstanceInfo> = items
            .iter()
            .map(|(id, name, st)| info(id, name, *st))
            .collect();
        crate::dashboard::project_rows(infos.iter(), None)
    }

    fn press(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }
    fn ch(c: char) -> KeyEvent {
        // A shifted uppercase letter carries SHIFT (as crossterm reports it).
        let mods = if c.is_ascii_uppercase() {
            KeyModifiers::SHIFT
        } else {
            KeyModifiers::NONE
        };
        KeyEvent::new(KeyCode::Char(c), mods)
    }

    fn key_of(id: &str) -> Key {
        (hid(), InstanceId::parse(id).unwrap())
    }

    // All three rows are IDLE so the §8.4 order is the deterministic id tiebreak
    // (AAAA < BBBB < CCCC), making selection-by-index predictable.
    fn three() -> Vec<RenderRow> {
        rows(&[
            ("AAAAAAAA", "alpha", Status::Idle),
            ("BBBBBBBB", "bravo", Status::Idle),
            ("CCCCCCCC", "carol", Status::Idle),
        ])
    }

    #[test]
    fn j_k_and_arrows_move_the_selection_clamped() {
        let r = three();
        let mut ui = DashboardUi::new();
        assert_eq!(ui.selected(), 0);
        assert!(ui.on_key(ch('j'), &r).is_none());
        assert_eq!(ui.selected(), 1);
        assert!(ui.on_key(press(KeyCode::Down), &r).is_none());
        assert_eq!(ui.selected(), 2);
        // Clamped at the bottom.
        ui.on_key(ch('j'), &r);
        assert_eq!(ui.selected(), 2);
        // Back up with k / Up.
        ui.on_key(ch('k'), &r);
        ui.on_key(press(KeyCode::Up), &r);
        assert_eq!(ui.selected(), 0);
        // Clamped at the top.
        ui.on_key(ch('k'), &r);
        assert_eq!(ui.selected(), 0);
    }

    #[test]
    fn enter_attaches_without_steal_and_s_attaches_with_steal() {
        let r = three();
        let mut ui = DashboardUi::new();
        ui.on_key(ch('j'), &r); // select BBBB
        assert_eq!(
            ui.on_key(press(KeyCode::Enter), &r),
            Some(UiEffect::Attach {
                key: key_of("BBBBBBBB"),
                steal: false
            })
        );
        assert_eq!(
            ui.on_key(ch('S'), &r),
            Some(UiEffect::Attach {
                key: key_of("BBBBBBBB"),
                steal: true
            })
        );
    }

    #[test]
    fn refresh_and_quit_surface_their_effects() {
        let r = three();
        let mut ui = DashboardUi::new();
        assert_eq!(ui.on_key(ch('r'), &r), Some(UiEffect::Refresh));
        assert_eq!(ui.on_key(ch('q'), &r), Some(UiEffect::Quit));
    }

    #[test]
    fn tab_toggles_detail_and_loads_history_for_the_selection() {
        let r = three();
        let mut ui = DashboardUi::new();
        assert!(!ui.show_detail());
        // Opening the pane loads the selected row's history.
        assert_eq!(
            ui.on_key(press(KeyCode::Tab), &r),
            Some(UiEffect::LoadHistory {
                key: key_of("AAAAAAAA")
            })
        );
        assert!(ui.show_detail());
        // Moving with the pane open reloads history for the new selection.
        assert_eq!(
            ui.on_key(ch('j'), &r),
            Some(UiEffect::LoadHistory {
                key: key_of("BBBBBBBB")
            })
        );
        // Closing the pane loads nothing.
        assert_eq!(ui.on_key(press(KeyCode::Tab), &r), None);
        assert!(!ui.show_detail());
        // Moving with the pane closed loads nothing.
        assert_eq!(ui.on_key(ch('k'), &r), None);
    }

    #[test]
    fn editing_pre_seeds_the_current_value_appends_backspaces_and_commits() {
        let r = three(); // selection 0 = AAAA "alpha"
        let mut ui = DashboardUi::new();
        assert!(ui.on_key(ch('n'), &r).is_none(), "n enters name edit");
        // Pre-seeded with the current name.
        assert_eq!(ui.prompt().as_deref(), Some("name: alpha"));
        // Backspace removes a char; typing appends.
        ui.on_key(press(KeyCode::Backspace), &r); // alph
        for c in "30".chars() {
            ui.on_key(ch(c), &r);
        }
        assert_eq!(ui.prompt().as_deref(), Some("name: alph30"));
        assert_eq!(
            ui.on_key(press(KeyCode::Enter), &r),
            Some(UiEffect::Commit {
                field: EditField::Name,
                key: key_of("AAAAAAAA"),
                value: "alph30".into()
            })
        );
        // Back to normal mode (no prompt).
        assert!(ui.prompt().is_none());
    }

    #[test]
    fn each_edit_field_pre_seeds_its_own_value() {
        let r = three();
        // The prompt label is derived from the field, so it pins the `key → field`
        // mapping (`d` → description, …).
        for (k, seeded) in [
            ('n', "name: alpha"),
            ('d', "description: the desc"),
            ('t', "note: the note"),
            ('l', "label: the label"),
        ] {
            let mut ui = DashboardUi::new();
            ui.on_key(ch(k), &r);
            assert_eq!(ui.prompt().as_deref(), Some(seeded), "field {k}");
            // Esc cancels without an effect.
            assert!(ui.on_key(press(KeyCode::Esc), &r).is_none());
            assert!(ui.prompt().is_none());
        }
    }

    #[test]
    fn an_empty_field_pre_seeds_empty() {
        // A row whose note/label are unset → the edit buffer starts empty.
        let r = rows(&[("AAAAAAAA", "alpha", Status::Idle)]);
        // Strip the note/label by re-projecting an info without them.
        let mut bare = info("AAAAAAAA", "alpha", Status::Idle);
        bare.note = None;
        bare.manual_label = None;
        let r = vec![RenderRow::project(&bare, false), r[0].clone()];
        let mut ui = DashboardUi::new();
        ui.on_key(ch('t'), &r);
        assert_eq!(ui.prompt().as_deref(), Some("note: "));
    }

    #[test]
    fn ctrl_modified_chars_do_not_insert_in_edit_mode() {
        let r = three();
        let mut ui = DashboardUi::new();
        ui.on_key(ch('n'), &r); // edit name, buffer "alpha"
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        ui.on_key(ctrl_c, &r);
        assert_eq!(
            ui.prompt().as_deref(),
            Some("name: alpha"),
            "Ctrl-c ignored"
        );
    }

    #[test]
    fn kill_requires_confirmation_and_targets_a_running_row() {
        let r = three(); // all IDLE (running)
        let mut ui = DashboardUi::new();
        ui.on_key(ch('j'), &r); // select BBBB
        assert!(ui.on_key(ch('K'), &r).is_none(), "K opens the confirm");
        assert_eq!(ui.prompt().as_deref(), Some("kill \"bravo\"? [y/N]"));
        // `n` cancels.
        assert!(ui.on_key(ch('n'), &r).is_none());
        assert!(ui.prompt().is_none());
        assert_eq!(ui.status(), Some("kill cancelled"));
        // Re-open and confirm with `y`.
        ui.on_key(ch('K'), &r);
        assert_eq!(
            ui.on_key(ch('y'), &r),
            Some(UiEffect::Kill {
                key: key_of("BBBBBBBB")
            })
        );
    }

    #[test]
    fn a_modified_y_does_not_confirm_a_kill() {
        // A destructive confirm must require a PLAIN y/Y — Ctrl+Y / Super+Y is a chord,
        // not a confirmation, so it cancels rather than killing.
        for mods in [
            KeyModifiers::CONTROL,
            KeyModifiers::ALT,
            KeyModifiers::SUPER,
            KeyModifiers::META,
        ] {
            let r = three();
            let mut ui = DashboardUi::new();
            ui.on_key(ch('K'), &r); // open the confirm
            assert!(
                ui.on_key(KeyEvent::new(KeyCode::Char('y'), mods), &r)
                    .is_none(),
                "modified y must not kill ({mods:?})"
            );
            assert!(ui.prompt().is_none(), "the confirm closed (cancelled)");
            assert_eq!(ui.status(), Some("kill cancelled"));
        }
    }

    #[test]
    fn a_super_modified_char_does_not_insert_in_edit_mode() {
        // The text-insert guard matches the normal-mode keymap: Super/Meta/Hyper-modified
        // printables are chords, not text (a regression of the earlier Ctrl/Alt-only guard).
        let r = three();
        let mut ui = DashboardUi::new();
        ui.on_key(ch('n'), &r); // edit name, buffer "alpha"
        ui.on_key(KeyEvent::new(KeyCode::Char('z'), KeyModifiers::SUPER), &r);
        assert_eq!(
            ui.prompt().as_deref(),
            Some("name: alpha"),
            "Super-z ignored"
        );
    }

    #[test]
    fn kill_on_an_exited_row_is_refused_with_a_hint() {
        let r = rows(&[("AAAAAAAA", "alpha", Status::Exited)]);
        let mut ui = DashboardUi::new();
        assert!(ui.on_key(ch('K'), &r).is_none());
        assert!(ui.prompt().is_none(), "no confirm for an exited row");
        assert_eq!(ui.status(), Some("already exited — press x to dismiss"));
    }

    #[test]
    fn dismiss_targets_only_an_exited_row() {
        // Running → refused with a hint.
        let running = three();
        let mut ui = DashboardUi::new();
        assert!(ui.on_key(ch('x'), &running).is_none());
        assert_eq!(ui.status(), Some("only an exited session can be dismissed"));
        // Exited → Dismiss effect.
        let exited = rows(&[("AAAAAAAA", "alpha", Status::Exited)]);
        let mut ui = DashboardUi::new();
        assert_eq!(
            ui.on_key(ch('x'), &exited),
            Some(UiEffect::Dismiss {
                key: key_of("AAAAAAAA")
            })
        );
    }

    #[test]
    fn an_open_prompt_keeps_its_target_across_a_re_sort() {
        // Open a name-edit on BBBB, then the rows re-sort so a different row is at the
        // old index; the commit still targets BBBB (the captured key), not the index.
        let r = three();
        let mut ui = DashboardUi::new();
        ui.on_key(ch('j'), &r); // select BBBB (index 1)
        ui.on_key(ch('n'), &r); // edit BBBB's name
                                // A re-sort: BBBB is now last; index 1 is a different row.
        let resorted = rows(&[
            ("BBBBBBBB", "bravo", Status::Idle),
            ("CCCCCCCC", "carol", Status::Idle),
            ("AAAAAAAA", "alpha", Status::Idle),
        ]);
        ui.on_rows_changed(resorted.len());
        // Commit — still BBBB despite the index now pointing elsewhere.
        match ui.on_key(press(KeyCode::Enter), &resorted) {
            Some(UiEffect::Commit { key, .. }) => assert_eq!(key, key_of("BBBBBBBB")),
            other => panic!("expected a Commit targeting BBBB, got {other:?}"),
        }
    }

    #[test]
    fn selection_is_re_clamped_when_rows_shrink() {
        let r = three();
        let mut ui = DashboardUi::new();
        ui.on_key(ch('j'), &r);
        ui.on_key(ch('j'), &r); // selected = 2
        assert_eq!(ui.selected(), 2);
        // The list shrinks to one row.
        ui.on_rows_changed(1);
        assert_eq!(ui.selected(), 0);
        // And to empty.
        ui.on_rows_changed(0);
        assert_eq!(ui.selected(), 0);
    }

    #[test]
    fn key_releases_are_ignored() {
        let r = three();
        let mut ui = DashboardUi::new();
        let release = KeyEvent::new_with_kind(
            KeyCode::Char('j'),
            KeyModifiers::NONE,
            KeyEventKind::Release,
        );
        assert!(ui.on_key(release, &r).is_none());
        assert_eq!(ui.selected(), 0, "a release must not move the selection");

        // A release still re-clamps the selection against a shrunk row set (the clamp
        // runs before the release early-return), so `selected()` stays in range.
        ui.on_key(ch('j'), &r);
        ui.on_key(ch('j'), &r); // selected = 2
        let shrunk = rows(&[("AAAAAAAA", "alpha", Status::Idle)]);
        let release2 = KeyEvent::new_with_kind(
            KeyCode::Char('j'),
            KeyModifiers::NONE,
            KeyEventKind::Release,
        );
        assert!(ui.on_key(release2, &shrunk).is_none());
        assert_eq!(ui.selected(), 0, "release re-clamps to the shrunk row set");
    }

    #[test]
    fn actions_on_an_empty_dashboard_are_inert() {
        let empty: Vec<RenderRow> = Vec::new();
        let mut ui = DashboardUi::new();
        assert_eq!(ui.on_key(press(KeyCode::Enter), &empty), None);
        assert_eq!(ui.on_key(ch('S'), &empty), None);
        assert_eq!(ui.on_key(ch('n'), &empty), None);
        assert_eq!(ui.on_key(ch('K'), &empty), None);
        assert_eq!(ui.on_key(ch('x'), &empty), None);
        // Quit/refresh still work.
        assert_eq!(ui.on_key(ch('q'), &empty), Some(UiEffect::Quit));
    }
}
