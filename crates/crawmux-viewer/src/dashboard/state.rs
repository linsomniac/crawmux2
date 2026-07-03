//! The DashboardClient's pure state model (spec §6.2, §9.2): the in-memory dashboard
//! the Coordinator stream drives, plus the operator-edit bookkeeping. No I/O — the
//! socket transport feeds [`DashboardModel::apply`] inbound frames and writes the
//! [`ViewerToCoord`] requests the builder methods return, and the `ratatui` layer
//! renders [`DashboardModel::rows`]. Keeping it pure makes the whole
//! Subscribe→render→edit→`Ack` cycle unit-testable without a socket.

use std::collections::{BTreeMap, HashMap};

use crawmux_core::ids::InstanceId;
use crawmux_core::wire::viewer_coord::{CoordToViewer, HistoryEvent, ViewerToCoord};
use crawmux_core::wire::{HostId, ReqId};

use super::model::{project_rows, RenderRow};

/// The dashboard's per-instance key (§9.2): a `(host_id, instance_id)` pair.
pub type Key = (HostId, InstanceId);

/// Which mutating edit a [`ReqId`] is tracking, so the app can report the right
/// success/failure when the `Ack` arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditKind {
    Name,
    Description,
    Note,
    ManualLabel,
    Kill,
    Dismiss,
}

/// A mutating request the viewer issued, awaiting its `Ack` (correlated by `ReqId`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEdit {
    pub key: Key,
    pub kind: EditKind,
}

/// What applying one [`CoordToViewer`] frame means for the app — so the UI can
/// re-render, surface an edit result, or fill the detail pane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// The dashboard rows changed (the app should re-render).
    RowsChanged,
    /// A mutating request was acknowledged. `edit` is the tracked request (or
    /// `None` if the `req_id` was unknown — a stray/duplicate `Ack`).
    EditAck {
        req_id: ReqId,
        edit: Option<PendingEdit>,
        ok: bool,
        message: Option<String>,
    },
    /// Status history arrived for the detail pane.
    History { key: Key, events: Vec<HistoryEvent> },
    /// A message with no dashboard effect — e.g. a stray `Diag` (the `crawmux
    /// diag` response is CLI-only, never delivered to a dashboard subscriber).
    Ignored,
}

/// The pure dashboard state: the instance map, the viewer-controlled-session key
/// (for §8.4 self de-emphasis), and the outstanding-edit table.
#[derive(Debug, Default)]
pub struct DashboardModel {
    instances: BTreeMap<Key, crawmux_core::wire::viewer_coord::InstanceInfo>,
    self_key: Option<Key>,
    pending: HashMap<ReqId, PendingEdit>,
    next_req: u64,
}

impl DashboardModel {
    /// A fresh model. `self_key` marks the session this viewer controls (de-emphasized
    /// in the ranking), or `None` when it controls nothing.
    #[must_use]
    pub fn new(self_key: Option<Key>) -> Self {
        Self {
            self_key,
            ..Self::default()
        }
    }

    /// Update which session this viewer controls (e.g. after an attach/detach), so
    /// the §8.4 self de-emphasis tracks reality.
    pub fn set_self_key(&mut self, key: Option<Key>) {
        self.self_key = key;
    }

    /// Apply one inbound Coordinator frame, mutating the model and reporting the
    /// effect the app should react to.
    pub fn apply(&mut self, msg: CoordToViewer) -> Applied {
        match msg {
            CoordToViewer::Dashboard { instances } => {
                self.instances = instances
                    .into_iter()
                    .map(|i| ((i.host_id, i.instance_id.clone()), i))
                    .collect();
                Applied::RowsChanged
            }
            CoordToViewer::InstanceAdded { info } | CoordToViewer::InstanceUpdated { info } => {
                self.instances
                    .insert((info.host_id, info.instance_id.clone()), info);
                Applied::RowsChanged
            }
            CoordToViewer::InstanceRemoved {
                host_id,
                instance_id,
            } => {
                self.instances.remove(&(host_id, instance_id));
                Applied::RowsChanged
            }
            CoordToViewer::Ack {
                req_id,
                ok,
                message,
            } => {
                let edit = self.pending.remove(&req_id);
                Applied::EditAck {
                    req_id,
                    edit,
                    ok,
                    message,
                }
            }
            CoordToViewer::History {
                host_id,
                instance_id,
                events,
            } => Applied::History {
                key: (host_id, instance_id),
                events,
            },
            // `crawmux diag` is answered on its own one-shot connection; a
            // dashboard subscriber never receives it. Ignore defensively.
            CoordToViewer::Diag { .. } => Applied::Ignored,
        }
    }

    /// The current dashboard rows, sanitized + sorted by the §8.4 ranking.
    #[must_use]
    pub fn rows(&self) -> Vec<RenderRow> {
        project_rows(self.instances.values(), self.self_key.as_ref())
    }

    /// The raw [`InstanceInfo`](crawmux_core::wire::viewer_coord::InstanceInfo) for a
    /// key, if present (e.g. for a kill-confirm prompt needing program/cwd).
    #[must_use]
    pub fn get(&self, key: &Key) -> Option<&crawmux_core::wire::viewer_coord::InstanceInfo> {
        self.instances.get(key)
    }

    /// Number of instances currently known.
    #[must_use]
    pub fn len(&self) -> usize {
        self.instances.len()
    }

    /// Whether the dashboard is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.instances.is_empty()
    }

    /// Whether an edit is still awaiting its `Ack` (e.g. to debounce a re-issue).
    #[must_use]
    pub fn has_pending(&self, req_id: ReqId) -> bool {
        self.pending.contains_key(&req_id)
    }

    /// Drop all outstanding edits awaiting an `Ack`. The event loop calls this on a
    /// Coordinator (re)connect: a fresh/restarted Coordinator has no memory of prior
    /// `req_id`s, so their `Ack`s will never come and the entries would otherwise
    /// linger for the session. (Monotonic ids mean a cleared id is never reissued, so
    /// a late stray `Ack` simply reports `edit: None`.)
    pub fn clear_pending(&mut self) {
        self.pending.clear();
    }

    fn next_req_id(&mut self) -> ReqId {
        let id = ReqId(self.next_req);
        // Monotonic (never wrapping): a wrap would reuse an id and clobber a still-
        // pending edit. The `u64` space is unbounded in practice (one id per operator
        // edit), so exhaustion is a loud unreachable panic, not silent reuse.
        self.next_req = self
            .next_req
            .checked_add(1)
            .expect("viewer request-id space exhausted");
        id
    }

    fn track(&mut self, key: &Key, kind: EditKind) -> ReqId {
        let req_id = self.next_req_id();
        self.pending.insert(
            req_id,
            PendingEdit {
                key: key.clone(),
                kind,
            },
        );
        req_id
    }

    /// Build a `SetName` request (registering it for `Ack` correlation).
    #[must_use]
    pub fn set_name(&mut self, key: &Key, name: String) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::Name);
        ViewerToCoord::SetName {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
            name,
        }
    }

    /// Build a `SetDescription` request.
    #[must_use]
    pub fn set_description(&mut self, key: &Key, description: String) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::Description);
        ViewerToCoord::SetDescription {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
            description,
        }
    }

    /// Build a `SetNote` request.
    #[must_use]
    pub fn set_note(&mut self, key: &Key, note: String) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::Note);
        ViewerToCoord::SetNote {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
            note,
        }
    }

    /// Build a `SetManualLabel` request (the only non-Claude status affordance, §8.5).
    #[must_use]
    pub fn set_manual_label(&mut self, key: &Key, label: String) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::ManualLabel);
        ViewerToCoord::SetManualLabel {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
            label,
        }
    }

    /// Build a `Kill` request (running → `Terminate`; re-issue with `force` to escalate).
    #[must_use]
    pub fn kill(&mut self, key: &Key, force: bool) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::Kill);
        ViewerToCoord::Kill {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
            force,
        }
    }

    /// Build a `Dismiss` request (EXITED → `FinalizeExited`).
    #[must_use]
    pub fn dismiss(&mut self, key: &Key) -> ViewerToCoord {
        let req_id = self.track(key, EditKind::Dismiss);
        ViewerToCoord::Dismiss {
            req_id,
            host_id: key.0,
            instance_id: key.1.clone(),
        }
    }

    /// Build a `GetHistory` request for the detail pane. Not a mutating request, so
    /// it carries no `req_id` and is answered with `History` (§9.2).
    #[must_use]
    pub fn get_history(&self, key: &Key, limit: Option<u32>) -> ViewerToCoord {
        ViewerToCoord::GetHistory {
            host_id: key.0,
            instance_id: key.1.clone(),
            limit,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::status::{Liveness, Status};
    use crawmux_core::wire::viewer_coord::InstanceInfo;
    use crawmux_core::wire::AttachEndpoint;

    fn hid() -> HostId {
        HostId::parse("00000000-0000-0000-0000-000000000000").unwrap()
    }

    fn key(id: &str) -> Key {
        (hid(), InstanceId::parse(id).unwrap())
    }

    fn info(id: &str, status: Status) -> InstanceInfo {
        InstanceInfo {
            host_id: hid(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).unwrap(),
            name: "build".into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "claude".into(),
            cwd: "/p".into(),
            status,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1_000,
            started_at: 1_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/i.sock".into()),
        }
    }

    #[test]
    fn dashboard_snapshot_then_deltas_track_the_instance_set() {
        let mut m = DashboardModel::new(None);
        m.apply(CoordToViewer::Dashboard {
            instances: vec![
                info("AAAAAAAA", Status::Working),
                info("BBBBBBBB", Status::Idle),
            ],
        });
        assert_eq!(m.len(), 2);
        // The §8.4 ranking puts IDLE (tier 3) above WORKING (tier 9).
        let rows = m.rows();
        assert_eq!(rows[0].instance_id.as_str(), "BBBBBBBB");
        assert_eq!(rows[1].instance_id.as_str(), "AAAAAAAA");

        // An add appears; an update can reorder.
        m.apply(CoordToViewer::InstanceAdded {
            info: info("CCCCCCCC", Status::WaitingInput),
        });
        assert_eq!(
            m.rows()[0].instance_id.as_str(),
            "CCCCCCCC",
            "WAITING_INPUT first"
        );

        m.apply(CoordToViewer::InstanceUpdated {
            info: info("AAAAAAAA", Status::WaitingInput),
        });
        // A now WAITING too; ties break by id, so C (added) vs A — both tier 1, same
        // activity → ordered by instance_id (A < C).
        let rows = m.rows();
        assert_eq!(rows[0].instance_id.as_str(), "AAAAAAAA");
        assert_eq!(rows[1].instance_id.as_str(), "CCCCCCCC");

        // Remove drops it.
        m.apply(CoordToViewer::InstanceRemoved {
            host_id: hid(),
            instance_id: InstanceId::parse("BBBBBBBB").unwrap(),
        });
        assert_eq!(m.len(), 2);
        assert!(m.get(&key("BBBBBBBB")).is_none());
    }

    #[test]
    fn an_edit_is_tracked_and_resolved_by_its_ack() {
        let mut m = DashboardModel::new(None);
        let k = key("AAAAAAAA");
        let req = match m.set_name(&k, "renamed".into()) {
            ViewerToCoord::SetName { req_id, name, .. } => {
                assert_eq!(name, "renamed");
                req_id
            }
            other => panic!("expected SetName, got {other:?}"),
        };
        assert!(m.has_pending(req));

        let applied = m.apply(CoordToViewer::Ack {
            req_id: req,
            ok: true,
            message: None,
        });
        assert_eq!(
            applied,
            Applied::EditAck {
                req_id: req,
                edit: Some(PendingEdit {
                    key: k,
                    kind: EditKind::Name
                }),
                ok: true,
                message: None,
            }
        );
        assert!(!m.has_pending(req), "the pending edit is cleared on Ack");
    }

    #[test]
    fn distinct_edits_get_distinct_req_ids() {
        let mut m = DashboardModel::new(None);
        let k = key("AAAAAAAA");
        let reqs = [
            (m.set_name(&k, "n".into()), EditKind::Name),
            (m.set_description(&k, "d".into()), EditKind::Description),
            (m.set_note(&k, "t".into()), EditKind::Note),
            (m.set_manual_label(&k, "l".into()), EditKind::ManualLabel),
            (m.kill(&k, false), EditKind::Kill),
            (m.dismiss(&k), EditKind::Dismiss),
        ];
        // req_ids are allocated monotonically from 0 (a fresh model).
        for (i, (req, _)) in reqs.iter().enumerate() {
            assert_eq!(req_id_of(req).0, i as u64, "req_id sequence");
        }
        // Each edit is tracked under its own kind and resolved by its own Ack.
        for (req, kind) in reqs {
            let req_id = req_id_of(&req);
            let applied = m.apply(CoordToViewer::Ack {
                req_id,
                ok: true,
                message: None,
            });
            match applied {
                Applied::EditAck {
                    req_id: acked,
                    edit: Some(edit),
                    ..
                } => {
                    assert_eq!(acked, req_id, "Ack correlated to the wrong req_id");
                    assert_eq!(edit.kind, kind, "wrong kind tracked for {req_id:?}");
                    assert_eq!(edit.key, k, "wrong key tracked for {req_id:?}");
                }
                other => panic!("expected EditAck with a tracked edit, got {other:?}"),
            }
        }
    }

    #[test]
    fn clear_pending_drops_outstanding_edits() {
        let mut m = DashboardModel::new(None);
        let k = key("AAAAAAAA");
        let req = req_id_of(&m.set_name(&k, "n".into()));
        assert!(m.has_pending(req));
        m.clear_pending();
        assert!(!m.has_pending(req));
        // clear_pending touches only the pending table, NOT the id counter — a new
        // edit gets a fresh, strictly-greater id (never reusing the cleared one).
        let next = req_id_of(&m.set_name(&k, "n2".into()));
        assert!(next.0 > req.0, "ids stay monotonic across clear_pending");
        // A late stray Ack after clearing reports no edit (the id is never reissued).
        assert_eq!(
            m.apply(CoordToViewer::Ack {
                req_id: req,
                ok: true,
                message: None,
            }),
            Applied::EditAck {
                req_id: req,
                edit: None,
                ok: true,
                message: None,
            }
        );
    }

    fn req_id_of(v: &ViewerToCoord) -> ReqId {
        match v {
            ViewerToCoord::SetName { req_id, .. }
            | ViewerToCoord::SetDescription { req_id, .. }
            | ViewerToCoord::SetNote { req_id, .. }
            | ViewerToCoord::SetManualLabel { req_id, .. }
            | ViewerToCoord::Kill { req_id, .. }
            | ViewerToCoord::Dismiss { req_id, .. } => *req_id,
            other => panic!("not a mutating request: {other:?}"),
        }
    }

    #[test]
    fn an_ack_for_an_unknown_req_id_reports_no_edit() {
        let mut m = DashboardModel::new(None);
        let applied = m.apply(CoordToViewer::Ack {
            req_id: ReqId(999),
            ok: false,
            message: Some("nope".into()),
        });
        assert_eq!(
            applied,
            Applied::EditAck {
                req_id: ReqId(999),
                edit: None,
                ok: false,
                message: Some("nope".into()),
            }
        );
    }

    #[test]
    fn get_history_round_trips_through_apply() {
        let m = DashboardModel::new(None);
        let k = key("AAAAAAAA");
        match m.get_history(&k, Some(50)) {
            ViewerToCoord::GetHistory {
                host_id,
                instance_id,
                limit,
            } => {
                assert_eq!(host_id, k.0);
                assert_eq!(instance_id, k.1);
                assert_eq!(limit, Some(50));
            }
            other => panic!("expected GetHistory, got {other:?}"),
        }

        let mut m = m;
        let events = vec![HistoryEvent {
            ts: 1,
            status: Status::Idle,
        }];
        let applied = m.apply(CoordToViewer::History {
            host_id: k.0,
            instance_id: k.1.clone(),
            events: events.clone(),
        });
        assert_eq!(applied, Applied::History { key: k, events });
    }

    #[test]
    fn self_key_de_emphasizes_the_controlled_row() {
        // Two equal-tier rows; the self one sinks within the tier.
        let mut m = DashboardModel::new(Some(key("AAAAAAAA")));
        m.apply(CoordToViewer::Dashboard {
            instances: vec![
                info("AAAAAAAA", Status::Working),
                info("BBBBBBBB", Status::Working),
            ],
        });
        let rows = m.rows();
        assert_eq!(rows[0].instance_id.as_str(), "BBBBBBBB");
        assert_eq!(rows[1].instance_id.as_str(), "AAAAAAAA");
        assert!(rows[1].self_controlled);

        // Detaching clears the de-emphasis (back to id order within the tier).
        m.set_self_key(None);
        assert!(!m.rows()[0].self_controlled);
    }
}
