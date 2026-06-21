//! Coordinator ↔ Viewer messages (channel `VIEWER_COORD`, `coord.sock`, spec
//! §9.2) — the dashboard channel.
//!
//! `InstanceInfo` is the full dashboard row; `InstanceAdded`/`InstanceUpdated`
//! carry the **whole** row (no field-level patching). The dashboard carries only
//! the redaction-aware `status_summary` (§8.4) — never raw `detail` — and never
//! `argv_repr` (that stays in the Registry/Store, §9.1/§13).

use serde::{Deserialize, Serialize};

use super::{AttachEndpoint, HostId, ReqId};
use crate::ids::InstanceId;
use crate::status::{AttentionReason, Liveness, Status, StatusSummary};

/// One dashboard row (§9.2). No `argv_repr` (kept host/Store-side), no raw
/// `detail`. Operator-set free-text fields (`name`/`description`/`note`/
/// `manual_label`) are sanitized at render by the viewer (§13).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceInfo {
    pub host_id: HostId,
    /// Human-readable host label (dashboard host column).
    pub host_label: String,
    pub instance_id: InstanceId,
    pub name: String,
    pub description: String,
    pub note: Option<String>,
    pub manual_label: Option<String>,
    pub program: String,
    pub cwd: String,
    pub status: Status,
    pub liveness: Liveness,
    /// The redaction-aware summary label (§8.4), never raw detail.
    pub status_summary: Option<StatusSummary>,
    pub attention_reason: Option<AttentionReason>,
    pub exit_code: Option<i32>,
    /// Last activity time, milliseconds since the Unix epoch.
    pub last_activity_at: u64,
    /// Start time, milliseconds since the Unix epoch.
    pub started_at: u64,
    /// How a viewer connects to this instance (§10).
    pub attach_endpoint: AttachEndpoint,
}

/// One point in a session's status history (§12), for the detail pane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEvent {
    /// Event time, milliseconds since the Unix epoch.
    pub ts: u64,
    pub status: Status,
}

/// Viewer → Coordinator (§9.2). Mutating requests carry a [`ReqId`] echoed in
/// the `Ack`.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only — never
/// reorder. Pinned by `tests::viewer_to_coord_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ViewerToCoord {
    /// Stream the dashboard: one full `Dashboard` then `Instance*` deltas.
    Subscribe,
    /// One-shot `Dashboard` then close (used to resolve `<name|id>`).
    Query,
    SetName {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        name: String,
    },
    SetDescription {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        description: String,
    },
    SetNote {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        note: String,
    },
    SetManualLabel {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        label: String,
    },
    /// Running → `Terminate`.
    Kill {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        force: bool,
    },
    /// EXITED → `FinalizeExited`.
    Dismiss {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
    },
    /// Fetch recent status history for the detail pane (answered with `History`).
    GetHistory {
        host_id: HostId,
        instance_id: InstanceId,
        limit: Option<u32>,
    },
    /// Stop streaming.
    Unsubscribe,
}

/// Coordinator → Viewer (§9.2).
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only — never
/// reorder. Pinned by `tests::coord_to_viewer_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CoordToViewer {
    /// Acknowledge a mutating request (correlated by `req_id`).
    Ack {
        req_id: ReqId,
        ok: bool,
        message: Option<String>,
    },
    /// Status history for the detail pane.
    History {
        host_id: HostId,
        instance_id: InstanceId,
        events: Vec<HistoryEvent>,
    },
    /// The full dashboard snapshot (answer to `Subscribe`/`Query`).
    Dashboard { instances: Vec<InstanceInfo> },
    /// A new instance appeared (carries the full row).
    InstanceAdded { info: InstanceInfo },
    /// An instance's rendered/sort-affecting state changed (full row, coalesced).
    InstanceUpdated { info: InstanceInfo },
    /// An instance was removed.
    InstanceRemoved {
        host_id: HostId,
        instance_id: InstanceId,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    fn info() -> InstanceInfo {
        InstanceInfo {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id: iid(),
            name: "build".into(),
            description: "build session".into(),
            note: Some("flaky".into()),
            manual_label: None,
            program: "claude".into(),
            cwd: "/home/u/p".into(),
            status: Status::Working,
            liveness: Liveness::Live,
            status_summary: Some(StatusSummary::Working),
            attention_reason: None,
            exit_code: None,
            last_activity_at: 1_700_000_000_100,
            started_at: 1_700_000_000_000,
            attach_endpoint: AttachEndpoint::LocalSocket("/run/u/1000/crawmux/i.sock".into()),
        }
    }

    #[test]
    fn viewer_to_coord_roundtrip() {
        let msgs = [
            ViewerToCoord::Subscribe,
            ViewerToCoord::Query,
            ViewerToCoord::SetName {
                req_id: ReqId(1),
                host_id: HostId::generate(),
                instance_id: iid(),
                name: "renamed".into(),
            },
            ViewerToCoord::Kill {
                req_id: ReqId(2),
                host_id: HostId::generate(),
                instance_id: iid(),
                force: true,
            },
            ViewerToCoord::GetHistory {
                host_id: HostId::generate(),
                instance_id: iid(),
                limit: Some(50),
            },
            ViewerToCoord::Unsubscribe,
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<ViewerToCoord>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn coord_to_viewer_roundtrip() {
        let msgs = [
            CoordToViewer::Ack {
                req_id: ReqId(1),
                ok: true,
                message: None,
            },
            CoordToViewer::History {
                host_id: HostId::generate(),
                instance_id: iid(),
                events: vec![HistoryEvent {
                    ts: 1,
                    status: Status::Idle,
                }],
            },
            CoordToViewer::Dashboard {
                instances: vec![info()],
            },
            CoordToViewer::InstanceAdded { info: info() },
            CoordToViewer::InstanceUpdated { info: info() },
            CoordToViewer::InstanceRemoved {
                host_id: HostId::generate(),
                instance_id: iid(),
            },
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<CoordToViewer>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn instance_info_roundtrip() {
        // Bind once: `info()` mints a fresh random HostId on each call.
        let i = info();
        let bytes = postcard::to_allocvec(&i).unwrap();
        assert_eq!(postcard::from_bytes::<InstanceInfo>(&bytes).unwrap(), i);
    }

    #[test]
    fn indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // ViewerToCoord — every variant 0..9.
        assert_eq!(idx(&ViewerToCoord::Subscribe), 0);
        assert_eq!(idx(&ViewerToCoord::Query), 1);
        assert_eq!(
            idx(&ViewerToCoord::SetName {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                name: String::new()
            }),
            2
        );
        assert_eq!(
            idx(&ViewerToCoord::SetDescription {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                description: String::new()
            }),
            3
        );
        assert_eq!(
            idx(&ViewerToCoord::SetNote {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                note: String::new()
            }),
            4
        );
        assert_eq!(
            idx(&ViewerToCoord::SetManualLabel {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                label: String::new()
            }),
            5
        );
        assert_eq!(
            idx(&ViewerToCoord::Kill {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                force: false
            }),
            6
        );
        assert_eq!(
            idx(&ViewerToCoord::Dismiss {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid()
            }),
            7
        );
        assert_eq!(
            idx(&ViewerToCoord::GetHistory {
                host_id: HostId::generate(),
                instance_id: iid(),
                limit: None
            }),
            8
        );
        assert_eq!(idx(&ViewerToCoord::Unsubscribe), 9);
        // CoordToViewer — every variant 0..5.
        assert_eq!(
            idx(&CoordToViewer::Ack {
                req_id: ReqId(0),
                ok: true,
                message: None
            }),
            0
        );
        assert_eq!(
            idx(&CoordToViewer::History {
                host_id: HostId::generate(),
                instance_id: iid(),
                events: vec![]
            }),
            1
        );
        assert_eq!(idx(&CoordToViewer::Dashboard { instances: vec![] }), 2);
        assert_eq!(idx(&CoordToViewer::InstanceAdded { info: info() }), 3);
        assert_eq!(idx(&CoordToViewer::InstanceUpdated { info: info() }), 4);
        assert_eq!(
            idx(&CoordToViewer::InstanceRemoved {
                host_id: HostId::generate(),
                instance_id: iid()
            }),
            5
        );
    }
}
