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
use crate::redact::Redact;
use crate::status::{AttentionReason, Liveness, Status, StatusSummary};

/// A body-free summary of a `StatusSummary` — the category label (and whether a
/// tail is present) only, never the tail VALUE.
fn redact_status_summary(s: &Option<StatusSummary>) -> String {
    match s {
        None => "none".to_string(),
        Some(summary) => {
            let tail = if summary.tail().is_some() {
                "+tail"
            } else {
                ""
            };
            format!("{}{tail}", summary.category())
        }
    }
}

/// A body-free summary of one dashboard row. Operator free-text
/// (name/description/note/manual_label) and `cwd` reduce to byte counts /
/// presence; non-secret metadata (ids/status/timestamps) is shown.
fn redact_instance_info(i: &InstanceInfo) -> String {
    format!(
        "InstanceInfo{{host_id={}, instance_id={}, host_label={} bytes, name={} bytes, \
         description={} bytes, note={}, manual_label={}, program={} bytes, cwd={} bytes, \
         status={:?}, liveness={:?}, summary={}, attention_reason={:?}, exit_code={:?}, \
         last_activity_at={}, started_at={}}}",
        i.host_id,
        i.instance_id,
        i.host_label.len(),
        i.name.len(),
        i.description.len(),
        i.note
            .as_ref()
            .map_or_else(|| "absent".to_string(), |n| format!("{} bytes", n.len())),
        i.manual_label
            .as_ref()
            .map_or_else(|| "absent".to_string(), |l| format!("{} bytes", l.len())),
        i.program.len(),
        i.cwd.len(),
        i.status,
        i.liveness,
        redact_status_summary(&i.status_summary),
        i.attention_reason,
        i.exit_code,
        i.last_activity_at,
        i.started_at,
    )
}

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
    /// Running → `Terminate` with a **per-kill grace override** (`crawmux kill
    /// --grace <s>`, §11.3/§11.4). A distinct variant (not a field on `Kill`) so
    /// the postcard wire stays append-compatible — an older Coordinator that
    /// doesn't know it simply can't be sent one. `grace_ms` is milliseconds.
    KillGraced {
        req_id: ReqId,
        host_id: HostId,
        instance_id: InstanceId,
        grace_ms: u32,
        force: bool,
    },
    /// One-shot Coordinator diagnostics (`crawmux diag`, §16): answered with a
    /// [`CoordToViewer::Diag`] JSON dump (registry + reservations + liveness +
    /// lock state), then the connection closes.
    Diag,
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
    /// The `crawmux diag` (§16) JSON dump — registry + reservations + liveness +
    /// lock state, assembled by the Coordinator (no secret fields — the same
    /// redaction-safe registry rows as the dashboard, plus reservation ids + the
    /// lock marker). The connection closes right after.
    Diag { json: String },
}

impl Redact for ViewerToCoord {
    fn redact(&self) -> String {
        match self {
            Self::Subscribe => "Subscribe".to_string(),
            Self::Query => "Query".to_string(),
            // SetName/SetDescription/SetNote/SetManualLabel carry operator
            // free-text → byte counts only, never the value.
            Self::SetName {
                req_id,
                host_id,
                instance_id,
                name,
            } => format!(
                "SetName{{req_id={}, host_id={host_id}, instance_id={instance_id}, name={} bytes}}",
                req_id.0,
                name.len(),
            ),
            Self::SetDescription {
                req_id,
                host_id,
                instance_id,
                description,
            } => format!(
                "SetDescription{{req_id={}, host_id={host_id}, instance_id={instance_id}, \
                 description={} bytes}}",
                req_id.0,
                description.len(),
            ),
            Self::SetNote {
                req_id,
                host_id,
                instance_id,
                note,
            } => format!(
                "SetNote{{req_id={}, host_id={host_id}, instance_id={instance_id}, note={} bytes}}",
                req_id.0,
                note.len(),
            ),
            Self::SetManualLabel {
                req_id,
                host_id,
                instance_id,
                label,
            } => format!(
                "SetManualLabel{{req_id={}, host_id={host_id}, instance_id={instance_id}, \
                 label={} bytes}}",
                req_id.0,
                label.len(),
            ),
            Self::Kill {
                req_id,
                host_id,
                instance_id,
                force,
            } => format!(
                "Kill{{req_id={}, host_id={host_id}, instance_id={instance_id}, force={force}}}",
                req_id.0,
            ),
            Self::KillGraced {
                req_id,
                host_id,
                instance_id,
                grace_ms,
                force,
            } => format!(
                "KillGraced{{req_id={}, host_id={host_id}, instance_id={instance_id}, \
                 grace_ms={grace_ms}, force={force}}}",
                req_id.0,
            ),
            Self::Dismiss {
                req_id,
                host_id,
                instance_id,
            } => format!(
                "Dismiss{{req_id={}, host_id={host_id}, instance_id={instance_id}}}",
                req_id.0,
            ),
            Self::GetHistory {
                host_id,
                instance_id,
                limit,
            } => format!(
                "GetHistory{{host_id={host_id}, instance_id={instance_id}, limit={limit:?}}}"
            ),
            Self::Unsubscribe => "Unsubscribe".to_string(),
            Self::Diag => "Diag".to_string(),
        }
    }
}

impl Redact for CoordToViewer {
    fn redact(&self) -> String {
        match self {
            Self::Ack {
                req_id,
                ok,
                message,
            } => format!(
                "Ack{{req_id={}, ok={ok}, message={}}}",
                req_id.0,
                message
                    .as_ref()
                    .map_or_else(|| "absent".to_string(), |m| format!("{} bytes", m.len())),
            ),
            Self::History {
                host_id,
                instance_id,
                events,
            } => format!(
                "History{{host_id={host_id}, instance_id={instance_id}, events={}}}",
                events.len(),
            ),
            Self::Dashboard { instances } => {
                format!("Dashboard{{instances={}}}", instances.len())
            }
            Self::InstanceAdded { info } => {
                format!("InstanceAdded{{{}}}", redact_instance_info(info))
            }
            Self::InstanceUpdated { info } => {
                format!("InstanceUpdated{{{}}}", redact_instance_info(info))
            }
            Self::InstanceRemoved {
                host_id,
                instance_id,
            } => format!("InstanceRemoved{{host_id={host_id}, instance_id={instance_id}}}"),
            // The diag JSON is redaction-safe by construction (§16), but keep the
            // Debug/Redact form terse — a byte count only.
            Self::Diag { json } => format!("Diag{{json={} bytes}}", json.len()),
        }
    }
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
        assert_eq!(
            idx(&ViewerToCoord::KillGraced {
                req_id: ReqId(0),
                host_id: HostId::generate(),
                instance_id: iid(),
                grace_ms: 0,
                force: false
            }),
            10
        );
        assert_eq!(idx(&ViewerToCoord::Diag), 11);
        // CoordToViewer — every variant 0..6.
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
        assert_eq!(
            idx(&CoordToViewer::Diag {
                json: String::new()
            }),
            6
        );
    }

    #[test]
    fn viewer_to_coord_redact_reduces_user_text_to_byte_counts() {
        let r = ViewerToCoord::SetName {
            req_id: ReqId(7),
            host_id: HostId::generate(),
            instance_id: iid(),
            name: "my-secret-name".into(),
        }
        .redact();
        assert!(!r.contains("my-secret-name"), "name value must not leak");
        assert!(r.contains("req_id=7"));
        assert!(r.contains("name=14 bytes"));

        let r = ViewerToCoord::SetNote {
            req_id: ReqId(8),
            host_id: HostId::generate(),
            instance_id: iid(),
            note: "a private note".into(),
        }
        .redact();
        assert!(!r.contains("private note"), "note value must not leak");
        assert!(r.contains("note=14 bytes"));

        let r = ViewerToCoord::SetDescription {
            req_id: ReqId(9),
            host_id: HostId::generate(),
            instance_id: iid(),
            description: "describes a secret".into(),
        }
        .redact();
        assert!(!r.contains("describes a secret"), "desc must not leak");
        assert!(r.contains("description=18 bytes"));
    }

    #[test]
    fn coord_to_viewer_redact_summarizes_instance_info_without_user_text() {
        let mut i = info();
        i.name = "secret-name".into();
        i.description = "secret-desc".into();
        i.note = Some("secret-note".into());
        i.cwd = "/home/u/secret-dir".into();
        i.status_summary = Some(StatusSummary::AwaitingPermission {
            tool: crate::status::SummaryTail::new("SecretTool"),
        });
        let r = CoordToViewer::InstanceAdded { info: i }.redact();
        assert!(!r.contains("secret-name"), "name must not leak");
        assert!(!r.contains("secret-desc"), "description must not leak");
        assert!(!r.contains("secret-note"), "note must not leak");
        assert!(!r.contains("secret-dir"), "cwd must not leak");
        assert!(!r.contains("SecretTool"), "summary tail must not leak");
        assert!(r.contains("name=11 bytes"));
        assert!(r.contains("note=11 bytes"));
        assert!(r.contains("summary=awaiting-permission+tail"));
    }

    #[test]
    fn coord_to_viewer_redact_counts_dashboard_and_history() {
        let r = CoordToViewer::Dashboard {
            instances: vec![info(), info()],
        }
        .redact();
        assert!(r.contains("instances=2"));

        let r = CoordToViewer::History {
            host_id: HostId::generate(),
            instance_id: iid(),
            events: vec![HistoryEvent {
                ts: 1,
                status: Status::Idle,
            }],
        }
        .redact();
        assert!(r.contains("events=1"));

        let r = CoordToViewer::Ack {
            req_id: ReqId(1),
            ok: false,
            message: Some("denied: bad".into()),
        }
        .redact();
        assert!(!r.contains("denied: bad"), "ack message must not leak raw");
        assert!(r.contains("message=11 bytes"));
    }
}
