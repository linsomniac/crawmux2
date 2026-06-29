//! Viewer ↔ Session Host messages (channel `VIEWER_HOST`, `<id>.sock`, spec
//! §9.3) — the attach/session channel.
//!
//! The authoritative `cols,rows` are carried **only** inside a [`ScreenSnapshot`]
//! (a resize is always a fresh snapshot, never a delta); `title` rides either
//! frame; the snapshot is authoritative on any disagreement (D24/D27).

use serde::{Deserialize, Serialize};
use std::fmt;

use super::Role;
use crate::input::InputEvent;
use crate::redact::Redact;
use crate::screen::{ScreenDelta, ScreenSnapshot};

/// Why an attach / request was refused (§9.3). A closed set — `Unsupported`
/// satisfies G10's reserved reply for `RequestNewWindow` in v1.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeniedReason {
    /// The requested operation is not supported in v1 (e.g. `RequestNewWindow`).
    Unsupported,
    /// No such instance (never registered, or already finalized).
    UnknownInstance,
    /// The instance has finalized (EXITED + dismissed).
    Finalized,
    /// A post-`Hello` authorization failure.
    Unauthorized,
}

/// Viewer → Host (§9.3).
///
/// `Debug` is safe to use: the only body-bearing variant, `Input`, embeds an
/// [`InputEvent`] whose own `Debug` is redacting.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only — never
/// reorder. Pinned by `tests::viewer_to_host_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ViewerToHost {
    /// Request to attach in a role; `steal` takes control from the current
    /// controller. `viewer_cols/rows` is the viewer's own terminal size.
    Attach {
        role: Role,
        steal: bool,
        viewer_cols: u16,
        viewer_rows: u16,
    },
    /// A normalized input event (controller only).
    Input { event: InputEvent },
    /// The controller resized its terminal (controller only).
    Resize { cols: u16, rows: u16 },
    /// Request a fresh full snapshot; `last_seen_seq` lets the host skip a resend
    /// if the viewer is already current.
    RequestSnapshot { last_seen_seq: Option<u64> },
    /// Detach from the session.
    Detach,
    /// Reserved for G10 (new window); the host replies `Denied(Unsupported)` in v1.
    RequestNewWindow,
}

/// Host → Viewer (§9.3).
///
/// `Debug` is **redacting** (delegates to [`Redact`]): the `ScreenSnapshot`/
/// `ScreenDelta` variants carry terminal cell content, which must not be logged
/// raw — `{:?}` shows only the redacted shape.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only — never
/// reorder. Pinned by `tests::host_to_viewer_indices_are_pinned`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HostToViewer {
    /// Attach accepted. `granted_role` may differ from the requested role (e.g.
    /// observer when a controller is held); `reason` is a host-generated note.
    Attached {
        granted_role: Role,
        reason: Option<String>,
        cols: u16,
        rows: u16,
        seq: u64,
    },
    /// A full grid snapshot (§7.4).
    Snapshot(ScreenSnapshot),
    /// An incremental update (§7.4).
    Delta(ScreenDelta),
    /// The program rang the terminal bell.
    Bell,
    /// The viewer's control role changed (e.g. it was stolen).
    ControllerChanged {
        you_are_now: Role,
        cols: u16,
        rows: u16,
    },
    /// The session's program exited.
    Exited { exit_code: Option<i32> },
    /// An attach / request was refused.
    Denied { reason: DeniedReason },
    /// A non-fatal host-side notice for the operator (§7.3/§9.3) — e.g. a paste
    /// that exceeded `max_paste_bytes` was truncated. `text` is **host-authored**
    /// (never program/operator content), so the viewer renders it as a transient
    /// status-line note and it is safe to log verbatim.
    ///
    /// AIDEV-NOTE: appended at the tail (postcard idx 7) — the §9.3 message set
    /// was otherwise closed; the only paste-truncation signal the spec mandates.
    Warning { text: String },
}

impl Redact for ViewerToHost {
    fn redact(&self) -> String {
        match self {
            Self::Attach {
                role,
                steal,
                viewer_cols,
                viewer_rows,
            } => format!("Attach{{role={role:?}, steal={steal}, {viewer_cols}x{viewer_rows}}}"),
            Self::Input { event } => format!("Input{{{}}}", event.redact()),
            Self::Resize { cols, rows } => format!("Resize{{{cols}x{rows}}}"),
            Self::RequestSnapshot { last_seen_seq } => {
                format!("RequestSnapshot{{last_seen_seq={last_seen_seq:?}}}")
            }
            Self::Detach => "Detach".to_string(),
            Self::RequestNewWindow => "RequestNewWindow".to_string(),
        }
    }
}

impl Redact for HostToViewer {
    fn redact(&self) -> String {
        match self {
            Self::Attached {
                granted_role,
                cols,
                rows,
                seq,
                ..
            } => format!("Attached{{role={granted_role:?}, {cols}x{rows}, seq={seq}}}"),
            Self::Snapshot(s) => s.redact(),
            Self::Delta(d) => d.redact(),
            Self::Bell => "Bell".to_string(),
            Self::ControllerChanged {
                you_are_now,
                cols,
                rows,
            } => format!("ControllerChanged{{role={you_are_now:?}, {cols}x{rows}}}"),
            Self::Exited { exit_code } => format!("Exited{{exit_code={exit_code:?}}}"),
            Self::Denied { reason } => format!("Denied{{reason={reason:?}}}"),
            // Host-authored, no program/operator content — safe to show verbatim.
            Self::Warning { text } => format!("Warning{{{text}}}"),
        }
    }
}

impl fmt::Debug for HostToViewer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Debug == redaction: never log raw screen cells.
        f.write_str(&self.redact())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::{Cursor, CursorShape, Rgb};
    use crate::input::{KeyCode, KeyKind, Modifiers};
    use crate::screen::TitleDelta;

    fn cursor() -> Cursor {
        Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        }
    }

    fn snapshot() -> ScreenSnapshot {
        ScreenSnapshot {
            cols: 1,
            rows: 1,
            cells: vec![crate::grid::Cell::blank()],
            cursor: cursor(),
            default_fg: Rgb::new(0, 0, 0),
            default_bg: Rgb::new(0, 0, 0),
            cursor_color: Rgb::new(0, 0, 0),
            title: None,
            seq: 1,
        }
    }

    #[test]
    fn viewer_to_host_roundtrip() {
        let msgs = [
            ViewerToHost::Attach {
                role: Role::Controller,
                steal: true,
                viewer_cols: 80,
                viewer_rows: 24,
            },
            ViewerToHost::Input {
                event: InputEvent::Key {
                    code: KeyCode::Enter,
                    mods: Modifiers::empty(),
                    kind: KeyKind::Press,
                },
            },
            ViewerToHost::Resize {
                cols: 100,
                rows: 40,
            },
            ViewerToHost::RequestSnapshot {
                last_seen_seq: Some(5),
            },
            ViewerToHost::Detach,
            ViewerToHost::RequestNewWindow,
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<ViewerToHost>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn host_to_viewer_roundtrip() {
        let msgs = [
            HostToViewer::Attached {
                granted_role: Role::Observer,
                reason: Some("controller held".into()),
                cols: 80,
                rows: 24,
                seq: 1,
            },
            HostToViewer::Snapshot(snapshot()),
            HostToViewer::Delta(ScreenDelta {
                ops: vec![],
                cursor: cursor(),
                default_fg: None,
                default_bg: None,
                cursor_color: None,
                title: TitleDelta::Unchanged,
                seq: 2,
            }),
            HostToViewer::Bell,
            HostToViewer::ControllerChanged {
                you_are_now: Role::Controller,
                cols: 80,
                rows: 24,
            },
            HostToViewer::Exited { exit_code: Some(0) },
            HostToViewer::Denied {
                reason: DeniedReason::Unsupported,
            },
            HostToViewer::Warning {
                text: "paste truncated".into(),
            },
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<HostToViewer>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn host_to_viewer_debug_redacts_screen_content() {
        let snap = ScreenSnapshot {
            cells: vec![crate::grid::Cell {
                glyph: "SECRET".into(),
                ..crate::grid::Cell::blank()
            }],
            ..snapshot()
        };
        let dbg = format!("{:?}", HostToViewer::Snapshot(snap));
        assert!(
            !dbg.contains("SECRET"),
            "screen cells must not leak via Debug"
        );
        assert!(dbg.contains("ScreenSnapshot"));
    }

    #[test]
    fn indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // ViewerToHost — every variant.
        assert_eq!(
            idx(&ViewerToHost::Attach {
                role: Role::Observer,
                steal: false,
                viewer_cols: 0,
                viewer_rows: 0
            }),
            0
        );
        assert_eq!(
            idx(&ViewerToHost::Input {
                event: InputEvent::PasteEnd
            }),
            1
        );
        assert_eq!(idx(&ViewerToHost::Resize { cols: 0, rows: 0 }), 2);
        assert_eq!(
            idx(&ViewerToHost::RequestSnapshot {
                last_seen_seq: None
            }),
            3
        );
        assert_eq!(idx(&ViewerToHost::Detach), 4);
        assert_eq!(idx(&ViewerToHost::RequestNewWindow), 5);
        // HostToViewer — every variant.
        assert_eq!(
            idx(&HostToViewer::Attached {
                granted_role: Role::Observer,
                reason: None,
                cols: 0,
                rows: 0,
                seq: 0
            }),
            0
        );
        assert_eq!(idx(&HostToViewer::Snapshot(snapshot())), 1);
        assert_eq!(
            idx(&HostToViewer::Delta(ScreenDelta {
                ops: vec![],
                cursor: cursor(),
                default_fg: None,
                default_bg: None,
                cursor_color: None,
                title: TitleDelta::Unchanged,
                seq: 0,
            })),
            2
        );
        assert_eq!(idx(&HostToViewer::Bell), 3);
        assert_eq!(
            idx(&HostToViewer::ControllerChanged {
                you_are_now: Role::Controller,
                cols: 0,
                rows: 0
            }),
            4
        );
        assert_eq!(idx(&HostToViewer::Exited { exit_code: None }), 5);
        assert_eq!(
            idx(&HostToViewer::Denied {
                reason: DeniedReason::Unsupported
            }),
            6
        );
        assert_eq!(
            idx(&HostToViewer::Warning {
                text: String::new()
            }),
            7
        );
        // DeniedReason
        assert_eq!(idx(&DeniedReason::Unsupported), 0);
        assert_eq!(idx(&DeniedReason::UnknownInstance), 1);
        assert_eq!(idx(&DeniedReason::Finalized), 2);
        assert_eq!(idx(&DeniedReason::Unauthorized), 3);
    }
}
