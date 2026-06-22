//! Session Host ↔ Coordinator messages (channel `HOST_COORD`, `coord.sock`,
//! spec §9.1).
//!
//! `host_id` is bound at `ReserveId`/`Register`; the single persistent connection
//! is the routing context, so later per-instance messages carry only
//! `instance_id`. Raw hook `detail` is **never** on this channel (§13) — a
//! `StatusUpdate` carries only the redaction-aware `status_summary` + stall hint.

use serde::{Deserialize, Serialize};

use super::{ArgvRepr, AttachEndpoint, ExitReason, HostId, StallHint};
use crate::ids::InstanceId;
use crate::redact::{redact_argv, Redact};
use crate::status::{Status, StatusSummary};

/// A body-free summary of an `ArgvRepr` — basename + argc only, never argument
/// VALUES, regardless of the `Full`/`Redacted` discriminant (§9.1/§13).
fn redact_argv_repr(argv_repr: &ArgvRepr) -> String {
    match argv_repr {
        ArgvRepr::Full(argv) => redact_argv(argv),
        ArgvRepr::Redacted {
            program_basename,
            argc,
        } => format!(
            "argv{{basename={}, argc={argc}}}",
            // Sanitize: a malformed/legacy basename must not inject control text into a
            // trace line (mirrors `redact_argv`, §9.1/§13).
            crate::sanitize::sanitize_to_printable(program_basename, 64)
        ),
    }
}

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

/// Host → Coordinator (§9.1).
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only, never
/// reorder. Pinned by `tests::host_to_coord_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HostToCoord {
    /// Pre-spawn id reservation (§4.4 step 3).
    ReserveId {
        host_id: HostId,
        instance_id: InstanceId,
    },
    /// Promote the reservation into a full registration once the child spawned.
    Register {
        host_id: HostId,
        /// Human-readable hostname/label for the dashboard host column.
        host_label: String,
        instance_id: InstanceId,
        name: String,
        description: String,
        host_pid: u32,
        program: String,
        /// `argv` per `persist-argv` — never raw values unless opted in (§9.1/§13).
        argv_repr: ArgvRepr,
        cwd: String,
        /// Start time, milliseconds since the Unix epoch.
        started_at: u64,
        /// How a viewer connects to this instance (a tagged endpoint, §10).
        attach_endpoint: AttachEndpoint,
    },
    /// A status transition. `status_summary`/`stall_hint` drive the dashboard +
    /// `attention_reason`; `exit_code`/`exit_reason` are carried on `EXITED`.
    StatusUpdate {
        instance_id: InstanceId,
        status: Status,
        status_summary: Option<StatusSummary>,
        stall_hint: Option<StallHint>,
        exit_code: Option<i32>,
        /// A closed, sanitized reason (never free text, §13) — on `EXITED`.
        exit_reason: Option<ExitReason>,
        /// Last activity time, milliseconds since the Unix epoch.
        activity_at: u64,
    },
    /// Liveness half-open detector (§5.5).
    Heartbeat { instance_id: InstanceId, ts: u64 },
    /// The host is going away (child ended / shutdown).
    Deregister {
        instance_id: InstanceId,
        exit_code: Option<i32>,
        reason: String,
    },
}

/// Coordinator → Host (§9.1).
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only, never
/// reorder. Pinned by `tests::coord_to_host_indices_are_pinned`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CoordToHost {
    /// Result of a `ReserveId`. `resample` asks the host to pick a fresh id
    /// (collision) when `!ok`. (The spec's `resample?` / `force?` optional
    /// booleans collapse to plain `bool` here — absent ⇒ `false`.)
    IdResult { ok: bool, resample: bool },
    /// Generic acknowledgement / error for a host request.
    Ack { ok: bool, message: Option<String> },
    /// Operator-edited metadata to adopt (D17).
    ApplyMetadata {
        instance_id: InstanceId,
        name: Option<String>,
        description: Option<String>,
    },
    /// Run teardown: signal the child, escalate to SIGKILL after `grace_ms`.
    Terminate {
        instance_id: InstanceId,
        grace_ms: u32,
        force: bool,
    },
    /// Finalize an EXITED-lingering instance (operator dismissed it).
    FinalizeExited { instance_id: InstanceId },
}

impl Redact for HostToCoord {
    fn redact(&self) -> String {
        match self {
            Self::ReserveId {
                host_id,
                instance_id,
            } => format!("ReserveId{{host_id={host_id}, instance_id={instance_id}}}"),
            // CRITICAL: argv reduces to basename+argc — never argument values,
            // even when `argv_repr` is `Full` (persist-argv). Operator free-text
            // (host_label/name/description/program/cwd) reduces to byte counts.
            Self::Register {
                host_id,
                host_label,
                instance_id,
                name,
                description,
                host_pid,
                program,
                argv_repr,
                cwd,
                started_at,
                attach_endpoint: _,
            } => format!(
                "Register{{host_id={host_id}, instance_id={instance_id}, host_pid={host_pid}, \
                 host_label={} bytes, name={} bytes, description={} bytes, program={} bytes, \
                 cwd={} bytes, {}, started_at={started_at}}}",
                host_label.len(),
                name.len(),
                description.len(),
                program.len(),
                cwd.len(),
                redact_argv_repr(argv_repr),
            ),
            Self::StatusUpdate {
                instance_id,
                status,
                status_summary,
                stall_hint,
                exit_code,
                exit_reason,
                activity_at,
            } => format!(
                "StatusUpdate{{instance_id={instance_id}, status={status:?}, summary={}, \
                 stall_hint={stall_hint:?}, exit_code={exit_code:?}, exit_reason={exit_reason:?}, \
                 activity_at={activity_at}}}",
                redact_status_summary(status_summary),
            ),
            Self::Heartbeat { instance_id, ts } => {
                format!("Heartbeat{{instance_id={instance_id}, ts={ts}}}")
            }
            Self::Deregister {
                instance_id,
                exit_code,
                reason,
            } => format!(
                "Deregister{{instance_id={instance_id}, exit_code={exit_code:?}, reason={} bytes}}",
                reason.len(),
            ),
        }
    }
}

impl Redact for CoordToHost {
    fn redact(&self) -> String {
        match self {
            Self::IdResult { ok, resample } => {
                format!("IdResult{{ok={ok}, resample={resample}}}")
            }
            Self::Ack { ok, message } => format!(
                "Ack{{ok={ok}, message={}}}",
                message
                    .as_ref()
                    .map_or_else(|| "absent".to_string(), |m| format!("{} bytes", m.len())),
            ),
            // `name`/`description` are operator free-text → byte counts only.
            Self::ApplyMetadata {
                instance_id,
                name,
                description,
            } => format!(
                "ApplyMetadata{{instance_id={instance_id}, name={}, description={}}}",
                name.as_ref()
                    .map_or_else(|| "absent".to_string(), |n| format!("{} bytes", n.len())),
                description
                    .as_ref()
                    .map_or_else(|| "absent".to_string(), |d| format!("{} bytes", d.len())),
            ),
            Self::Terminate {
                instance_id,
                grace_ms,
                force,
            } => format!(
                "Terminate{{instance_id={instance_id}, grace_ms={grace_ms}, force={force}}}"
            ),
            Self::FinalizeExited { instance_id } => {
                format!("FinalizeExited{{instance_id={instance_id}}}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid() -> InstanceId {
        InstanceId::parse("ABCDEFGH").unwrap()
    }

    #[test]
    fn host_to_coord_roundtrip() {
        let msgs = [
            HostToCoord::ReserveId {
                host_id: HostId::generate(),
                instance_id: iid(),
            },
            HostToCoord::Register {
                host_id: HostId::generate(),
                host_label: "laptop".into(),
                instance_id: iid(),
                name: "build".into(),
                description: "the build session".into(),
                host_pid: 4242,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 2,
                },
                cwd: "/home/u/proj".into(),
                started_at: 1_700_000_000_000,
                attach_endpoint: AttachEndpoint::LocalSocket(
                    "/run/user/1000/crawmux/inst-ABCDEFGH.sock".into(),
                ),
            },
            HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: Status::WaitingInput,
                status_summary: Some(StatusSummary::AwaitingPermission { tool: None }),
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
                activity_at: 1_700_000_000_100,
            },
            HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: Status::Exited,
                status_summary: Some(StatusSummary::Exited),
                stall_hint: Some(StallHint::Error),
                exit_code: Some(1),
                exit_reason: Some(ExitReason::NonzeroExit),
                activity_at: 1_700_000_000_200,
            },
            HostToCoord::Heartbeat {
                instance_id: iid(),
                ts: 1_700_000_000_300,
            },
            HostToCoord::Deregister {
                instance_id: iid(),
                exit_code: Some(0),
                reason: "child exited".into(),
            },
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<HostToCoord>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn coord_to_host_roundtrip() {
        let msgs = [
            CoordToHost::IdResult {
                ok: false,
                resample: true,
            },
            CoordToHost::Ack {
                ok: true,
                message: None,
            },
            CoordToHost::ApplyMetadata {
                instance_id: iid(),
                name: Some("renamed".into()),
                description: None,
            },
            CoordToHost::Terminate {
                instance_id: iid(),
                grace_ms: 5000,
                force: false,
            },
            CoordToHost::FinalizeExited { instance_id: iid() },
        ];
        for m in msgs {
            let bytes = postcard::to_allocvec(&m).unwrap();
            assert_eq!(postcard::from_bytes::<CoordToHost>(&bytes).unwrap(), m);
        }
    }

    #[test]
    fn host_to_coord_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // Pin EVERY variant so any reorder (e.g. Register<->StatusUpdate) fails CI.
        assert_eq!(
            idx(&HostToCoord::ReserveId {
                host_id: HostId::generate(),
                instance_id: iid()
            }),
            0
        );
        assert_eq!(
            idx(&HostToCoord::Register {
                host_id: HostId::generate(),
                host_label: String::new(),
                instance_id: iid(),
                name: String::new(),
                description: String::new(),
                host_pid: 0,
                program: String::new(),
                argv_repr: ArgvRepr::Full(vec![]),
                cwd: String::new(),
                started_at: 0,
                attach_endpoint: AttachEndpoint::LocalSocket(String::new()),
            }),
            1
        );
        assert_eq!(
            idx(&HostToCoord::StatusUpdate {
                instance_id: iid(),
                status: Status::Working,
                status_summary: None,
                stall_hint: None,
                exit_code: None,
                exit_reason: None,
                activity_at: 0,
            }),
            2
        );
        assert_eq!(
            idx(&HostToCoord::Heartbeat {
                instance_id: iid(),
                ts: 0
            }),
            3
        );
        assert_eq!(
            idx(&HostToCoord::Deregister {
                instance_id: iid(),
                exit_code: None,
                reason: String::new()
            }),
            4
        );
    }

    #[test]
    fn coord_to_host_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        // Pin EVERY variant (Ack/ApplyMetadata/Terminate must not reorder).
        assert_eq!(
            idx(&CoordToHost::IdResult {
                ok: true,
                resample: false
            }),
            0
        );
        assert_eq!(
            idx(&CoordToHost::Ack {
                ok: true,
                message: None
            }),
            1
        );
        assert_eq!(
            idx(&CoordToHost::ApplyMetadata {
                instance_id: iid(),
                name: None,
                description: None
            }),
            2
        );
        assert_eq!(
            idx(&CoordToHost::Terminate {
                instance_id: iid(),
                grace_ms: 0,
                force: false
            }),
            3
        );
        assert_eq!(idx(&CoordToHost::FinalizeExited { instance_id: iid() }), 4);
    }

    #[test]
    fn register_debug_redacts_full_argv() {
        let m = HostToCoord::Register {
            host_id: HostId::generate(),
            host_label: "h".into(),
            instance_id: iid(),
            name: "n".into(),
            description: "d".into(),
            host_pid: 1,
            program: "claude".into(),
            argv_repr: ArgvRepr::Full(vec![
                "/usr/bin/claude".into(),
                "--api-key".into(),
                "SECRETVALUE".into(),
            ]),
            cwd: "/".into(),
            started_at: 0,
            attach_endpoint: AttachEndpoint::LocalSocket("/s".into()),
        };
        let dbg = format!("{m:?}");
        assert!(
            !dbg.contains("SECRETVALUE"),
            "argv values must not leak via Debug"
        );
        assert!(dbg.contains("basename=claude"));
        assert!(dbg.contains("argc=3"));
    }

    #[test]
    fn register_redact_reduces_full_argv_to_basename_and_argc() {
        // The never-log set: a `Full` (persist-argv) argv carrying a secret must
        // reduce to basename + argc — the trace must NOT contain the secret value
        // nor the argument NAME.
        let m = HostToCoord::Register {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id: iid(),
            name: "build".into(),
            description: "the build session".into(),
            host_pid: 4242,
            program: "/usr/bin/claude".into(),
            argv_repr: ArgvRepr::Full(vec![
                "claude".into(),
                "--api-key".into(),
                "sk-SECRET".into(),
            ]),
            cwd: "/home/u/secret-project".into(),
            started_at: 1_700_000_000_000,
            attach_endpoint: AttachEndpoint::LocalSocket(
                "/run/user/1000/crawmux/inst-ABCDEFGH.sock".into(),
            ),
        };
        let r = m.redact();
        assert!(!r.contains("sk-SECRET"), "argv values must never leak");
        assert!(!r.contains("--api-key"), "argv arg names must never leak");
        assert!(!r.contains("secret-project"), "cwd value must not leak raw");
        assert!(r.contains("basename=claude"));
        assert!(r.contains("argc=3"));
        // Non-secret metadata is present.
        assert!(r.contains("host_pid=4242"));
        assert!(r.contains("name=5 bytes"));
        assert!(r.contains("started_at=1700000000000"));
    }

    #[test]
    fn register_redact_handles_redacted_argv_repr() {
        let m = HostToCoord::Register {
            host_id: HostId::generate(),
            host_label: "h".into(),
            instance_id: iid(),
            name: "n".into(),
            description: "d".into(),
            host_pid: 1,
            program: "claude".into(),
            argv_repr: ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 4,
            },
            cwd: "/".into(),
            started_at: 0,
            attach_endpoint: AttachEndpoint::LocalSocket("/s".into()),
        };
        let r = m.redact();
        assert!(r.contains("basename=claude"));
        assert!(r.contains("argc=4"));
    }

    #[test]
    fn status_update_redact_omits_summary_tail_value() {
        // The summary tail (a tool name) must not appear raw in the trace.
        let m = HostToCoord::StatusUpdate {
            instance_id: iid(),
            status: Status::WaitingInput,
            status_summary: Some(StatusSummary::AwaitingPermission {
                tool: crate::status::SummaryTail::new("MySecretTool"),
            }),
            stall_hint: None,
            exit_code: None,
            exit_reason: None,
            activity_at: 1_700_000_000_100,
        };
        let r = m.redact();
        assert!(!r.contains("MySecretTool"), "summary tail must not leak");
        assert!(r.contains("summary=awaiting-permission+tail"));
        assert!(r.contains("status=WaitingInput"));
    }

    #[test]
    fn deregister_redact_reduces_reason_to_bytes() {
        let m = HostToCoord::Deregister {
            instance_id: iid(),
            exit_code: Some(0),
            reason: "child exited with a secret note".into(),
        };
        let r = m.redact();
        assert!(!r.contains("secret note"), "reason text must not leak raw");
        assert!(r.contains("reason=31 bytes"));
        assert!(r.contains("exit_code=Some(0)"));
    }

    #[test]
    fn coord_to_host_redact_reduces_metadata_text() {
        let r = CoordToHost::ApplyMetadata {
            instance_id: iid(),
            name: Some("renamed-secret".into()),
            description: None,
        }
        .redact();
        assert!(!r.contains("renamed-secret"), "name must not leak raw");
        assert!(r.contains("name=14 bytes"));
        assert!(r.contains("description=absent"));

        let r = CoordToHost::Terminate {
            instance_id: iid(),
            grace_ms: 5000,
            force: true,
        }
        .redact();
        assert!(r.contains("grace_ms=5000"));
        assert!(r.contains("force=true"));
    }
}
