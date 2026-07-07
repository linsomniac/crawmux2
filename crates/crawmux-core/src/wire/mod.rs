//! The wire message **bodies** for the four crawmux channels (spec §9).
//!
//! These are the payload types only — the framing/codec/`Hello` layer lives in
//! `crawmux-proto` (impl-guide §2). Each channel direction is a closed enum so a
//! peer can exhaustively match; per the postcard wire rule, **variant order is
//! significant** (append only, never reorder — every channel enum has a pinning
//! test, like the §7/§8/§9.3 types).
//!
//! - [`host_coord`] — Session Host ↔ Coordinator (§9.1)
//! - [`viewer_coord`] — Coordinator ↔ Viewer / dashboard (§9.2)
//! - [`viewer_host`] — Viewer ↔ Session Host / attach (§9.3)

pub mod host_coord;
pub mod viewer_coord;
pub mod viewer_host;

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The stable Coordinator-facing host key (§10): a persisted UUID, distinct from
/// the human-readable `host_label`. Compact on the wire: a 16-byte UUID, encoded
/// by postcard as length-prefixed bytes (17 bytes total); a string in JSON-debug.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HostId(Uuid);

impl HostId {
    /// Generate a fresh random host id.
    #[must_use]
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }

    /// Wrap an existing UUID (e.g. a persisted `host_uuid`).
    #[must_use]
    pub fn from_uuid(u: Uuid) -> Self {
        Self(u)
    }

    /// Parse the canonical [`Display`](fmt::Display) hyphenated-UUID form (the inverse
    /// round-trip), e.g. the Coordinator's persisted `host_id` column. Returns `None` for
    /// a string that is not a valid UUID.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        Uuid::parse_str(s).ok().map(Self)
    }

    /// The underlying UUID.
    #[must_use]
    pub fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl fmt::Display for HostId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A viewer's correlation id for a mutating request, echoed in the `Ack` (§9.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReqId(pub u64);

/// The role a viewer holds on an attached session (§9.3): exactly one controller
/// at a time; any number of observers.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    /// Sole input controller.
    Controller,
    /// Read-only viewer.
    Observer,
}

/// The host-supplied stall hint on a `StatusUpdate` (§8.4) from which the
/// Coordinator derives `attention_reason`. Distinct from `Status`.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StallHint {
    /// A WORKING session passed the stall timeout.
    Stalled,
    /// The turn ended via `StopFailure`.
    Error,
    /// Hooks are not firing for a recognized Claude session.
    Degraded,
    /// A still-WORKING session whose tool call was auto-denied (a `PermissionDenied`
    /// hook in `auto` mode, §8.2) — a soft note, **not** a status change (the model may
    /// continue/retry); the Coordinator derives `attention_reason = denied` (§8.4).
    Denied,
}

/// Why a session exited (§13). A **closed, sanitized enum** — never free text —
/// because a free-form exec/error message could echo the command line or
/// environment; the detailed text stays host-local in the PTY ring buffer (§13)
/// and never reaches this wire. Carried on a `StatusUpdate` when `status = EXITED`
/// (in-memory/diagnostic per §12); it is **not** on the `InstanceInfo` dashboard
/// row (which carries only `exit_code`).
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only. The serde
/// labels are `snake_case` to match the §13 spelling (`exec_failed`, …).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExitReason {
    /// The child could not be `exec`'d (binary missing, etc.).
    ExecFailed,
    /// Terminated by a signal.
    Signal,
    /// Exited with a non-zero status.
    NonzeroExit,
    /// The generated `--settings` were rejected by Claude.
    SettingsRejected,
    /// An operator-supplied `--session-id`/`--resume` was rejected (§8.6). **Reserved
    /// wire variant:** a crawmux-*generated* id rejection is handled by the §4.5 relaunch
    /// (never emitted here); classifying an *operator-supplied* conflict distinctly would
    /// need version-specific stderr matching, so v1 surfaces it as [`Self::NonzeroExit`]
    /// and this variant is reserved for that v1.x refinement.
    SessionIdRejected,
    /// Any other / unclassified reason.
    Other,
}

/// How a viewer reaches an instance (§10) — a **tagged** value so the
/// connect-time validation rule can vary by transport (§13). v1 only ever emits
/// `LocalSocket`; a v2 SSH-forwarded endpoint is a future appended variant.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only — a v2
/// `Forwarded { … }` variant is added at the END.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AttachEndpoint {
    /// A local AF_UNIX socket path (the `<id>.sock` for the instance).
    LocalSocket(String),
}

/// How a session's `argv` is represented on the wire / in the Registry (§9.1,
/// §13). The host builds this **once** at spawn so a command-line secret never
/// reaches the wire unless the operator opted in with `persist-argv`.
///
/// `Debug` is **redacting**: per §13/line-30, argv argument *values* must never
/// reach a log even when `persist-argv` is on (the full vector is persisted to
/// the Store, but logs show only basename + argc). So `{:?}` on a `Full` shows
/// only the redacted summary.
///
/// AIDEV-NOTE: wire-significant variant order (postcard); append only.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArgvRepr {
    /// `persist-argv = true`: the full argument vector.
    Full(Vec<String>),
    /// `persist-argv = false` (default): only the program basename + arg count —
    /// no argument values.
    Redacted { program_basename: String, argc: u32 },
}

/// The program **basename** of an `argv` (`argv[0]`'s final path component). The
/// basename — never the full path, which can itself carry sensitive directory
/// names — is what is persisted/sent (§9.1/§13). Returns `""` for an empty `argv`
/// **or** a degenerate `argv[0]` with no final component (e.g. `/`, `.`, `foo/..`),
/// so the full path is never leaked via the fallback.
#[must_use]
pub fn program_basename(argv: &[String]) -> String {
    argv.first()
        .and_then(|p| {
            std::path::Path::new(p)
                .file_name()
                .map(|f| f.to_string_lossy().into_owned())
        })
        .unwrap_or_default()
}

impl ArgvRepr {
    /// Build the argv representation from the full `argv` (with `argv[0]` the
    /// program) and the `persist-argv` setting (§9.1/§13). With `persist_argv =
    /// false` (the default) only the program **basename** + argument **count**
    /// survive — never the argument values (which may be secrets).
    #[must_use]
    pub fn build(argv: &[String], persist_argv: bool) -> Self {
        if persist_argv {
            Self::Full(argv.to_vec())
        } else {
            Self::Redacted {
                program_basename: program_basename(argv),
                argc: argv.len() as u32,
            }
        }
    }
}

impl fmt::Debug for ArgvRepr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Never print argument values, even for the persisted Full form.
            Self::Full(argv) => write!(f, "ArgvRepr::Full[{}]", crate::redact::redact_argv(argv)),
            Self::Redacted {
                program_basename,
                argc,
            } => write!(
                f,
                "ArgvRepr::Redacted{{basename={}, argc={argc}}}",
                crate::sanitize::sanitize_to_printable(program_basename, 64),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn program_basename_extracts_the_final_component() {
        assert_eq!(program_basename(&argv(&["claude"])), "claude");
        assert_eq!(program_basename(&argv(&["/usr/bin/claude"])), "claude");
        assert_eq!(program_basename(&argv(&["./claude", "--flag"])), "claude");
        assert_eq!(program_basename(&argv(&["bin/claude/"])), "claude");
    }

    #[test]
    fn program_basename_never_falls_back_to_a_full_path() {
        // Degenerate argv[0] with no final component must NOT leak the path.
        assert_eq!(program_basename(&argv(&["/"])), "");
        assert_eq!(program_basename(&argv(&["."])), "");
        assert_eq!(program_basename(&argv(&["/secret/path/.."])), "");
        assert_eq!(program_basename(&argv(&["foo/.."])), "");
        assert_eq!(program_basename(&[]), "");
    }

    #[test]
    fn argv_repr_build_redacts_off_keeps_full_on() {
        let a = argv(&["/usr/bin/claude", "--api-key", "SECRET"]);
        match ArgvRepr::build(&a, false) {
            ArgvRepr::Redacted {
                program_basename: b,
                argc,
            } => {
                assert_eq!(b, "claude");
                assert_eq!(argc, 3);
            }
            ArgvRepr::Full(_) => panic!("off must redact"),
        }
        assert_eq!(ArgvRepr::build(&a, true), ArgvRepr::Full(a));
    }

    #[test]
    fn host_id_roundtrips_and_displays() {
        let id = HostId::generate();
        let bytes = postcard::to_allocvec(&id).unwrap();
        // uuid serializes via serialize_bytes; postcard length-prefixes it, so
        // the wire form is 1 (varint len = 16) + 16 = 17 bytes — compact + stable.
        assert_eq!(bytes.len(), 17);
        assert_eq!(postcard::from_bytes::<HostId>(&bytes).unwrap(), id);
        assert_eq!(id.to_string(), id.as_uuid().to_string());
        // `parse` is the inverse of `Display` (the persisted host_id column round-trip).
        assert_eq!(HostId::parse(&id.to_string()), Some(id));
        assert_eq!(HostId::parse("not-a-uuid"), None);
    }

    #[test]
    fn req_id_transparent() {
        let bytes = postcard::to_allocvec(&ReqId(7)).unwrap();
        assert_eq!(bytes, postcard::to_allocvec(&7u64).unwrap());
    }

    #[test]
    fn exit_reason_labels_match_spec_spelling() {
        // §13 spells these with underscores; the serde labels must match.
        assert_eq!(
            serde_json::to_string(&ExitReason::ExecFailed).unwrap(),
            "\"exec_failed\""
        );
        assert_eq!(
            serde_json::to_string(&ExitReason::NonzeroExit).unwrap(),
            "\"nonzero_exit\""
        );
        assert_eq!(
            serde_json::to_string(&ExitReason::SessionIdRejected).unwrap(),
            "\"session_id_rejected\""
        );
    }

    #[test]
    fn argv_repr_roundtrip() {
        for a in [
            ArgvRepr::Full(vec!["claude".into(), "--flag".into()]),
            ArgvRepr::Redacted {
                program_basename: "claude".into(),
                argc: 3,
            },
        ] {
            let bytes = postcard::to_allocvec(&a).unwrap();
            assert_eq!(postcard::from_bytes::<ArgvRepr>(&bytes).unwrap(), a);
        }
    }

    #[test]
    fn shared_enum_indices_are_pinned() {
        fn idx<T: Serialize>(v: &T) -> u8 {
            postcard::to_allocvec(v).unwrap()[0]
        }
        assert_eq!(idx(&Role::Controller), 0);
        assert_eq!(idx(&Role::Observer), 1);
        assert_eq!(idx(&StallHint::Stalled), 0);
        assert_eq!(idx(&StallHint::Error), 1);
        assert_eq!(idx(&StallHint::Degraded), 2);
        assert_eq!(idx(&StallHint::Denied), 3);
        assert_eq!(idx(&ExitReason::ExecFailed), 0);
        assert_eq!(idx(&ExitReason::Signal), 1);
        assert_eq!(idx(&ExitReason::NonzeroExit), 2);
        assert_eq!(idx(&ExitReason::SettingsRejected), 3);
        assert_eq!(idx(&ExitReason::SessionIdRejected), 4);
        assert_eq!(idx(&ExitReason::Other), 5);
        assert_eq!(idx(&AttachEndpoint::LocalSocket(String::new())), 0);
        assert_eq!(idx(&ArgvRepr::Full(vec![])), 0);
        assert_eq!(
            idx(&ArgvRepr::Redacted {
                program_basename: String::new(),
                argc: 0
            }),
            1
        );
    }
}
