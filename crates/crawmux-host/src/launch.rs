//! Child spawn configuration (spec §4.4 step 5): which program kind we launch, the
//! environment we hand it, and the PTY size.
//!
//! The **status-hook environment** (`CRAWMUX_STATUS_SOCK` / `CRAWMUX_INSTANCE_ID` /
//! `CRAWMUX_STATUS_TOKEN`) is given **only** to a recognized Claude. A generic
//! program — or a shell, or a Claude that a generic program spawns — gets none of
//! it, and any value inherited from the host's own environment is **explicitly
//! cleared**, so an unrelated process can never report into this instance's status
//! socket (§4.4 step 5 / §13). The Claude-specific argv injection (`--session-id` /
//! `--settings`, §4.4/§8.6) is a separate, Claude-gated step and is not built here.

#![cfg(unix)]

use std::fmt;
use std::process::Command;

use crawmux_core::config::{Config, Size};
use crawmux_core::hook::StatusToken;
use crawmux_core::ids::InstanceId;
use crawmux_core::wire::program_basename;

/// The status-hook environment variable names (§4.4 step 5 / §9.4).
const STATUS_ENV_VARS: [&str; 3] = [
    "CRAWMUX_STATUS_SOCK",
    "CRAWMUX_INSTANCE_ID",
    "CRAWMUX_STATUS_TOKEN",
];

/// How crawmux treats the launched program (§4.4 / §8.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgramKind {
    /// A recognized top-level `claude` — gets the status-hook env (and, later, the
    /// Claude argv injection).
    Claude,
    /// Anything else — no status env, no hook integration (reports `UNKNOWN`/`EXITED`
    /// only).
    Generic,
}

impl ProgramKind {
    /// Recognize the kind from the spawned program's `argv` (its `argv[0]` basename)
    /// against the configured Claude program name (default `"claude"`).
    #[must_use]
    pub fn detect(argv: &[String], claude_program: &str) -> Self {
        let spawned = program_basename(argv);
        // Compare basenames so `/opt/x/claude` and `claude` both match.
        let claude = program_basename(std::slice::from_ref(&claude_program.to_string()));
        if !spawned.is_empty() && spawned == claude {
            Self::Claude
        } else {
            Self::Generic
        }
    }
}

/// The hook-status parameters handed to a recognized Claude (§4.4 step 5). The
/// per-spawn [`StatusToken`] is a secret; its own `Debug` redacts it, so `Debug` on
/// `StatusEnv` (and direct field access) cannot leak it to a log (§13).
#[derive(Debug, Clone)]
pub struct StatusEnv {
    /// The status socket path (`$RT/<id>.status.sock`).
    pub sock_path: String,
    /// The instance id.
    pub instance_id: InstanceId,
    /// The per-spawn status token (a CSPRNG secret, §9.4/§13).
    pub token: StatusToken,
}

/// Environment variable values whose **value** is a secret and must be redacted in
/// `Debug` (§13).
fn is_secret_env(name: &str) -> bool {
    name == "CRAWMUX_STATUS_TOKEN"
}

/// The child environment mutations (§4.4 step 5): variables to set, and variables to
/// clear from the inherited environment. Apply with [`ChildEnv::apply`].
///
/// `Debug` redacts secret values (the status token, §13).
#[derive(Clone, PartialEq, Eq)]
pub struct ChildEnv {
    /// Variables to set on the child.
    pub set: Vec<(String, String)>,
    /// Variables to remove from the inherited environment (so they cannot leak in).
    pub unset: Vec<String>,
}

impl fmt::Debug for ChildEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let set = self.set.iter().map(|(k, v)| {
            let shown = if is_secret_env(k) {
                "<redacted>"
            } else {
                v.as_str()
            };
            (k.as_str(), shown)
        });
        f.debug_struct("ChildEnv")
            .field("set", &set.collect::<Vec<_>>())
            .field("unset", &self.unset)
            .finish()
    }
}

impl ChildEnv {
    /// Apply these mutations to a [`Command`] (which otherwise inherits the host's
    /// environment).
    pub fn apply(&self, cmd: &mut Command) {
        for name in &self.unset {
            cmd.env_remove(name);
        }
        for (k, v) in &self.set {
            cmd.env(k, v);
        }
    }
}

/// Build the child environment (§4.4 step 5). `TERM`/`COLORTERM` are always set; the
/// status-hook env is set **only** for [`ProgramKind::Claude`] with a `status`
/// present, and is otherwise **cleared** from the inherited environment so a generic
/// program (or a Claude descendant of one) can never report into this instance.
#[must_use]
pub fn child_env(kind: ProgramKind, status: Option<&StatusEnv>) -> ChildEnv {
    let mut set = vec![
        ("TERM".to_string(), "xterm-256color".to_string()),
        ("COLORTERM".to_string(), "truecolor".to_string()),
    ];
    match (kind, status) {
        (ProgramKind::Claude, Some(s)) => {
            set.push(("CRAWMUX_STATUS_SOCK".to_string(), s.sock_path.clone()));
            set.push(("CRAWMUX_INSTANCE_ID".to_string(), s.instance_id.to_string()));
            set.push((
                "CRAWMUX_STATUS_TOKEN".to_string(),
                s.token.as_str().to_string(),
            ));
            // We are setting the status env explicitly; nothing to clear.
            ChildEnv {
                set,
                unset: Vec::new(),
            }
        }
        _ => {
            // Generic (or Claude with hooks disabled): never carry a status env —
            // clear any value inherited from the host's environment.
            ChildEnv {
                set,
                unset: STATUS_ENV_VARS.iter().map(|s| (*s).to_string()).collect(),
            }
        }
    }
}

/// Resolve the PTY/grid size: the `--size` request if present, else the configured
/// `default_size`, in both cases **clamped to the grid caps** via
/// [`Config::clamp_to_caps`] (§7.3/§14). This is the startup half of `max_cells`
/// enforcement — it makes the live grid provably `≤ max_cells` cells, which the
/// per-frame budget ([`Config::derived_max_frame_bytes`]) relies on. `default_size` is
/// validated to fit every cap, so the no-request path returns it unchanged.
///
/// AIDEV-NOTE: whoever populates `LaunchSpec.size` MUST go through this (not a raw
/// `--size`), and the M5 controller `Resize` handler MUST clamp the same way, or an
/// over-`max_cells` grid could reach the wire and overflow the derived frame budget.
#[must_use]
pub fn resolve_size(requested: Option<Size>, cfg: &Config) -> Size {
    cfg.clamp_to_caps(requested.unwrap_or(cfg.default_size))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn detect_recognizes_claude_by_basename() {
        assert_eq!(
            ProgramKind::detect(&argv(&["claude"]), "claude"),
            ProgramKind::Claude
        );
        assert_eq!(
            ProgramKind::detect(&argv(&["/opt/anthropic/claude", "--x"]), "claude"),
            ProgramKind::Claude
        );
        assert_eq!(
            ProgramKind::detect(&argv(&["bash"]), "claude"),
            ProgramKind::Generic
        );
        assert_eq!(
            ProgramKind::detect(&argv(&[]), "claude"),
            ProgramKind::Generic
        );
        // A configurable claude name.
        assert_eq!(
            ProgramKind::detect(&argv(&["claude-next"]), "claude-next"),
            ProgramKind::Claude
        );
    }

    fn status() -> StatusEnv {
        StatusEnv {
            sock_path: "/run/u/crawmux/ABCDEFGH.status.sock".into(),
            instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
            token: StatusToken::new("tok-secret"),
        }
    }

    #[test]
    fn generic_program_gets_no_status_env_and_clears_inherited() {
        let env = child_env(ProgramKind::Generic, Some(&status()));
        // TERM/COLORTERM present.
        assert!(env
            .set
            .iter()
            .any(|(k, v)| k == "TERM" && v == "xterm-256color"));
        assert!(env.set.iter().any(|(k, _)| k == "COLORTERM"));
        // NO status vars set.
        assert!(!env.set.iter().any(|(k, _)| k.starts_with("CRAWMUX_")));
        // ALL status vars cleared from the inherited env (the §4.4 isolation gate).
        for v in STATUS_ENV_VARS {
            assert!(env.unset.contains(&v.to_string()), "must clear {v}");
        }
    }

    #[test]
    fn claude_gets_the_status_env() {
        let s = status();
        let env = child_env(ProgramKind::Claude, Some(&s));
        assert!(env.unset.is_empty());
        assert!(env
            .set
            .iter()
            .any(|(k, v)| k == "CRAWMUX_STATUS_SOCK" && *v == s.sock_path));
        assert!(env
            .set
            .iter()
            .any(|(k, v)| k == "CRAWMUX_INSTANCE_ID" && *v == s.instance_id.to_string()));
        assert!(env
            .set
            .iter()
            .any(|(k, v)| k == "CRAWMUX_STATUS_TOKEN" && v == s.token.as_str()));
    }

    #[test]
    fn claude_without_a_status_env_still_clears_it() {
        // Claude recognized but hooks disabled (no StatusEnv) → no status vars, and
        // the inherited ones are cleared.
        let env = child_env(ProgramKind::Claude, None);
        assert!(!env.set.iter().any(|(k, _)| k.starts_with("CRAWMUX_")));
        assert_eq!(env.unset.len(), STATUS_ENV_VARS.len());
    }

    #[test]
    fn debug_redacts_the_status_token() {
        let s = status();
        assert!(
            !format!("{s:?}").contains("tok-secret"),
            "StatusEnv Debug leaks token"
        );
        let env = child_env(ProgramKind::Claude, Some(&s));
        let dbg = format!("{env:?}");
        assert!(
            !dbg.contains("tok-secret"),
            "ChildEnv Debug leaks token: {dbg}"
        );
        // Non-secret values are still shown.
        assert!(dbg.contains("xterm-256color"));
    }

    #[test]
    fn apply_sets_and_removes_on_the_command() {
        use std::ffi::OsStr;
        // Generic → the status vars are REMOVED from the child's env (the gate).
        let mut cmd = Command::new("/bin/true");
        child_env(ProgramKind::Generic, Some(&status())).apply(&mut cmd);
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(
            envs.contains(&(OsStr::new("TERM"), Some(OsStr::new("xterm-256color")))),
            "TERM set: {envs:?}"
        );
        assert!(
            envs.contains(&(OsStr::new("CRAWMUX_STATUS_TOKEN"), None)),
            "status token must be REMOVED from a generic child's env: {envs:?}"
        );

        // Claude → the status vars are set.
        let mut cmd = Command::new("/bin/true");
        child_env(ProgramKind::Claude, Some(&status())).apply(&mut cmd);
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(
            envs.contains(&(
                OsStr::new("CRAWMUX_STATUS_TOKEN"),
                Some(OsStr::new("tok-secret"))
            )),
            "claude gets the status token: {envs:?}"
        );
    }

    #[test]
    fn apply_sets_win_over_unset_for_an_overlapping_name() {
        use std::ffi::OsStr;
        // remove-then-set contract: a name in both lists ends up set.
        let env = ChildEnv {
            set: vec![("X".to_string(), "v".to_string())],
            unset: vec!["X".to_string()],
        };
        let mut cmd = Command::new("/bin/true");
        env.apply(&mut cmd);
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(
            envs.contains(&(OsStr::new("X"), Some(OsStr::new("v")))),
            "{envs:?}"
        );
    }

    #[test]
    fn resolve_size_clamps_request_else_defaults() {
        let cfg = Config::default();
        // No request → the (cap-fitting) default_size, unchanged.
        assert_eq!(resolve_size(None, &cfg), cfg.default_size);
        // An in-bounds request is preserved.
        let ok = Size {
            cols: 120,
            rows: 40,
        };
        assert_eq!(resolve_size(Some(ok), &cfg), ok);
        // An over-cap request is clamped to the caps (default 400×160, area 64000 fits).
        let big = resolve_size(
            Some(Size {
                cols: 9999,
                rows: 9999,
            }),
            &cfg,
        );
        assert_eq!((big.cols, big.rows), (cfg.max_cols, cfg.max_rows));
    }
}
