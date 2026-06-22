//! Layered configuration (spec §14).
//!
//! Resolution: built-in [`Config::default`] < `$XDG_CONFIG_HOME/crawmux/config.toml`
//! < environment (`CRAWMUX_*`) < command-line flags (merged by the caller). All
//! durations are stored as plain integers with unit-suffixed field names so the
//! TOML/env forms are obvious (`heartbeat_secs = 5`); convert with the helper
//! methods.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use figment::providers::{Env, Format, Serialized, Toml};
use figment::Figment;
use serde::{Deserialize, Serialize};

/// A terminal size (cols × rows), §14 `default_size`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Size {
    pub cols: u16,
    pub rows: u16,
}

/// Operator key-binding overrides (§6.5/§14). The detach chord + observer pan
/// keys are explicit (caught for typos); the rest of the dashboard keymap is an
/// open `action → key` map the viewer (M5) applies over its built-in defaults.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Keybindings {
    /// The attached-view detach chord (§6.3).
    pub detach_chord: String,
    /// Observer pan keys (§6.4).
    pub pan_left: String,
    pub pan_right: String,
    pub pan_up: String,
    pub pan_down: String,
    /// Dashboard keymap overrides (`action → key`); empty = use the §6.5
    /// defaults. An open map (no `deny_unknown_fields`) so the viewer owns the
    /// action vocabulary.
    pub dashboard: BTreeMap<String, String>,
}

impl Default for Keybindings {
    fn default() -> Self {
        Self {
            detach_chord: "ctrl-a d".to_string(),
            pan_left: "h".to_string(),
            pan_right: "l".to_string(),
            pan_up: "k".to_string(),
            pan_down: "j".to_string(),
            dashboard: BTreeMap::new(),
        }
    }
}

/// How the crawmux status hooks are delivered to Claude (§8.3/§14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HookInstallMode {
    /// Per-invocation `--settings` injection (default; leaves normal Claude use
    /// untouched).
    #[default]
    PerInvocation,
    /// A persistent global settings bundle (installed via `crawmux init`).
    GlobalBundle,
}

/// Which VT backend the host uses (§7.2/§14).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VtBackend {
    /// libghostty-vt — the v1 runtime default (D29).
    #[default]
    GhosttyVt,
    /// `alacritty_terminal` — cross-check / degraded fallback.
    Alacritty,
    /// `vt100` — dev/test fallback.
    Vt100,
}

/// The full configuration (§14). Every field has a built-in default; the layered
/// loaders override them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    // --- paths / identity ---
    /// Explicit runtime-dir override (resolution per §13; see
    /// [`Config::resolve_runtime_dir`]).
    pub runtime_dir: Option<PathBuf>,
    /// Human-readable host label override (else the system hostname).
    pub host_label: Option<String>,
    /// Default program to run.
    pub program: String,
    /// Default terminal size when `--size` is omitted (§14).
    pub default_size: Size,

    // --- coordinator ---
    /// Auto-start a Coordinator if none is running.
    pub coordinator_autostart: bool,
    /// Auto-started Coordinator self-exits after this idle period (`None` = never).
    pub coordinator_idle_shutdown_secs: Option<u64>,

    // --- hooks ---
    pub hook_install_mode: HookInstallMode,
    /// Install the global bundle automatically on first `run` (default off).
    pub auto_install_on_first_run: bool,

    // --- persistence ---
    /// Persist raw hook `detail` to the Store (default off — secret risk, §13).
    pub persist_detail: bool,
    /// Persist the full `argv` vector (default off, D37 — command-line secrets).
    pub persist_argv: bool,
    /// Keep an EXITED instance this long before auto-finalizing (`None` = keep
    /// until dismissed).
    pub exited_linger_secs: Option<u64>,
    /// Status-history retention: keep at most this many days (`None` = no day
    /// cap) and this many events per instance (`None` = no event cap), §12.
    pub history_retention_days: Option<u32>,
    pub history_retention_events: Option<u32>,

    // --- liveness (§5.5) ---
    pub heartbeat_secs: u64,
    pub missed_heartbeat_threshold: u32,
    pub restart_grace_secs: u64,

    // --- status timeouts (§8) ---
    /// STARTING→UNKNOWN timeout for a `claude` session (non-claude is immediate).
    pub starting_timeout_claude_secs: u64,
    pub working_stall_secs: u64,
    /// PENDING_IDLE settle window (§8.2).
    pub pending_idle_settle_ms: u64,
    pub reconciler_secs: u64,

    // --- coordination ---
    pub reserve_id_ttl_secs: u64,
    pub hello_deadline_secs: u64,
    pub election_attempt_cap: u32,
    pub election_poll_backoff_ms: u64,

    // --- rendering / frames (§7.3/§7.4) ---
    /// Send a full snapshot when the per-tick dirty fraction exceeds this.
    pub delta_dirty_fraction: f64,
    pub kill_grace_secs: u64,
    pub per_viewer_write_deadline_secs: u64,
    /// Hard per-frame ceiling; a config whose derived worst-case snapshot exceeds
    /// it is rejected at startup ([`Config::validate`]).
    pub hard_frame_ceiling_bytes: usize,
    pub max_cols: u16,
    pub max_rows: u16,
    pub max_cells: u32,
    pub max_glyph_bytes: usize,
    pub max_paste_bytes: usize,

    // --- backend / debug / logging ---
    pub vt_backend: VtBackend,
    pub debug_protocol: bool,
    /// Log level/targets — a `tracing` env-filter directive (e.g. `info`,
    /// `crawmux=debug`). The §16 file subscriber (added with the logging unit)
    /// reads this.
    pub log_filter: String,

    // --- keybindings (§6.5/§14) ---
    /// Key-binding overrides (detach chord, observer pan, dashboard keymap). The
    /// viewer (M5) applies the dashboard map over its built-in §6.5 defaults.
    pub keybindings: Keybindings,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            runtime_dir: None,
            host_label: None,
            program: "claude".to_string(),
            default_size: Size { cols: 80, rows: 24 },

            coordinator_autostart: true,
            coordinator_idle_shutdown_secs: None,

            hook_install_mode: HookInstallMode::PerInvocation,
            auto_install_on_first_run: false,

            persist_detail: false,
            persist_argv: false,
            exited_linger_secs: None,
            history_retention_days: Some(30),
            history_retention_events: Some(1000),

            heartbeat_secs: 5,
            missed_heartbeat_threshold: 3,
            restart_grace_secs: 10,

            starting_timeout_claude_secs: 60,
            working_stall_secs: 120,
            pending_idle_settle_ms: 1500,
            reconciler_secs: 30,

            reserve_id_ttl_secs: 30,
            hello_deadline_secs: 5,
            election_attempt_cap: 10,
            election_poll_backoff_ms: 500,

            delta_dirty_fraction: 0.5,
            kill_grace_secs: 5,
            per_viewer_write_deadline_secs: 5,
            hard_frame_ceiling_bytes: 16 * 1024 * 1024,
            max_cols: 400,
            max_rows: 160,
            max_cells: 64_000,
            max_glyph_bytes: 64,
            max_paste_bytes: 1024 * 1024,

            vt_backend: VtBackend::default(),
            debug_protocol: false,
            log_filter: "info".to_string(),

            keybindings: Keybindings::default(),
        }
    }
}

/// Why a configuration was rejected at startup.
#[derive(Debug, Clone, PartialEq)]
pub enum ConfigError {
    /// The derived worst-case snapshot frame exceeds `hard_frame_ceiling_bytes`.
    FrameCeilingExceeded { derived: usize, ceiling: usize },
    /// `max_cells` exceeds `max_cols * max_rows`.
    CellsExceedGrid { max_cells: u32, grid: u32 },
    /// `hard_frame_ceiling_bytes` is above the wire layer's absolute cap
    /// ([`ABSOLUTE_FRAME_CEILING_BYTES`]).
    CeilingAboveAbsolute { ceiling: usize, absolute: usize },
    /// `delta_dirty_fraction` is not in (0.0, 1.0].
    BadDirtyFraction(f64),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameCeilingExceeded { derived, ceiling } => write!(
                f,
                "derived worst-case frame {derived} B exceeds the hard ceiling {ceiling} B \
                 (lower max_cols/max_rows/max_glyph_bytes or raise hard_frame_ceiling_bytes)"
            ),
            Self::CellsExceedGrid { max_cells, grid } => {
                write!(f, "max_cells {max_cells} exceeds max_cols*max_rows {grid}")
            }
            Self::CeilingAboveAbsolute { ceiling, absolute } => write!(
                f,
                "hard_frame_ceiling_bytes {ceiling} B is above the wire layer's absolute \
                 cap {absolute} B"
            ),
            Self::BadDirtyFraction(v) => {
                write!(f, "delta_dirty_fraction {v} must be in (0.0, 1.0]")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// A generous per-cell worst-case wire size (glyph bytes + len-prefix + fg/bg +
/// attrs + width), used to derive the worst-case snapshot frame (§7.3).
const PER_CELL_OVERHEAD: usize = 16;

/// The **absolute** hard frame ceiling (§7.3/§9). The wire layer
/// (`crawmux_proto::codec`) clamps every channel's `max_frame_length` to this, so an
/// operator-set `hard_frame_ceiling_bytes` above it would let `validate()` accept a
/// budget the framing then rejects. `validate()` therefore refuses a ceiling above
/// this. **Must equal `crawmux_proto::codec::FRAME_CEILING`** (which re-uses it).
pub const ABSOLUTE_FRAME_CEILING_BYTES: usize = 16 * 1024 * 1024; // 16 MiB

impl Config {
    /// Build the layered figment: defaults < TOML (if present) < env (`CRAWMUX_*`).
    /// The caller merges command-line flags at the top with `.merge(...)`.
    #[must_use]
    pub fn figment(toml: Option<&Path>) -> Figment {
        let mut f = Figment::from(Serialized::defaults(Config::default()));
        if let Some(p) = toml {
            f = f.merge(Toml::file(p));
        }
        f.merge(
            // AIDEV-NOTE: these CRAWMUX_* env vars are the hook/protocol channel
            // (§9.4/§8.6), NOT config — ignore them so a hook-bearing environment
            // doesn't fail config extraction under `deny_unknown_fields`. This is
            // the COMPLETE non-config set per the spec (CRAWMUX_RUNTIME_DIR *is*
            // config). Any new non-config CRAWMUX_ var MUST be added here.
            Env::prefixed("CRAWMUX_").ignore(&[
                "status_sock",
                "instance_id",
                "status_token",
                "injected_hooks",
            ]),
        )
    }

    /// Load + validate the layered config (defaults < TOML < env). For the CLI,
    /// prefer building the [`Config::figment`] and merging flags before extract.
    pub fn load(toml: Option<&Path>) -> Result<Config, Box<dyn std::error::Error>> {
        let cfg: Config = Self::figment(toml).extract()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Reject a config whose derived worst-case frame would breach the ceiling or
    /// whose bounds are inconsistent (§7.3 startup rejection).
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !(self.delta_dirty_fraction > 0.0 && self.delta_dirty_fraction <= 1.0) {
            return Err(ConfigError::BadDirtyFraction(self.delta_dirty_fraction));
        }
        // A ceiling above the wire layer's hard cap would let an over-ceiling budget
        // validate here yet be clamped (and thus rejected) by the framing — keep the
        // two ceilings consistent (§7.3/§9).
        if self.hard_frame_ceiling_bytes > ABSOLUTE_FRAME_CEILING_BYTES {
            return Err(ConfigError::CeilingAboveAbsolute {
                ceiling: self.hard_frame_ceiling_bytes,
                absolute: ABSOLUTE_FRAME_CEILING_BYTES,
            });
        }
        let grid = u32::from(self.max_cols) * u32::from(self.max_rows);
        if self.max_cells > grid {
            return Err(ConfigError::CellsExceedGrid {
                max_cells: self.max_cells,
                grid,
            });
        }
        let derived = self.derived_max_frame_bytes();
        if derived > self.hard_frame_ceiling_bytes {
            return Err(ConfigError::FrameCeilingExceeded {
                derived,
                ceiling: self.hard_frame_ceiling_bytes,
            });
        }
        Ok(())
    }

    /// The analytic worst-case `ScreenSnapshot` frame size for these caps
    /// (`max_cols·max_rows × (max_glyph_bytes + per-cell overhead) + header + title cap`).
    ///
    /// Uses the full **grid area** (`max_cols × max_rows`), not `max_cells`: a snapshot
    /// carries one cell per grid position, and the live grid is bounded by its dimension
    /// caps. `max_cells` is `≤` the grid area (validated) but is **not** enforced as a
    /// runtime clamp on the grid, so budgeting `max_cells` could under-size the frame —
    /// the grid area is the true upper bound on a snapshot's cell count.
    /// AIDEV-QUESTION: is `max_cells` meant to clamp the live grid (a memory cap below
    /// the dimensions) — which would need enforcement in size resolution/resize — or is
    /// it advisory? The budget is sound either way (it uses the looser grid-area bound).
    ///
    /// The `+ MAX_TITLE_BYTES` term is the program-set-title allowance: the host
    /// caps the title to [`MAX_TITLE_BYTES`](crate::screen::MAX_TITLE_BYTES) when
    /// building a snapshot, so including it here keeps the "a full `ScreenSnapshot`
    /// always fits the budget" guarantee (§7.3/§7.4) analytically true.
    ///
    /// Fully **saturating**: `max_cols`/`max_rows`/`max_glyph_bytes` are operator-
    /// settable (env/TOML), so an absurd value must saturate to `usize::MAX` (→ a clean
    /// `FrameCeilingExceeded`), never panic (debug) or wrap (release) into a tiny
    /// value that `validate()` would wrongly accept.
    #[must_use]
    pub fn derived_max_frame_bytes(&self) -> usize {
        const HEADER: usize = 256;
        (self.max_cols as usize)
            .saturating_mul(self.max_rows as usize)
            .saturating_mul(self.max_glyph_bytes.saturating_add(PER_CELL_OVERHEAD))
            .saturating_add(HEADER)
            .saturating_add(crate::screen::MAX_TITLE_BYTES)
    }

    /// Resolve the runtime directory `$RT` per §13. An explicit override
    /// (`--runtime-dir` / `CRAWMUX_RUNTIME_DIR` / config, already layered into
    /// `runtime_dir`) is used as-is; otherwise `$XDG_RUNTIME_DIR/crawmux`, else a
    /// private `$XDG_STATE_HOME/crawmux/run` (never silently `/run/user/$uid`).
    #[must_use]
    pub fn resolve_runtime_dir(&self) -> PathBuf {
        if let Some(rd) = &self.runtime_dir {
            return rd.clone();
        }
        if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|s| !s.is_empty()) {
            return PathBuf::from(xdg).join("crawmux");
        }
        state_home().join("crawmux").join("run")
    }

    /// The persistence root (`$XDG_STATE_HOME/crawmux`), §13.
    #[must_use]
    pub fn state_dir(&self) -> PathBuf {
        state_home().join("crawmux")
    }

    /// The config root (`$XDG_CONFIG_HOME/crawmux`), §13.
    #[must_use]
    pub fn config_dir() -> PathBuf {
        let base = std::env::var_os("XDG_CONFIG_HOME")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home().join(".config"));
        base.join("crawmux")
    }

    // --- duration accessors ---
    #[must_use]
    pub fn heartbeat(&self) -> Duration {
        Duration::from_secs(self.heartbeat_secs)
    }
    #[must_use]
    pub fn pending_idle_settle(&self) -> Duration {
        Duration::from_millis(self.pending_idle_settle_ms)
    }
    #[must_use]
    pub fn hello_deadline(&self) -> Duration {
        Duration::from_secs(self.hello_deadline_secs)
    }
    #[must_use]
    pub fn reserve_id_ttl(&self) -> Duration {
        Duration::from_secs(self.reserve_id_ttl_secs)
    }
    #[must_use]
    pub fn working_stall(&self) -> Duration {
        Duration::from_secs(self.working_stall_secs)
    }
    #[must_use]
    pub fn restart_grace(&self) -> Duration {
        Duration::from_secs(self.restart_grace_secs)
    }
    #[must_use]
    pub fn reconciler(&self) -> Duration {
        Duration::from_secs(self.reconciler_secs)
    }
    #[must_use]
    pub fn kill_grace(&self) -> Duration {
        Duration::from_secs(self.kill_grace_secs)
    }
    #[must_use]
    pub fn per_viewer_write_deadline(&self) -> Duration {
        Duration::from_secs(self.per_viewer_write_deadline_secs)
    }
    #[must_use]
    pub fn election_poll_backoff(&self) -> Duration {
        Duration::from_millis(self.election_poll_backoff_ms)
    }
    #[must_use]
    pub fn starting_timeout_claude(&self) -> Duration {
        Duration::from_secs(self.starting_timeout_claude_secs)
    }
    /// The EXITED linger timeout, if a finite one is configured.
    #[must_use]
    pub fn exited_linger(&self) -> Option<Duration> {
        self.exited_linger_secs.map(Duration::from_secs)
    }
    /// The Coordinator idle-shutdown timeout, if configured.
    #[must_use]
    pub fn coordinator_idle_shutdown(&self) -> Option<Duration> {
        self.coordinator_idle_shutdown_secs.map(Duration::from_secs)
    }
}

/// `$XDG_STATE_HOME` or `~/.local/state`.
fn state_home() -> PathBuf {
    std::env::var_os("XDG_STATE_HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".local").join("state"))
}

/// `$HOME` (falls back to the current dir only if unset, which is degenerate).
fn home() -> PathBuf {
    std::env::var_os("HOME")
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

#[cfg(test)]
mod tests {
    // figment::Error (the Jail closure's Err type) is large; that's the test
    // API's signature, not something we control.
    #![allow(clippy::result_large_err)]
    use super::*;

    #[test]
    fn defaults_match_spec() {
        let c = Config::default();
        assert_eq!(c.program, "claude");
        assert_eq!(c.default_size, Size { cols: 80, rows: 24 });
        assert_eq!(c.keybindings.detach_chord, "ctrl-a d");
        assert_eq!(c.log_filter, "info");
        assert!(c.coordinator_autostart);
        assert!(!c.persist_argv);
        assert!(!c.persist_detail);
        assert_eq!(c.heartbeat_secs, 5);
        assert_eq!(c.missed_heartbeat_threshold, 3);
        assert_eq!(c.starting_timeout_claude_secs, 60);
        assert_eq!(c.working_stall_secs, 120);
        assert_eq!(c.pending_idle_settle_ms, 1500);
        assert_eq!(c.reserve_id_ttl_secs, 30);
        assert_eq!(c.delta_dirty_fraction, 0.5);
        assert_eq!(
            (c.max_cols, c.max_rows, c.max_cells, c.max_glyph_bytes),
            (400, 160, 64_000, 64)
        );
        assert_eq!(c.hard_frame_ceiling_bytes, 16 * 1024 * 1024);
        assert_eq!(c.vt_backend, VtBackend::GhosttyVt);
        c.validate().expect("defaults are valid");
    }

    #[test]
    fn default_derived_frame_is_under_ceiling() {
        let c = Config::default();
        // 64000 * (64+16) + 256 + MAX_TITLE_BYTES ≈ 5.1 MB, under the 16 MiB ceiling.
        assert!(c.derived_max_frame_bytes() < c.hard_frame_ceiling_bytes);
    }

    #[test]
    fn derived_frame_includes_title_allowance() {
        use crate::screen::MAX_TITLE_BYTES;
        let c = Config::default();
        // The derived budget reserves room for a worst-case (fully-capped) title,
        // so a full snapshot carrying a MAX_TITLE_BYTES title still fits (§7.3/§7.4).
        let cells_part =
            (c.max_cols as usize) * (c.max_rows as usize) * (c.max_glyph_bytes + PER_CELL_OVERHEAD);
        let without_title = cells_part + 256; // grid-area cells + HEADER
        assert_eq!(
            c.derived_max_frame_bytes(),
            without_title + MAX_TITLE_BYTES,
            "derived budget must include the MAX_TITLE_BYTES title allowance"
        );
    }

    #[test]
    fn validate_rejects_oversized_grid() {
        // 1e6 * (4096+16) ≈ 4.1 GB >> 16 MiB.
        let c = Config {
            max_glyph_bytes: 4096,
            max_cells: 1_000_000,
            max_cols: 2000,
            max_rows: 2000,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::FrameCeilingExceeded { .. })
        ));
    }

    #[test]
    fn derived_budget_uses_grid_area_not_max_cells() {
        // A config whose max_cells is below the grid area must still budget the FULL
        // grid — the live grid is bounded by its dimensions, not max_cells, and isn't
        // clamped to it — so a full snapshot can never overflow the derived budget.
        use crate::screen::MAX_TITLE_BYTES;
        let c = Config {
            max_cols: 100,
            max_rows: 100,
            max_cells: 1,
            ..Config::default()
        };
        let grid_area = 100 * 100;
        let expected = grid_area * (c.max_glyph_bytes + PER_CELL_OVERHEAD) + 256 + MAX_TITLE_BYTES;
        assert_eq!(c.derived_max_frame_bytes(), expected);
        assert!(
            c.derived_max_frame_bytes()
                > (c.max_cells as usize) * (c.max_glyph_bytes + PER_CELL_OVERHEAD),
            "budget must exceed a max_cells-only budget"
        );
    }

    #[test]
    fn validate_rejects_a_ceiling_above_the_absolute_cap() {
        let c = Config {
            hard_frame_ceiling_bytes: ABSOLUTE_FRAME_CEILING_BYTES + 1,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::CeilingAboveAbsolute { .. })
        ));
        // The default ceiling (== the absolute cap) is accepted.
        assert_eq!(
            Config::default().hard_frame_ceiling_bytes,
            ABSOLUTE_FRAME_CEILING_BYTES
        );
    }

    #[test]
    fn validate_rejects_pathological_glyph_bytes_without_overflow() {
        // An absurd operator-set value must saturate to a clean rejection — never
        // panic (debug) or wrap to a tiny accepted value (release).
        let c = Config {
            max_glyph_bytes: usize::MAX,
            ..Config::default()
        };
        assert_eq!(c.derived_max_frame_bytes(), usize::MAX);
        assert!(matches!(
            c.validate(),
            Err(ConfigError::FrameCeilingExceeded { .. })
        ));
    }

    #[test]
    fn validate_rejects_cells_over_grid_and_bad_fraction() {
        // 64001 > 400*160 = 64000.
        let c = Config {
            max_cells: 64_001,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::CellsExceedGrid { .. })
        ));

        let c = Config {
            delta_dirty_fraction: 1.5,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::BadDirtyFraction(_))
        ));
    }

    #[test]
    fn layering_toml_then_env_precedence() {
        figment::Jail::expect_with(|jail| {
            jail.create_file(
                "config.toml",
                r#"
                program = "from-toml"
                heartbeat_secs = 9
                persist_argv = true
                "#,
            )?;
            // TOML overrides the default.
            let c: Config = Config::figment(Some(Path::new("config.toml"))).extract()?;
            assert_eq!(c.program, "from-toml");
            assert_eq!(c.heartbeat_secs, 9);
            assert!(c.persist_argv);

            // env overrides TOML.
            jail.set_env("CRAWMUX_HEARTBEAT_SECS", "11");
            jail.set_env("CRAWMUX_PROGRAM", "from-env");
            let c: Config = Config::figment(Some(Path::new("config.toml"))).extract()?;
            assert_eq!(c.heartbeat_secs, 11, "env beats toml");
            assert_eq!(c.program, "from-env");
            assert!(c.persist_argv, "toml value survives where env is unset");
            Ok(())
        });
    }

    #[test]
    fn flags_layer_wins_over_env() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("CRAWMUX_PROGRAM", "from-env");
            // The CLI merges a flag layer at the top.
            let flags = Serialized::default("program", "from-flag");
            let c: Config = Config::figment(None).merge(flags).extract()?;
            assert_eq!(c.program, "from-flag");
            Ok(())
        });
    }

    #[test]
    fn unknown_key_is_rejected() {
        figment::Jail::expect_with(|jail| {
            jail.create_file("config.toml", "bogus_key = 1\n")?;
            let r: Result<Config, _> = Config::figment(Some(Path::new("config.toml"))).extract();
            assert!(r.is_err(), "deny_unknown_fields rejects typos");
            Ok(())
        });
    }

    #[test]
    fn default_size_and_keybindings_are_settable() {
        figment::Jail::expect_with(|jail| {
            jail.create_file(
                "config.toml",
                r#"
                default_size = { cols = 120, rows = 40 }
                log_filter = "crawmux=debug"
                [keybindings]
                detach_chord = "ctrl-b d"
                [keybindings.dashboard]
                kill = "X"
                "#,
            )?;
            let c: Config = Config::figment(Some(Path::new("config.toml"))).extract()?;
            assert_eq!(
                c.default_size,
                Size {
                    cols: 120,
                    rows: 40
                }
            );
            assert_eq!(c.log_filter, "crawmux=debug");
            assert_eq!(c.keybindings.detach_chord, "ctrl-b d");
            assert_eq!(c.keybindings.pan_left, "h"); // default preserved
            assert_eq!(
                c.keybindings.dashboard.get("kill").map(String::as_str),
                Some("X")
            );
            Ok(())
        });
    }

    #[test]
    fn hook_env_vars_do_not_break_config_extraction() {
        figment::Jail::expect_with(|jail| {
            // A hook-bearing environment must not poison config (deny_unknown).
            jail.set_env("CRAWMUX_STATUS_SOCK", "/run/u/1000/crawmux/x.status.sock");
            jail.set_env("CRAWMUX_INSTANCE_ID", "ABCDEFGH");
            jail.set_env("CRAWMUX_STATUS_TOKEN", "deadbeef");
            jail.set_env("CRAWMUX_INJECTED_HOOKS", "1");
            jail.set_env("CRAWMUX_HEARTBEAT_SECS", "7"); // a real config key still works
            let c: Config = Config::figment(None).extract()?;
            assert_eq!(c.heartbeat_secs, 7);
            Ok(())
        });
    }

    #[test]
    fn runtime_dir_resolution_order() {
        figment::Jail::expect_with(|jail| {
            // 1) explicit override wins.
            let c = Config {
                runtime_dir: Some(PathBuf::from("/custom/rt")),
                ..Config::default()
            };
            assert_eq!(c.resolve_runtime_dir(), PathBuf::from("/custom/rt"));

            // 2) else $XDG_RUNTIME_DIR/crawmux.
            jail.set_env("XDG_RUNTIME_DIR", "/run/user/1000");
            let c = Config::default();
            assert_eq!(
                c.resolve_runtime_dir(),
                PathBuf::from("/run/user/1000/crawmux")
            );

            // 3) else $XDG_STATE_HOME/crawmux/run.
            jail.set_env("XDG_RUNTIME_DIR", "");
            jail.set_env("XDG_STATE_HOME", "/home/u/.local/state");
            let c = Config::default();
            assert_eq!(
                c.resolve_runtime_dir(),
                PathBuf::from("/home/u/.local/state/crawmux/run")
            );
            Ok(())
        });
    }
}
