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
    /// `0` disables the flip (§8.1 "long/disabled"): the session stays STARTING until
    /// a hook or the reap moves it.
    pub starting_timeout_claude_secs: u64,
    /// WORKING-stall backstop interval (§8.2). `0` disables the stall diagnostic.
    pub working_stall_secs: u64,
    /// PENDING_IDLE settle window (§8.2).
    pub pending_idle_settle_ms: u64,
    pub reconciler_secs: u64,

    // --- coordination ---
    pub reserve_id_ttl_secs: u64,
    pub hello_deadline_secs: u64,
    /// One-shot Coordinator query deadline (`ls`/`attach`/`kill`/`diag` resolution):
    /// if the Coordinator accepts the connection but does not answer within this, the
    /// CLI reports an actionable "wedged Coordinator" error instead of hanging (§11.3).
    pub query_timeout_secs: u64,
    /// §4.5/§8.6 rejected-generated-`--session-id` relaunch window: after spawning a
    /// recognized `claude` with a crawmux-**generated** `--session-id`, the host watches
    /// this long for a fast **non-zero exit** (a startup rejection of the flag) before
    /// signalling readiness; on such an exit it **relaunches once without `--session-id`**
    /// (token-only `hooks-degraded`) rather than hard-fail the claude path. A fresh UUID is
    /// accepted by current Claude, so this normally never fires — it is a future-version
    /// safety net that costs this much startup latency on an injected claude launch. **`0`
    /// disables** the probe (no relaunch, no added latency). Milliseconds.
    pub session_reject_window_ms: u64,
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
            query_timeout_secs: 10,
            session_reject_window_ms: 500,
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
    /// A grid cap (`max_cols`/`max_rows`/`max_cells`) is zero — the grid must be at
    /// least 1×1 and a zero area cap is unsatisfiable (§7.3).
    ZeroCap { field: &'static str },
    /// `max_cells` is below a per-axis cap, so that axis's full extent could never be
    /// reached (the area cap would always clamp it) — e.g. `max_cells` 200 with
    /// `max_cols` 400 makes a 400-wide grid impossible. Rejected as incoherent so a
    /// per-axis cap is never a silent lie.
    MaxCellsBelowDimension {
        max_cells: u32,
        dimension: u16,
        axis: &'static str,
    },
    /// `default_size` violates a grid cap (zero dimension, exceeds `max_cols`/`max_rows`,
    /// or its area exceeds `max_cells`) — the host could not start at this size.
    DefaultSizeInvalid {
        cols: u16,
        rows: u16,
        reason: &'static str,
    },
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FrameCeilingExceeded { derived, ceiling } => write!(
                f,
                "derived worst-case frame {derived} B exceeds the hard ceiling {ceiling} B \
                 (lower max_cells/max_glyph_bytes or raise hard_frame_ceiling_bytes)"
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
            Self::ZeroCap { field } => write!(f, "grid cap {field} must be >= 1"),
            Self::MaxCellsBelowDimension {
                max_cells,
                dimension,
                axis,
            } => write!(
                f,
                "max_cells {max_cells} is below {axis} {dimension}; the full {axis} extent \
                 could never be reached (raise max_cells or lower {axis})"
            ),
            Self::DefaultSizeInvalid { cols, rows, reason } => {
                write!(f, "default_size {cols}x{rows} {reason}")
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

/// Upper bound on the §4.5 `session_reject_window_ms` (5 s). The probe runs **pre-readiness**
/// (before heartbeats start), so it must stay well under the launcher readiness timeout (~20 s)
/// and the missed-heartbeat window (`heartbeat_secs × missed_heartbeat_threshold`, ~15 s by
/// default); the clamp also keeps `Instant + window` from overflowing. A fast startup rejection
/// manifests in well under a second, so 5 s is already very generous.
pub const SESSION_REJECT_WINDOW_MAX: u64 = 5_000;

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
        // The grid must be at least 1×1 and the area cap satisfiable (§7.3); a zero cap
        // would also make `clamp_to_caps`'s bounds degenerate.
        for (field, is_zero) in [
            ("max_cols", self.max_cols == 0),
            ("max_rows", self.max_rows == 0),
            ("max_cells", self.max_cells == 0),
        ] {
            if is_zero {
                return Err(ConfigError::ZeroCap { field });
            }
        }
        // `max_cells` is the area cap; it must admit at least one full-width row AND one
        // full-height column, else a per-axis cap is an unreachable lie (a 400-col cap
        // under a 200-cell area can never produce a 400-wide grid). This also keeps the
        // "preserve width" `clamp_to_caps` invariant total for every accepted config.
        if u32::from(self.max_cols) > self.max_cells {
            return Err(ConfigError::MaxCellsBelowDimension {
                max_cells: self.max_cells,
                dimension: self.max_cols,
                axis: "max_cols",
            });
        }
        if u32::from(self.max_rows) > self.max_cells {
            return Err(ConfigError::MaxCellsBelowDimension {
                max_cells: self.max_cells,
                dimension: self.max_rows,
                axis: "max_rows",
            });
        }
        let grid = u32::from(self.max_cols) * u32::from(self.max_rows);
        if self.max_cells > grid {
            return Err(ConfigError::CellsExceedGrid {
                max_cells: self.max_cells,
                grid,
            });
        }
        // The configured initial size must itself fit every cap, so the host always has
        // a valid starting grid (no startup clamp) and an impossible default is rejected
        // rather than silently reshaped.
        let (dc, dr) = (self.default_size.cols, self.default_size.rows);
        let default_reason = if dc == 0 || dr == 0 {
            Some("has a zero dimension")
        } else if dc > self.max_cols {
            Some("exceeds max_cols")
        } else if dr > self.max_rows {
            Some("exceeds max_rows")
        } else if u32::from(dc) * u32::from(dr) > self.max_cells {
            Some("area exceeds max_cells")
        } else {
            None
        };
        if let Some(reason) = default_reason {
            return Err(ConfigError::DefaultSizeInvalid {
                cols: dc,
                rows: dr,
                reason,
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
    /// (`max_cells × (max_glyph_bytes + per-cell overhead) + header + title cap`).
    ///
    /// Uses **`max_cells`** — the enforced live-grid **area** cap (§7.3) — not the looser
    /// `max_cols × max_rows` rectangle. A `ScreenSnapshot` carries exactly one cell per
    /// live grid position, and the authoritative grid is bounded to `max_cells` cells
    /// because **every** path that sets its size routes through [`Config::clamp_to_caps`]
    /// (`resolve_size` at startup; the controller `Resize` handler, §6.4). So `max_cells`
    /// is the true upper bound on a snapshot's cell count, and budgeting from it is both
    /// tight and spec-faithful (matches the impl-guide's `max_cells × per-cell-worst-case`).
    ///
    /// AIDEV-NOTE (resolved in the M3 design loop — Codex + antigravity): `max_cells` is
    /// an **enforced** memory/area cap on the live grid, **not advisory**. It bounds the
    /// grid *area* independently of the per-axis *shape* caps (`max_cols`/`max_rows`), so
    /// an operator can allow a wide **or** tall grid without allowing the full rectangle;
    /// since the host fans the full grid to every viewer (§6.4), area × viewers is the
    /// real memory driver. Defense-in-depth for the "a full snapshot always fits the
    /// budget" guarantee is the wire `max_frame_length` backstop (an over-cap frame is
    /// cleanly *rejected*, never silently truncated) — not a looser budget here.
    /// AIDEV-NOTE (M5 ViewerHub — invariant now ENFORCED): every path that sizes the grid
    /// routes through [`Config::clamp_to_caps`] (clamps by `max_cols`/`max_rows` **and**
    /// `max_cells`), so `cells <= max_cells` always holds and this `max_cells`-derived budget
    /// is sound. The two sites: startup `resolve_size` (crawmux-host `launch.rs`, the
    /// startup half) and the controller `Resize` handler (crawmux-host `viewer_hub/mod.rs`,
    /// clamps each requested resize via `clamp_to_caps` — pinned by
    /// `a_controller_resize_is_clamped_and_forwarded_to_the_producer`). Defense-in-depth: the
    /// single snapshot-encode choke point (`send_snapshot` in `viewer_hub/mod.rs`) carries a
    /// `debug_assert!(cols * rows <= max_cells)` so a future clamp-bypass is caught in debug
    /// before it can make this budget unsound.
    ///
    /// The `+ MAX_TITLE_BYTES` term is the program-set-title allowance: the host
    /// caps the title to [`MAX_TITLE_BYTES`](crate::screen::MAX_TITLE_BYTES) when
    /// building a snapshot, so including it here keeps the "a full `ScreenSnapshot`
    /// always fits the budget" guarantee (§7.3/§7.4) analytically true.
    ///
    /// Fully **saturating**: `max_cells`/`max_glyph_bytes` are operator-settable
    /// (env/TOML), so an absurd value must saturate to `usize::MAX` (→ a clean
    /// `FrameCeilingExceeded`), never panic (debug) or wrap (release) into a tiny
    /// value that `validate()` would wrongly accept.
    #[must_use]
    pub fn derived_max_frame_bytes(&self) -> usize {
        const HEADER: usize = 256;
        (self.max_cells as usize)
            .saturating_mul(self.max_glyph_bytes.saturating_add(PER_CELL_OVERHEAD))
            .saturating_add(HEADER)
            .saturating_add(crate::screen::MAX_TITLE_BYTES)
    }

    /// Clamp a requested terminal size to the configured caps (§7.3 "a `Resize` beyond
    /// the cap is **clamped** to it"). Per-axis first (`max_cols`/`max_rows`), then the
    /// **area** cap `max_cells` by **preserving width and shrinking height** — width
    /// reflow is the disruptive axis for a TUI; row count is elastic.
    ///
    /// This is the single enforcement point that makes the live grid provably
    /// `≤ max_cells` cells (the [`derived_max_frame_bytes`](Self::derived_max_frame_bytes)
    /// budget depends on it): `resolve_size` applies it at startup and the controller
    /// `Resize` handler applies it per resize (see the AIDEV-NOTE above).
    ///
    /// **Total** — never panics on any input. The upper bounds are forced `>= 1`, so even
    /// a degenerate *unvalidated* config (a zero cap) returns a `1×1` grid rather than
    /// panicking; [`validate`](Self::validate) rejects such configs up front, so for any
    /// accepted config the `.max(1)` guards are no-ops and step 3 is unreachable.
    #[must_use]
    pub fn clamp_to_caps(&self, req: Size) -> Size {
        let max_cols = self.max_cols.max(1);
        let max_rows = self.max_rows.max(1);
        let max_cells = self.max_cells.max(1); // a 0 area cap is unsatisfiable (validate rejects it)
        let mut cols = req.cols.clamp(1, max_cols);
        let mut rows = req.rows.clamp(1, max_rows);
        // Area cap: preserve width, shrink height. All math in u32; the `.min(max_rows)`
        // bounds the quotient to `u16` range, so the cast never truncates.
        if u32::from(cols) * u32::from(rows) > max_cells {
            let fit = max_cells / u32::from(cols);
            rows = (fit.min(u32::from(max_rows)) as u16).max(1);
        }
        // Defensive totality: only reachable when `cols > max_cells` (an unvalidated
        // config with `max_cells < max_cols`); a validated config makes this dead code.
        if u32::from(cols) * u32::from(rows) > max_cells {
            cols = (max_cells.min(u32::from(max_cols)) as u16).max(1);
            rows = 1;
        }
        Size { cols, rows }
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

    /// The one-shot Coordinator query deadline (§11.3 wedged-Coordinator guard).
    #[must_use]
    pub fn query_timeout(&self) -> Duration {
        Duration::from_secs(self.query_timeout_secs)
    }
    /// The §4.5/§8.6 generated-`--session-id` rejection probe window, if enabled (`0`
    /// disables it — no relaunch, no added launch latency). **Clamped to
    /// [`SESSION_REJECT_WINDOW_MAX`]** so a misconfigured value can neither starve the
    /// launcher readiness / missed-heartbeat budgets (the probe runs pre-readiness, before
    /// heartbeats) nor overflow an `Instant` add.
    #[must_use]
    pub fn session_reject_window(&self) -> Option<Duration> {
        (self.session_reject_window_ms != 0).then(|| {
            Duration::from_millis(self.session_reject_window_ms.min(SESSION_REJECT_WINDOW_MAX))
        })
    }
    #[must_use]
    pub fn reserve_id_ttl(&self) -> Duration {
        Duration::from_secs(self.reserve_id_ttl_secs)
    }
    /// The WORKING-stall interval, if enabled (`0` disables the §8.2 stall
    /// backstop — the one authoritative interpretation of the key; the
    /// StatusEngine takes the `Option` and never sees the sentinel).
    #[must_use]
    pub fn working_stall(&self) -> Option<Duration> {
        (self.working_stall_secs > 0).then(|| Duration::from_secs(self.working_stall_secs))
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
    /// The claude STARTING→UNKNOWN timeout, if enabled (`0` disables the flip,
    /// §8.1 — the one authoritative interpretation of the key; the StatusEngine
    /// takes the `Option` and never sees the sentinel).
    #[must_use]
    pub fn starting_timeout_claude(&self) -> Option<Duration> {
        (self.starting_timeout_claude_secs > 0)
            .then(|| Duration::from_secs(self.starting_timeout_claude_secs))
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
        assert_eq!(
            c.starting_timeout_claude(),
            Some(std::time::Duration::from_secs(60))
        );
        let disabled = Config {
            starting_timeout_claude_secs: 0,
            ..Config::default()
        };
        assert_eq!(disabled.starting_timeout_claude(), None, "0 disables");
        assert_eq!(c.working_stall(), Some(std::time::Duration::from_secs(120)));
        let no_stall = Config {
            working_stall_secs: 0,
            ..Config::default()
        };
        assert_eq!(no_stall.working_stall(), None, "0 disables the backstop");
        // The boundary: 1 second is enabled (the disable sentinel is exactly 0).
        let one = Config {
            working_stall_secs: 1,
            starting_timeout_claude_secs: 1,
            ..Config::default()
        };
        assert_eq!(one.working_stall(), Some(std::time::Duration::from_secs(1)));
        assert_eq!(
            one.starting_timeout_claude(),
            Some(std::time::Duration::from_secs(1))
        );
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
        // max_cells 64000 * (64+16) + 256 + MAX_TITLE_BYTES ≈ 5.1 MB, under the 16 MiB ceiling.
        assert!(c.derived_max_frame_bytes() < c.hard_frame_ceiling_bytes);
    }

    #[test]
    fn derived_frame_includes_title_allowance() {
        use crate::screen::MAX_TITLE_BYTES;
        let c = Config::default();
        // The derived budget reserves room for a worst-case (fully-capped) title,
        // so a full snapshot carrying a MAX_TITLE_BYTES title still fits (§7.3/§7.4).
        let cells_part = (c.max_cells as usize) * (c.max_glyph_bytes + PER_CELL_OVERHEAD);
        let without_title = cells_part + 256; // max_cells cells + HEADER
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
    fn derived_budget_uses_max_cells_not_grid_area() {
        // A *valid* config whose max_cells is below the grid rectangle (but ≥ each axis
        // cap, and default_size fits) budgets from max_cells — the enforced live-grid
        // area cap (§7.3) — not the looser max_cols×max_rows rectangle.
        use crate::screen::MAX_TITLE_BYTES;
        let c = Config {
            max_cols: 300,
            max_rows: 300,
            max_cells: 50_000,
            ..Config::default()
        };
        c.validate().expect("config is valid");
        let expected = 50_000 * (c.max_glyph_bytes + PER_CELL_OVERHEAD) + 256 + MAX_TITLE_BYTES;
        assert_eq!(c.derived_max_frame_bytes(), expected);
        // ... and strictly below what the full grid rectangle would budget.
        let grid_area_budget =
            (c.max_cols as usize) * (c.max_rows as usize) * (c.max_glyph_bytes + PER_CELL_OVERHEAD);
        assert!(
            c.derived_max_frame_bytes() < grid_area_budget,
            "budget must use max_cells, not the larger grid rectangle"
        );
    }

    #[test]
    fn clamp_to_caps_enforces_dimensions_and_area() {
        // max_cells 5000 < grid 20000, ≥ each axis cap (200/100), default_size 80x24 fits.
        let c = Config {
            max_cols: 200,
            max_rows: 100,
            max_cells: 5_000,
            ..Config::default()
        };
        c.validate().expect("config is valid");
        // Within every cap → unchanged.
        assert_eq!(
            c.clamp_to_caps(Size { cols: 80, rows: 24 }),
            Size { cols: 80, rows: 24 }
        );
        // Over a per-axis cap → clamped on that axis.
        assert_eq!(
            c.clamp_to_caps(Size {
                cols: 999,
                rows: 50
            })
            .cols,
            200
        );
        assert_eq!(
            c.clamp_to_caps(Size {
                cols: 50,
                rows: 999
            })
            .rows,
            100
        );
        // Over the area cap → width preserved, height shrunk to fit (5000/200 = 25).
        let r = c.clamp_to_caps(Size {
            cols: 200,
            rows: 100,
        });
        assert_eq!((r.cols, r.rows), (200, 25));
        assert!(u32::from(r.cols) * u32::from(r.rows) <= c.max_cells);
        // A zero request is floored to a valid 1×1 grid.
        assert_eq!(
            c.clamp_to_caps(Size { cols: 0, rows: 0 }),
            Size { cols: 1, rows: 1 }
        );
    }

    #[test]
    fn clamp_to_caps_is_total_and_never_truncates() {
        // A pathological *unvalidated* config (zero caps) must not panic — total by design.
        let zero = Config {
            max_cols: 0,
            max_rows: 0,
            max_cells: 0,
            ..Config::default()
        };
        let r = zero.clamp_to_caps(Size {
            cols: 9999,
            rows: 9999,
        });
        assert!(r.cols >= 1 && r.rows >= 1);
        // max_cells beyond u16::MAX (65535) must not truncate the shrunk height. Grid
        // 160000 > max_cells 70000, so a full request hits the area branch: 70000/400 =
        // 175 rows (the u32 quotient is cast safely, never wrapped).
        let big = Config {
            max_cols: 400,
            max_rows: 400,
            max_cells: 70_000,
            ..Config::default()
        };
        let r = big.clamp_to_caps(Size {
            cols: 400,
            rows: 400,
        });
        assert_eq!((r.cols, r.rows), (400, 175));
        assert!(u32::from(r.cols) * u32::from(r.rows) <= big.max_cells);
    }

    #[test]
    fn validate_rejects_zero_caps() {
        for c in [
            Config {
                max_cols: 0,
                ..Config::default()
            },
            Config {
                max_rows: 0,
                ..Config::default()
            },
            Config {
                max_cells: 0,
                ..Config::default()
            },
        ] {
            assert!(matches!(c.validate(), Err(ConfigError::ZeroCap { .. })));
        }
    }

    #[test]
    fn validate_rejects_max_cells_below_an_axis_cap() {
        // max_cols 400 with max_cells 200 → a 400-wide grid is unreachable.
        let c = Config {
            max_cells: 200,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::MaxCellsBelowDimension {
                axis: "max_cols",
                ..
            })
        ));
        // max_rows 160 unreachable when max_cells < max_rows but ≥ max_cols.
        let c = Config {
            max_cols: 100,
            max_rows: 160,
            max_cells: 120,
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::MaxCellsBelowDimension {
                axis: "max_rows",
                ..
            })
        ));
    }

    #[test]
    fn validate_rejects_a_default_size_that_violates_the_caps() {
        // default_size wider than max_cols.
        let c = Config {
            default_size: Size {
                cols: 500,
                rows: 24,
            },
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::DefaultSizeInvalid {
                reason: "exceeds max_cols",
                ..
            })
        ));
        // default_size area over a (valid) tight max_cells.
        let c = Config {
            max_cols: 300,
            max_rows: 300,
            max_cells: 400,
            default_size: Size { cols: 80, rows: 24 }, // 1920 > 400
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::DefaultSizeInvalid {
                reason: "area exceeds max_cells",
                ..
            })
        ));
        // A zero default dimension.
        let c = Config {
            default_size: Size { cols: 0, rows: 24 },
            ..Config::default()
        };
        assert!(matches!(
            c.validate(),
            Err(ConfigError::DefaultSizeInvalid {
                reason: "has a zero dimension",
                ..
            })
        ));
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
