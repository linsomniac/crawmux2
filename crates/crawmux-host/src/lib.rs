//! `crawmux-host` — the Session Host: Supervisor, PtyIo, VtEngine, InputEncoder,
//! ViewerHub, StatusEngine, CoordinatorClient, and daemonization (impl-guide §2;
//! spec §4). Compiles against `core`+`vt` at M2; adds `proto` at M4/M5/M6.
//!
//! P0: crate skeleton only.

// The CoordinatorClient seam (trait + in-process fake; M2 / §4.4).
pub mod coordinator;

// The §7.5 InputEncoder: semantic `InputEvent` → PTY bytes via the live VtBackend
// mode flags (M5 line 89). A pure, platform-independent module (no I/O); the M7
// daemon's producer calls it with `backend.mode_flags()` and writes to the master.
pub mod input_encoder;

// The real `coord.sock`-backed CoordinatorClient (M4 line 80 / §4.2/§5/§9.1).
#[cfg(unix)]
pub mod coord_client;

// The steady-state host↔Coordinator session loop (M4 line 80 / §4.2/§5.5/§11.4).
#[cfg(unix)]
pub mod session;

// The §4.4 post-fork launch flow (Supervisor; M2 line 56).
#[cfg(unix)]
pub mod supervisor;

// Graceful session teardown: signal/grace/kill, reap, exit_reason (M2 line 58).
#[cfg(unix)]
pub mod teardown;

// Startup reconciliation of the host's own prior orphan (M2 line 59 / §4.2).
#[cfg(unix)]
pub mod reconcile;

// Child spawn configuration: program kind, env, size (M2 line 56 / §4.4).
#[cfg(unix)]
pub mod launch;

// Safe AF_UNIX socket binding + peer-cred (M2 line 56 / §13).
#[cfg(unix)]
pub mod socket;

// §4.5 daemonization: setsid double-fork + readiness pipe (M2 line 55). The
// primitive now lives in the shared `crawmux-core` (the Coordinator detaches the
// same way, §5.4); re-exported here so `crawmux_host::daemonize::*` (the M2 spike
// harness + supervisor) is unchanged.
#[cfg(unix)]
pub use crawmux_core::daemonize;

// The PTY spawn primitive (raw-nix, async-signal-safe pre-exec; M2 / ID9).
#[cfg(unix)]
pub mod pty;

// The PtyIo read/write loop: master <-> VT engine + input (M2 line 57 / §4.2/§7.1).
#[cfg(unix)]
pub mod pty_io;

// The bounded host-local raw-PTY-output ring buffer (M2 line 58 / §4.5).
#[cfg(unix)]
pub mod output_ring;

// The §4.2 ViewerHub: the per-instance `<id>.sock` server (VIEWER_HOST, §9.3) —
// accept loop + peer-cred + Hello handshake + controller/observer arbitration +
// handoff (M5 line 86); snapshot/delta fan-out + InputEncoder land in later M5 slices.
#[cfg(unix)]
pub mod viewer_hub;

// The `crawmux hook-report` fire-and-forget status reporter — the producer side of
// the §9.4 STATUS channel (M6 line 102 / §8.3 / §13). Env-only, bounded, exit-0.
#[cfg(unix)]
pub mod hook_report;

// The §4.4 step 5 Claude argv-injection grammar (M6 line 103): the strict allow-list
// that decides whether crawmux may insert `--session-id`/`--settings` into a launched
// `claude`, plus the injection itself.
#[cfg(unix)]
pub mod claude_argv;

// The §8.3 settings merge-confidence probe (M6 line 104): a bounded, cached,
// side-effect-free `claude --settings` probe that establishes whether the installed
// Claude merges injected hooks with ambient ones, plus the per-launch delivery choice.
#[cfg(unix)]
pub mod hook_probe;

// The §8.3 hook settings-shape generator (M6 line 105): the single source of truth
// for the full Claude `hooks` map (every §8.2 event, exec-form handler) shared by the
// per-invocation `--settings` injection and the `crawmux init` global bundle.
#[cfg(unix)]
pub mod hook_settings;

// `crawmux init` — the §8.3 global hook bundle installer/checker/uninstaller (M6 line
// 105): append-preserving merge into the operator's settings.json + a sidecar marker
// (binary-hash drift detection); the CLI surface is wired in M7.
#[cfg(unix)]
pub mod hook_install;

// The §8.3 per-launch hook delivery decision (M6 line 105): composes the L104 merge
// probe + the global-bundle check + the settings generator into the `HookDeliveryPlan`
// the Supervisor threads into a launched `claude` (probe runs off the async path).
#[cfg(unix)]
pub mod hook_delivery;

// The §9.4 host STATUS listener (M6 line 106): the consumer side of `<id>.status.sock`
// — accept loop + accept-time peer-cred (before reading the frame) + one bounded frame
// per connection + version-skew-vs-malformed classification. Forwards decoded
// `HookEvent`s to the StatusEngine sink (validation/adapter land in M6 lines 107–108).
#[cfg(unix)]
pub mod status_listener;

// The §8.2 hook → state adapter (M6 line 107): the pure, subtype-aware mapping from
// a Claude hook event name to a `HookTransition` (the state-transition intent). No
// state, no I/O — the StatusEngine (lines 108–111) applies validation, precedence,
// the PENDING_IDLE settle window, summary projection and the stall backstop on top.
#[cfg(unix)]
pub mod hook_adapter;

// The §8.6 status attribution/validation state machine (M6 line 108): the per-instance
// gate deciding whether a received `HookEvent` may be trusted — the two enforced drops
// (per-spawn token, injected `session_id`) + the verbatim-echo fail-safe + the
// hooks-degraded/token-only posture (UNKNOWN + host-reaped EXITED, HIGH-r8). The
// line-109 StatusEngine owns the receiver, applies the accepted transition, and
// projects a degraded instance.
#[cfg(unix)]
pub mod status_attribution;

// The §8.2 per-instance status state model (M6 line 109): the state-precedence
// guards + the PENDING_IDLE settle window — the pure, time-injected core that
// resolves an admitted `HookTransition` against the instance's current state
// (late SessionStart never demotes; Stop clears a resolved WAITING_INPUT with
// `pending_permission` re-raise; IDLE withheld until the window elapses quietly;
// post-settle prefer-WORKING). EXITED only via the host reap.
#[cfg(unix)]
pub mod status_model;

// Test-only: serializes tests that install a SCOPED tracing subscriber.
// tracing's max-level hint is process-GLOBAL while `with_default` is
// thread-local, so two parallel capture tests can race the hint when one
// drops its subscriber — the other thread's next event short-circuits on the
// lowered hint before consulting its live thread-local subscriber (an
// observed real flake: a log site "randomly" not firing under the full
// suite while passing alone). Every `with_default` capture test takes this.
#[cfg(all(test, unix))]
pub(crate) mod testutil {
    use std::sync::{Mutex, MutexGuard, PoisonError};

    static CAPTURE: Mutex<()> = Mutex::new(());

    /// Hold for the whole scoped-subscriber section (poison-tolerant: a
    /// failing capture test must not cascade into the others).
    pub(crate) fn capture_lock() -> MutexGuard<'static, ()> {
        CAPTURE.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

// The screen producer (M7 line 115): the PTY->VtEngine->ScreenWatch loop the M5
// ViewerHub was built against — consumes the hub's HubCommand channel straight
// through PtyIo::run (live-mode-flag encoding, resize), publishes a fresh
// ScreenState per grid-changing step; the terminal exited state is published by
// the daemon glue post-reap (publish_final) so grid+code stay atomic.
#[cfg(unix)]
pub mod producer;

// The per-instance daemon runtime assembly (M7 line 115, slice 15a-3): composes
// producer + hub + status listener/driver + run_session (the terminal
// authority) into one JoinSet lifecycle, with the post-reap final-grid
// publication (grid + exit code atomic) and the pump-error synthesis path.
#[cfg(unix)]
pub mod host_runtime;

// The async status driver (M7 line 115): the per-instance run-loop over the M6
// seam — drains the line-106 listener channel into the line-110 engine, arms one
// sleep per state-derived deadline (settle/STARTING/stall), learns of the reap
// from the session loop, and forwards change-driven emissions to it (the session
// loop owns the CoordinatorConn and maps them onto StatusUpdate frames).
#[cfg(unix)]
pub mod status_driver;

// The per-instance StatusEngine composition (M6 line 110): §8.4 summary +
// stall-hint projection over the lines-106..109 seam, the STARTING→UNKNOWN
// policy (claude timeout / non-claude immediate), and the hooks-degraded
// postures + hooks-not-firing diagnostic. Change-driven StatusUpdate emissions;
// the M7 driver owns the channel/sleeps; line 111 adds the WORKING-stall hint.
#[cfg(unix)]
pub mod status_engine;

/// §17 performance spot-checks (line 127) — `#[ignore]`d measurement tests, not CI gates.
/// `unix`-gated: it uses `nix::pty` (a `cfg(unix)` dependency) for a real PTY master write.
#[cfg(all(test, unix))]
mod perf_spotcheck;
