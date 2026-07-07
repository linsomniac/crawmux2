//! The §4.4 post-fork **launch flow** — the Supervisor's ordering that ties the M2
//! building blocks together (run in the final daemon, after [`crate::daemonize`]):
//!
//! reserve id (the [`CoordinatorClient`] seam) → bind the instance socket (+ a
//! Claude-only status socket) → write the descriptor (host phase) → spawn the child
//! on a PTY with the §4.4 environment → fill the descriptor (child phase) → register
//! with the Coordinator. On success the caller signals `READY`; a failure after the
//! spawn tears the child down (a fuller grace/exit-reason teardown is M2 line 58).

#![cfg(unix)]

use std::ffi::OsString;
use std::fmt;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::Child;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crawmux_core::config::Size;
use crawmux_core::descriptor::{self, Descriptor};
use crawmux_core::hook::StatusToken;
use crawmux_core::ids::InstanceId;
use crawmux_core::process::{boot_id, self_start_time, start_time};
use crawmux_core::wire::{program_basename, AttachEndpoint, HostId};

use crate::claude_argv;
use crate::coordinator::{reserve_instance_id, CoordinatorClient, CoordinatorError, Registration};
use crate::hook_delivery::HookDeliveryPlan;
use crate::hook_probe::{HookDelivery, DEGRADED_HINT};
use crate::launch::{child_env, ProgramKind, StatusEnv};
use crate::pty::{spawn_pty_child, PtyChild};
use crate::reconcile::{reconcile_own_orphan, ReconcileOutcome};
use crate::socket::safe_bind;

/// Grace before the startup-reconcile force-kills an orphaned child group (§14).
const RECONCILE_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Everything the launch flow needs (validated/resolved upstream).
///
/// `Debug` **redacts the program path + argument values** (operator argv may carry
/// secrets, §13) — it shows only the program basename + argument count.
#[derive(Clone)]
pub struct LaunchSpec {
    /// The validated runtime root (`$RT`).
    pub runtime_dir: PathBuf,
    /// Persisted host identity + label.
    pub host_id: HostId,
    pub host_label: String,
    /// The program to spawn and its args (`argv[1..]`).
    pub program: OsString,
    pub args: Vec<OsString>,
    /// The child's working directory.
    pub cwd: String,
    /// Operator-facing name + description.
    pub name: String,
    pub description: String,
    /// When `true`, `name` is the DEFAULT (an unnamed launch): [`launch`] appends
    /// `-<instance_id>` to it after the id is reserved, yielding the §11.3 default
    /// `<program>-<id>`. When `false` (an explicit `--name`, or the M4 tests),
    /// `name` is registered verbatim. (The id is only known post-`ReserveId`, so
    /// this suffixing cannot happen in the caller.)
    pub name_is_default: bool,
    /// The resolved PTY/grid size. MUST be a
    /// [`resolve_size`](crate::launch::resolve_size) output (clamped to the grid caps
    /// incl. `max_cells`), never a raw `--size`: the per-frame budget (§7.3) relies on
    /// the live grid being `≤ max_cells` cells.
    pub size: Size,
    /// Whether to persist the full argv (§9.1/§13; default off).
    pub persist_argv: bool,
    /// The recognized Claude program name (default `"claude"`).
    pub claude_program: String,
    /// Bounded id-reservation resamples (§4.4 step 3).
    pub reserve_max_attempts: u32,
    /// Grace for the §5.2 Register-rejection teardown — `SIGTERM`→`kill_grace`→`SIGKILL` of
    /// the just-spawned child group before failing startup (§14 `kill-grace`, default 5 s).
    pub kill_grace: Duration,
    /// The §8.3 hook delivery decided upstream (M6 L105 — via
    /// [`crate::hook_delivery::decide`], run off the async path by the `crawmux run`
    /// glue). `Some(PerInvocation)` injects the generated `--settings`; `GlobalBundle`/
    /// `Degraded` inject none. `None` means no decision was made (pre-M7 / a test), which
    /// launches a recognized `claude` with `--session-id` only — no `--settings`.
    pub hook_delivery: Option<HookDeliveryPlan>,
    /// §4.5/§8.6 relaunch posture: when `true`, a recognized `claude` is launched **without**
    /// the generated `--session-id` (hooks/`--settings` still injected → `expected_session_id
    /// = None`, token-only `hooks-degraded`). Set only on the **one** relaunch after a
    /// suspected startup rejection of the generated id; `false` for the first (normal) launch.
    pub suppress_session_id: bool,
}

impl fmt::Debug for LaunchSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LaunchSpec")
            .field("runtime_dir", &self.runtime_dir)
            .field("host_id", &self.host_id)
            .field("host_label", &self.host_label)
            // Redact the program path + argument values (§13) — basename + argc only.
            .field(
                "program",
                &program_basename(&[self.program.to_string_lossy().into_owned()]),
            )
            .field("argc", &self.args.len())
            .field("cwd", &self.cwd)
            .field("name", &self.name)
            .field("description", &self.description)
            .field("size", &self.size)
            .field("persist_argv", &self.persist_argv)
            .field("claude_program", &self.claude_program)
            .field("reserve_max_attempts", &self.reserve_max_attempts)
            .field("kill_grace", &self.kill_grace)
            // Summarize the delivery mode only (the injected `--settings` JSON is not a
            // secret, but keep Debug terse).
            .field(
                "hook_delivery",
                &self.hook_delivery.as_ref().map(|p| p.delivery),
            )
            .field("suppress_session_id", &self.suppress_session_id)
            .finish()
    }
}

/// The handles of a successfully-launched session.
///
/// `Debug` is **hand-written, not derived** (§13): the struct holds the two §8.6
/// secrets — the injected `--session-id` UUID (`expected_session_id`, a sensitive
/// correlation id) and the per-spawn `status_token`. A derive would print the UUID
/// verbatim, so a stray `tracing::debug!(?session)` would leak it. The manual impl
/// renders the UUID as presence-only and the token via its own redacting `Debug`
/// (mirroring the [`LaunchSpec`] impl above).
pub struct RunningSession {
    pub instance_id: InstanceId,
    /// The PTY master (the host's I/O end). `Some` until the M7 daemon moves it
    /// into the PtyIo/producer loop via [`Self::take_master`] — the split that
    /// lets `run_session` keep owning the child/reap/teardown lifecycle while
    /// the producer owns the I/O concurrently.
    pub master: Option<OwnedFd>,
    /// The child handle (the Supervisor owns `wait()`).
    pub child: Child,
    /// The child's process-group id (== `child.id()`, since it `setsid`'d) — the
    /// teardown signals this whole group (§4.5).
    pub child_pgid: u32,
    /// The bound instance (viewer-attach) socket. `Some` until the M7 daemon
    /// moves it into the ViewerHub via [`Self::take_instance_listener`].
    pub instance_listener: Option<UnixListener>,
    /// The bound status socket (Claude only).
    pub status_listener: Option<UnixListener>,
    /// The descriptor file path.
    pub descriptor_path: PathBuf,
    /// The instance socket path (the viewer attach endpoint).
    pub attach_path: PathBuf,
    /// The status socket path (Claude only) — unlinked at teardown.
    pub status_path: Option<PathBuf>,
    /// The fresh Claude session UUID crawmux injected via `--session-id` (§4.4 step 5 /
    /// §8.6), or `None` when injection was skipped (a non-allow-listed claude argv) or
    /// the program is generic. The StatusEngine (M6 L108) enforces hook events'
    /// `session_id` against this; `None` degrades that instance to `UNKNOWN`.
    pub expected_session_id: Option<String>,
    /// The per-spawn `CRAWMUX_STATUS_TOKEN` exported to this Claude child (§8.6 /
    /// §13), retained so the StatusEngine (M6 L108,
    /// [`crate::status_attribution::Attribution`]) can validate each hook event's
    /// token against the live spawn token. `None` for a generic (no-status) program.
    /// Together with [`Self::expected_session_id`] these are the two §8.6 validation
    /// inputs the engine is constructed from.
    pub status_token: Option<StatusToken>,
}

impl RunningSession {
    /// Move the PTY master out for the producer/PtyIo loop (M7): callable once;
    /// `run_session` and the teardown never touch the master (the reap is
    /// `wait()`-based and EOF is the producer's signal).
    #[must_use]
    pub fn take_master(&mut self) -> Option<OwnedFd> {
        self.master.take()
    }

    /// Move the bound instance (viewer-attach) socket out for the ViewerHub
    /// (M7): callable once. The PATH stays on the session (teardown unlinks it).
    #[must_use]
    pub fn take_instance_listener(&mut self) -> Option<UnixListener> {
        self.instance_listener.take()
    }

    /// Move the bound status socket out for the STATUS listener (M7): callable
    /// once; `None` for a generic (non-Claude) spawn or once taken. The PATH
    /// stays on the session (teardown unlinks it).
    #[must_use]
    pub fn take_status_listener(&mut self) -> Option<UnixListener> {
        self.status_listener.take()
    }
}

impl fmt::Debug for RunningSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningSession")
            .field("instance_id", &self.instance_id)
            .field("master", &self.master)
            .field("child", &self.child)
            .field("child_pgid", &self.child_pgid)
            .field("instance_listener", &self.instance_listener)
            .field("status_listener", &self.status_listener)
            .field("descriptor_path", &self.descriptor_path)
            .field("attach_path", &self.attach_path)
            .field("status_path", &self.status_path)
            // §13: the injected Claude session UUID is a sensitive correlation id —
            // render presence only, never the value (matches the `crate::redact`
            // doctrine + `HookEvent`/`Attribution` Debug).
            .field(
                "expected_session_id",
                &self.expected_session_id.as_ref().map(|_| "<redacted>"),
            )
            // The token renders via `StatusToken`'s own redacting Debug (never the raw
            // secret) — shown so the presence of a retained token is still visible.
            .field("status_token", &self.status_token)
            .finish()
    }
}

/// Why a launch failed.
#[derive(Debug)]
pub enum LaunchError {
    /// The Coordinator would not reserve an id.
    Reserve(CoordinatorError),
    /// The Coordinator rejected the registration (the child was spawned then torn
    /// down).
    Register(CoordinatorError),
    /// A filesystem / spawn / OS error.
    Io(std::io::Error),
}

impl fmt::Display for LaunchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reserve(e) => write!(f, "id reservation failed: {e}"),
            Self::Register(e) => write!(f, "registration failed: {e}"),
            Self::Io(e) => write!(f, "launch i/o error: {e}"),
        }
    }
}

impl std::error::Error for LaunchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Reserve(e) | Self::Register(e) => Some(e),
            Self::Io(e) => Some(e),
        }
    }
}

impl From<std::io::Error> for LaunchError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// The full argv (`argv[0]` = program, then args) — for ProgramKind detection and
/// the descriptor.
fn build_argv(program: &OsString, args: &[OsString]) -> Vec<String> {
    let mut v = Vec::with_capacity(1 + args.len());
    v.push(program.to_string_lossy().into_owned());
    v.extend(args.iter().map(|a| a.to_string_lossy().into_owned()));
    v
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Resolve the per-invocation `--settings` source from the upstream §8.3 delivery
/// decision, logging the chosen path (§8.3: "the chosen path is logged"). Returns the
/// inline hooks JSON to inject **only** for [`HookDelivery::PerInvocation`]; `None`
/// (no `--settings`) for `GlobalBundle` (the installed bundle reports), `Degraded`
/// (status degrades — surface the actionable hint), or no decision yet.
fn hook_delivery_settings(plan: Option<&HookDeliveryPlan>) -> Option<&str> {
    match plan {
        Some(p) => match p.delivery {
            HookDelivery::PerInvocation => {
                tracing::debug!("§8.3 hook delivery: per-invocation --settings injection");
                if p.injected_settings.is_none() {
                    // Defensive: PerInvocation should always carry generated settings.
                    tracing::warn!("per-invocation hook delivery without generated --settings; degrading to none");
                }
                p.injected_settings.as_deref()
            }
            HookDelivery::GlobalBundle => {
                tracing::debug!("§8.3 hook delivery: global bundle (crawmux init)");
                None
            }
            HookDelivery::Degraded => {
                tracing::warn!("{DEGRADED_HINT}");
                None
            }
        },
        None => None,
    }
}

/// Run the §4.4 post-fork launch ordering, returning the running session's handles.
///
/// **All-or-nothing:** if any step after a socket/descriptor/child is created fails,
/// a `LaunchCleanup` drop-guard tears it back down — the just-spawned child is
/// killed and reaped (never orphaned) and the descriptor/socket files are unlinked —
/// before the error is returned. (A fuller grace/exit-reason teardown is M2 line 58.)
pub async fn launch<C: CoordinatorClient>(
    spec: &LaunchSpec,
    client: &mut C,
) -> Result<RunningSession, LaunchError> {
    // Step 3: reserve the final id (resampling on collision). Nothing is created yet,
    // so a reserve failure needs no cleanup (the reservation is connection-bound and
    // released when the host disconnects, §5.2).
    let instance_id = reserve_instance_id(
        client,
        spec.host_id,
        InstanceId::generate,
        spec.reserve_max_attempts,
    )
    .await
    .map_err(LaunchError::Reserve)?;

    let instance_path = spec.runtime_dir.join(format!("{instance_id}.sock"));
    let status_path = spec.runtime_dir.join(format!("{instance_id}.status.sock"));
    let descriptor_path = spec.runtime_dir.join(format!("{instance_id}.json"));

    // §11.3 default name: an unnamed launch registers `<program>-<id>` (the id is
    // known only now, post-reserve); an explicit name is registered verbatim.
    let registered_name = if spec.name_is_default {
        format!("{}-{instance_id}", spec.name)
    } else {
        spec.name.clone()
    };

    let full_argv = build_argv(&spec.program, &spec.args);
    let kind = ProgramKind::detect(&full_argv, &spec.claude_program);

    // Reconcile our own prior orphan at this id (a prior crashed host of ours): reap
    // the orphaned child + unlink stale files so the bind/write below can proceed. A
    // descriptor whose host is still alive — or a foreign one — is left intact, and we
    // refuse to bind/launch over it (§4.2). Cross-instance cleanup is the Coordinator's.
    match reconcile_own_orphan(
        &spec.runtime_dir,
        &instance_id,
        spec.host_id,
        RECONCILE_GRACE,
    )
    .await?
    {
        ReconcileOutcome::Clean | ReconcileOutcome::Reconciled => {}
        ReconcileOutcome::HostAlive | ReconcileOutcome::Foreign => {
            return Err(LaunchError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "reserved instance id already holds a live or foreign descriptor",
            )));
        }
    }

    // Everything created from here is unwound by `cleanup` on any early return.
    let mut cleanup = LaunchCleanup::new();

    // Step 4: bind the instance socket, and the status socket for a recognized Claude.
    let instance_listener = safe_bind(&instance_path)?;
    cleanup.track_path(instance_path.clone());
    let (status_listener, status_env) = if kind == ProgramKind::Claude {
        let listener = safe_bind(&status_path)?;
        cleanup.track_path(status_path.clone());
        let env = StatusEnv {
            sock_path: status_path.to_string_lossy().into_owned(),
            instance_id: instance_id.clone(),
            token: StatusToken::generate(),
        };
        (Some(listener), Some(env))
    } else {
        (None, None)
    };

    // Step 4 (cont.): descriptor host phase (before the spawn, for crash recovery).
    let host_pid = std::process::id();
    let mut desc = Descriptor::new_host_phase(
        host_pid,
        self_start_time()?,
        boot_id()?,
        spec.host_id,
        instance_id.clone(),
        &full_argv,
        spec.cwd.clone(),
        spec.persist_argv,
    );
    descriptor::write_new(&descriptor_path, &desc)?;
    cleanup.track_path(descriptor_path.clone());

    // Step 5: the §4.4 step 5 Claude argv injection. For a recognized Claude whose argv
    // is allow-listed (bare / single-prompt), inject `--session-id <uuid>` (always) and
    // — in per-invocation hook mode (§8.3, decided upstream in `spec.hook_delivery`) —
    // `--settings <generated hooks JSON>`; the `CRAWMUX_INJECTED_HOOKS` marker tracks
    // whether `--settings` went in (§8.3 D27). A non-allow-listed claude or a generic
    // program is spawned with its argv unmutated.
    let (spawn_args, expected_session_id, injected_hooks) = match kind {
        ProgramKind::Claude => {
            let session_id = claude_argv::generate_session_id();
            let settings_source = hook_delivery_settings(spec.hook_delivery.as_ref());
            // §4.5/§8.6: the one relaunch after a suspected generated-`--session-id` rejection
            // suppresses `--session-id` (hooks-degraded), everything else injects it.
            let plan = claude_argv::plan_injection(
                &spec.args,
                settings_source,
                &session_id,
                !spec.suppress_session_id,
            );
            if let Some(reason) = &plan.skipped {
                tracing::warn!(
                    skip_reason = %reason,
                    "claude argv not allow-listed for --session-id/--settings injection (§4.4 step 5); status will be degraded"
                );
            }
            (
                plan.spawn_args,
                plan.expected_session_id,
                plan.settings_injected,
            )
        }
        ProgramKind::Generic => (spec.args.clone(), None, false),
    };

    // Step 5 (cont.): spawn the child on the PTY with the §4.4 environment. From the
    // moment the child exists it is tracked for teardown — the child `setsid`'d, so its
    // pgid equals its pid, which is enough to `killpg` it even if `getpgid` later fails.
    let env = child_env(kind, status_env.as_ref(), injected_hooks);
    let PtyChild { master, child } = spawn_pty_child(
        &spec.program,
        &spawn_args,
        Path::new(&spec.cwd),
        spec.size.cols,
        spec.size.rows,
        &env.set,
        &env.unset,
    )?;
    let child_pid = child.id();
    cleanup.track_child(child, child_pid as i32);

    // Step 5 (cont.): descriptor child phase (atomic update).
    let child_pgid = child_process_group(child_pid)?;
    desc.set_child(child_pid, child_pgid, start_time(child_pid)?);
    descriptor::update(&descriptor_path, &desc)?;

    // Step 6: register (promote the reservation to a live record).
    let registration = Registration {
        host_id: spec.host_id,
        host_label: spec.host_label.clone(),
        instance_id: instance_id.clone(),
        name: registered_name,
        description: spec.description.clone(),
        host_pid,
        program: program_basename(&full_argv),
        argv_repr: desc.argv_repr.clone(),
        cwd: spec.cwd.clone(),
        started_at: now_ms(),
        attach_endpoint: AttachEndpoint::LocalSocket(instance_path.to_string_lossy().into_owned()),
    };
    if let Err(e) = client.register(registration).await {
        // §5.2 late `Register` rejection (id collision) — the child is already spawned (step 6
        // follows the spawn) and the id is env-baked (D25), so run the **full graceful
        // teardown** before failing: `SIGTERM`→grace→`SIGKILL` the child group, reap it, unlink
        // the descriptor/sockets — never leaking the child or silently double-using the id. (The
        // `LaunchCleanup` Drop guard's bare `SIGKILL` is the fallback for the earlier,
        // child-or-socket I/O failures; here we escalate it to the §4.5 graceful sequence.)
        cleanup.graceful_teardown(spec.kill_grace).await;
        return Err(LaunchError::Register(e));
    }

    // Success: disarm the cleanup and reclaim the child.
    let child = cleanup.commit().expect("child was tracked before register");
    let status_path = status_listener.as_ref().map(|_| status_path);
    // Retain the per-spawn token (§8.6) so the StatusEngine (L108) can validate hook
    // events' tokens against it. Only borrowed by `child_env` above, so it is still
    // owned here; `None` for a generic program (which binds no status socket).
    let status_token = status_env.as_ref().map(|e| e.token.clone());
    Ok(RunningSession {
        instance_id,
        master: Some(master),
        child,
        child_pgid,
        instance_listener: Some(instance_listener),
        status_listener,
        descriptor_path,
        attach_path: instance_path,
        status_path,
        expected_session_id,
        status_token,
    })
}

/// The child's process group (`getpgid`; == its pid since it `setsid`'d).
fn child_process_group(child_pid: u32) -> Result<u32, LaunchError> {
    use nix::unistd::{getpgid, Pid};
    getpgid(Some(Pid::from_raw(child_pid as i32)))
        .map(|p| p.as_raw() as u32)
        .map_err(|e| LaunchError::Io(std::io::Error::from_raw_os_error(e as i32)))
}

/// Bound on the synchronous reap in [`LaunchCleanup::drop`] — a `SIGKILL`'d
/// just-spawned child dies promptly, so this only caps a pathological (D-state) wait.
const CLEANUP_REAP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Unwinds a partially-completed launch on any failure: kills + reaps the spawned
/// child (so it is never orphaned) and unlinks the created descriptor/socket files.
/// [`commit`](Self::commit) disarms it on success.
struct LaunchCleanup {
    paths: Vec<PathBuf>,
    /// `(child, pgid)` — the child setsid'd so `pgid == child.id()`.
    child: Option<(Child, i32)>,
    armed: bool,
}

impl LaunchCleanup {
    fn new() -> Self {
        Self {
            paths: Vec::new(),
            child: None,
            armed: true,
        }
    }

    fn track_path(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    fn track_child(&mut self, child: Child, pgid: i32) {
        self.child = Some((child, pgid));
    }

    /// Disarm (success) and hand back the child.
    fn commit(mut self) -> Option<Child> {
        self.armed = false;
        self.child.take().map(|(child, _)| child)
    }

    /// Run the **full §4.5 graceful teardown** on the tracked child group, then unlink the
    /// tracked paths, and disarm. Used by the launch Register-rejection path (§5.2): unlike the
    /// Drop guard's bare `SIGKILL`, this does `SIGTERM`→`grace`→`SIGKILL`, reaps within a bound,
    /// and is `async` (the caller is already in the async launch). Consumes `self`; the Drop
    /// that follows is a no-op (disarmed).
    async fn graceful_teardown(mut self, grace: Duration) {
        // Borrow (do NOT `take`) the child across the await: if `launch` is cancelled mid-grace,
        // the child stays in `self`, so the still-armed Drop guard's `SIGKILL` fallback fires and
        // reaps it. Taking it out first would, on a cancel during the await, strand an
        // ignored-`SIGTERM` child (the Drop guard would see `None`).
        if let Some((child, pgid)) = self.child.as_mut() {
            let pgid = *pgid as u32;
            crate::teardown::terminate_group(child, pgid, grace).await;
        }
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
        self.armed = false; // teardown completed — the Drop guard must not re-fire
    }
}

impl Drop for LaunchCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some((mut child, pgid)) = self.child.take() {
            use nix::sys::signal::{killpg, Signal};
            use nix::unistd::Pid;
            let _ = killpg(Pid::from_raw(pgid), Signal::SIGKILL);
            // Bounded reap: Drop is sync (no async timeout), but a blocking wait() on a
            // wedged (D-state) child must not hang this guard. Poll try_wait with a
            // deadline; on timeout, give up — the SIGKILL'd child is reaped by init
            // once the failing daemon exits (a std Child drop never blocks).
            let deadline = std::time::Instant::now() + CLEANUP_REAP_TIMEOUT;
            loop {
                match child.try_wait() {
                    Ok(None) if std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    _ => break, // reaped, errored, or timed out
                }
            }
        }
        for path in &self.paths {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::FakeCoordinatorClient;

    fn spec(runtime_dir: &Path, program: &str, args: &[&str]) -> LaunchSpec {
        LaunchSpec {
            runtime_dir: runtime_dir.to_path_buf(),
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            program: program.into(),
            args: args.iter().map(OsString::from).collect(),
            cwd: "/tmp".into(),
            name: "session".into(),
            name_is_default: false,
            description: String::new(),
            size: Size { cols: 80, rows: 24 },
            persist_argv: false,
            claude_program: "claude".into(),
            reserve_max_attempts: 16,
            kill_grace: Duration::from_secs(5),
            hook_delivery: None,
            suppress_session_id: false,
        }
    }

    #[tokio::test]
    async fn generic_program_launch_writes_descriptor_binds_socket_no_status() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        // `sleep 60` is a generic program — no status socket, no status env.
        let mut session = launch(&spec(dir.path(), "sleep", &["60"]), &mut client)
            .await
            .expect("launch");

        // Registered with the (fake) Coordinator.
        assert_eq!(client.registered(), &[session.instance_id.clone()]);

        // Descriptor exists with host AND child fields.
        let desc = descriptor::read(&session.descriptor_path).unwrap();
        assert_eq!(desc.instance_id, session.instance_id);
        assert_eq!(desc.program, "sleep");
        assert_eq!(desc.child_pid, Some(session.child.id()));
        assert!(desc.child_pgid.is_some());

        // The instance socket exists (0600); NO status socket (generic program).
        assert!(session.attach_path.exists());
        assert!(session.status_listener.is_none());
        // No status socket ⇒ no per-spawn token retained (§8.6 inputs are Claude-only).
        assert!(session.status_token.is_none());
        assert!(!dir
            .path()
            .join(format!("{}.status.sock", session.instance_id))
            .exists());

        // Clean up the spawned child.
        teardown_session(&mut session);
    }

    #[tokio::test]
    async fn each_launch_reserves_a_distinct_id() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = FakeCoordinatorClient::new();
        let mut a = launch(&spec(dir.path(), "sleep", &["60"]), &mut client)
            .await
            .unwrap();
        let mut b = launch(&spec(dir.path(), "sleep", &["60"]), &mut client)
            .await
            .unwrap();
        assert_ne!(a.instance_id, b.instance_id, "ids must be distinct");
        teardown_session(&mut a);
        teardown_session(&mut b);
    }

    /// Poll for `path` to appear and return its contents, bounded by `deadline`.
    fn wait_for_file(path: &Path, deadline: Duration) -> Option<String> {
        let start = std::time::Instant::now();
        loop {
            if let Ok(s) = std::fs::read_to_string(path) {
                if !s.is_empty() {
                    return Some(s);
                }
            }
            if start.elapsed() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Redact the injected `--session-id` / `--settings` VALUES from an argv dump used
    /// only in a failure message, so a CI log never carries them (they are decoupled
    /// injection payloads, §13). The token following either flag is masked.
    fn redact_argv_dump(lines: &[&str]) -> String {
        let mut out: Vec<String> = Vec::with_capacity(lines.len());
        let mut mask = false;
        for &l in lines {
            if mask {
                out.push("<redacted>".to_string());
                mask = false;
            } else {
                out.push(l.to_string());
                mask = matches!(l, "--session-id" | "--settings");
            }
        }
        format!("{out:?}")
    }

    /// Like [`wait_for_file`] but waits until `path` CONTAINS `needle` — a completion
    /// sentinel. A stub that writes its argv (`>`) then appends a marker (`>>`) is two
    /// writes; waiting on mere existence can read between them. The stubs write the
    /// `INJECTED=[…]` line LAST, so waiting for it guarantees the whole output landed.
    fn wait_for_content(path: &Path, needle: &str, deadline: Duration) -> Option<String> {
        let start = std::time::Instant::now();
        loop {
            if let Ok(s) = std::fs::read_to_string(path) {
                if s.contains(needle) {
                    return Some(s);
                }
            }
            if start.elapsed() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    #[tokio::test]
    async fn a_recognized_claude_gets_session_id_injected_into_its_argv() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // A stub whose basename is `claude` (so `ProgramKind::detect` → Claude) that
        // records the argv it actually received, then idles so teardown can kill it.
        // It writes to "$0.out" (quoted, derived from the script's own path) so a
        // tempdir containing spaces/metacharacters cannot break the redirection.
        let stub = dir.path().join("claude");
        let argv_out = dir.path().join("claude.out"); // == "$0.out"
        std::fs::write(
            &stub,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.out\"\nexec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut client = FakeCoordinatorClient::new();
        let launch_spec = spec(dir.path(), stub.to_str().unwrap(), &["redesign the thing"]);
        let mut session = launch(&launch_spec, &mut client).await.expect("launch");

        // Recognized claude → a status socket was bound and a session id injected.
        assert!(
            session.status_listener.is_some(),
            "claude gets a status socket"
        );
        let sid = session
            .expected_session_id
            .clone()
            .expect("a session id was injected");
        // A recognized Claude retains its per-spawn token for §8.6 validation (L108).
        assert!(
            session.status_token.is_some(),
            "claude retains its status token for the StatusEngine"
        );
        // §13: the manual Debug must NOT leak the injected session_id UUID (nor the raw
        // token) — it holds both §8.6 secrets. Render presence only.
        let dbg = format!("{session:?}");
        assert!(
            !dbg.contains(sid.as_str()),
            "the session_id value must not appear in Debug: {dbg}"
        );
        assert!(
            dbg.contains(r#"expected_session_id: Some("<redacted>")"#),
            "session_id is rendered presence-only: {dbg}"
        );
        assert!(
            dbg.contains("StatusToken(redacted"),
            "the token renders via its redacting Debug: {dbg}"
        );

        // The stub recorded the argv it RECEIVED — it must carry the injection (this
        // catches a regression where the supervisor spawns `spec.args`, not `spawn_args`).
        let recorded = wait_for_file(&argv_out, Duration::from_secs(3)).expect("stub wrote argv");
        let lines: Vec<&str> = recorded.lines().collect();
        assert!(
            lines.contains(&"--session-id"),
            "injected --session-id: {}",
            redact_argv_dump(&lines)
        );
        assert!(
            lines.contains(&sid.as_str()),
            "the injected uuid reached the child: {}",
            redact_argv_dump(&lines)
        );
        assert!(
            lines.contains(&"redesign the thing"),
            "the original prompt is preserved after the injection: {}",
            redact_argv_dump(&lines)
        );
        // No --settings yet (the per-invocation source is None until M6 L105).
        assert!(
            !lines.contains(&"--settings"),
            "no --settings until L105: {}",
            redact_argv_dump(&lines)
        );

        teardown_session(&mut session);
    }

    #[tokio::test]
    async fn a_non_allow_listed_claude_is_spawned_unmutated_with_no_session_id() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        // Same argv-recording `claude` stub, but launched with a FLAG → the §4.4 step 5
        // allow-list skips injection (fail-safe): the child must receive its argv
        // UNMUTATED and the session must carry no expected session id.
        let stub = dir.path().join("claude");
        let argv_out = dir.path().join("claude.out");
        std::fs::write(
            &stub,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.out\"\nexec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut client = FakeCoordinatorClient::new();
        // `--print` is a skip flag; `hi` is a trailing positional.
        let launch_spec = spec(dir.path(), stub.to_str().unwrap(), &["--print", "hi"]);
        let mut session = launch(&launch_spec, &mut client).await.expect("launch");

        // Recognized claude → status socket bound, but injection was SKIPPED.
        assert!(session.status_listener.is_some());
        // Plain `assert!` (not `assert_eq!`): on failure `assert_eq!` would Debug-dump
        // the (session-id) operands into the log (§13). The message carries the intent.
        assert!(
            session.expected_session_id.is_none(),
            "a skipped injection must leave no expected session id (→ §8.6 degraded)"
        );
        // But the token IS still retained: this is exactly the token-only §8.6 input
        // pairing (Some token + None session_id) that constructs a degraded Attribution.
        assert!(
            session.status_token.is_some(),
            "a skipped injection still binds a status socket + retains its token"
        );

        let recorded = wait_for_file(&argv_out, Duration::from_secs(3)).expect("stub wrote argv");
        let lines: Vec<&str> = recorded.lines().collect();
        assert!(
            !lines.contains(&"--session-id"),
            "no --session-id injected on the skip path: {}",
            redact_argv_dump(&lines)
        );
        // Plain `assert!` (not `assert_eq!`): on a regression (injection wrongly
        // happened) the failing argv could carry an injected `--session-id`/`--settings`
        // value, which `assert_eq!` would Debug-dump; the redacted message suffices (§13).
        assert!(
            lines == ["--print", "hi"],
            "argv passed through verbatim: {}",
            redact_argv_dump(&lines)
        );

        teardown_session(&mut session);
    }

    #[tokio::test]
    async fn a_per_invocation_plan_injects_settings_and_sets_the_marker() {
        use std::os::unix::fs::PermissionsExt;
        // §8.3 L105 end-to-end at the launch seam: an allow-listed claude + a
        // `PerInvocation` delivery plan → the generated `--settings` JSON reaches the
        // child argv (right after `--settings`) AND the `CRAWMUX_INJECTED_HOOKS=1`
        // de-dup marker is set in the child env (D27). The stub records both argv + the
        // marker env so we assert the whole plumbing (spec.hook_delivery →
        // plan_injection → spawn_args → child_env).
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("claude");
        let argv_out = dir.path().join("claude.out");
        std::fs::write(
            &stub,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.out\"\n\
             printf 'INJECTED=[%s]\\n' \"${CRAWMUX_INJECTED_HOOKS:-unset}\" >> \"$0.out\"\n\
             exec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        // The real generated injected settings (source=injected) for a known path.
        let injected = crate::hook_settings::hooks_settings_string(
            Path::new("/opt/crawmux"),
            crate::hook_report::Source::Injected,
        )
        .unwrap();
        let mut launch_spec = spec(dir.path(), stub.to_str().unwrap(), &["do a thing"]);
        launch_spec.hook_delivery = Some(HookDeliveryPlan {
            delivery: HookDelivery::PerInvocation,
            injected_settings: Some(injected.clone()),
        });

        let mut client = FakeCoordinatorClient::new();
        let mut session = launch(&launch_spec, &mut client).await.expect("launch");
        assert!(session.expected_session_id.is_some());

        // Wait for the LAST line (`INJECTED=[…]`) so the two-write stub isn't read
        // between its argv write and the marker append.
        let recorded = wait_for_content(&argv_out, "INJECTED=[", Duration::from_secs(3))
            .expect("stub wrote argv + marker");
        let lines: Vec<&str> = recorded.lines().collect();
        // `--settings <generated JSON>` is present, in order, immediately adjacent.
        let idx = lines
            .iter()
            .position(|l| *l == "--settings")
            .expect("--settings injected");
        // Plain `assert!` (not `assert_eq!`): `assert_eq!` would Debug-dump the raw
        // `--settings` payload (both operands) into the log on failure (§13); the
        // redacted message is enough.
        assert!(
            lines.get(idx + 1) == Some(&injected.as_str()),
            "the generated hooks JSON is the --settings value: {}",
            redact_argv_dump(&lines)
        );
        // The original prompt survives after the injection.
        assert!(lines.contains(&"do a thing"));
        // The de-dup marker is set in the child env (settings_injected → D27).
        assert!(
            lines.contains(&"INJECTED=[1]"),
            "CRAWMUX_INJECTED_HOOKS=1 set in the child env: {}",
            redact_argv_dump(&lines)
        );

        teardown_session(&mut session);
    }

    #[tokio::test]
    async fn a_degraded_plan_injects_session_id_only_and_no_marker() {
        use std::os::unix::fs::PermissionsExt;
        // A `Degraded` plan (no usable hook delivery) must still inject `--session-id`
        // (decoupled, §8.6) but NO `--settings`, and must NOT set the de-dup marker
        // (there is no per-invocation hook, so a global bundle — if any — reports).
        let dir = tempfile::tempdir().unwrap();
        let stub = dir.path().join("claude");
        let argv_out = dir.path().join("claude.out");
        std::fs::write(
            &stub,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$0.out\"\n\
             printf 'INJECTED=[%s]\\n' \"${CRAWMUX_INJECTED_HOOKS:-unset}\" >> \"$0.out\"\n\
             exec sleep 60\n",
        )
        .unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut launch_spec = spec(dir.path(), stub.to_str().unwrap(), &["do a thing"]);
        launch_spec.hook_delivery = Some(HookDeliveryPlan {
            delivery: HookDelivery::Degraded,
            injected_settings: None,
        });

        let mut client = FakeCoordinatorClient::new();
        let mut session = launch(&launch_spec, &mut client).await.expect("launch");
        assert!(
            session.expected_session_id.is_some(),
            "--session-id decoupled"
        );

        // Wait for the LAST line (`INJECTED=[…]`) so the two-write stub isn't read
        // between its argv write and the marker append.
        let recorded = wait_for_content(&argv_out, "INJECTED=[", Duration::from_secs(3))
            .expect("stub wrote argv + marker");
        let lines: Vec<&str> = recorded.lines().collect();
        assert!(lines.contains(&"--session-id"));
        assert!(
            !lines.contains(&"--settings"),
            "degraded delivery injects no --settings: {}",
            redact_argv_dump(&lines)
        );
        assert!(
            lines.contains(&"INJECTED=[unset]"),
            "no de-dup marker without a per-invocation hook: {}",
            redact_argv_dump(&lines)
        );

        teardown_session(&mut session);
    }

    /// A client that accepts reservations but rejects registration — to exercise the
    /// post-spawn cleanup path.
    struct RejectRegister;
    impl CoordinatorClient for RejectRegister {
        async fn reserve_id(
            &mut self,
            _host_id: HostId,
            _instance_id: InstanceId,
        ) -> Result<crate::coordinator::ReserveOutcome, CoordinatorError> {
            Ok(crate::coordinator::ReserveOutcome::Accepted)
        }
        async fn register(&mut self, _r: Registration) -> Result<(), CoordinatorError> {
            Err(CoordinatorError::Rejected("nope".into()))
        }
        async fn heartbeat(
            &mut self,
            _instance_id: InstanceId,
            _ts: u64,
        ) -> Result<(), CoordinatorError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_register_failure_tears_down_the_child_and_cleans_up() {
        let dir = tempfile::tempdir().unwrap();
        let mut client = RejectRegister;
        let err = launch(&spec(dir.path(), "sleep", &["60"]), &mut client)
            .await
            .unwrap_err();
        assert!(matches!(err, LaunchError::Register(_)), "{err}");
        // The descriptor + instance socket were unlinked, and the just-spawned child
        // was killed + reaped (the cleanup guard ran fully) — so the runtime dir is
        // empty.
        let leftover: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name())
            .collect();
        assert!(
            leftover.is_empty(),
            "a failed launch must leave no artifacts: {leftover:?}"
        );
    }

    #[test]
    fn launch_spec_debug_redacts_argv_values() {
        let s = spec(
            Path::new("/tmp"),
            "/usr/bin/claude",
            &["--api-key", "SECRETVALUE"],
        );
        let dbg = format!("{s:?}");
        assert!(
            !dbg.contains("SECRETVALUE"),
            "argv values must not leak: {dbg}"
        );
        assert!(
            !dbg.contains("--api-key"),
            "argv values must not leak: {dbg}"
        );
        assert!(dbg.contains("claude"), "program basename shown: {dbg}");
        assert!(dbg.contains("argc: 2"), "arg count shown: {dbg}");
    }

    fn teardown_session(session: &mut RunningSession) {
        use nix::sys::signal::{killpg, Signal};
        use nix::unistd::Pid;
        let pid = session.child.id() as i32;
        let _ = killpg(Pid::from_raw(pid), Signal::SIGKILL);
        let _ = session.child.wait();
    }
}
