//! §5.4 / §13 Coordinator **election** — the single-Coordinator gate.
//!
//! The gate is an exclusive, non-blocking `flock` on `$RT/coord.lock`, acquired by the
//! (post-double-fork) `crawmux serve` process and **held for its entire lifetime** (the
//! `flock`, not the readiness marker, is the gate — D18). Because a `flock` is owned by
//! the open file description and the kernel **auto-releases it on process death/reboot**,
//! a crashed Coordinator's lock is *implicitly* reclaimable: a fresh [`try_acquire`]
//! simply wins. So there is no separate "is the recorded pid dead?" reclaim path — a
//! dead owner never blocks us.
//!
//! The lock file also carries a **two-phase marker** `(pid, start_time, boot_id, state)`
//! (§5.4): it is written `starting` the instant the `flock` is won, and flipped to
//! `ready` ([`CoordLock::mark_ready`]) only once the socket is bound and the accept loop
//! is about to run. So a connectable `coord.sock` implies an accepting listener, while a
//! `serve` that wedged *after* winning the lock but *before* binding still leaves a
//! killable `starting` owner with a **validated** pid.
//!
//! On contention (a *live* owner holds the `flock`) the [`ReplaceMode`] decides:
//! - [`ReplaceMode::None`] (plain `serve` / auto-start) — never displace; report
//!   [`ElectionError::AlreadyRunning`].
//! - [`ReplaceMode::Replace`] (`--replace`) — validate the owner's recorded pid, send it
//!   `SIGTERM` (its existing shutdown handler drains + unlinks + exits → releases the
//!   `flock`), and wait up to the kill grace to take over; a wedged owner that won't
//!   release is [`ElectionError::DrainTimeout`] → the operator escalates to `--force`.
//! - [`ReplaceMode::Force`] (`--replace --force`) — the FEAS-6 escape hatch for a
//!   *wedged-but-alive* Coordinator: `SIGTERM`→grace→`SIGKILL` the validated pid, then
//!   take over.
//!
//! **Pid validation before any signal (§13):** the recorded pid is signalled only after
//! confirming it is still live with the *same* `start_time`, the *same* `boot_id`, and is
//! owned by `geteuid()` — so a pid already reused by a *different* process (or another
//! user) is not knowingly signalled. A sub-millisecond check-then-`kill(2)` residual
//! window remains, bounded to the operator's own uid (cross-uid is out of scope, §13
//! RC-1) — see `marker_is_live`.

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg};
use nix::sys::signal::{kill, Signal};
use nix::unistd::{geteuid, Pid};
use serde::{Deserialize, Serialize};

use crawmux_core::process::{self, BootId, StartTime};

/// `coord.lock` is a persistent, reclaimable owner-only file (§13).
const LOCK_FILE_MODE: u32 = 0o600;

/// How often [`wait_for_release`] re-tries the `flock` while a signalled owner drains.
/// Short, so takeover is prompt once the owner releases.
const RELEASE_POLL: Duration = Duration::from_millis(25);

/// How long [`read_validatable_marker`] keeps re-reading a live owner's marker before
/// concluding it is genuinely unidentifiable. A marker is only momentarily unreadable
/// while the owner rewrites it in place (the `starting` stamp on win, or the `ready`
/// flip) — microseconds — so this only needs to absorb scheduling jitter; a full second
/// (≈40 re-reads) is generous headroom even under a heavily loaded host.
const MARKER_READ_GRACE: Duration = Duration::from_millis(1000);

/// The lifecycle phase recorded in the lock marker (§5.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockState {
    /// The `flock` is held but the socket may not be bound yet (still killable, but a
    /// `coord.sock` connect may not yet succeed).
    Starting,
    /// The socket is bound and the accept loop is running (a connect implies a listener).
    Ready,
}

/// The `coord.lock` readiness marker (§5.4 / §13). Serialized to the lock file as JSON
/// (the same idiom the core descriptor uses — [`StartTime`]/[`BootId`] are opaque but
/// `serde`-transparent, so they round-trip without a public constructor).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockMarker {
    /// The Coordinator process's pid.
    pub pid: u32,
    /// Its start time — paired with `pid` to defeat pid reuse before signalling (§13).
    pub start_time: StartTime,
    /// The per-boot token — a marker written before a reboot never validates after.
    pub boot_id: BootId,
    /// `starting` until the socket is bound + accepting, then `ready` (§5.4).
    pub state: LockState,
}

/// Whether (and how forcefully) `crawmux serve` may take over a *live* Coordinator that
/// already holds the `coord.lock` (§5.4). The plumbed value comes from the CLI
/// (`--replace` / `--replace --force`); the auto-start / plain-`serve` path is
/// [`ReplaceMode::None`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReplaceMode {
    /// Never displace a live owner — report it and let the caller poll-connect.
    #[default]
    None,
    /// Graceful drain: `SIGTERM` the validated owner, wait the kill grace, take over;
    /// a wedged owner that won't release is a [`ElectionError::DrainTimeout`].
    Replace,
    /// Force: `SIGTERM`→grace→`SIGKILL` a validated wedged owner, then take over.
    Force,
}

/// A **won** election: holds the exclusive `flock` (released on drop, *after* the daemon
/// has unlinked its socket) and lets the daemon flip the marker to `ready` once it is
/// accepting (§5.4).
#[derive(Debug)]
pub struct CoordLock {
    /// The lock file with the `flock` held; dropping it releases the gate.
    flock: Flock<File>,
    /// This Coordinator's identity, re-stamped into the marker on [`mark_ready`].
    identity: SelfIdentity,
    path: PathBuf,
}

impl CoordLock {
    /// Flip the two-phase marker `starting → ready` (§5.4): call once the socket is
    /// bound and the accept loop is about to run, so a connectable `coord.sock` implies
    /// an accepting listener. Rewrites the same locked fd in place.
    pub fn mark_ready(&mut self) -> io::Result<()> {
        let marker = self.identity.marker(LockState::Ready);
        write_marker(&self.flock, &marker)
    }

    /// The lock file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The running process's `(pid, start_time, boot_id)` identity, captured once.
#[derive(Clone, Debug)]
struct SelfIdentity {
    pid: u32,
    start_time: StartTime,
    boot_id: BootId,
}

impl SelfIdentity {
    fn capture() -> io::Result<Self> {
        Ok(Self {
            pid: std::process::id(),
            start_time: process::self_start_time()?,
            boot_id: process::boot_id()?,
        })
    }

    fn marker(&self, state: LockState) -> LockMarker {
        LockMarker {
            pid: self.pid,
            start_time: self.start_time,
            boot_id: self.boot_id.clone(),
            state,
        }
    }
}

/// The outcome of a single non-blocking election attempt.
#[derive(Debug)]
pub enum Acquired {
    /// We hold the `flock` (a fresh win, or an implicit reclaim of a dead owner's lock).
    Won(CoordLock),
    /// A *live* process holds the `flock`; carries its marker if it was readable (a
    /// just-won owner may not have written it yet → `None`).
    Lost(Option<LockMarker>),
}

/// What can go wrong acquiring the election.
#[derive(Debug)]
pub enum ElectionError {
    /// The lock file is not owner-only / not owned by us (§13) — fail closed rather than
    /// trust a tampered lock.
    InsecureLockFile { mode: u32, uid: u32 },
    /// A live Coordinator already holds the lock and [`ReplaceMode::None`] was requested.
    AlreadyRunning(Option<LockMarker>),
    /// `--replace` asked a live owner to drain but it did not release within the grace
    /// (wedged) — escalate to `--replace --force`.
    DrainTimeout { pid: u32 },
    /// The lock holder could not be validated (no marker, or a recorded pid that is dead
    /// / reused / owned by another process), so we refuse to signal it.
    Unvalidatable(Option<LockMarker>),
    /// An underlying syscall failed.
    Io(io::Error),
}

impl fmt::Display for ElectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ElectionError::InsecureLockFile { mode, uid } => write!(
                f,
                "coord.lock has insecure ownership/mode (uid={uid}, mode={mode:#o}); refusing to use it"
            ),
            ElectionError::AlreadyRunning(marker) => {
                write!(f, "a Coordinator is already running")?;
                if let Some(m) = marker {
                    write!(f, " (pid {})", m.pid)?;
                }
                write!(f, "; use `crawmux serve --replace` to take over")
            }
            ElectionError::DrainTimeout { pid } => write!(
                f,
                "Coordinator (pid {pid}) did not drain within the grace; use `crawmux serve --replace --force`"
            ),
            ElectionError::Unvalidatable(_) => write!(
                f,
                "the coord.lock holder could not be validated (pid reuse or a forged marker); refusing to signal it"
            ),
            ElectionError::Io(e) => write!(f, "election i/o error: {e}"),
        }
    }
}

impl std::error::Error for ElectionError {}

impl From<io::Error> for ElectionError {
    fn from(e: io::Error) -> Self {
        ElectionError::Io(e)
    }
}

fn errno_to_io(e: Errno) -> io::Error {
    io::Error::from_raw_os_error(e as i32)
}

/// Open `$RT/coord.lock` per §13: `O_CREAT|O_NOFOLLOW|O_CLOEXEC` mode 0600, **no
/// `O_EXCL`** (it may legitimately already exist from a prior Coordinator), then
/// `fstat`-verify owner == `geteuid()` and exactly owner-rw, **no group/other and no
/// owner-execute bit** (a pre-existing file keeps its old mode, so the create-mode is not
/// enough — the fstat is the real gate, enforcing the §13 "mode 0600" contract).
///
/// AIDEV-NOTE(§13): like the SQLite DB / descriptor opens, this is a path-based
/// `O_NOFOLLOW` open *after* the runtime dir was validated 0700 ([`fsval::ensure_dir`]),
/// not an `openat` off the validated dir fd — the `O_NOFOLLOW` refuses a swapped symlink
/// and the 0700 parent bounds who could swap it, matching the rest of the codebase.
fn open_lock_file(path: &Path) -> Result<File, ElectionError> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(LOCK_FILE_MODE)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    let st = file.metadata()?;
    let mode = st.mode() & 0o777;
    // Require owner-rw only (0600): reject any group/other access AND the owner-execute
    // bit, so the §13 "mode 0600" contract holds even for a pre-existing lock file.
    if st.uid() != geteuid().as_raw() || (mode & 0o177) != 0 {
        return Err(ElectionError::InsecureLockFile {
            mode,
            uid: st.uid(),
        });
    }
    Ok(file)
}

/// Rewrite the marker on an already-`flock`ed fd (the holder is the only writer, while
/// holding the lock). Writes the new bytes **then** truncates to that length, so a
/// concurrent reader (a loser / force-replace on a *different* fd — `flock` is advisory
/// and does not serialize file content) never observes a zero-length file; a reader that
/// still catches a mid-overwrite torn record fails to parse and retries (see
/// [`read_validatable_marker`]).
fn write_marker(flock: &Flock<File>, marker: &LockMarker) -> io::Result<()> {
    let bytes =
        serde_json::to_vec(marker).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut file: &File = flock; // `Flock<File>` derefs to `File`; `&File: Write + Seek`.
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&bytes)?;
    file.set_len(bytes.len() as u64)?; // drop any trailing bytes from a longer prior marker
    file.flush()?;
    Ok(())
}

/// Read + parse the marker from a lock file fd (best-effort; a truncated/garbage marker
/// — e.g. an owner that won the lock microseconds ago but hasn't written yet — is `Err`).
fn read_marker(mut file: &File) -> io::Result<LockMarker> {
    file.seek(SeekFrom::Start(0))?;
    let mut buf = Vec::new();
    file.take(64 * 1024).read_to_end(&mut buf)?; // a marker is tiny; cap defensively
    serde_json::from_slice(&buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Read the two-phase marker from a `coord.lock` path (a passive `O_RDONLY` read;
/// does NOT touch the advisory `flock`, so the live owner can read its own
/// marker). Used by `crawmux diag` (§16) to report the lock state.
///
/// Opened `O_NOFOLLOW|O_NONBLOCK|O_CLOEXEC` and confirmed a **regular file**
/// (mirroring `open_lock_file`, §13): even within the 0700 runtime dir, refuse
/// to follow a same-user planted symlink, and `O_NONBLOCK` so a planted FIFO
/// returns from `open` immediately (rather than blocking for a writer) and is
/// then rejected by the regular-file check. `O_NONBLOCK` is a no-op for a real
/// (regular) `coord.lock`.
pub fn read_lock_marker(path: &Path) -> io::Result<LockMarker> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "coord.lock is not a regular file",
        ));
    }
    read_marker(&file)
}

/// One non-blocking election attempt: open + secure-check the lock file, then try the
/// exclusive `flock`. Winning writes the `starting` marker; losing reads the live
/// owner's marker (best-effort).
pub fn try_acquire(path: &Path) -> Result<Acquired, ElectionError> {
    let file = open_lock_file(path)?;
    match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
        Ok(flock) => {
            // Won — also the implicit reclaim of a dead prior owner (its flock
            // auto-released). Stamp our `starting` marker immediately (§5.4).
            let identity = SelfIdentity::capture()?;
            write_marker(&flock, &identity.marker(LockState::Starting))?;
            Ok(Acquired::Won(CoordLock {
                flock,
                identity,
                path: path.to_path_buf(),
            }))
        }
        Err((file, e)) if e == Errno::EWOULDBLOCK || e == Errno::EAGAIN => {
            // A live process holds the flock. Read its marker (may be absent if it just
            // won and hasn't written yet).
            Ok(Acquired::Lost(read_marker(&file).ok()))
        }
        Err((_file, e)) => Err(ElectionError::Io(errno_to_io(e))),
    }
}

/// Validate that `marker.pid` is still the *same* live, owned process it claims to be —
/// the §13 gate before signalling it: its `start_time` and the current `boot_id` must
/// match the marker, and the pid must be owned by `geteuid()`. This rejects a marker from
/// before a reboot and a pid that has already been reused by a *different* process.
///
/// AIDEV-NOTE(§13): this is a check-then-signal validation, not a handle bound to the
/// process, so a sub-millisecond residual `kill(2)` TOCTOU remains — if the validated pid
/// exits and is reused by another **same-uid** process between this check and the signal
/// (or between the three `/proc` reads here), the signal could reach the wrong process.
/// The window is bounded to the operator's **own** uid (cross-uid is out of scope, §13
/// RC-1, the same property the Reconciler's pid-validated signalling has), so the security
/// impact is nil; closing it fully needs Linux `pidfd_open`/`pidfd_send_signal` (a noted
/// future hardening, not a v1 guarantee).
fn marker_is_live(marker: &LockMarker) -> bool {
    let euid = geteuid().as_raw();
    process::start_time(marker.pid).is_ok_and(|st| st == marker.start_time)
        && process::boot_id().is_ok_and(|b| b == marker.boot_id)
        && process::pid_uid(marker.pid).is_ok_and(|u| u == euid)
}

/// Poll [`try_acquire`] until we win or `deadline` passes. `Ok(Some(lock))` if a
/// signalled owner released and we took over; `Ok(None)` if it is still held at the
/// deadline.
fn wait_for_release(path: &Path, deadline: Instant) -> Result<Option<CoordLock>, ElectionError> {
    loop {
        match try_acquire(path)? {
            Acquired::Won(lock) => return Ok(Some(lock)),
            Acquired::Lost(_) => {}
        }
        if Instant::now() >= deadline {
            return Ok(None);
        }
        std::thread::sleep(RELEASE_POLL);
    }
}

fn signal_pid(pid: u32, sig: Signal) -> Result<(), ElectionError> {
    // ESRCH (already gone) is success for our purpose — the owner is no longer there.
    match kill(Pid::from_raw(pid as i32), sig) {
        Ok(()) | Err(Errno::ESRCH) => Ok(()),
        Err(e) => Err(ElectionError::Io(errno_to_io(e))),
    }
}

/// The result of trying to obtain a *validatable* owner marker for a takeover.
enum OwnerMarker {
    /// A live, owned process we may signal.
    Live(LockMarker),
    /// The owner released the flock while we were reading — we won it instead.
    Won(CoordLock),
    /// The flock is still held but the owner could not be identified after the read
    /// grace (a present-but-non-validating / forged marker, or a persistently unreadable
    /// one) — refuse to signal an unidentified process.
    Unidentifiable(Option<LockMarker>),
}

/// Obtain a validatable marker for the current lock owner, re-reading across a short
/// grace so a *transient* unreadable marker (the owner rewriting it in place — its
/// `starting` stamp or `ready` flip) does not masquerade as a forged/dead owner. If the
/// owner releases the flock meanwhile, we take it over instead ([`OwnerMarker::Won`]).
fn read_validatable_marker(path: &Path) -> Result<OwnerMarker, ElectionError> {
    let deadline = Instant::now() + MARKER_READ_GRACE;
    loop {
        match try_acquire(path)? {
            Acquired::Won(lock) => return Ok(OwnerMarker::Won(lock)),
            Acquired::Lost(Some(m)) if marker_is_live(&m) => return Ok(OwnerMarker::Live(m)),
            Acquired::Lost(other) => {
                if Instant::now() >= deadline {
                    return Ok(OwnerMarker::Unidentifiable(other));
                }
                std::thread::sleep(RELEASE_POLL);
            }
        }
    }
}

/// The flock-release wait budget for a graceful `--replace` drain (§5.4): the `kill_grace`
/// PLUS the owner's §5.3 per-connection [`crate::serve::DRAIN_DEADLINE`], because the owner runs
/// that drain before releasing the flock. Separated from [`take_over`] so the coupling is unit-
/// testable without signalling a real process. `saturating_add` guards a pathological huge grace.
fn drain_wait_budget(grace: Duration) -> Duration {
    grace.saturating_add(crate::serve::DRAIN_DEADLINE)
}

/// Displace a live owner per the replace policy (§5.4). `force` adds the `SIGKILL`
/// escalation after the graceful `SIGTERM` grace elapses.
fn take_over(path: &Path, force: bool, grace: Duration) -> Result<CoordLock, ElectionError> {
    // A *validated* pid to signal — re-reading a transiently-unreadable marker rather
    // than treating it as forged (so the FEAS-6 escape hatch is not defeated by a torn
    // read against a healthy just-starting owner).
    let live_marker = match read_validatable_marker(path)? {
        OwnerMarker::Won(lock) => return Ok(lock),
        OwnerMarker::Live(m) => m,
        OwnerMarker::Unidentifiable(m) => return Err(ElectionError::Unvalidatable(m)),
    };

    // Graceful drain: SIGTERM the owner (its existing handler drains + exits → releases
    // the flock), then wait for it to free.
    //
    // COUPLING (§5.4): the owner's SIGTERM shutdown now runs the §5.3 per-connection drain —
    // up to [`crate::serve::DRAIN_DEADLINE`] — BEFORE it unlinks `coord.sock` and drops the
    // flock. So the release we wait for is delayed by that drain; [`drain_wait_budget`] adds it
    // to `grace` so a legitimately-draining owner is not misread as wedged (`DrainTimeout`).
    let drain_budget = drain_wait_budget(grace);
    signal_pid(live_marker.pid, Signal::SIGTERM)?;
    if let Some(lock) = wait_for_release(path, Instant::now() + drain_budget)? {
        return Ok(lock);
    }
    if !force {
        return Err(ElectionError::DrainTimeout {
            pid: live_marker.pid,
        });
    }

    // Force escalation. Re-validate the SAME identity before SIGKILL so a pid reused
    // during the grace is never *knowingly* killed (the residual check-then-kill window is
    // documented on `marker_is_live`); if it is no longer the recorded process, the owner
    // is effectively gone — try to win cleanly.
    if !marker_is_live(&live_marker) {
        return match try_acquire(path)? {
            Acquired::Won(lock) => Ok(lock),
            Acquired::Lost(m) => Err(ElectionError::Unvalidatable(m)),
        };
    }
    signal_pid(live_marker.pid, Signal::SIGKILL)?;
    wait_for_release(path, Instant::now() + grace)?.ok_or(ElectionError::DrainTimeout {
        pid: live_marker.pid,
    })
}

/// Acquire the `coord.lock` election (§5.4), applying `mode` on contention. Returns the
/// held [`CoordLock`] (whose marker is `starting` — call [`CoordLock::mark_ready`] once
/// accepting) or a typed [`ElectionError`].
///
/// **Blocking:** on `--replace`/`--force` this synchronously signals + polls for up to
/// the kill grace. It runs on the single-threaded, pre-`tokio` daemon-startup path, so a
/// blocking sleep is correct here.
pub fn acquire(
    path: &Path,
    mode: ReplaceMode,
    grace: Duration,
) -> Result<CoordLock, ElectionError> {
    match try_acquire(path)? {
        Acquired::Won(lock) => Ok(lock),
        Acquired::Lost(marker) => match mode {
            ReplaceMode::None => Err(ElectionError::AlreadyRunning(marker)),
            ReplaceMode::Replace => take_over(path, false, grace),
            ReplaceMode::Force => take_over(path, true, grace),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    /// A 0700 base whose ancestry validates (the system tempdir is 1777 and fails the
    /// §13 ancestor walk, so anchor under `$XDG_RUNTIME_DIR` like the store tests).
    fn secure_base() -> Option<PathBuf> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        crawmux_core::fsval::validate_dir(&base).ok()?;
        Some(base)
    }

    struct TmpDir {
        root: PathBuf,
    }
    impl TmpDir {
        fn new(base: &Path, tag: &str) -> Self {
            let root = base.join(format!("crawmux-election-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).unwrap();
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
            Self { root }
        }
        fn lock_path(&self) -> PathBuf {
            self.root.join("coord.lock")
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    macro_rules! base_or_skip {
        () => {
            match secure_base() {
                Some(b) => b,
                None => {
                    eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk election test");
                    return;
                }
            }
        };
    }

    fn read_marker_at(path: &Path) -> LockMarker {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .unwrap();
        read_marker(&file).unwrap()
    }

    #[test]
    fn marker_json_round_trips() {
        // StartTime/BootId have no public ctor — build them via the same JSON round-trip
        // the descriptor tests use, then prove our marker survives serialize→parse.
        let start_time: StartTime = serde_json::from_str("4242").unwrap();
        let boot_id: BootId = serde_json::from_str("\"boot-abc\"").unwrap();
        let marker = LockMarker {
            pid: 12345,
            start_time,
            boot_id,
            state: LockState::Ready,
        };
        let bytes = serde_json::to_vec(&marker).unwrap();
        let back: LockMarker = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(marker, back);
        // `state` serializes lowercase (a human-inspectable lock file).
        assert!(String::from_utf8_lossy(&bytes).contains("\"ready\""));
    }

    #[test]
    fn winning_writes_a_starting_marker_for_this_process() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "win");
        let lock = match try_acquire(&t.lock_path()).unwrap() {
            Acquired::Won(l) => l,
            Acquired::Lost(_) => panic!("a fresh lock must be won"),
        };
        let marker = read_marker_at(&t.lock_path());
        assert_eq!(marker.pid, std::process::id());
        assert_eq!(marker.state, LockState::Starting);
        assert_eq!(marker.start_time, process::self_start_time().unwrap());
        // The held lock keeps the marker our own.
        assert!(marker_is_live(&marker), "our own marker must validate live");
        drop(lock);
    }

    #[test]
    fn mark_ready_flips_the_marker_in_place() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "ready");
        let mut lock = match try_acquire(&t.lock_path()).unwrap() {
            Acquired::Won(l) => l,
            Acquired::Lost(_) => unreachable!(),
        };
        assert_eq!(read_marker_at(&t.lock_path()).state, LockState::Starting);
        lock.mark_ready().unwrap();
        assert_eq!(read_marker_at(&t.lock_path()).state, LockState::Ready);
    }

    #[test]
    fn a_second_attempt_loses_while_the_first_is_held_then_reclaims_on_release() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "contend");
        let path = t.lock_path();

        let first = match try_acquire(&path).unwrap() {
            Acquired::Won(l) => l,
            Acquired::Lost(_) => unreachable!(),
        };
        // A second attempt (same process, distinct fd → distinct OFD) must LOSE and see
        // the live owner's marker.
        match try_acquire(&path).unwrap() {
            Acquired::Lost(Some(m)) => assert_eq!(m.pid, std::process::id()),
            other => panic!("expected Lost(Some(marker)), got {other:?}"),
        }
        // Dropping the holder releases the flock → the next attempt reclaims it
        // (the implicit dead-owner reclaim path, but driven by an explicit release here).
        drop(first);
        match try_acquire(&path).unwrap() {
            Acquired::Won(_) => {}
            Acquired::Lost(_) => panic!("a released lock must be reclaimable"),
        }
    }

    #[test]
    fn plain_acquire_reports_already_running_without_signalling() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "already");
        let _held = match try_acquire(&t.lock_path()).unwrap() {
            Acquired::Won(l) => l,
            Acquired::Lost(_) => unreachable!(),
        };
        // ReplaceMode::None must not displace a live owner.
        match acquire(&t.lock_path(), ReplaceMode::None, Duration::from_millis(50)) {
            Err(ElectionError::AlreadyRunning(Some(m))) => assert_eq!(m.pid, std::process::id()),
            other => panic!("expected AlreadyRunning, got {other:?}"),
        }
    }

    #[test]
    fn open_lock_file_refuses_a_group_accessible_lock() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "mode");
        let path = t.lock_path();
        // Pre-create the lock file group/other-readable (a tampered/loose lock).
        std::fs::write(&path, b"{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        match open_lock_file(&path) {
            Err(ElectionError::InsecureLockFile { mode, .. }) => assert_eq!(mode & 0o077, 0o044),
            other => panic!("expected InsecureLockFile, got {other:?}"),
        }
    }

    #[test]
    fn open_lock_file_refuses_a_symlinked_lock() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "symlink");
        let target = t.root.join("real.lock");
        std::fs::write(&target, b"{}").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = t.lock_path();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        // O_NOFOLLOW must refuse to open through the symlink (ELOOP).
        match open_lock_file(&link) {
            Err(ElectionError::Io(e)) => {
                assert!(matches!(e.raw_os_error(), Some(code) if code == libc::ELOOP));
            }
            other => panic!("expected an ELOOP i/o error, got {other:?}"),
        }
    }

    #[test]
    fn marker_is_live_rejects_a_dead_or_mismatched_pid() {
        // A bogus pid is not live.
        let boot_id = process::boot_id().unwrap();
        let dead = LockMarker {
            pid: u32::MAX,
            start_time: process::self_start_time().unwrap(),
            boot_id: boot_id.clone(),
            state: LockState::Ready,
        };
        assert!(!marker_is_live(&dead), "a nonexistent pid is not live");
        // Our own pid but a wrong start_time → pid reuse signature → not live.
        let wrong_start: StartTime = serde_json::from_str("1").unwrap();
        let mismatched = LockMarker {
            pid: std::process::id(),
            start_time: wrong_start,
            boot_id,
            state: LockState::Ready,
        };
        assert!(
            !marker_is_live(&mismatched),
            "a mismatched start_time must fail validation"
        );
    }

    #[test]
    fn open_lock_file_refuses_an_owner_executable_lock() {
        // §13 "mode 0600": even owner-execute (no group/other access) is rejected.
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "ownerexec");
        let path = t.lock_path();
        std::fs::write(&path, b"{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        match open_lock_file(&path) {
            Err(ElectionError::InsecureLockFile { mode, .. }) => assert_eq!(mode & 0o100, 0o100),
            other => panic!("expected InsecureLockFile for an owner-exec lock, got {other:?}"),
        }
    }

    #[test]
    fn a_corrupt_marker_under_a_held_lock_reads_as_no_marker() {
        // A torn/garbage marker (e.g. a reader catching a mid-rewrite) must degrade to
        // Lost(None), never a panic — so take_over re-reads rather than mis-signalling.
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "corrupt");
        let path = t.lock_path();
        let _held = match try_acquire(&path).unwrap() {
            Acquired::Won(l) => l,
            Acquired::Lost(_) => unreachable!(),
        };
        // Overwrite the marker with non-JSON underneath the holder (advisory flock does
        // not block writes).
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)
                .unwrap();
            f.write_all(b"not-json{{{").unwrap();
        }
        match try_acquire(&path).unwrap() {
            Acquired::Lost(None) => {}
            other => panic!("a corrupt marker must read as Lost(None), got {other:?}"),
        }
    }

    #[test]
    fn the_graceful_replace_wait_budget_covers_the_owners_drain_deadline() {
        // COUPLING (§5.4): a `--replace` successor must wait `kill_grace` + the owner's §5.3
        // per-connection drain before declaring `DrainTimeout` — else a small operator-set
        // `kill_grace` races the owner's legitimate drain. Pin that the budget always includes
        // `DRAIN_DEADLINE`, even at a tiny 1s grace (the flake this coupling was found to cause).
        let grace = Duration::from_secs(1);
        let budget = drain_wait_budget(grace);
        assert_eq!(
            budget,
            grace + crate::serve::DRAIN_DEADLINE,
            "the budget must be grace plus the drain deadline"
        );
        assert!(
            budget >= crate::serve::DRAIN_DEADLINE,
            "even a sub-drain kill_grace must cover the owner's whole drain window"
        );
        // Saturating guard: a pathological near-MAX grace must not overflow/panic.
        assert_eq!(drain_wait_budget(Duration::MAX), Duration::MAX);
    }
}
