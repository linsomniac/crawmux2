//! §4.5 daemonization: the `setsid` **double-fork** + the **readiness pipe**, with
//! the *fork-before-runtime* invariant. Shared by both detached daemons — the Session
//! Host (§4.5) and the Coordinator (§5.4) — which is why it lives in `crawmux-core`
//! (the host re-exports it for its own use; `crawmux-coord` calls it directly).
//!
//! [`daemonize`] detaches a daemon from the launching terminal and returns a
//! [`Daemonized`] telling each side which process it is:
//! - [`Daemonized::Launcher`] in the original process, carrying the daemon's
//!   [`Readiness`] outcome (it blocked until the daemon signaled or died);
//! - [`Daemonized::Daemon`] in the final, detached daemon, with a [`DaemonHandle`]
//!   to signal `READY`/error once startup succeeds/fails.
//!
//! ## The fork-before-runtime invariant (§4.5, normative)
//! `fork()` in a **multi-threaded** process is undefined behavior — the child
//! inherits a half-built `tokio` reactor, dead worker threads, and mutexes locked
//! by threads that no longer exist. So [`daemonize`] is `unsafe`: the caller MUST
//! invoke it while the process is **single-threaded** (no `tokio` runtime, no
//! spawned threads). Only the final daemon — *after* `daemonize` returns
//! `Daemon` — may build the runtime and spawn threads. (The host's PTY child is
//! spawned later still, from the multi-threaded daemon, which is why *that* spawn
//! uses an async-signal-safe pre-exec; see `crawmux-host`'s `pty`.) The M2 spike
//! harness and tests therefore drive `daemonize` from a single-threaded helper
//! binary, not from the multi-threaded `cargo test` process.
//!
//! Unsafe is denied crate-wide ([`crate`] docs); this module is one of the two
//! documented exceptions (the §4.5 double-fork is `unsafe` by nature), with a
//! fn-scoped `#[allow(unsafe_code)]` and a `SAFETY` note on every block.

use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::time::{Duration, Instant};

use nix::unistd::{fork, setsid, ForkResult};

/// Record tags on the readiness pipe.
const TAG_READY: u8 = b'R';
const TAG_ERROR: u8 = b'E';
const HEADER_LEN: usize = 5; // tag (1) + payload length (u32 LE)
/// Max readiness payload, chosen so a whole record stays under the 4096-byte
/// `PIPE_BUF` (an atomic pipe write) — and so the launcher never allocates a huge
/// buffer for a bogus length.
const MAX_PAYLOAD: usize = 4096 - HEADER_LEN;

fn errno_to_io(e: nix::errno::Errno) -> io::Error {
    io::Error::from_raw_os_error(e as i32)
}

/// What the launcher learns from the daemon over the readiness pipe (§4.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Readiness {
    /// The daemon signaled startup success, with this opaque payload (the host
    /// fills it with the instance id + attach socket path at M2 line 56; the
    /// Coordinator fills it with its `coord.sock` path).
    Ready(Vec<u8>),
    /// The daemon signaled a structured startup error.
    Failed(String),
    /// EOF without a record — the daemon died during startup (see its log).
    Died,
    /// The daemon did not signal within the launcher's deadline.
    Timeout,
}

/// Which process [`daemonize`] returned into.
pub enum Daemonized {
    /// The original launcher; carries the daemon's readiness outcome.
    Launcher(Readiness),
    /// The final detached daemon; signal readiness via the handle.
    Daemon(DaemonHandle),
}

/// The daemon's end of the readiness pipe. Dropping it without signaling closes
/// the pipe, which the launcher observes as [`Readiness::Died`].
#[derive(Debug)]
pub struct DaemonHandle {
    write_end: Option<OwnedFd>,
}

impl DaemonHandle {
    /// Signal startup **success** with `payload`, then close the pipe.
    pub fn signal_ready(self, payload: &[u8]) -> io::Result<()> {
        self.write_record(TAG_READY, payload)
    }

    /// Signal a startup **error**, then close the pipe.
    pub fn signal_error(self, message: &str) -> io::Result<()> {
        self.write_record(TAG_ERROR, message.as_bytes())
    }

    fn write_record(mut self, tag: u8, payload: &[u8]) -> io::Result<()> {
        let write_end = self
            .write_end
            .take()
            .expect("write end present until signaled");
        if payload.len() > MAX_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "readiness payload too large",
            ));
        }
        // One write of header+payload; bounded under PIPE_BUF so it is a single
        // atomic pipe write (the launcher's `read_fill` also reassembles a split).
        let len = payload.len() as u32;
        let mut record = Vec::with_capacity(HEADER_LEN + payload.len());
        record.push(tag);
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(payload);
        let mut file = std::fs::File::from(write_end);
        file.write_all(&record)?;
        file.flush()?;
        // `file` (the write end) drops here → the launcher reads the record, then EOF.
        Ok(())
    }
}

/// Perform the §4.5 `setsid` double-fork and set up the readiness pipe.
///
/// Returns [`Daemonized::Launcher`] in the original process (after the daemon
/// signals or dies, bounded by `readiness_timeout` if set) and
/// [`Daemonized::Daemon`] in the final detached daemon. The daemon's stdio is
/// redirected to `/dev/null` (it has no controlling terminal).
///
/// AIDEV-NOTE(§4.4): this deliberately does **not** `chdir("/")` (the classic
/// `daemon(3)` step). Callers capture the operator's cwd POST-fork for the
/// child's working directory (spec §4.4) — adding a `chdir` here would silently
/// break that. If a future daemon-hygiene need arises, chdir in the *caller*
/// after it has captured the cwd, never here.
///
/// # Safety
/// The caller MUST guarantee the process is **single-threaded** (no `tokio`
/// runtime, no spawned threads) — see the module docs. Forking a multi-threaded
/// process is undefined behavior.
#[allow(unsafe_code)] // the §4.5 double-fork is unsafe by nature; single-threaded contract above.
pub unsafe fn daemonize(readiness_timeout: Option<Duration>) -> io::Result<Daemonized> {
    // Ensure 0/1/2 are open BEFORE allocating the pipe / `/dev/null`, so neither
    // lands on a standard fd that a later `dup2` would silently clobber (a launcher
    // invoked with closed std fds).
    ensure_std_fds_open()?;

    // Readiness pipe; both ends CLOEXEC (they must survive the forks but never an
    // exec — the daemon never execs, the launcher closes on exit).
    let (read_end, write_end) =
        nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC).map_err(errno_to_io)?;

    // SAFETY: single-threaded by the function's contract.
    match unsafe { fork() }.map_err(errno_to_io)? {
        ForkResult::Parent { child } => {
            // Launcher: keep READ, drop WRITE (so EOF arrives when the daemon's
            // write end closes), wait for the daemon's signal, then REAP the
            // intermediate (it exits right after the second fork; unreaped it
            // lingers as a zombie for the launcher's session-long lifetime).
            drop(write_end);
            let readiness = read_readiness(read_end, readiness_timeout)?;
            reap(child);
            Ok(Daemonized::Launcher(readiness))
        }
        ForkResult::Child => {
            // We are now a forked process: NEVER return `Err` into the caller — that
            // would run the caller's error handling in this process while the
            // launcher independently observes EOF. On failure, report via the pipe
            // and `_exit` (which also skips the launcher's `atexit` handlers).
            drop(read_end);
            if let Err(e) = setsid() {
                fail_in_fork(&write_end, &format!("setsid failed: {e}"));
            }
            // SAFETY: still single-threaded (no runtime/threads built yet).
            match unsafe { fork() } {
                Err(e) => fail_in_fork(&write_end, &format!("second fork failed: {e}")),
                Ok(ForkResult::Parent { .. }) => {
                    // The intermediate's only job was the second fork. `_exit` (not
                    // `process::exit`) so the launcher's `atexit` handlers do NOT run
                    // in this fork. The daemon holds its own `write_end` copy.
                    // SAFETY: `_exit` is async-signal-safe and terminates immediately.
                    unsafe { libc::_exit(0) };
                }
                Ok(ForkResult::Child) => {
                    // The final daemon. Detach stdio from the launcher's terminal.
                    if let Err(e) = redirect_stdio_to_devnull() {
                        fail_in_fork(&write_end, &format!("stdio redirect failed: {e}"));
                    }
                    Ok(Daemonized::Daemon(DaemonHandle {
                        write_end: Some(write_end),
                    }))
                }
            }
        }
    }
}

/// Report a post-fork startup failure to the launcher (best-effort) and terminate
/// this forked process — never returning into the caller.
#[allow(unsafe_code)] // async-signal-safe `_exit` in a forked child; see daemonize's contract.
fn fail_in_fork(write_end: &OwnedFd, message: &str) -> ! {
    write_error_record(write_end, message);
    // SAFETY: `_exit` terminates immediately without running atexit/destructors.
    unsafe { libc::_exit(1) };
}

/// Best-effort raw write of an error record to the (still-open) write end.
#[allow(unsafe_code)] // raw `write(2)` on a valid fd in a forked child (async-signal-safe path).
fn write_error_record(write_end: &OwnedFd, message: &str) {
    let bytes = message.as_bytes();
    let len = bytes.len().min(MAX_PAYLOAD);
    let mut record = Vec::with_capacity(HEADER_LEN + len);
    record.push(TAG_ERROR);
    record.extend_from_slice(&(len as u32).to_le_bytes());
    record.extend_from_slice(&bytes[..len]);
    let fd = write_end.as_raw_fd();
    let mut off = 0;
    while off < record.len() {
        // SAFETY: `fd` is a valid open write end; the slice is in bounds.
        let n = unsafe { libc::write(fd, record[off..].as_ptr().cast(), record.len() - off) };
        if n <= 0 {
            break; // best effort — the launcher will fall back to EOF/Died
        }
        off += n as usize;
    }
}

/// Reap a direct child (EINTR-retrying) so it does not linger as a zombie. Any
/// non-EINTR result (reaped, or already gone) ends the loop.
fn reap(child: nix::unistd::Pid) {
    use nix::sys::wait::waitpid;
    while let Err(nix::errno::Errno::EINTR) = waitpid(child, None) {}
}

/// Make sure fds 0/1/2 are all open (pointing at `/dev/null` if a launcher left one
/// closed), so subsequent `pipe2`/`open` get fds ≥ 3 and `dup2` onto 0/1/2 cannot
/// clobber them.
#[allow(unsafe_code)] // raw fcntl/open/dup2/close on fixed std fd numbers; SAFETY notes inline.
fn ensure_std_fds_open() -> io::Result<()> {
    for target in 0..3 {
        // SAFETY: F_GETFD on a candidate std fd; no memory is touched.
        if unsafe { libc::fcntl(target, libc::F_GETFD) } != -1 {
            continue; // already open
        }
        // SAFETY: opening a constant NUL-terminated path.
        let null = unsafe { libc::open(c"/dev/null".as_ptr(), libc::O_RDWR) };
        if null < 0 {
            return Err(io::Error::last_os_error());
        }
        if null != target {
            // SAFETY: `null` is a freshly opened valid fd; `target` is a std fd.
            let rc = unsafe { libc::dup2(null, target) };
            // SAFETY: closing the temporary fd we just opened.
            unsafe { libc::close(null) };
            if rc == -1 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

/// Read one readiness record from the pipe, or classify its absence. When
/// `timeout` is set it bounds the **whole** read (each blocking read is gated by a
/// `poll` of the remaining deadline), so a daemon that writes a partial record and
/// then wedges still yields [`Readiness::Timeout`] rather than hanging the launcher.
fn read_readiness(read_end: OwnedFd, timeout: Option<Duration>) -> io::Result<Readiness> {
    let deadline = timeout.map(|d| Instant::now() + d);
    let fd = read_end.as_raw_fd();
    let mut file = std::fs::File::from(read_end);

    let mut header = [0u8; HEADER_LEN];
    match read_fill(&mut file, fd, &mut header, deadline)? {
        FillOutcome::Filled => {}
        FillOutcome::Eof => return Ok(Readiness::Died), // EOF / truncated header → daemon died
        FillOutcome::TimedOut => return Ok(Readiness::Timeout),
    }
    let len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_PAYLOAD {
        return Ok(Readiness::Died); // bogus/oversized length → don't allocate
    }
    let mut payload = vec![0u8; len];
    match read_fill(&mut file, fd, &mut payload, deadline)? {
        FillOutcome::Filled => {}
        FillOutcome::Eof => return Ok(Readiness::Died), // truncated payload
        FillOutcome::TimedOut => return Ok(Readiness::Timeout),
    }
    match header[0] {
        TAG_READY => Ok(Readiness::Ready(payload)),
        TAG_ERROR => Ok(Readiness::Failed(
            String::from_utf8_lossy(&payload).into_owned(),
        )),
        _ => Ok(Readiness::Died),
    }
}

enum FillOutcome {
    /// `buf` was filled completely.
    Filled,
    /// EOF before `buf` was filled.
    Eof,
    /// The deadline elapsed before `buf` was filled.
    TimedOut,
}

/// Read until `buf` is full, EOF, or (when `deadline` is set) the deadline. Each
/// blocking read is preceded by a `poll` of the remaining time, so the whole fill
/// is deadline-bounded; reassembling across multiple reads also tolerates a
/// non-atomic write from the daemon.
fn read_fill(
    file: &mut std::fs::File,
    fd: i32,
    buf: &mut [u8],
    deadline: Option<Instant>,
) -> io::Result<FillOutcome> {
    let mut filled = 0;
    while filled < buf.len() {
        if let Some(dl) = deadline {
            let remaining = dl.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(FillOutcome::TimedOut);
            }
            // poll guarantees the next read is ready (or EOF/HUP), so it won't block.
            match poll_readable(fd, remaining)? {
                PollResult::Readable => {}
                PollResult::TimedOut => return Ok(FillOutcome::TimedOut),
            }
        }
        match file.read(&mut buf[filled..]) {
            Ok(0) => return Ok(FillOutcome::Eof),
            Ok(n) => filled += n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(FillOutcome::Filled)
}

enum PollResult {
    Readable,
    TimedOut,
}

/// Wait up to `timeout` for `fd` to become readable (EINTR-retrying).
#[allow(unsafe_code)] // raw `poll(2)` on a single pollfd; SAFETY note inline.
fn poll_readable(fd: i32, timeout: Duration) -> io::Result<PollResult> {
    let mut remaining = timeout;
    loop {
        let ms: i32 = remaining.as_millis().try_into().unwrap_or(i32::MAX).max(0);
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        let started = std::time::Instant::now();
        // SAFETY: `pfd` is a valid, initialized single-element pollfd.
        let n = unsafe { libc::poll(&mut pfd, 1, ms) };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                // Subtract the elapsed time and retry so the overall deadline holds.
                remaining = remaining.saturating_sub(started.elapsed());
                continue;
            }
            return Err(err);
        }
        return Ok(if n == 0 {
            PollResult::TimedOut
        } else {
            PollResult::Readable
        });
    }
}

/// Point the daemon's stdin/stdout/stderr at `/dev/null` (it has no terminal).
#[allow(unsafe_code)] // raw `dup2(2)` onto fixed std fds; SAFETY note inline.
fn redirect_stdio_to_devnull() -> io::Result<()> {
    let devnull = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")?;
    let null_fd = devnull.as_raw_fd();
    for target in [0, 1, 2] {
        // SAFETY: `null_fd` is a valid open fd; `target` is a fixed std fd number.
        if unsafe { libc::dup2(null_fd, target) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    // `devnull`'s own fd drops here; 0/1/2 are now independent dups of /dev/null.
    Ok(())
}
