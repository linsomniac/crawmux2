//! The Session Host's PTY spawn primitive (spec §4.4/§4.5; [[impl-decisions]]
//! ID9). The child runs on a fresh PTY whose slave is its **controlling
//! terminal**, as a **new session + process-group leader**.
//!
//! ## Why raw `nix`, not `portable-pty` (ID9 / M2 spike)
//! §4.5 spawns the PTY child *after* the multithreaded `tokio` runtime exists, so
//! the `fork()`→`exec()` window runs in a multithreaded process — between fork and
//! exec **only async-signal-safe** work may run (no allocation, no locks). The M2
//! spike found `portable-pty` 0.8.1's `pre_exec` is **not** AS-safe — it calls
//! `close_random_fds()` (`read_dir`/`Vec`/`String` allocation), which can deadlock
//! on the allocator lock a sibling thread held at `fork`, and which *also* closes
//! Rust's private CLOEXEC exec-error pipe (so an exec failure is misreported as a
//! successful spawn). So crawmux uses its own minimal spawn here:
//! - resolve the program to an **absolute path before `fork`**. `std`'s `Command`
//!   execs via `execvp`, but an **absolute** path makes `execvp` skip its PATH
//!   search entirely — and that search (touching the environment) is the only
//!   async-signal-unsafe part. So the child does a search-free `execvp`.
//! - the `pre_exec` hook does **only** `setsid()` + `ioctl(TIOCSCTTY)`;
//! - the master *and* slave fds are `FD_CLOEXEC` immediately after `openpty`, and
//!   all host fds are CLOEXEC (§13 invariant), so no async-signal-unsafe close
//!   loop is needed and Rust's exec-error pipe survives → exec failures surface as
//!   `Err`.
//!
//! ## Concurrency / portability notes
//! `openpty` returns non-CLOEXEC fds; we set CLOEXEC in the immediately-following
//! statements. crawmux performs PTY-child spawning as a discrete host-setup step
//! and does not `fork` elsewhere concurrently with it (§4.5), so the brief
//! open→CLOEXEC window is not exposed to another thread's `exec`. Validated on
//! Linux (the M2 spike); the `ioctl(TIOCSCTTY)` AS-safety is a bare syscall on
//! Linux — macOS is not yet gated.

#![cfg(unix)]

use std::ffi::{OsStr, OsString};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use nix::pty::{openpty, Winsize};

/// A spawned PTY child: the master fd (the host's I/O end) + the child handle
/// (the Supervisor owns `wait()`).
#[derive(Debug)]
pub struct PtyChild {
    /// The PTY master — read program output / write input here.
    pub master: OwnedFd,
    /// The child process handle.
    pub child: Child,
}

impl PtyChild {
    /// The child's process id.
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.child.id()
    }
}

/// Spawn `program` with `args` on a fresh `cols`×`rows` PTY.
///
/// The child becomes a new **session + process-group leader** (`setsid`) whose
/// **controlling terminal** is the pty slave (`TIOCSCTTY`); the host keeps the
/// master. `program` is resolved to an **absolute** path *before* the fork (so the
/// child's `execvp` does no PATH search), so a missing program is an `Err` here,
/// and an `exec` failure after fork surfaces as an `Err` from the underlying spawn
/// (Rust's CLOEXEC error pipe is preserved).
///
/// The child runs in `cwd` (its working directory, §4.4) — relative programs and
/// PATH entries resolve against it, and `Command::current_dir` makes the child
/// actually start there.
///
/// `env_set` adds/overrides environment variables and `env_unset` removes inherited
/// ones (the §4.4-step-5 child environment); these are ordinary pre-fork `Command`
/// builder calls — the post-fork `pre_exec` stays async-signal-safe and untouched.
/// Runtime `TIOCSWINSZ` on the PTY master — the §6.4 resize path (the initial
/// size is set at `openpty`). The kernel delivers `SIGWINCH` to the foreground
/// process group on change.
pub fn set_winsize(fd: std::os::fd::RawFd, cols: u16, rows: u16) -> io::Result<()> {
    let ws = Winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: `fd` is a valid open descriptor owned by the caller; TIOCSWINSZ
    // only reads `ws` for the duration of the call.
    let rc = unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &ws) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn spawn_pty_child(
    program: &OsStr,
    args: &[OsString],
    cwd: &Path,
    cols: u16,
    rows: u16,
    env_set: &[(String, String)],
    env_unset: &[String],
) -> io::Result<PtyChild> {
    let ws = Winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let pty = openpty(&ws, None).map_err(|e| io::Error::other(e.to_string()))?;

    // CLOEXEC the master AND slave immediately — neither may leak into the execed
    // child (a leaked slave handle would hold the pty open and defeat the master-EOF
    // teardown, §4.5). Set here (not via a post-fork close loop, which is not
    // async-signal-safe); the brief open→here window is not exposed (see module doc).
    set_cloexec(&pty.master)?;
    set_cloexec(&pty.slave)?;

    // Resolve to an ABSOLUTE path in the PARENT (pre-fork), against the child's cwd;
    // the child's `execvp` then does no PATH search (the async-signal-unsafe part).
    let resolved = resolve_program(program, cwd)?;

    let mut cmd = Command::new(&resolved);
    cmd.args(args);
    cmd.current_dir(cwd); // the child runs in its working directory (§4.4)
    cmd.env("PWD", cwd); // keep $PWD consistent with the actual cwd (overridable below)
                         // Environment — pre-fork builder calls (std bakes the envp before `execvp`).
    for name in env_unset {
        cmd.env_remove(name);
    }
    for (k, v) in env_set {
        cmd.env(k, v);
    }
    // Wire the slave to the child's stdio; std `dup2`s these onto 0/1/2
    // (async-signal-safe) before running our pre_exec, so fd 0 is the slave when
    // TIOCSCTTY runs. The clones inherit CLOEXEC (F_DUPFD_CLOEXEC) from the
    // already-CLOEXEC slave, so no std-internal duplicate survives `execve`; the
    // child ends up with exactly `0/1/2 → slave`.
    let s0 = pty.slave.try_clone()?;
    let s1 = pty.slave.try_clone()?;
    cmd.stdin(Stdio::from(s0));
    cmd.stdout(Stdio::from(s1));
    cmd.stderr(Stdio::from(pty.slave));

    // SAFETY: the closure runs post-`fork`/pre-`exec` in a possibly-multithreaded
    // process; it does ONLY async-signal-safe syscalls (`setsid`, `ioctl`) with no
    // allocation, no locks, no Rust runtime — per the `CommandExt::pre_exec`
    // contract (§4.5 / ID9).
    unsafe {
        cmd.pre_exec(|| {
            // New session → session + process-group leader; drops any inherited
            // controlling terminal so the next step can set ours.
            if libc::setsid() == -1 {
                return Err(io::Error::last_os_error());
            }
            // Make the pty slave (now fd 0) the controlling terminal.
            if libc::ioctl(0, libc::TIOCSCTTY as _, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let child = cmd.spawn()?;
    Ok(PtyChild {
        master: pty.master,
        child,
    })
}

fn set_cloexec(fd: &OwnedFd) -> io::Result<()> {
    use nix::fcntl::{fcntl, FcntlArg, FdFlag};
    fcntl(fd.as_raw_fd(), FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))
        .map(|_| ())
        .map_err(|e| io::Error::other(e.to_string()))
}

/// Resolve `program` to an **absolute** path the child can exec without a PATH
/// search: an absolute path is used as-is; a relative path containing a separator
/// (`./foo`, `a/b`) is joined to `cwd` (the **child's** working directory); a bare
/// name is searched on `PATH`, anchoring relative/empty entries to `cwd`. Always
/// returns an absolute path (or `Err`), so the child's `execvp` never PATH-searches
/// (which is not async-signal-safe). Resolving against `cwd` (not the daemon's cwd)
/// matches where the child will actually run.
fn resolve_program(program: &OsStr, cwd: &Path) -> io::Result<PathBuf> {
    if program.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty program"));
    }
    let p = Path::new(program);
    let candidate = if p.is_absolute() {
        p.to_path_buf()
    } else if p.components().count() > 1 {
        cwd.join(p)
    } else {
        search_path(program, cwd)?
    };
    if !candidate.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "could not resolve {} to an absolute path",
                program.to_string_lossy()
            ),
        ));
    }
    Ok(candidate)
}

/// Search `PATH` for a bare program name, returning an **absolute** executable
/// path. An empty `PATH` entry means the current directory (POSIX); a relative
/// entry is anchored to `cwd` — both so the result is always absolute.
fn search_path(program: &OsStr, cwd: &Path) -> io::Result<PathBuf> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path) {
        let Some(base) = path_entry_base(&dir, Some(cwd)) else {
            continue;
        };
        let candidate = base.join(program);
        if is_executable_file(&candidate) {
            return Ok(candidate);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!("program not found on PATH: {}", program.to_string_lossy()),
    ))
}

/// The **absolute** base directory a single `PATH` entry resolves to: an empty
/// entry is the cwd (POSIX), a relative entry is anchored to the cwd, an absolute
/// entry is itself. `None` when anchoring is needed but the cwd is unavailable —
/// the only way this yields anything is an absolute path, so a candidate built on
/// it can never be a bare/relative name the child would PATH-search.
fn path_entry_base(dir: &Path, cwd: Option<&Path>) -> Option<PathBuf> {
    if dir.as_os_str().is_empty() {
        cwd.map(Path::to_path_buf)
    } else if dir.is_absolute() {
        Some(dir.to_path_buf())
    } else {
        cwd.map(|c| c.join(dir))
    }
}

fn is_executable_file(p: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(p)
        .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_path_is_returned_unchanged() {
        let r = resolve_program(OsStr::new("/usr/bin/env"), Path::new("/tmp")).unwrap();
        assert_eq!(r, PathBuf::from("/usr/bin/env"));
        assert!(r.is_absolute());
    }

    #[test]
    fn bare_name_resolves_to_an_absolute_path() {
        // `sh` is on PATH in any sane test environment.
        let r = resolve_program(OsStr::new("sh"), Path::new("/tmp")).unwrap();
        assert!(r.is_absolute(), "bare name must resolve to absolute: {r:?}");
        assert!(r.ends_with("sh"));
    }

    #[test]
    fn relative_path_with_separator_is_anchored_to_cwd_and_absolute() {
        let r = resolve_program(OsStr::new("./some-prog"), Path::new("/tmp")).unwrap();
        assert!(r.is_absolute(), "{r:?}");
        assert!(r.ends_with("some-prog"));
    }

    #[test]
    fn empty_program_is_err() {
        assert!(resolve_program(OsStr::new(""), Path::new("/tmp")).is_err());
    }

    #[test]
    fn unresolvable_bare_name_is_err() {
        assert!(resolve_program(
            OsStr::new("crawmux-no-such-prog-xyz-987"),
            Path::new("/tmp")
        )
        .is_err());
    }

    #[test]
    fn path_entry_base_is_always_absolute() {
        let cwd = Path::new("/home/op/work");
        // An empty PATH entry (e.g. the `:` in `PATH=:/usr/bin`) → cwd (absolute),
        // never a bare/relative name the child could PATH-search.
        assert_eq!(
            path_entry_base(Path::new(""), Some(cwd)),
            Some(cwd.to_path_buf())
        );
        // A relative entry is anchored to the cwd → absolute.
        let rel = path_entry_base(Path::new("bin"), Some(cwd)).unwrap();
        assert!(rel.is_absolute());
        assert_eq!(rel, cwd.join("bin"));
        // An absolute entry is itself, even with no cwd.
        assert_eq!(
            path_entry_base(Path::new("/usr/bin"), None),
            Some(PathBuf::from("/usr/bin"))
        );
        // Anchoring needed but no cwd → skipped (never a relative result).
        assert_eq!(path_entry_base(Path::new(""), None), None);
        assert_eq!(path_entry_base(Path::new("bin"), None), None);
    }
}
