//! `pty-probe` — a minimal child for the M2 PTY spike. From **inside** the child,
//! it verifies the PTY invariants the Supervisor needs and prints the result to
//! stdout (the pty slave), which the spike reads from the master. Checking from
//! the child is authoritative (no `ps` parsing / false positives).

#[cfg(unix)]
fn main() {
    use std::io::Write;

    // SAFETY: all argless getters / queries on fd 0; no preconditions.
    let pid = unsafe { libc::getpid() };
    let sid = unsafe { libc::getsid(0) };
    let pgrp = unsafe { libc::getpgrp() };
    let isatty = unsafe { libc::isatty(0) } == 1;
    let ctty_sid = unsafe { libc::tcgetsid(0) }; // session of the controlling tty on fd 0
    let fg_pgrp = unsafe { libc::tcgetpgrp(0) }; // foreground group of that tty

    let mut fails: Vec<&str> = Vec::new();
    if !isatty {
        fails.push("stdin-not-a-tty");
    }
    if sid != pid {
        fails.push("not-session-leader"); // setsid → sid == pid
    }
    if pgrp != pid {
        fails.push("not-group-leader"); // setsid → pgrp == pid
    }
    if ctty_sid != sid {
        fails.push("slave-not-controlling-tty"); // the tty's session is ours
    }
    if fg_pgrp != pgrp {
        fails.push("not-foreground-group"); // we are the tty's foreground group
    }
    // No extra handle to the pty SLAVE may leak past 0/1/2 — that would hold the
    // slave open and defeat the master-EOF teardown (§4.5). Flag a leaked fd >2 only
    // if it is a tty pointing at the **same device as fd 0** (i.e. a stray dup of
    // our slave). Unrelated fds the test harness leaves open — cargo's pipes, or an
    // inherited *different* controlling tty — are not a spawn bug (the production
    // daemon keeps all host fds CLOEXEC); comparing the device avoids that false
    // positive.
    let slave_rdev = fstat_rdev(0);
    let mut leaked_slave = false;
    for fd in 3..=64 {
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } != -1
            && unsafe { libc::isatty(fd) } == 1
            && fstat_rdev(fd) == slave_rdev
        {
            leaked_slave = true;
        }
    }
    if leaked_slave {
        fails.push("leaked-slave-fd");
    }

    let line = if fails.is_empty() {
        format!("PTY_OK pid={pid} sid={sid} pgrp={pgrp}\n")
    } else {
        format!("PTY_FAIL {}\n", fails.join(","))
    };
    let mut out = std::io::stdout();
    let _ = out.write_all(line.as_bytes());
    let _ = out.flush();
}

/// The device id (`st_rdev`) backing `fd`, or 0 if `fstat` fails. For a tty fd this
/// identifies the specific terminal device, so two fds with the same `st_rdev` are
/// handles on the same pty.
#[cfg(unix)]
fn fstat_rdev(fd: i32) -> libc::dev_t {
    // SAFETY: `fstat` into a zeroed `stat`; reads only `st_rdev` on success.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut st) } == 0 {
        st.st_rdev
    } else {
        0
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("pty-probe is unix-only");
    std::process::exit(2);
}
