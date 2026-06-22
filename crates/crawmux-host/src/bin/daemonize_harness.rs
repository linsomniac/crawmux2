//! A single-threaded harness that drives [`crawmux_host::daemonize`] for the M2
//! line-55 integration test. A fresh process `main()` is single-threaded, so
//! calling the `unsafe` `daemonize` here is sound (unlike the multi-threaded
//! `cargo test` process). The launcher prints the readiness outcome (+ the
//! daemon-reported pid/sid, for the detachment assertion) to stdout; the daemon
//! signals via the pipe and its own stdio is `/dev/null`.
//!
//! Usage: `daemonize_harness <ready|error|die|hang> [arg]`, with an optional
//! launcher readiness timeout from `HARNESS_TIMEOUT_MS`.

#[cfg(unix)]
fn main() {
    use std::time::Duration;

    use crawmux_host::daemonize::{daemonize, Daemonized, Readiness};

    let args: Vec<String> = std::env::args().collect();
    let mode = args.get(1).map(String::as_str).unwrap_or("ready");
    let timeout = std::env::var("HARNESS_TIMEOUT_MS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .map(Duration::from_millis);

    // SAFETY: this binary's `main` is single-threaded (no runtime/threads built).
    let outcome = unsafe { daemonize(timeout) }.expect("daemonize");

    match outcome {
        Daemonized::Launcher(readiness) => {
            // SAFETY: argless getters.
            let lpid = unsafe { libc::getpid() };
            let lsid = unsafe { libc::getsid(0) };
            let tail = match readiness {
                Readiness::Ready(p) => format!("READY {}", String::from_utf8_lossy(&p)),
                Readiness::Failed(m) => format!("FAILED {m}"),
                Readiness::Died => "DIED".to_string(),
                Readiness::Timeout => "TIMEOUT".to_string(),
            };
            // Printed to the launcher's stdout (the test captures it); the daemon
            // has already redirected ITS stdout to /dev/null.
            println!("LAUNCHER lpid={lpid} lsid={lsid} {tail}");
        }
        Daemonized::Daemon(handle) => {
            match mode {
                "ready" => {
                    // SAFETY: argless getters.
                    let dpid = unsafe { libc::getpid() };
                    let dsid = unsafe { libc::getsid(0) };
                    let dpgid = unsafe { libc::getpgrp() };
                    let dppid = unsafe { libc::getppid() };
                    // Controlling-terminal probe (§18 "terminal close kills only the
                    // viewer"): a daemon has NO controlling terminal (setsid dropped it
                    // and its stdio is /dev/null), so opening /dev/tty fails — a SIGHUP
                    // from a closing terminal can never reach it (dtty=1 would mean it
                    // still has one). SAFETY: a literal C string + a checked close.
                    let tty_fd = unsafe { libc::open(c"/dev/tty".as_ptr(), libc::O_RDONLY) };
                    let dtty = if tty_fd >= 0 {
                        unsafe { libc::close(tty_fd) };
                        1
                    } else {
                        0
                    };
                    let payload =
                        format!("dpid={dpid} dsid={dsid} dpgid={dpgid} dppid={dppid} dtty={dtty}");
                    handle
                        .signal_ready(payload.as_bytes())
                        .expect("signal_ready");
                }
                "spawn" => {
                    // §18 "detach before spawn": this runs in the ALREADY-DETACHED
                    // daemon, so the child it spawns has the detached daemon as its
                    // parent. Report the daemon's session + the child's pid AND its
                    // **measured** parent pid (read from /proc, not assumed) so the test
                    // can confirm both the detachment and that the child is parented to
                    // this daemon.
                    use crawmux_host::pty::{spawn_pty_child, PtyChild};
                    let PtyChild { master, mut child } = spawn_pty_child(
                        std::ffi::OsStr::new("sleep"),
                        &[std::ffi::OsString::from("30")],
                        std::path::Path::new("/tmp"),
                        80,
                        24,
                        &[],
                        &[],
                    )
                    .expect("spawn child");
                    let cpid = child.id();
                    let cppid = child_real_ppid(cpid);
                    // SAFETY: argless getters.
                    let dpid = unsafe { libc::getpid() };
                    let dsid = unsafe { libc::getsid(0) };
                    let payload = format!("dpid={dpid} dsid={dsid} cpid={cpid} cppid={cppid}");
                    handle
                        .signal_ready(payload.as_bytes())
                        .expect("signal_ready");
                    // Clean up the child (kill + reap so no zombie leaks).
                    // SAFETY: killing our own just-spawned child by pid.
                    unsafe { libc::kill(cpid as i32, libc::SIGKILL) };
                    let _ = child.wait();
                    drop(master);
                }
                "error" => {
                    let msg = args.get(2).cloned().unwrap_or_else(|| "boom".to_string());
                    handle.signal_error(&msg).expect("signal_error");
                }
                "die" => {
                    // Drop the handle without signaling → launcher observes Died.
                    drop(handle);
                }
                "hang" => {
                    // Hold the handle (no signal) for a bounded time so the launcher
                    // times out, then self-exit (no lingering daemon).
                    let secs = args.get(2).and_then(|s| s.parse::<u64>().ok()).unwrap_or(2);
                    std::thread::sleep(Duration::from_secs(secs));
                    drop(handle);
                }
                other => {
                    eprintln!("unknown mode {other}");
                    drop(handle);
                }
            }
        }
    }
}

/// The **measured** parent pid of `pid`. On Linux, `/proc/<pid>/stat` field 4 (the
/// field after the last `)`: state is index 0, ppid index 1). Elsewhere (no `/proc`),
/// fall back to this process's pid — the spawned child is a direct child of this
/// daemon by construction, so only Linux measures it independently.
#[cfg(unix)]
fn child_real_ppid(pid: u32) -> i64 {
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        if let Some(ppid) = stat
            .rsplit_once(')')
            .and_then(|(_, rest)| rest.split_whitespace().nth(1))
            .and_then(|s| s.parse::<i64>().ok())
        {
            return ppid;
        }
    }
    // SAFETY: argless getter.
    unsafe { libc::getpid() as i64 }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("daemonize_harness is unix-only");
    std::process::exit(2);
}
