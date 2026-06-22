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
                    let payload = format!("dpid={dpid} dsid={dsid} dpgid={dpgid} dppid={dppid}");
                    handle
                        .signal_ready(payload.as_bytes())
                        .expect("signal_ready");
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

#[cfg(not(unix))]
fn main() {
    eprintln!("daemonize_harness is unix-only");
    std::process::exit(2);
}
