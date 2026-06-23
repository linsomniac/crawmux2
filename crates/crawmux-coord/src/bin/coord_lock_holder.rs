//! A test helper that simulates a **wedged-but-alive** Coordinator (§5.4 FEAS-6): it
//! wins the `coord.lock` election, writes a valid `ready` marker, then **ignores
//! `SIGTERM`** and sleeps — so a graceful `--replace` (SIGTERM-drain) times out against
//! it, and only `--replace --force` (SIGTERM→grace→SIGKILL of the validated pid) can
//! displace it. Used by `tests/election.rs`.
//!
//! It is intentionally *not* a detached daemon — it is run as a direct child whose pid
//! the test reads from stdout; for the election it only needs to hold the `flock` with a
//! validatable marker.
//!
//! Env knobs:
//! - `HOLDER_RT` — the (already-created, 0700) runtime dir holding `coord.lock`.
//! - `HOLDER_HOLD_SECS` — how long to hold the lock before self-exiting (default 20s).
//! - `HOLDER_SKIP_READY` — `1` to hold the flock with only the `starting` marker (skip
//!   `mark_ready`), simulating a serve wedged AFTER winning the flock but BEFORE binding
//!   (the §5.4 two-phase-marker case `--replace --force` must still SIGKILL).

#[cfg(unix)]
fn main() {
    use std::io::Write;
    use std::path::PathBuf;
    use std::time::Duration;

    use crawmux_coord::election::{try_acquire, Acquired};

    let rt = PathBuf::from(std::env::var_os("HOLDER_RT").expect("HOLDER_RT must be set"));
    let hold = std::env::var("HOLDER_HOLD_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(20);
    let lock_path = rt.join("coord.lock");

    let skip_ready = std::env::var("HOLDER_SKIP_READY").as_deref() == Ok("1");
    match try_acquire(&lock_path).expect("try_acquire") {
        Acquired::Won(mut lock) => {
            if !skip_ready {
                lock.mark_ready().expect("mark_ready");
            }
            // Ignore SIGTERM so a graceful `--replace` cannot drain us (we are "wedged");
            // only SIGKILL (which cannot be caught) displaces us.
            // SAFETY: installing SIG_IGN for SIGTERM via libc in a single-threaded helper.
            unsafe {
                libc::signal(libc::SIGTERM, libc::SIG_IGN);
            }
            println!("HOLDER pid={}", std::process::id());
            std::io::stdout().flush().expect("flush stdout");
            std::thread::sleep(Duration::from_secs(hold));
        }
        Acquired::Lost(_) => {
            eprintln!("HOLDER could not acquire the lock (already held)");
            std::process::exit(3);
        }
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("coord_lock_holder is unix-only");
    std::process::exit(2);
}
