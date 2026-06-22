//! Process-identity primitives (spec §2 glossary).
//!
//! Two opaque equality tokens guard against stale-identity confusion:
//!
//! - [`StartTime`] — a process's start time, used together with its pid to
//!   detect **pid reuse** (a recorded `(pid, start_time)` whose live `start_time`
//!   no longer matches is a different process that reused the pid).
//! - [`BootId`] — a per-boot token, so identities recorded before a reboot are
//!   not mistaken for live ones afterwards.
//!
//! Both are compared only for equality, on the same host; their internal
//! representation is OS-specific and intentionally opaque.

use std::fmt;
use std::io;

use serde::{Deserialize, Serialize};

/// A process start-time token (opaque; compare for equality only).
///
/// Linux: the `starttime` field (clock ticks since boot) from
/// `/proc/<pid>/stat`. macOS: the process start `timeval` as microseconds.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StartTime(u64);

impl fmt::Debug for StartTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "StartTime({})", self.0)
    }
}

/// A per-boot token (opaque; compare for equality only).
///
/// Linux: the contents of `/proc/sys/kernel/random/boot_id`. macOS: a string
/// derived from the `kern.boottime` `timeval`.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BootId(String);

impl fmt::Debug for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The boot id is not secret, but keep Debug compact.
        write!(f, "BootId({})", self.0)
    }
}

/// The start time of the current process.
pub fn self_start_time() -> io::Result<StartTime> {
    start_time(std::process::id())
}

/// The start time of process `pid`.
pub fn start_time(pid: u32) -> io::Result<StartTime> {
    imp::start_time(pid)
}

/// The (real) owner uid of process `pid`. Used to confirm a recorded orphan pid is
/// still owned by us before signaling it (§13), so a recycled pid now belonging to
/// another user is never touched. `Err` if the process is gone or its uid can't be
/// read.
pub fn pid_uid(pid: u32) -> io::Result<u32> {
    imp::pid_uid(pid)
}

/// The opaque per-boot token for the running system.
pub fn boot_id() -> io::Result<BootId> {
    imp::boot_id()
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod imp {
    use super::{BootId, StartTime};
    use std::io;

    pub fn start_time(pid: u32) -> io::Result<StartTime> {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        parse_starttime(&stat)
            .map(StartTime)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "malformed /proc/<pid>/stat"))
    }

    /// Extract field 22 (`starttime`) from `/proc/<pid>/stat`.
    ///
    /// Field 2 (`comm`) is wrapped in parentheses and may itself contain spaces
    /// or parentheses, so we anchor on the **last** ')' and count whitespace
    /// fields after it: field 3 (`state`) is index 0, and `starttime` (field 22)
    /// is index 19.
    fn parse_starttime(stat: &str) -> Option<u64> {
        let close = stat.rfind(')')?;
        let rest = stat.get(close + 1..)?;
        rest.split_whitespace().nth(19)?.parse().ok()
    }

    pub fn boot_id() -> io::Result<BootId> {
        let raw = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty boot_id"));
        }
        Ok(BootId(trimmed.to_owned()))
    }

    pub fn pid_uid(pid: u32) -> io::Result<u32> {
        // The `/proc/<pid>` directory is owned by the process's real uid.
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(format!("/proc/{pid}")).map(|m| m.uid())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn parses_comm_with_spaces_and_parens() {
            // pid=1234, comm="(weird ) name)", state=S, then ppid... up to
            // starttime. Build a stat line where starttime (field 22) = 998877.
            // Fields after the last ')': state(3) ppid(4) ... starttime(22) =
            // 20 tokens, index 19 == starttime.
            let after = (4..=21)
                .map(|n| n.to_string())
                .collect::<Vec<_>>()
                .join(" ");
            let line = format!("1234 (weird ) name) S {after} 998877 trailing junk");
            assert_eq!(parse_starttime(&line), Some(998877));
        }

        #[test]
        fn rejects_short_line() {
            assert_eq!(parse_starttime("1 (init) S 0 1 2"), None);
        }

        #[test]
        fn rejects_line_without_close_paren() {
            // A malformed stat line with no ')' degrades cleanly to None.
            assert_eq!(parse_starttime("1 init S 0 1 2 3"), None);
        }
    }
}

// AIDEV-NOTE: the macOS path (proc_pidinfo for start_time, KERN_BOOTTIME sysctl
// for boot_id) uses only libc symbols confirmed present in the pinned libc, but
// has NOT been run on a real macOS host (development + CI run on Linux, and the
// macOS std target can't be cross-compiled in this env). Validate the actual
// returned values on macOS before any macOS release. v1 is single-host; this
// gives macOS a real implementation meanwhile.
#[cfg(target_os = "macos")]
mod imp {
    use super::{BootId, StartTime};
    use std::io;

    pub fn start_time(pid: u32) -> io::Result<StartTime> {
        // proc_pidinfo(PROC_PIDTBSDINFO) -> proc_bsdinfo.pbi_start_tv{sec,usec}.
        // (libc does not bind `kinfo_proc` on Apple, so use the proc_info API;
        // its symbols — `proc_pidinfo`, `proc_bsdinfo`, `PROC_PIDTBSDINFO` — were
        // confirmed present in the pinned libc.)
        let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
        // SAFETY: `proc_bsdinfo` is an all-integer POD C struct, so an all-zero
        // bit pattern is a valid initial value; `proc_pidinfo` then writes at most
        // `size` bytes into it and returns the number of bytes written. No input
        // pointer is dereferenced. The whole unsafe span is one block so the
        // `#[allow(unsafe_code)]` (crate is `deny(unsafe_code)`) covers it all.
        #[allow(unsafe_code)]
        let (n, info) = unsafe {
            let mut info: libc::proc_bsdinfo = std::mem::zeroed();
            let n = libc::proc_pidinfo(
                pid as libc::c_int,
                libc::PROC_PIDTBSDINFO,
                0,
                std::ptr::addr_of_mut!(info).cast(),
                size,
            );
            (n, info)
        };
        if n <= 0 {
            return Err(io::Error::last_os_error());
        }
        if n < size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short proc_bsdinfo from proc_pidinfo",
            ));
        }
        Ok(StartTime(
            info.pbi_start_tvsec
                .wrapping_mul(1_000_000)
                .wrapping_add(info.pbi_start_tvusec),
        ))
    }

    pub fn boot_id() -> io::Result<BootId> {
        let mut mib = [libc::CTL_KERN, libc::KERN_BOOTTIME];
        let mut size = std::mem::size_of::<libc::timeval>();
        let want = size;
        // SAFETY: `mib` has 2 valid entries; `timeval` is an all-integer POD C
        // struct (all-zero is a valid initial value); `sysctl` writes at most
        // `size` bytes into `tv` and updates `size` to the bytes written; the
        // last two args (newp/newlen) are null/0 (a pure read). One block so the
        // `#[allow(unsafe_code)]` covers both the zeroing and the call.
        #[allow(unsafe_code)]
        let (rc, tv) = unsafe {
            let mut tv: libc::timeval = std::mem::zeroed();
            let rc = libc::sysctl(
                mib.as_mut_ptr(),
                mib.len() as libc::c_uint,
                std::ptr::addr_of_mut!(tv).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            );
            (rc, tv)
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        // Fail closed if the kernel returned an unexpected size (ABI mismatch),
        // rather than format a partially written / zeroed timeval.
        if size != want {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unexpected KERN_BOOTTIME result size",
            ));
        }
        Ok(BootId(format!("{}.{}", tv.tv_sec, tv.tv_usec)))
    }

    pub fn pid_uid(pid: u32) -> io::Result<u32> {
        // proc_pidinfo(PROC_PIDTBSDINFO) -> proc_bsdinfo.pbi_uid (same call as
        // `start_time`; see its SAFETY note).
        let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
        #[allow(unsafe_code)]
        let (n, info) = unsafe {
            let mut info: libc::proc_bsdinfo = std::mem::zeroed();
            let n = libc::proc_pidinfo(
                pid as libc::c_int,
                libc::PROC_PIDTBSDINFO,
                0,
                std::ptr::addr_of_mut!(info).cast(),
                size,
            );
            (n, info)
        };
        if n <= 0 {
            return Err(io::Error::last_os_error());
        }
        if n < size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short proc_bsdinfo from proc_pidinfo",
            ));
        }
        Ok(info.pbi_uid)
    }
}

// Fallback for other Unixes / unknown targets: a per-boot/start token cannot be
// obtained portably, so report unsupported rather than fabricate a value.
#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
mod imp {
    use super::{BootId, StartTime};
    use std::io;

    fn unsupported<T>() -> io::Result<T> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "process-identity tokens are not implemented for this OS",
        ))
    }

    pub fn start_time(_pid: u32) -> io::Result<StartTime> {
        let _ = StartTime;
        unsupported()
    }

    pub fn boot_id() -> io::Result<BootId> {
        let _ = BootId;
        unsupported()
    }

    pub fn pid_uid(_pid: u32) -> io::Result<u32> {
        unsupported()
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
mod linux_integration_tests {
    use super::*;

    #[test]
    fn self_start_time_is_stable_and_matches_pid_lookup() {
        let a = self_start_time().expect("self start_time");
        let b = self_start_time().expect("self start_time again");
        assert_eq!(a, b, "start time of a live process must not change");
        let by_pid = start_time(std::process::id()).expect("start_time(self pid)");
        assert_eq!(a, by_pid);
    }

    #[test]
    fn pid_uid_reads_self_and_errs_on_a_missing_pid() {
        // Our own uid is readable (exact-value equality to geteuid is covered by the
        // host reconcile tests); a nonexistent pid has no uid.
        assert!(
            pid_uid(std::process::id()).is_ok(),
            "our own uid must be readable"
        );
        assert!(pid_uid(u32::MAX).is_err(), "a nonexistent pid has no uid");
    }

    #[test]
    fn pid_one_has_a_start_time() {
        // pid 1 always exists.
        assert!(start_time(1).is_ok());
    }

    #[test]
    fn start_time_of_missing_pid_errors_without_panicking() {
        // The reconciler/lock guards depend on a *gone* process producing an
        // `Err`, not a panic. u32::MAX is not a live pid, so /proc/<pid>/stat
        // does not exist.
        assert!(start_time(u32::MAX).is_err());
    }

    #[test]
    fn boot_id_is_present_and_stable() {
        let a = boot_id().expect("boot_id");
        let b = boot_id().expect("boot_id again");
        assert_eq!(a, b);
        assert!(!format!("{a:?}").is_empty());
    }
}
