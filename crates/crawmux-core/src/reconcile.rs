//! §4.5/§13 dead-host orphan reconciliation **primitives**, shared by the Session Host's
//! own-orphan reconcile (§4.2, `crawmux-host`) and the Coordinator's cross-instance
//! Reconciler (§5.2, `crawmux-coord`). The security-critical "is this host/child dead?"
//! and "is it safe to signal this pid?" guards live here as the **single source of
//! truth**, so the two callers cannot drift apart (the same reasoning that moved the
//! peer-cred gate, `daemonize`, and `safe_bind` into core).
//!
//! Every guard is built so a recorded pid that has since been **recycled** is never
//! signalled (§13): a matching **`boot_id`** (a pre-reboot pid is from a dead boot), a
//! matching **`start_time`** (else the pid is a different process now), and a matching
//! **owner uid** (else it belongs to another user). Any *indeterminate* `/proc` read
//! **fails safe** — the host/child is treated as alive — so a transient read can never
//! make us clobber a live instance.
//!
//! The mechanical reap (signal the validated group, poll, escalate to `SIGKILL`) is left
//! to each caller because it wants the caller's async runtime; this module only decides
//! **what** is safe to signal ([`validated_child_group`]) and **whether** a target is
//! still its recorded self.

#![cfg(unix)]

use std::path::Path;

use nix::unistd::{geteuid, getpgid, Pid};

use crate::descriptor::Descriptor;
use crate::ids::InstanceId;
use crate::process::{self, BootId, StartTime};

/// Is the descriptor's host process still alive? A different `boot_id` means it is from
/// before a reboot (definitely gone). Otherwise we ask for `host_pid`'s start time: a
/// match is alive; a mismatch means it died and the pid was reused; a `NotFound` means it
/// is gone. **Any other error is indeterminate and fails SAFE — we treat the host as
/// alive** so a transient/torn `/proc` read can never make us clobber a live instance and
/// kill its child (§13).
#[must_use]
pub fn host_is_alive(desc: &Descriptor, current_boot: &BootId) -> bool {
    if desc.boot_id != *current_boot {
        return false; // from before a reboot → definitely gone
    }
    match process::start_time(desc.host_pid) {
        Ok(start) => start == desc.host_start_time,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false, // gone
        Err(_) => true, // indeterminate → fail safe: do not clobber a maybe-live host
    }
}

/// Is the recorded child still the **same** live process, owned by us? (boot_id + child
/// `start_time` + owner uid — the §13 pid-reuse / cross-uid guards.) Fails safe (false)
/// on any indeterminate read, so an unknown process is never signalled.
#[must_use]
pub fn child_is_live_and_ours(
    child_pid: u32,
    child_start: &StartTime,
    desc_boot: &BootId,
    current_boot: &BootId,
) -> bool {
    if desc_boot != current_boot {
        return false; // recorded before a reboot → that pid is from a dead boot
    }
    if process::start_time(child_pid).ok().as_ref() != Some(child_start) {
        return false; // gone, or the pid is a different process now (fail-safe on Err)
    }
    // The host/coord is not setuid, so its effective uid equals its real uid, and
    // `pid_uid` (the child's real uid) equals it iff the child is ours (§13). An Err →
    // not ours → do not signal.
    let me = geteuid().as_raw();
    process::pid_uid(child_pid)
        .map(|u| u == me)
        .unwrap_or(false)
}

/// The **validated** process group to signal for `child_pid`, or `None` if it is gone or
/// not a group leader. The group is derived **live** from the pid via `getpgid` — never
/// from a recorded `child_pgid` (advisory on-disk data a stale/poisoned descriptor could
/// point at an unrelated group, §13). Our launched children are session/group leaders
/// (`setsid`), so a real child's group equals its pid; if that invariant does not hold
/// (a reused non-leader pid) we refuse to signal.
#[must_use]
pub fn validated_child_group(child_pid: u32) -> Option<Pid> {
    let child = i32::try_from(child_pid).map(Pid::from_raw).ok()?;
    match getpgid(Some(child)) {
        Ok(pgid) if pgid == child => Some(child), // setsid invariant holds → safe to signal
        _ => None, // gone, or not a group leader (a reused non-leader pid) → do not signal
    }
}

/// The validated group to signal for `child_pid` **iff it is still provably the same live
/// child owned by us** — the §13 identity guard ([`child_is_live_and_ours`]: boot +
/// `start_time` + owner uid) **plus** the live-derived group ([`validated_child_group`]).
/// `None` → gone / the pid was reused / not a group leader → **do not signal**.
///
/// Call this immediately before **every** signal in a reap escalation (not just once up
/// front): a child that received SIGTERM, exited, and had its pid recycled during the kill
/// grace must never be SIGKILLed by its number. `pid_exists` alone cannot tell a recycled
/// pid from the original (both answer `kill(pid, 0)`), so the escalation re-checks identity
/// here (§13).
#[must_use]
pub fn live_owned_group(
    child_pid: u32,
    child_start: &StartTime,
    desc_boot: &BootId,
    current_boot: &BootId,
) -> Option<Pid> {
    if !child_is_live_and_ours(child_pid, child_start, desc_boot, current_boot) {
        return None;
    }
    validated_child_group(child_pid)
}

/// Whether `pid` still exists (`kill(pid, 0)`). NB: this is identity-blind — a recycled pid
/// answers the same; use [`live_owned_group`] before signalling (§13).
#[must_use]
pub fn pid_exists(pid: u32) -> bool {
    nix::sys::signal::kill(Pid::from_raw(pid as i32), None).is_ok()
}

/// Unlink an instance's stale files: descriptor, instance socket, status socket.
pub fn unlink_instance_files(runtime_dir: &Path, instance_id: &InstanceId) {
    for ext in ["json", "sock", "status.sock"] {
        let _ = std::fs::remove_file(runtime_dir.join(format!("{instance_id}.{ext}")));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::HostId;

    fn boot_other() -> BootId {
        serde_json::from_str("\"ffffffff-ffff-ffff-ffff-ffffffffffff\"").unwrap()
    }
    fn start_wrong() -> StartTime {
        serde_json::from_str("1").unwrap()
    }

    fn self_descriptor(boot: BootId, host_start: StartTime) -> Descriptor {
        Descriptor::new_host_phase(
            std::process::id(),
            host_start,
            boot,
            HostId::generate(),
            InstanceId::generate(),
            &["claude".to_string()],
            "/tmp".into(),
            false,
        )
    }

    #[test]
    fn host_is_alive_tracks_pid_start_time_and_boot() {
        let boot = process::boot_id().unwrap();
        let live = self_descriptor(boot.clone(), process::self_start_time().unwrap());
        assert!(host_is_alive(&live, &boot), "our own live host validates");

        // A different boot id → from before a reboot → gone.
        assert!(!host_is_alive(&live, &boot_other()));

        // A wrong start_time for a live pid → the pid was reused → not the recorded host.
        let reused = self_descriptor(boot.clone(), start_wrong());
        assert!(!host_is_alive(&reused, &boot));

        // A nonexistent pid → NotFound → gone (distinct from a fail-safe read error).
        let mut gone = self_descriptor(boot.clone(), process::self_start_time().unwrap());
        gone.host_pid = u32::MAX;
        assert!(!host_is_alive(&gone, &boot));
    }

    #[test]
    fn child_is_live_and_ours_guards_reuse_and_boot() {
        let boot = process::boot_id().unwrap();
        let me = std::process::id();
        let my_start = process::self_start_time().unwrap();
        // Our own process stands in for "the child": same start_time + same uid + same boot.
        assert!(child_is_live_and_ours(me, &my_start, &boot, &boot));
        // Wrong start_time → pid reuse signature → not ours.
        assert!(!child_is_live_and_ours(me, &start_wrong(), &boot, &boot));
        // Recorded before a reboot → not live.
        assert!(!child_is_live_and_ours(me, &my_start, &boot_other(), &boot));
        // A nonexistent pid is not live.
        assert!(!child_is_live_and_ours(u32::MAX, &my_start, &boot, &boot));
    }

    #[test]
    fn live_owned_group_refuses_a_reused_or_pre_reboot_pid() {
        // The escalation guard: `live_owned_group` returns None unless the pid is STILL the
        // same live process owned by us (so a reap never SIGKILLs a recycled pid, §13).
        let boot = process::boot_id().unwrap();
        let me = std::process::id();
        let my_start = process::self_start_time().unwrap();
        // Wrong start_time → the pid-reuse signature → refuse (None), regardless of group.
        assert!(live_owned_group(me, &start_wrong(), &boot, &boot).is_none());
        // Recorded before a reboot → refuse.
        assert!(live_owned_group(me, &my_start, &boot_other(), &boot).is_none());
        // A nonexistent pid → refuse.
        assert!(live_owned_group(u32::MAX, &my_start, &boot, &boot).is_none());
        // With the RIGHT identity it defers to `validated_child_group` (Some iff a group
        // leader). The cargo-test process is usually not its own group leader, so we only
        // assert it never *wrongly* signals — identity-correct + leader ⇒ Some is exercised
        // by the host/coord integration reaps with a real setsid child.
        let identity_ok = child_is_live_and_ours(me, &my_start, &boot, &boot);
        assert!(identity_ok, "our own live pid is live-and-ours");
        assert_eq!(
            live_owned_group(me, &my_start, &boot, &boot),
            validated_child_group(me),
            "with correct identity, live_owned_group == validated_child_group"
        );
    }

    #[test]
    fn pid_exists_and_validated_group_handle_a_dead_pid() {
        assert!(pid_exists(std::process::id()), "our own pid exists");
        // A reaped child is gone. (NB: u32::MAX as i32 == -1 is the kill(2) broadcast
        // special case, so it must NOT be used as a stand-in "nonexistent pid".)
        let mut child = std::process::Command::new("true")
            .spawn()
            .expect("spawn /bin/true");
        let dead = child.id();
        child.wait().expect("reap child");
        assert!(!pid_exists(dead), "a reaped pid no longer exists");
        // An out-of-`i32` pid has no validated group to signal (the try_from guard).
        assert!(validated_child_group(u32::MAX).is_none());
    }

    #[test]
    fn unlink_instance_files_is_a_noop_on_absent_files() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        // No panic / error when the files do not exist.
        unlink_instance_files(dir.path(), &id);
        // And it removes the ones that do.
        let json = dir.path().join(format!("{id}.json"));
        std::fs::write(&json, b"{}").unwrap();
        unlink_instance_files(dir.path(), &id);
        assert!(!json.exists(), "an existing descriptor is unlinked");
    }
}
