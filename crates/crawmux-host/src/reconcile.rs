//! Host startup reconciliation of its **own prior orphan** (spec §4.2 / §4.5).
//!
//! The host owns its instance's runtime files. On startup — before writing its fresh
//! descriptor — it reconciles a STALE descriptor left at its **own** instance id by a
//! prior host process that crashed (an id reused after a Coordinator restart forgot
//! it). If that prior host is dead, it best-effort terminates the orphaned child's
//! process group and unlinks the stale files, so the fresh launch can proceed.
//!
//! The reap is guarded three ways (§13) so a recorded pid that has since been recycled
//! is never signaled: a matching **boot_id** (a pre-reboot pid is from a dead boot), a
//! matching child **start_time** (else the pid is a different process now), and a
//! matching **owner uid** (else it belongs to another user). **Cross-instance**
//! reconciliation (other instances) is the Coordinator's Reconciler (§5.2), not this.

#![cfg(unix)]

use std::path::Path;
use std::time::{Duration, Instant};

use crawmux_core::descriptor::{self, Descriptor};
use crawmux_core::ids::InstanceId;
use crawmux_core::process::{self, BootId};
use crawmux_core::wire::HostId;
use nix::sys::signal::{kill, killpg, Signal};
use nix::unistd::Pid;

/// The outcome of reconciling the host's own prior orphan at one instance id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileOutcome {
    /// No descriptor at the id — nothing to do (the common case).
    Clean,
    /// A descriptor exists whose host is still **alive** — the id is genuinely in use;
    /// the caller must not bind/launch over it.
    HostAlive,
    /// A descriptor exists for a **different** `host_id` — left for the Coordinator.
    Foreign,
    /// A dead-host own-orphan was reconciled: the orphaned child was reaped (if it was
    /// provably still the same live process) and the stale files were unlinked.
    Reconciled,
}

/// Reconcile the host's own prior orphan at `instance_id` (§4.2). Returns the outcome;
/// only [`ReconcileOutcome::Clean`]/[`Reconciled`](ReconcileOutcome::Reconciled) mean
/// the id is now free to launch into.
pub async fn reconcile_own_orphan(
    runtime_dir: &Path,
    instance_id: &InstanceId,
    host_id: HostId,
    grace: Duration,
) -> std::io::Result<ReconcileOutcome> {
    let descriptor_path = runtime_dir.join(format!("{instance_id}.json"));
    let desc = match descriptor::read(&descriptor_path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ReconcileOutcome::Clean),
        Err(e) => return Err(e),
    };
    // Only our OWN instance's orphan; a foreign host_id is the Coordinator's job (§5.2).
    if desc.host_id != host_id {
        return Ok(ReconcileOutcome::Foreign);
    }
    let current_boot = process::boot_id()?;
    if host_is_alive(&desc, &current_boot) {
        return Ok(ReconcileOutcome::HostAlive); // the id is genuinely in use
    }
    // Dead host → reconcile. Reap the orphaned child group only if it is provably the
    // SAME child still running and owned by us; otherwise it is gone / pid-reused and
    // we must not signal whatever holds that pid now. (The recorded child_pgid is not
    // trusted — the reap re-derives the group from the validated pid.)
    if let (Some(child_pid), Some(_), Some(child_start)) =
        (desc.child_pid, desc.child_pgid, desc.child_start_time)
    {
        if child_is_live_and_ours(child_pid, &child_start, &desc.boot_id, &current_boot) {
            reap_orphan_group(child_pid, grace).await;
        }
    }
    unlink_instance_files(runtime_dir, instance_id);
    Ok(ReconcileOutcome::Reconciled)
}

/// Is the descriptor's host process still alive? A different `boot_id` means it is
/// from before a reboot (definitely gone). Otherwise we ask for `host_pid`'s start
/// time: a match is alive; a mismatch means it died and the pid was reused; a
/// `NotFound` means it is gone. **Any other error is indeterminate and fails SAFE —
/// we treat the host as alive** so a transient/torn `/proc` read can never make us
/// clobber a live instance and kill its child (§13).
fn host_is_alive(desc: &Descriptor, current_boot: &BootId) -> bool {
    if desc.boot_id != *current_boot {
        return false; // from before a reboot → definitely gone
    }
    match process::start_time(desc.host_pid) {
        Ok(start) => start == desc.host_start_time,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false, // gone
        Err(_) => true, // indeterminate → fail safe: do not clobber a maybe-live host
    }
}

/// Is the recorded child still the **same** live process, owned by us? (boot_id +
/// child start_time + owner uid — the §13 pid-reuse / cross-uid guards.)
fn child_is_live_and_ours(
    child_pid: u32,
    child_start: &crawmux_core::process::StartTime,
    desc_boot: &BootId,
    current_boot: &BootId,
) -> bool {
    if desc_boot != current_boot {
        return false; // recorded before a reboot → that pid is from a dead boot
    }
    if process::start_time(child_pid).ok().as_ref() != Some(child_start) {
        return false; // gone, or the pid is a different process now (fail-safe on Err)
    }
    // SAFETY: `geteuid` is argument-free and always succeeds. The host is not setuid,
    // so its effective uid equals its real uid, and `pid_uid` (the child's real uid)
    // equals it iff the child is ours (§13). An Err → not ours → do not signal.
    let me = unsafe { libc::geteuid() };
    process::pid_uid(child_pid)
        .map(|u| u == me)
        .unwrap_or(false)
}

/// Best-effort terminate the orphaned child's process group. The group is derived
/// **live** from the just-validated `child_pid` — never from the recorded `child_pgid`
/// (advisory on-disk data a stale/poisoned descriptor could point at an unrelated
/// group, §13). Our launched children are session/group leaders (`setsid`), so a real
/// child's group equals its pid; if that does not hold we refuse to signal. We are NOT
/// the child's parent (the dead host was) so we cannot `wait()` it — poll its liveness
/// up to `grace`, then force-kill; once dead, an orphan is reaped by init.
async fn reap_orphan_group(child_pid: u32, grace: Duration) {
    use nix::unistd::getpgid;
    let Ok(child) = i32::try_from(child_pid).map(Pid::from_raw) else {
        return;
    };
    // The validated child is its own group leader; signal exactly its group.
    match getpgid(Some(child)) {
        Ok(pgid) if pgid == child => {} // setsid invariant holds → safe to signal
        _ => return, // gone, or not a group leader (a reused non-leader pid) → do not signal
    }
    let _ = killpg(child, Signal::SIGTERM);
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if !pid_exists(child_pid) {
            return; // gone (and reaped by init)
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = killpg(child, Signal::SIGKILL);
}

/// Whether `pid` still exists (`kill(pid, 0)`).
fn pid_exists(pid: u32) -> bool {
    kill(Pid::from_raw(pid as i32), None).is_ok()
}

/// Unlink the instance's stale files: descriptor, instance socket, status socket.
fn unlink_instance_files(runtime_dir: &Path, instance_id: &InstanceId) {
    for ext in ["json", "sock", "status.sock"] {
        let _ = std::fs::remove_file(runtime_dir.join(format!("{instance_id}.{ext}")));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pty::{spawn_pty_child, PtyChild};
    use crawmux_core::process::{BootId, StartTime};
    use std::ffi::OsString;
    use std::os::fd::OwnedFd;
    use std::process::Child;

    /// A spawned orphan child (its own session/group, like a real launch) + the facts
    /// a descriptor would record about it. Killed + reaped on drop.
    struct Orphan {
        // Keep the PTY master open so the child does not get SIGHUP and die before the
        // test exercises the reconcile (a real orphan's master is held by the host).
        _master: OwnedFd,
        child: Child,
        pid: u32,
        pgid: u32,
        start_time: StartTime,
    }
    impl Orphan {
        fn spawn() -> Self {
            let program = OsString::from("sleep");
            let PtyChild { master, child } = spawn_pty_child(
                &program,
                &[OsString::from("300")],
                Path::new("/tmp"),
                80,
                24,
                &[],
                &[],
            )
            .expect("spawn orphan");
            let pid = child.id();
            // The child setsid'd, so its process group == its pid.
            let pgid = pid;
            let start_time = process::start_time(pid).expect("start_time");
            Self {
                _master: master,
                child,
                pid,
                pgid,
                start_time,
            }
        }
        fn is_alive(&mut self) -> bool {
            matches!(self.child.try_wait(), Ok(None))
        }
        /// Kill + reap immediately (stands in for the host process dying).
        fn kill_and_reap(&mut self) {
            let _ = killpg(Pid::from_raw(self.pgid as i32), Signal::SIGKILL);
            let _ = self.child.wait();
        }
    }
    impl Drop for Orphan {
        fn drop(&mut self) {
            let _ = killpg(Pid::from_raw(self.pgid as i32), Signal::SIGKILL);
            let _ = self.child.wait();
        }
    }

    fn other_boot() -> BootId {
        serde_json::from_str("\"ffffffff-ffff-ffff-ffff-ffffffffffff\"").unwrap()
    }
    fn wrong_start_time() -> StartTime {
        serde_json::from_str("1").unwrap()
    }

    /// Write a descriptor at `instance_id` recording `orphan` as the child, with the
    /// given host liveness + boot inputs.
    fn write_descriptor(
        runtime_dir: &Path,
        instance_id: &InstanceId,
        host_id: HostId,
        host_start: StartTime,
        boot: BootId,
        orphan: &Orphan,
        child_start: StartTime,
    ) {
        let mut desc = Descriptor::new_host_phase(
            std::process::id(), // host_pid = the test process (alive)
            host_start,
            boot,
            host_id,
            instance_id.clone(),
            &["sleep".to_string()],
            "/tmp".into(),
            false,
        );
        desc.set_child(orphan.pid, orphan.pgid, child_start);
        descriptor::write_new(&runtime_dir.join(format!("{instance_id}.json")), &desc).unwrap();
    }

    async fn reconcile(dir: &Path, id: &InstanceId, host_id: HostId) -> ReconcileOutcome {
        reconcile_own_orphan(dir, id, host_id, Duration::from_millis(300))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_dead_host_leaves_a_descriptor_with_a_dead_host_pid() {
        // §18 DoD: when a host dies (crash / kill -9, no teardown runs), its descriptor
        // must PERSIST with a now-dead host_pid, so the Reconciler can later detect +
        // clean it up.
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let current_boot = process::boot_id().unwrap();
        let mut host = Orphan::spawn(); // a real process standing in for the host
        let descriptor_path = dir.path().join(format!("{id}.json"));
        let desc = Descriptor::new_host_phase(
            host.pid,
            host.start_time,
            current_boot.clone(),
            host_id,
            id.clone(),
            &["claude".to_string()],
            "/tmp".into(),
            false,
        );
        descriptor::write_new(&descriptor_path, &desc).unwrap();
        assert!(
            host_is_alive(&desc, &current_boot),
            "the host is alive before it dies"
        );

        host.kill_and_reap(); // the host crashes — no teardown, so no unlink

        assert!(
            descriptor_path.exists(),
            "a dead host's descriptor must persist (for the Reconciler)"
        );
        let read_back = descriptor::read(&descriptor_path).unwrap();
        assert_eq!(read_back.host_pid, host.pid);
        assert!(
            !host_is_alive(&read_back, &current_boot),
            "the recorded host_pid must be detectably dead"
        );
    }

    #[tokio::test]
    async fn no_descriptor_is_clean() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        assert_eq!(
            reconcile(dir.path(), &id, HostId::generate()).await,
            ReconcileOutcome::Clean
        );
    }

    #[tokio::test]
    async fn dead_host_live_child_is_reaped_and_files_unlinked() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let mut orphan = Orphan::spawn();
        // host_start_time deliberately wrong → the host (this test pid) looks DEAD.
        write_descriptor(
            dir.path(),
            &id,
            host_id,
            wrong_start_time(),
            process::boot_id().unwrap(), // same boot → the child is reapable
            &orphan,
            orphan.start_time,
        );

        let outcome = reconcile(dir.path(), &id, host_id).await;
        assert_eq!(outcome, ReconcileOutcome::Reconciled);
        assert!(!orphan.is_alive(), "the orphaned child must be killed");
        assert!(
            !dir.path().join(format!("{id}.json")).exists(),
            "the stale descriptor must be unlinked"
        );
    }

    #[tokio::test]
    async fn gone_host_pid_is_treated_as_dead() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let mut orphan = Orphan::spawn();
        // A host_pid that does not exist → start_time is NotFound → the host is DEAD
        // (distinct from a transient read error, which fails safe to alive).
        let mut desc = Descriptor::new_host_phase(
            u32::MAX,
            wrong_start_time(),
            process::boot_id().unwrap(),
            host_id,
            id.clone(),
            &["sleep".to_string()],
            "/tmp".into(),
            false,
        );
        desc.set_child(orphan.pid, orphan.pgid, orphan.start_time);
        descriptor::write_new(&dir.path().join(format!("{id}.json")), &desc).unwrap();

        let outcome = reconcile(dir.path(), &id, host_id).await;
        assert_eq!(outcome, ReconcileOutcome::Reconciled);
        assert!(!orphan.is_alive(), "the orphaned child must be reaped");
        assert!(!dir.path().join(format!("{id}.json")).exists());
    }

    #[tokio::test]
    async fn pre_reboot_descriptor_does_not_signal_the_recycled_pid() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let mut orphan = Orphan::spawn();
        // A DIFFERENT boot_id → the recorded pids are from a dead boot; the live
        // process that now holds child_pid must NOT be signaled.
        write_descriptor(
            dir.path(),
            &id,
            host_id,
            wrong_start_time(),
            other_boot(),
            &orphan,
            orphan.start_time,
        );

        let outcome = reconcile(dir.path(), &id, host_id).await;
        assert_eq!(outcome, ReconcileOutcome::Reconciled);
        assert!(orphan.is_alive(), "a pre-reboot pid must not be signaled");
        assert!(!dir.path().join(format!("{id}.json")).exists());
    }

    #[tokio::test]
    async fn reused_pid_is_not_signaled() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let mut orphan = Orphan::spawn();
        // The recorded child_start_time does NOT match the process now at child_pid →
        // the pid was reused; do not signal it.
        write_descriptor(
            dir.path(),
            &id,
            host_id,
            wrong_start_time(),
            process::boot_id().unwrap(),
            &orphan,
            wrong_start_time(),
        );

        let outcome = reconcile(dir.path(), &id, host_id).await;
        assert_eq!(outcome, ReconcileOutcome::Reconciled);
        assert!(orphan.is_alive(), "a reused pid must not be signaled");
        assert!(!dir.path().join(format!("{id}.json")).exists());
    }

    #[tokio::test]
    async fn live_host_is_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let host_id = HostId::generate();
        let mut orphan = Orphan::spawn();
        // host_pid = this test, host_start_time = its REAL start time → host ALIVE.
        write_descriptor(
            dir.path(),
            &id,
            host_id,
            process::self_start_time().unwrap(),
            process::boot_id().unwrap(),
            &orphan,
            orphan.start_time,
        );

        let outcome = reconcile(dir.path(), &id, host_id).await;
        assert_eq!(outcome, ReconcileOutcome::HostAlive);
        assert!(orphan.is_alive());
        assert!(
            dir.path().join(format!("{id}.json")).exists(),
            "a live instance's descriptor must be left intact"
        );
    }

    #[tokio::test]
    async fn foreign_host_id_is_left_for_the_coordinator() {
        let dir = tempfile::tempdir().unwrap();
        let id = InstanceId::generate();
        let mut orphan = Orphan::spawn();
        let descriptor_host = HostId::generate();
        write_descriptor(
            dir.path(),
            &id,
            descriptor_host,
            wrong_start_time(),
            process::boot_id().unwrap(),
            &orphan,
            orphan.start_time,
        );

        // Reconcile as a DIFFERENT host_id → foreign, left untouched.
        let outcome = reconcile(dir.path(), &id, HostId::generate()).await;
        assert_eq!(outcome, ReconcileOutcome::Foreign);
        assert!(orphan.is_alive());
        assert!(dir.path().join(format!("{id}.json")).exists());
    }
}
