//! The Coordinator's cross-instance **Reconciler** (spec §5.2 / §4.5).
//!
//! Periodically — and once at startup — it scans `$RT/*.json` for session descriptors whose
//! **host is dead** and cleans them up: reap the orphaned child's process group (guarded so
//! a recycled pid is never signalled, §13), reconcile the instance to EXITED (lingering) in
//! the Registry + durable Store, and unlink the stale files. This is the cross-instance
//! counterpart to the host's own-orphan reconcile (§4.2, [`crawmux_host`]); the security
//! guards and the validated-group derivation are the **shared** primitives in
//! [`crawmux_core::reconcile`], so the two callers cannot drift.
//!
//! It runs **under `coord.lock`** (only the elected Coordinator reconciles — the daemon
//! holds the lock for its whole lifetime), so it never fights another Coordinator over the
//! same files. It is **idempotent**: a re-scan of an already-reconciled instance is a no-op
//! (the descriptor is gone; an already-EXITED record is left as-is), and it is safe to run
//! concurrently with the host-gone EOF path (both transitions are registry-mutex-guarded and
//! idempotent).
//!
//! [`crawmux_host`]: https://docs.rs/crawmux-host

#![cfg(unix)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crawmux_core::descriptor::{self, Descriptor};
use crawmux_core::process::{self, BootId, StartTime};
use crawmux_core::reconcile::{
    child_is_live_and_ours, host_is_alive, live_owned_group, pid_exists, unlink_instance_files,
};
use crawmux_core::status::Status;
use crawmux_core::wire::ExitReason;
use nix::sys::signal::{killpg, Signal};

use crate::context::CoordContext;
use crate::rowmap;
use crate::store_task::StoreCmd;

/// Run one full reconcile pass over `runtime_dir`: every **dead-host** descriptor is reaped,
/// reconciled to EXITED (lingering), and unlinked. `grace` bounds the orphan-child
/// SIGTERM→SIGKILL reap (the §14 `kill_grace`). A live host's descriptor is left untouched
/// (it owns its files). Errors on an individual descriptor are logged and skipped — one bad
/// file never aborts the pass.
pub async fn reconcile_pass(ctx: &Arc<CoordContext>, runtime_dir: &Path, grace: Duration) {
    // The directory scan is **blocking** filesystem work (`read_dir` + a `descriptor::read`
    // per entry + the `/proc` liveness reads in `host_is_alive`), and the runtime dir may be
    // a network mount (§12/§13) where these can stall for the FS timeout. Run it on a
    // blocking thread so it never holds a tokio worker (the same discipline the
    // [`crate::store_task`] owner thread applies to SQLite). It returns the boot id +
    // dead-host descriptors; the per-descriptor reap (which awaits) runs back on the runtime.
    let runtime_dir_owned = runtime_dir.to_path_buf();
    let scanned = tokio::task::spawn_blocking(move || scan_dead_hosts(&runtime_dir_owned)).await;
    let Ok(Some((current_boot, dead_hosts))) = scanned else {
        return; // boot_id/read_dir failed (already logged), or the blocking task panicked
    };
    for desc in dead_hosts {
        reconcile_dead_host(ctx, runtime_dir, &desc, &current_boot, grace).await;
    }
}

/// The **blocking** half of a reconcile pass (runs on a `spawn_blocking` thread): read the
/// boot id, scan `$RT/*.json`, and return the descriptors whose **host is dead** (a live
/// host owns its own files and is skipped). `None` → the boot id or the directory could not
/// be read (logged); the pass is skipped.
fn scan_dead_hosts(runtime_dir: &Path) -> Option<(BootId, Vec<Descriptor>)> {
    let current_boot = match process::boot_id() {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(error = %e, "reconciler: cannot read boot_id; skipping pass");
            return None;
        }
    };
    let entries = match std::fs::read_dir(runtime_dir) {
        Ok(e) => e,
        Err(e) => {
            tracing::warn!(error = %e, dir = %runtime_dir.display(), "reconciler: cannot scan runtime dir");
            return None;
        }
    };
    let mut dead = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        // Only `<id>.json` descriptors — never `coord.lock` / `coord.sock` / the
        // `<id>.json.tmp.<pid>` write temps (those don't end in `.json`).
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let desc = match descriptor::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue, // raced removal
            Err(e) => {
                tracing::warn!(error = %e, path = %path.display(), "reconciler: unreadable descriptor; skipping");
                continue;
            }
        };
        if host_is_alive(&desc, &current_boot) {
            continue; // the host owns its files; genuinely in use
        }
        dead.push(desc);
    }
    Some((current_boot, dead))
}

/// Reconcile one **dead-host** descriptor: reap the orphan child group (if provably still
/// ours), transition the Registry/Store record to EXITED (lingering), and unlink the stale
/// files.
async fn reconcile_dead_host(
    ctx: &Arc<CoordContext>,
    runtime_dir: &Path,
    desc: &Descriptor,
    current_boot: &BootId,
    grace: Duration,
) {
    // 1) Reap the orphaned child's group only if it is provably the SAME live child owned by
    //    us (boot + start_time + uid, §13). The recorded `child_pgid` is NOT trusted — the
    //    reap re-derives the group from the validated pid (a stale/poisoned descriptor could
    //    otherwise point at an unrelated group), and **re-validates identity before every
    //    signal** so a pid recycled during the kill grace is never signalled. Awaits BEFORE
    //    the registry lock below.
    if let (Some(child_pid), Some(_), Some(child_start)) = (
        desc.child_pid,
        desc.child_pgid,
        desc.child_start_time.as_ref(),
    ) {
        if child_is_live_and_ours(child_pid, child_start, &desc.boot_id, current_boot) {
            reap_orphan_group(child_pid, child_start, &desc.boot_id, current_boot, grace).await;
        }
    }

    // 2) Reconcile the in-memory record to EXITED (lingering) + mirror to the Store. The
    //    transition is Coordinator-authority (NOT connection-owned) and idempotent. Only a
    //    *known* record is persisted (full register persistence is line 77/80); an unknown
    //    descriptor still gets its child reaped + files unlinked below. The lock is a short
    //    synchronous critical section — never held across the reap above (real I/O); the store
    //    sends below stay UNDER the lock so the durable write order matches the mutation order
    //    (the store channel is unbounded → `send` is a non-blocking hand-off, not I/O).
    let now = ctx.now_ms();
    let key = (desc.host_id, desc.instance_id.clone());
    {
        let Ok(mut reg) = ctx.registry().lock() else {
            return; // poisoned → leave the files for the next pass
        };
        let transitioned = reg.reconcile_to_exited(&key, now, ExitReason::Other);
        if let Some(store) = ctx.store() {
            if let Some(row) = reg
                .get(&key)
                .filter(|r| r.status == Status::Exited)
                .map(rowmap::lingering_row)
            {
                store.send(StoreCmd::Upsert(Box::new(row)));
                // A real transition to EXITED → record it in the durable history (mirroring the
                // host-reported and host-gone EXITED paths); an already-exited no-op appends nothing.
                if transitioned {
                    store.send(StoreCmd::AppendStatus {
                        host_id: key.0.to_string(),
                        instance_id: key.1.as_str().to_string(),
                        ts: i64::try_from(now).unwrap_or(i64::MAX),
                        status: Status::Exited.as_str().to_string(),
                    });
                }
            }
        }
    }

    // 3) Unlink the stale descriptor + sockets (idempotent). `remove_file` is blocking and
    //    the runtime dir may be a network mount, so keep it off the tokio workers too.
    let runtime_dir_owned = runtime_dir.to_path_buf();
    let instance_id = desc.instance_id.clone();
    // The registry/Store transition (step 2) is the authoritative outcome; the unlink is
    // best-effort + idempotent (a later pass retries), so log the reconcile regardless of
    // the blocking task's result.
    tracing::info!(instance = %desc.instance_id, "reconciler: reconciled a dead-host instance to EXITED (lingering)");
    let _ = tokio::task::spawn_blocking(move || {
        unlink_instance_files(&runtime_dir_owned, &instance_id);
    })
    .await;
}

/// Best-effort terminate the orphaned child's process group (§4.5), mirroring the host's
/// own-orphan reap. The validated group (the live-derived `setsid` leader, never the recorded
/// `child_pgid`, §13) gets SIGTERM, then SIGKILL after `grace`. We are **not** the child's
/// parent (the dead host was), so we poll its liveness rather than `wait()`; once dead, an
/// orphan is reaped by init.
///
/// **§13 escalation safety:** identity (boot + `start_time` + uid) is re-validated via
/// [`live_owned_group`] before the SIGTERM, on every poll, and again immediately before the
/// SIGKILL — so a child that exits and has its pid recycled during the (multi-second) kill
/// grace is never signalled by its number (`pid_exists` alone cannot tell a recycled pid
/// from the original). A transient/indeterminate `/proc` read at a re-validation **fails
/// safe** (treated as "not provably ours" → no signal) and defers any kill to the next
/// reconcile pass — the §13 "never signal under uncertainty" tradeoff.
async fn reap_orphan_group(
    child_pid: u32,
    child_start: &StartTime,
    desc_boot: &BootId,
    current_boot: &BootId,
    grace: Duration,
) {
    let Some(group) = live_owned_group(child_pid, child_start, desc_boot, current_boot) else {
        return; // gone, reused, or a non-leader pid → do not signal
    };
    let _ = killpg(group, Signal::SIGTERM);
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        // Stop the moment it is gone OR its identity changed (a reused pid) — never wait out
        // the grace tracking a stranger, and never escalate to one.
        if !pid_exists(child_pid)
            || live_owned_group(child_pid, child_start, desc_boot, current_boot).is_none()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Re-validate identity + re-derive the group IMMEDIATELY before the SIGKILL escalation.
    if let Some(group) = live_owned_group(child_pid, child_start, desc_boot, current_boot) {
        let _ = killpg(group, Signal::SIGKILL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::CommandExt;
    use std::path::PathBuf;
    use std::process::{Child, Command};

    use crawmux_core::config::Config;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::wire::{ArgvRepr, AttachEndpoint, HostId};

    use crate::registry::RegisterFields;
    use crate::store::Store;
    use crate::store_task::spawn_store_owner;

    /// A secure 0700 root under `$XDG_RUNTIME_DIR` (the system tempdir is 1777 and fails the
    /// §13 ancestor walk); `runtime_dir()` is the root itself, `state_dir()` a child the
    /// Store creates. `None` → skip. Removed on drop.
    struct SecureRoot {
        root: PathBuf,
    }
    impl SecureRoot {
        fn new(tag: &str) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
            let root = base.join(format!("crawmux-recon-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).ok()?;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).ok()?;
            Some(Self { root })
        }
        fn runtime_dir(&self) -> &Path {
            &self.root
        }
        fn state_dir(&self) -> PathBuf {
            self.root.join("state")
        }
    }
    impl Drop for SecureRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    /// A spawned orphan child in **its own process group** (`process_group(0)` → pgid == pid,
    /// the same `setsid`-leader invariant a real launch has, with no `unsafe`/PTY). It stands
    /// in for the instance's child that outlived its dead host. Killed + reaped on drop.
    struct Orphan {
        child: Child,
        pid: u32,
        start_time: StartTime,
    }
    impl Orphan {
        fn spawn() -> Self {
            let child = Command::new("sleep")
                .arg("300")
                .process_group(0) // new group → getpgid(pid) == pid (validated_child_group)
                .spawn()
                .expect("spawn orphan sleep");
            let pid = child.id();
            let start_time = process::start_time(pid).expect("orphan start_time");
            Self {
                child,
                pid,
                start_time,
            }
        }
        fn is_alive(&mut self) -> bool {
            matches!(self.child.try_wait(), Ok(None))
        }
    }
    impl Drop for Orphan {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn wrong_start_time() -> StartTime {
        serde_json::from_str("1").unwrap()
    }

    fn register_running(ctx: &Arc<CoordContext>, key: &(HostId, InstanceId)) {
        ctx.registry().lock().unwrap().register(
            key,
            1,
            RegisterFields {
                host_label: "laptop".into(),
                name: "build".into(),
                description: "d".into(),
                host_pid: u32::MAX,
                program: "claude".into(),
                argv_repr: ArgvRepr::Redacted {
                    program_basename: "claude".into(),
                    argc: 1,
                },
                cwd: "/p".into(),
                started_at: 1_700_000_000_000,
                attach_endpoint: AttachEndpoint::LocalSocket("/run/x.sock".into()),
            },
            1_000,
        );
    }

    #[tokio::test]
    async fn reconcile_pass_reaps_a_dead_host_orphan_and_marks_exited() {
        // §18 DoD (cross-instance kill -9 orphan → EXITED): a descriptor whose host is dead,
        // with a still-live orphan child, is reaped + reconciled to EXITED (lingering) +
        // unlinked, and the transition is persisted to the Store.
        let Some(secure) = SecureRoot::new("reap") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the reconciler test");
            return;
        };
        let runtime_dir = secure.runtime_dir();

        // A Coordinator with a real durable Store.
        let store = Store::open(&secure.state_dir()).unwrap();
        let (handle, _join) = spawn_store_owner(store).unwrap();
        let ctx = Arc::new(CoordContext::with_store(Config::default(), handle));

        let host_id = HostId::generate();
        let instance_id = InstanceId::generate();
        let key = (host_id, instance_id.clone());
        register_running(&ctx, &key);

        // A live orphan child + a descriptor recording a DEAD host (host_pid u32::MAX →
        // start_time NotFound → dead) at the current boot (so the child is reapable).
        let mut orphan = Orphan::spawn();
        let current_boot = process::boot_id().unwrap();
        let mut desc = Descriptor::new_host_phase(
            u32::MAX,
            wrong_start_time(),
            current_boot,
            host_id,
            instance_id.clone(),
            &["claude".to_string()],
            "/p".into(),
            false,
        );
        desc.set_child(orphan.pid, orphan.pid, orphan.start_time);
        let desc_path = runtime_dir.join(format!("{instance_id}.json"));
        descriptor::write_new(&desc_path, &desc).unwrap();

        reconcile_pass(&ctx, runtime_dir, Duration::from_millis(400)).await;

        // The orphan was signalled (sleep dies on SIGTERM); reap the zombie to confirm.
        assert!(
            !orphan.is_alive(),
            "the dead host's orphan child must be reaped"
        );
        // The descriptor (and sockets) are unlinked.
        assert!(!desc_path.exists(), "the stale descriptor must be unlinked");
        // The registry record is now EXITED (lingering), host-gone.
        {
            let reg = ctx.registry().lock().unwrap();
            let rec = reg.get(&key).expect("the instance is kept (lingering)");
            assert_eq!(rec.status, Status::Exited);
            assert_eq!(rec.exit_reason, Some(ExitReason::Other));
        }

        // The EXITED transition is durable: reopen the Store and find a lingering row.
        // (Drop the handle first so the owner thread drains its queue.)
        drop(ctx);
        let store = Store::open(&secure.state_dir()).unwrap();
        let dash = store.load_dashboard().unwrap();
        assert_eq!(
            dash.len(),
            1,
            "the reconciled instance is persisted (lingering)"
        );
        assert_eq!(dash[0].instance_id, instance_id.as_str());
        assert_eq!(dash[0].last_status, "exited");
    }

    #[tokio::test]
    async fn reconcile_pass_leaves_a_live_host_alone() {
        let Some(secure) = SecureRoot::new("live") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the reconciler test");
            return;
        };
        let runtime_dir = secure.runtime_dir();
        let ctx = Arc::new(CoordContext::new(Config::default()));

        let host_id = HostId::generate();
        let instance_id = InstanceId::generate();
        // host_pid = THIS test process, host_start = its real start → the host is ALIVE.
        let desc = Descriptor::new_host_phase(
            std::process::id(),
            process::self_start_time().unwrap(),
            process::boot_id().unwrap(),
            host_id,
            instance_id.clone(),
            &["claude".to_string()],
            "/p".into(),
            false,
        );
        let desc_path = runtime_dir.join(format!("{instance_id}.json"));
        descriptor::write_new(&desc_path, &desc).unwrap();

        reconcile_pass(&ctx, runtime_dir, Duration::from_millis(100)).await;

        assert!(
            desc_path.exists(),
            "a LIVE host's descriptor must be left intact (the host owns its files)"
        );
    }
}
