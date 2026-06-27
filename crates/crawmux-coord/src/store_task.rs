//! A dedicated owner thread for the `!Sync` SQLite [`Store`] (§12).
//!
//! Per the AIDEV-NOTE on [`Store`], the async Coordinator must **not** share `&Store`
//! across tasks ([`rusqlite::Connection`] is `Send` but `!Sync`). Instead **one** thread
//! owns the `Store` and applies durable **writes** it receives over an mpsc channel; tasks
//! hold a clone-able [`StoreHandle`] (just the `Sender`). This also keeps the blocking
//! SQLite calls off the tokio worker threads entirely.
//!
//! Only *writes* are modeled here. The one read line 76 needs — the startup
//! `load_dashboard` that seeds the Registry — is done **synchronously before** the `Store`
//! is handed to this thread (so it never has to round-trip through the channel). Writes are
//! **fire-and-forget** from the caller's view: the in-memory Registry is canonical and a
//! failed/late durable write is advisory (the owner thread logs it).

use std::sync::mpsc::{Receiver, Sender};
use std::thread::JoinHandle;

use crate::store::{InstanceRow, Store};

/// A durable write to apply to the owned [`Store`].
#[derive(Debug)]
pub enum StoreCmd {
    /// Persist (insert or refresh) a **live** (active/lingering) row — the
    /// reconcile-to-EXITED-lingering path (§5.5 host-gone / Reconciler).
    Upsert(Box<InstanceRow>),
    /// Mark an instance `finalized` (the host-gone-of-an-already-lingering path, §11.4).
    Finalize {
        host_id: String,
        instance_id: String,
        finalized_at: i64,
    },
}

/// A clone-able handle other tasks use to enqueue durable writes to the [`Store`]'s owner
/// thread. Dropping **every** handle closes the channel, which ends the owner thread.
#[derive(Debug, Clone)]
pub struct StoreHandle {
    tx: Sender<StoreCmd>,
}

impl StoreHandle {
    /// Enqueue a durable write. **Best-effort**: a closed channel (the owner thread is gone
    /// / the Coordinator is shutting down) is silently dropped — durability is advisory and
    /// the in-memory state is canonical (§5.5).
    pub fn send(&self, cmd: StoreCmd) {
        let _ = self.tx.send(cmd);
    }
}

/// Spawn the owner thread, moving `store` into it. Returns the clone-able [`StoreHandle`]
/// and the thread's [`JoinHandle`] (held by the daemon so the thread is not detached early;
/// it ends when every `StoreHandle` is dropped).
pub fn spawn_store_owner(store: Store) -> std::io::Result<(StoreHandle, JoinHandle<()>)> {
    let (tx, rx) = std::sync::mpsc::channel::<StoreCmd>();
    let join = std::thread::Builder::new()
        .name("crawmux-store".into())
        .spawn(move || run_store_owner(store, &rx))?;
    Ok((StoreHandle { tx }, join))
}

/// The owner loop: apply each write until the channel is closed. A failed write is logged,
/// not fatal (the in-memory Registry remains the source of truth).
fn run_store_owner(store: Store, rx: &Receiver<StoreCmd>) {
    while let Ok(cmd) = rx.recv() {
        let result = match &cmd {
            StoreCmd::Upsert(row) => store.upsert_instance(row),
            StoreCmd::Finalize {
                host_id,
                instance_id,
                finalized_at,
            } => store
                .finalize_exited(host_id, instance_id, *finalized_at)
                .map(|_| ()),
        };
        if let Err(e) = result {
            tracing::warn!(error = %e, "coordinator durable store write failed (in-memory state is canonical)");
        }
    }
    tracing::debug!("coordinator store owner thread exiting (channel closed)");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Lifecycle;

    fn lingering_row(host: &str, id: &str) -> InstanceRow {
        InstanceRow {
            host_id: host.into(),
            instance_id: id.into(),
            name: Some("n".into()),
            description: None,
            manual_label: None,
            program: "claude".into(),
            argv_repr: "{\"Redacted\":{\"program_basename\":\"claude\",\"argc\":1}}".into(),
            cwd: "/p".into(),
            first_seen: 1000,
            last_seen: 2000,
            last_status: "exited".into(),
            exit_code: Some(0),
            lifecycle: Lifecycle::Lingering,
            finalized_at: None,
        }
    }

    /// A secure 0700 root under `$XDG_RUNTIME_DIR` (the system tempdir is 1777 and fails
    /// the §13 ancestor walk), with the `state` child left for `Store::open` to create
    /// 0700. `None` → skip (no secure base available, e.g. a headless CI without
    /// `XDG_RUNTIME_DIR`). Removed on drop.
    struct SecureRoot {
        root: std::path::PathBuf,
    }
    impl SecureRoot {
        fn new() -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            let base = std::path::PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
            let root = base.join(format!("crawmux-store-task-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).ok()?;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).ok()?;
            Some(Self { root })
        }
        fn state_dir(&self) -> std::path::PathBuf {
            self.root.join("crawmux")
        }
    }
    impl Drop for SecureRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn owner_thread_applies_upsert_then_finalize_and_stops_on_close() {
        let Some(secure) = SecureRoot::new() else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk store-task test");
            return;
        };
        let state = secure.state_dir();
        let store = Store::open(&state).unwrap();
        let (handle, join) = spawn_store_owner(store).unwrap();

        let host = "550e8400-e29b-41d4-a716-446655440000";
        let id = "ABCDEFGH";
        handle.send(StoreCmd::Upsert(Box::new(lingering_row(host, id))));
        handle.send(StoreCmd::Finalize {
            host_id: host.into(),
            instance_id: id.into(),
            finalized_at: 3000,
        });

        // Dropping the only handle closes the channel; the owner drains its queue first,
        // then the loop ends — so joining proves both writes were applied in order.
        drop(handle);
        join.join().unwrap();

        // Reopen and confirm the row is finalized (off the dashboard, but present for
        // id-no-reuse) — i.e. both the upsert and the subsequent finalize took effect.
        let store = Store::open(&state).unwrap();
        assert!(
            store.load_dashboard().unwrap().is_empty(),
            "a finalized row is off the dashboard"
        );
        assert!(
            store.contains_instance(host, id).unwrap(),
            "the finalized row is retained for id-no-reuse"
        );
    }
}
