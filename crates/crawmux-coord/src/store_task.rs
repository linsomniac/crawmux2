//! A dedicated owner thread for the `!Sync` SQLite [`Store`] (§12).
//!
//! Per the AIDEV-NOTE on [`Store`], the async Coordinator must **not** share `&Store`
//! across tasks ([`rusqlite::Connection`] is `Send` but `!Sync`). Instead **one** thread
//! owns the `Store` and applies durable **writes** it receives over an mpsc channel; tasks
//! hold a clone-able [`StoreHandle`] (just the `Sender`). This also keeps the blocking
//! SQLite calls off the tokio worker threads entirely.
//!
//! Writes are **fire-and-forget** from the caller's view: the in-memory Registry is
//! canonical and a failed/late durable write is advisory (the owner thread logs it). The
//! startup `load_dashboard` that seeds the Registry is done **synchronously before** the
//! `Store` is handed to this thread (so it never round-trips the channel). The one
//! **runtime read** — a viewer's `GetHistory` (M4 line 77) — is a request/reply over the
//! same channel ([`StoreCmd::GetHistory`] carries a one-shot reply sender), keeping the
//! `!Sync` `Connection` confined to this single thread.

use std::sync::mpsc::{Receiver, Sender};
use std::thread::JoinHandle;

use tokio::sync::oneshot;

use crate::store::{InstanceRow, StatusEvent, Store};

/// A command for the owned [`Store`] — a durable write, or the one runtime read
/// (`GetHistory`) the ViewerHandler needs (M4 line 77).
#[derive(Debug)]
pub enum StoreCmd {
    /// Persist (insert or refresh) a **live** (active/lingering) row. Sent on every durable
    /// live-state change (M4 line 81): a host `Register`/`StatusUpdate`, an operator metadata
    /// edit (`SetName`/`SetDescription`/`SetManualLabel`), and the reconcile-to-EXITED-lingering
    /// paths (§5.5 host-gone / Reconciler).
    Upsert(Box<InstanceRow>),
    /// Mark an instance `finalized` + reap its note (§12 id-no-reuse tombstone). Sent on an
    /// operator `Dismiss`, a clean host `Deregister` (the line-81 anti-resurrection path), and
    /// the host-gone-of-an-already-lingering path (§11.4).
    Finalize {
        host_id: String,
        instance_id: String,
        finalized_at: i64,
    },
    /// Append a status-history event on a real status **transition** (a host `StatusUpdate`
    /// whose status value changed, M4 line 81/§12). `ts` is the Coordinator wall clock at
    /// receipt (§79). `detail` is intentionally absent here — host-reported status carries no
    /// persisted detail (the `persist-detail` opt-in is §13/§12, written elsewhere).
    AppendStatus {
        host_id: String,
        instance_id: String,
        ts: i64,
        status: String,
    },
    /// Upsert (or, when `note` is empty, clear) an instance's operator note (§12 `notes`,
    /// M4 line 81). `updated_at` is the Coordinator wall clock (§79).
    SetNote {
        host_id: String,
        instance_id: String,
        note: String,
        updated_at: i64,
    },
    /// Read an instance's status history (chronological), replying on the one-shot
    /// `reply` channel — a viewer `GetHistory` (§9.2/§12). A dropped `reply` (the viewer
    /// went away) is harmless; an empty Vec is sent on a read error.
    GetHistory {
        host_id: String,
        instance_id: String,
        limit: Option<u32>,
        reply: oneshot::Sender<Vec<StatusEvent>>,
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

    /// Read an instance's status history through the owner thread (the `!Sync` `Connection`
    /// stays confined there). Returns the events **chronologically** (oldest → newest), or
    /// an empty Vec if the owner thread is gone, the reply is dropped, or the read failed —
    /// `GetHistory` is advisory, never an error to the viewer (§9.2).
    pub async fn get_history(
        &self,
        host_id: String,
        instance_id: String,
        limit: Option<u32>,
    ) -> Vec<StatusEvent> {
        let (reply, rx) = oneshot::channel();
        if self
            .tx
            .send(StoreCmd::GetHistory {
                host_id,
                instance_id,
                limit,
                reply,
            })
            .is_err()
        {
            return Vec::new(); // owner thread gone
        }
        rx.await.unwrap_or_default() // dropped reply → empty
    }
}

/// Spawn the owner thread, moving `store` into it. Returns the clone-able [`StoreHandle`]
/// and the thread's [`JoinHandle`] (held by the daemon so the thread is not detached early;
/// it ends when every `StoreHandle` is dropped).
///
/// AIDEV-NOTE: the channel MUST stay **unbounded** (`channel`, not `sync_channel`). Handlers
/// enqueue `StoreCmd`s **while holding the registry lock** (so the durable write order tracks
/// the canonical mutation order — line 81); that is only safe because an unbounded `send` is a
/// non-blocking hand-off. A bounded channel could block the sender while holding the registry
/// lock and stall the whole Coordinator. The owner thread never takes the registry lock, so
/// there is no lock-ordering cycle.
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
        // A read (`GetHistory`) replies on its own channel and is not a write error path;
        // handle it first so the write-error logging below applies only to writes.
        if let StoreCmd::GetHistory {
            host_id,
            instance_id,
            limit,
            reply,
        } = cmd
        {
            let events = match store.get_history(&host_id, &instance_id, limit) {
                Ok(events) => events,
                Err(e) => {
                    tracing::warn!(error = %e, "coordinator GetHistory read failed; replying empty");
                    Vec::new()
                }
            };
            // A dropped receiver (the viewer disconnected) is benign — ignore the result.
            let _ = reply.send(events);
            continue;
        }
        let result = match &cmd {
            StoreCmd::Upsert(row) => store.upsert_instance(row),
            StoreCmd::Finalize {
                host_id,
                instance_id,
                finalized_at,
            } => store
                .finalize_exited(host_id, instance_id, *finalized_at)
                .map(|_| ()),
            StoreCmd::AppendStatus {
                host_id,
                instance_id,
                ts,
                status,
            } => store.append_status_event(host_id, instance_id, *ts, status, None),
            StoreCmd::SetNote {
                host_id,
                instance_id,
                note,
                updated_at,
            } => store.upsert_note(host_id, instance_id, note, *updated_at),
            StoreCmd::GetHistory { .. } => unreachable!("handled above"),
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
            name_operator_set: false,
            description_operator_set: false,
        }
    }

    /// A secure 0700 root under `$XDG_RUNTIME_DIR` (the system tempdir is 1777 and fails
    /// the §13 ancestor walk), with the `state` child left for `Store::open` to create
    /// 0700. `None` → skip (no secure base available, e.g. a headless CI without
    /// `XDG_RUNTIME_DIR`). Removed on drop. The `label` keeps concurrently-running tests in
    /// the **same** process (same pid) from sharing a directory — without it one test's
    /// `remove_dir_all`-on-drop would destroy another's database.
    struct SecureRoot {
        root: std::path::PathBuf,
    }
    impl SecureRoot {
        fn new(label: &str) -> Option<Self> {
            use std::os::unix::fs::PermissionsExt;
            let base = std::path::PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
            let root = base.join(format!("crawmux-store-task-{}-{label}", std::process::id()));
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
        let Some(secure) = SecureRoot::new("upsert-finalize") else {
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

    #[test]
    fn owner_thread_applies_append_status_and_set_note() {
        // The line-81 write commands round-trip through the owner thread: a status append
        // lands in the history, and a note upsert (then clear) lands in `notes`.
        let Some(secure) = SecureRoot::new("append-note") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk store-task test");
            return;
        };
        let state = secure.state_dir();
        let store = Store::open(&state).unwrap();
        let (handle, join) = spawn_store_owner(store).unwrap();

        let host = "550e8400-e29b-41d4-a716-446655440000";
        let id = "ABCDEFGH";
        handle.send(StoreCmd::AppendStatus {
            host_id: host.into(),
            instance_id: id.into(),
            ts: 100,
            status: "working".into(),
        });
        handle.send(StoreCmd::AppendStatus {
            host_id: host.into(),
            instance_id: id.into(),
            ts: 200,
            status: "exited".into(),
        });
        handle.send(StoreCmd::SetNote {
            host_id: host.into(),
            instance_id: id.into(),
            note: "remember this".into(),
            updated_at: 250,
        });
        drop(handle); // drain + stop
        join.join().unwrap();

        let store = Store::open(&state).unwrap();
        let statuses: Vec<String> = store
            .get_history(host, id, None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        assert_eq!(statuses, vec!["working", "exited"]);
        assert_eq!(
            store.load_notes().unwrap(),
            vec![(
                host.to_string(),
                id.to_string(),
                "remember this".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn get_history_reads_chronologically_through_the_owner_thread() {
        let Some(secure) = SecureRoot::new("get-history") else {
            eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk store-task test");
            return;
        };
        let store = Store::open(&secure.state_dir()).unwrap();
        let host = "550e8400-e29b-41d4-a716-446655440000";
        let id = "ABCDEFGH";
        // Seed two status events directly (status-event *append* is line 80; line 77 only
        // needs the read path), then confine the store to the owner thread.
        store
            .append_status_event(host, id, 200, "working", None)
            .unwrap();
        store
            .append_status_event(host, id, 100, "starting", None)
            .unwrap();
        let (handle, join) = spawn_store_owner(store).unwrap();

        // GetHistory through the handle returns events oldest → newest (by append id).
        let events = handle.get_history(host.into(), id.into(), None).await;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].status, "working", "chronological = append order");
        assert_eq!(events[1].status, "starting");

        // An unknown instance reads back empty (not an error).
        let none = handle
            .get_history(host.into(), "ZZZZZZZZ".into(), None)
            .await;
        assert!(none.is_empty());

        drop(handle);
        join.join().unwrap();
    }
}
