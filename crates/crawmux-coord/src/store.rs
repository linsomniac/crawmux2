//! The Coordinator's durable record: an embedded SQLite database (D11, spec §12).
//!
//! Live state is authoritative **in memory** (the [`crate::registry::Registry`]);
//! this Store is the durable copy that survives a Coordinator restart — instance
//! metadata, operator notes, and a status-event history. On restart the Coordinator
//! reloads only `active`/`lingering` rows into the dashboard; `finalized` rows are
//! retained **solely** for id-no-reuse + audit (the lifecycle marker — line 73).
//!
//! ## What this module owns (M4 lines 72–74)
//! - **Line 72** — schema **creation + versioning**: the three tables (`instances`,
//!   `notes`, `status_events`), the `PRAGMA user_version` migration runner, and the
//!   secure on-disk footprint (0600 DB inside the 0700 state dir, §13).
//! - **Line 73** — the **lifecycle marker** (HIGH-r7): [`Store::upsert_instance`] /
//!   [`Store::finalize_exited`] / [`Store::load_dashboard`] (active + lingering only) /
//!   [`Store::get_instance`] / [`Store::contains_instance`] (id-no-reuse). A `finalized`
//!   row is immutable in SQL, so a dismissed session can never be resurrected.
//! - **Line 74** — status-history **store ops** + the persistence policy:
//!   [`Store::append_status_event`] / [`Store::get_history`] / [`Store::prune_history`]
//!   (retention), the first **additive migration** (0002: the opt-in `persist-detail`
//!   column, length-capped), and the §13 network-FS check ([`Store::effective_persist`]
//!   forces `persist-argv`/`persist-detail` off on a network filesystem).
//! - **Line 81** — the durable-metadata **wiring** the §18 DoD needs: the second additive
//!   migration (0003: the D17 **operator-provenance** columns
//!   `name_operator_set`/`description_operator_set`, so a persisted operator rename survives
//!   a restart and a host re-`Register` cannot clobber it) and the [`notes`](Store::upsert_note)
//!   table's first store ops ([`Store::upsert_note`] / [`Store::load_notes`]).
//!
//! The load-into-Registry + daemon wiring on startup (line 75) — and the host/viewer
//! handlers that call these ops (76/77/80) — land in later M4 items.
//!
//! ## Field mapping (Registry ↔ wire ↔ SQLite), spec §12
//! `started_at` = `first_seen`; `last_activity_at` = `last_seen`; `status` =
//! `last_status`; `last_status_change_at` is **in-memory only** (never persisted).
//! **Clock domain (§79/D39b):** every persisted timestamp (`first_seen`/`last_seen`/
//! `status_events.ts`/`notes.updated_at`/`finalized_at`) is the **Coordinator's own
//! wall clock** in **milliseconds since the Unix epoch** ([`crate::context::CoordContext::now_ms`]);
//! any host-authored timestamp on the wire is diagnostics-only and never stored here.
//!
//! ## Intentional omissions
//! - **No `last_status_detail` column** by default (§12): live detail is in-memory
//!   only. When `persist-detail` is implemented (line 74) it adds a nullable,
//!   length-capped column **via a new additive migration** — never by editing the
//!   baseline below.
//! - `argv_repr` is always present, but holds only `basename + argc` unless
//!   `persist-argv` is on (D37, default off); that content choice is the writer's
//!   (line 74), not the schema's.
//!
//! ## Migration discipline (GLOBAL RULE — data-loss risk)
//! The schema is created in-code as an **append-only** list of migrations keyed by
//! `PRAGMA user_version`. **Never edit, reorder, or delete a released migration** — a
//! shipped DB has already applied it; changing it would silently diverge real
//! databases from the code. Schema changes are *only* ever a **new** migration
//! appended to the `MIGRATIONS` list with the next version (additive DDL: `CREATE TABLE`,
//! `CREATE INDEX`, `ALTER TABLE … ADD COLUMN`).

use std::fmt;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OpenFlags};

use crawmux_core::fsval::{self, FsError};

/// The database file name under the state dir (`$XDG_STATE_HOME/crawmux/crawmux.db`).
const DB_FILE_NAME: &str = "crawmux.db";

/// One forward-only schema migration. The DB header's `PRAGMA user_version` records
/// the highest `version` that has been applied.
///
/// AIDEV-NOTE: append-only. Each migration runs inside its own transaction together
/// with the `user_version` bump, so a crash mid-migration rolls the *whole* step back
/// (the DB stays at the prior version and the run is retried cleanly next start).
struct Migration {
    /// 1-based version this migration brings the schema to. Must be contiguous and
    /// ascending across [`MIGRATIONS`] (enforced by a test).
    version: u32,
    /// Additive DDL only. No `BEGIN`/`COMMIT` (the runner wraps it in a transaction).
    sql: &'static str,
}

/// The baseline schema (spec §12). **Released — do not edit.** Future changes append a
/// new [`Migration`] to [`MIGRATIONS`].
///
/// `STRICT` tables enforce column typing (catches a malformed write at the DB layer).
/// Timestamps are `INTEGER` epoch-milliseconds (the Coordinator wall clock, §79).
///
/// AIDEV-NOTE: deliberately **no `IF NOT EXISTS`** — idempotence comes from the
/// `user_version` gate ([`run_migrations`] only runs a migration when its version
/// exceeds the DB's). If a `user_version = 0` DB already holds a table of this name
/// (a foreign/corrupt file at the path), this `CREATE TABLE` must **fail closed**
/// rather than silently adopt a possibly-incompatible existing schema as "version 1".
const MIGRATION_0001_BASELINE: &str = "\
CREATE TABLE instances (
    host_id       TEXT    NOT NULL,
    instance_id   TEXT    NOT NULL,
    name          TEXT,
    description   TEXT,
    manual_label  TEXT,
    program       TEXT    NOT NULL,
    argv_repr     TEXT    NOT NULL,
    cwd           TEXT    NOT NULL,
    first_seen    INTEGER NOT NULL,
    last_seen     INTEGER NOT NULL,
    last_status   TEXT    NOT NULL,
    exit_code     INTEGER,
    lifecycle     TEXT    NOT NULL DEFAULT 'active'
                    CHECK (lifecycle IN ('active', 'lingering', 'finalized')),
    finalized_at  INTEGER,
    PRIMARY KEY (host_id, instance_id)
) STRICT;

CREATE TABLE notes (
    host_id      TEXT    NOT NULL,
    instance_id  TEXT    NOT NULL,
    note         TEXT    NOT NULL,
    updated_at   INTEGER NOT NULL,
    PRIMARY KEY (host_id, instance_id)
) STRICT;

CREATE TABLE status_events (
    id           INTEGER PRIMARY KEY,
    host_id      TEXT    NOT NULL,
    instance_id  TEXT    NOT NULL,
    ts           INTEGER NOT NULL,
    status       TEXT    NOT NULL
) STRICT;

-- GetHistory / retention scan one instance's events in insertion (= chronological,
-- §79) order; `id` is the monotonic append key (line 74).
CREATE INDEX idx_status_events_instance
    ON status_events (host_id, instance_id, id);
";

/// Migration 0002 (line 74): the opt-in `persist-detail` column. **Released — do not
/// edit.** A nullable `status_events.detail` (default off, §12/§13): when `persist-detail`
/// is enabled the Coordinator stores a length-capped ([`MAX_DETAIL_BYTES`]) hook detail
/// here; otherwise it stays NULL. `ALTER TABLE … ADD COLUMN` is the canonical additive
/// migration — proof the [`MIGRATIONS`] scaffolding extends without touching 0001.
const MIGRATION_0002_PERSIST_DETAIL: &str = "ALTER TABLE status_events ADD COLUMN detail TEXT;";

/// Migration 0003 (line 81): the D17 **operator-provenance** flags. **Released — do not
/// edit.** Two boolean (`INTEGER` 0/1) columns recording whether the operator has set
/// `name`/`description` via `VIEWER_COORD` (M4 line 77). They default to `0` (host
/// provenance) so existing v2 rows back-fill correctly; once `1`, the restart-load re-marks
/// the seeded record operator-owned (`EditableMeta`), so a host re-`Register` after a
/// Coordinator restart cannot clobber the persisted operator value (the §18 D17-survives DoD).
/// The `CHECK (... IN (0, 1))` fails closed on a corrupt/tampered value (STRICT enforces the
/// `INTEGER` type but not the boolean range), matching the `lifecycle` `CHECK` discipline.
const MIGRATION_0003_OPERATOR_PROVENANCE: &str = "\
ALTER TABLE instances ADD COLUMN name_operator_set INTEGER NOT NULL DEFAULT 0
    CHECK (name_operator_set IN (0, 1));
ALTER TABLE instances ADD COLUMN description_operator_set INTEGER NOT NULL DEFAULT 0
    CHECK (description_operator_set IN (0, 1));";

/// The append-only migration list. **GLOBAL RULE: never edit a released entry — only
/// append.** The last entry's `version` is the current schema version.
const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        sql: MIGRATION_0001_BASELINE,
    },
    Migration {
        version: 2,
        sql: MIGRATION_0002_PERSIST_DETAIL,
    },
    Migration {
        version: 3,
        sql: MIGRATION_0003_OPERATOR_PROVENANCE,
    },
];

/// The byte cap for a persisted `status_events.detail` (§13: detail can carry secrets, so
/// it is length-capped before persistence — operator decision: 2048, matching the
/// terminal-title cap). Capping is on a UTF-8 char boundary (never splits a code point).
const MAX_DETAIL_BYTES: usize = 2048;

/// What can go wrong opening the Store. All variants fail closed (no partially-built
/// or insecure database is ever returned).
#[derive(Debug)]
pub enum StoreError {
    /// The state dir failed secure validation/creation (§13 anchor walk).
    Dir(FsError),
    /// Pre-creating/securing the DB file failed (e.g. it is a symlink — `O_NOFOLLOW`
    /// fails closed — or the mode could not be tightened to 0600).
    DbFile(std::io::Error),
    /// A SQLite call failed (open, migration DDL, or a `PRAGMA`).
    Sqlite(rusqlite::Error),
    /// The on-disk DB was written by a **newer** Coordinator (its `user_version`
    /// exceeds this build's latest migration). Refused — an older binary must not
    /// run additive-but-unknown schema. Upgrade the Coordinator.
    FutureSchema { db_version: u32, supported: u32 },
    /// The DB header's `user_version` is negative or out of `u32` range — a value this
    /// code never writes, so the file is corrupt or not a crawmux database. Refused.
    InvalidSchemaVersion { value: i64 },
    /// The static `MIGRATIONS` list is not `1, 2, …, n` contiguous-ascending — a
    /// build/programming error caught before any DDL runs (fails closed in release too,
    /// so a mis-edited list can never half-apply or corrupt a real database).
    MalformedMigrations {
        index: usize,
        found: u32,
        expected: u32,
    },
    /// A row held a value violating an invariant the schema should guarantee (e.g. an
    /// unknown `lifecycle` string the `CHECK` should have rejected, or a `finalized` row
    /// with a NULL `finalized_at`). The DB is corrupt; refused rather than silently coerced.
    Corrupt(String),
    /// An [`InstanceRow`] passed to [`Store::upsert_instance`] is not a valid **live**
    /// row (it is `Finalized`, or carries a `finalized_at` while non-finalized). Finalizing
    /// is done only via [`Store::finalize_exited`]; rejected so a malformed/`NULL`-stamped
    /// finalized tombstone can never be forged (§12 invariant).
    InvalidInstanceRow(&'static str),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Dir(e) => write!(f, "state directory is not secure: {e}"),
            Self::DbFile(e) => write!(f, "could not create/secure the database file: {e}"),
            Self::Sqlite(e) => write!(f, "sqlite error: {e}"),
            Self::FutureSchema {
                db_version,
                supported,
            } => write!(
                f,
                "database schema version {db_version} is newer than this build supports \
                 ({supported}); upgrade crawmux"
            ),
            Self::InvalidSchemaVersion { value } => write!(
                f,
                "database schema version {value} is invalid (corrupt or not a crawmux database)"
            ),
            Self::MalformedMigrations {
                index,
                found,
                expected,
            } => write!(
                f,
                "internal error: MIGRATIONS[{index}] has version {found}, expected {expected} \
                 (the list must be 1, 2, …, n contiguous-ascending)"
            ),
            Self::Corrupt(detail) => write!(f, "database is corrupt: {detail}"),
            Self::InvalidInstanceRow(detail) => {
                write!(f, "invalid instance row for upsert: {detail}")
            }
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Dir(e) => Some(e),
            Self::DbFile(e) => Some(e),
            Self::Sqlite(e) => Some(e),
            Self::FutureSchema { .. }
            | Self::InvalidSchemaVersion { .. }
            | Self::MalformedMigrations { .. }
            | Self::Corrupt(_)
            | Self::InvalidInstanceRow(_) => None,
        }
    }
}

impl From<FsError> for StoreError {
    fn from(e: FsError) -> Self {
        Self::Dir(e)
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sqlite(e)
    }
}

/// The Coordinator's durable SQLite record (spec §12). Holds a single open connection;
/// at M4 line 72 the public surface is just construction + the schema version, with the
/// store *operations* added in later items.
///
/// AIDEV-NOTE: `Connection` is `Send` but `!Sync`. The async Coordinator must therefore
/// confine this to one place (a dedicated store task / `spawn_blocking` with the value
/// moved in) rather than share `&Store` across tasks — wired up with the store ops
/// (line 74) and the startup load (line 73/75).
pub struct Store {
    conn: Connection,
    path: PathBuf,
    /// `Some(fs_name)` if the DB lives on a network filesystem (NFS/SMB/…), where 0600
    /// mode bits may not be honored and there is no peer-cred backstop (§13). Detected
    /// once at [`Store::open`]; drives [`Store::effective_persist`] (auto-disable the
    /// secret-bearing `persist-argv`/`persist-detail` opt-ins there).
    network_fs: Option<&'static str>,
}

impl Store {
    /// Open (creating if absent) the durable store under `state_dir`, which is
    /// **validated/created as a 0700 directory** (§13 anchor walk) first. The DB file
    /// is pre-created `O_NOFOLLOW` at **mode 0600** (a symlink at the path fails
    /// closed), then opened and migrated forward to the latest schema.
    ///
    /// `state_dir` is normally [`crawmux_core::config::Config::state_dir`]
    /// (`$XDG_STATE_HOME/crawmux`).
    pub fn open(state_dir: &Path) -> Result<Self, StoreError> {
        // 1. Ensure the persistence root is a real, owner-only 0700 dir (or fail).
        //    The returned validated descriptor is dropped; we then operate by path
        //    inside the just-validated dir (same-uid actor is out of scope, RC-1 §13).
        fsval::ensure_dir(state_dir)?;

        // 2. Pre-create/secure the DB file at 0600 before SQLite touches it, so the
        //    main DB — and the journal SQLite derives from its mode — are owner-only.
        let path = state_dir.join(DB_FILE_NAME);
        precreate_db_file(&path).map_err(StoreError::DbFile)?;

        // 3. Open and migrate forward to the latest schema. `SQLITE_OPEN_NOFOLLOW`
        //    makes SQLite *itself* refuse a symlink at the DB path — closing the
        //    pre-create→open window against a symlink-swap (defence in depth atop the
        //    `O_NOFOLLOW` pre-create above).
        let flags = OpenFlags::default() | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let mut conn = Connection::open_with_flags(&path, flags)?;
        apply_migrations(&mut conn)?;

        // 4. §13 network-FS check: the durable 0600 files have no peer-cred backstop and
        //    their mode bits may be unhonored on NFS/SMB/etc. Warn at startup; the
        //    secret-bearing persist-argv/persist-detail opt-ins are auto-disabled via
        //    `effective_persist`.
        let network_fs = fsval::network_fs_warning(&path);
        if let Some(fs) = network_fs {
            tracing::warn!(
                filesystem = fs,
                path = %path.display(),
                "coordinator database is on a network filesystem ({fs}): 0600 mode bits \
                 may not be honored and there is no peer-cred backstop; persist-argv and \
                 persist-detail are disabled (§13)"
            );
        }

        Ok(Self {
            conn,
            path,
            network_fs,
        })
    }

    /// The applied schema version (`PRAGMA user_version`) — equal to the latest
    /// migration after a successful [`Self::open`].
    pub fn schema_version(&self) -> Result<u32, StoreError> {
        user_version(&self.conn)
    }

    /// The DB file path (`<state_dir>/crawmux.db`).
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Persist (insert or refresh) a **live** instance row (§12). On a re-write of an
    /// existing `(host_id, instance_id)` the durable `first_seen` is **preserved** (it is
    /// stamped once, §79), while the live columns are refreshed. A `finalized` row is
    /// **immutable** — the `WHERE lifecycle != 'finalized'` guard makes this a no-op, so a
    /// stray write can never resurrect a dismissed session (HIGH-r7, enforced in SQL).
    ///
    /// The row must be **live** — `Active` or `Lingering` with **no** `finalized_at`
    /// (else [`StoreError::InvalidInstanceRow`]). Finalizing is done **only** via
    /// [`Self::finalize_exited`], which makes it the sole writer of `finalized` /
    /// `finalized_at` — so the §12 invariant (`finalized` ⇔ `finalized_at` present) holds
    /// by construction and a `NULL`-stamped tombstone can never be forged.
    pub fn upsert_instance(&self, row: &InstanceRow) -> Result<(), StoreError> {
        if row.lifecycle == Lifecycle::Finalized {
            return Err(StoreError::InvalidInstanceRow(
                "cannot upsert a finalized row — finalize via finalize_exited",
            ));
        }
        if row.finalized_at.is_some() {
            return Err(StoreError::InvalidInstanceRow(
                "a live (active/lingering) row must not carry finalized_at",
            ));
        }
        self.conn.execute(
            UPSERT_INSTANCE,
            rusqlite::params![
                row.host_id,
                row.instance_id,
                row.name,
                row.description,
                row.manual_label,
                row.program,
                row.argv_repr,
                row.cwd,
                row.first_seen,
                row.last_seen,
                row.last_status,
                row.exit_code,
                row.lifecycle.as_str(),
                row.finalized_at,
                row.name_operator_set,
                row.description_operator_set,
            ],
        )?;
        Ok(())
    }

    /// Mark an instance `finalized` + stamp `finalized_at` (the `FinalizeExited` path:
    /// operator `Dismiss`, dashboard `x`, or linger-timeout — §11.4). Idempotent: a row
    /// already `finalized` keeps its original `finalized_at` (the `lifecycle != 'finalized'`
    /// guard). Returns `true` iff a matching non-finalized row was transitioned.
    pub fn finalize_exited(
        &self,
        host_id: &str,
        instance_id: &str,
        finalized_at: i64,
    ) -> Result<bool, StoreError> {
        // Finalize + drop the operator note **atomically**: a finalized instance is gone from
        // the dashboard forever (id-no-reuse keeps only the tombstone), so its `notes` row is
        // dead data — deleting it here is the only path that reaps it (the empty-note clear is
        // operator-driven). Wrapping both in one transaction keeps the §12 invariant that a
        // finalized instance never leaves a reattachable note behind.
        let tx = self.conn.unchecked_transaction()?;
        let n = tx.execute(
            FINALIZE_EXITED,
            rusqlite::params![host_id, instance_id, finalized_at],
        )?;
        if n == 1 {
            // Only reap the note when this call actually transitioned the row (not on a
            // re-finalize no-op), so a note is never deleted out from under a still-live row.
            tx.execute(DELETE_NOTE, rusqlite::params![host_id, instance_id])?;
        }
        tx.commit()?;
        Ok(n == 1)
    }

    /// Load the rows the dashboard restores on restart: **only `active`/`lingering`**
    /// (`finalized` rows are retained for id-no-reuse/audit but never shown — §12),
    /// ordered by the Coordinator-stamped `first_seen` (§79).
    pub fn load_dashboard(&self) -> Result<Vec<InstanceRow>, StoreError> {
        let mut stmt = self.conn.prepare(SELECT_DASHBOARD)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(read_instance_row(row)?);
        }
        Ok(out)
    }

    /// Fetch one instance row by key, regardless of lifecycle (`None` if absent). Used by
    /// the restart load to apply persisted-metadata precedence (D17).
    pub fn get_instance(
        &self,
        host_id: &str,
        instance_id: &str,
    ) -> Result<Option<InstanceRow>, StoreError> {
        let mut stmt = self.conn.prepare(SELECT_BY_KEY)?;
        let mut rows = stmt.query(rusqlite::params![host_id, instance_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(read_instance_row(row)?)),
            None => Ok(None),
        }
    }

    /// Whether `(host_id, instance_id)` exists in the durable record **at any lifecycle**
    /// — the id-no-reuse check (a `finalized` row still protects its id, §12).
    pub fn contains_instance(&self, host_id: &str, instance_id: &str) -> Result<bool, StoreError> {
        let mut stmt = self.conn.prepare(EXISTS_INSTANCE)?;
        Ok(stmt.exists(rusqlite::params![host_id, instance_id])?)
    }

    // ----- operator notes (line 81) -----

    /// Upsert (or clear) an instance's operator note (§12 `notes`, G11). An **empty** note
    /// **deletes** the row — the natural "remove the note" affordance, mirroring the
    /// registry's [`set_note`](crate::registry::Registry::set_note) empty-clears semantics —
    /// so a cleared note never lingers on disk to reappear after a restart. `updated_at` is
    /// the Coordinator's own wall clock at receipt (§79).
    pub fn upsert_note(
        &self,
        host_id: &str,
        instance_id: &str,
        note: &str,
        updated_at: i64,
    ) -> Result<(), StoreError> {
        if note.is_empty() {
            self.conn
                .execute(DELETE_NOTE, rusqlite::params![host_id, instance_id])?;
        } else {
            self.conn.execute(
                UPSERT_NOTE,
                rusqlite::params![host_id, instance_id, note, updated_at],
            )?;
        }
        Ok(())
    }

    /// Load every persisted operator note as `(host_id, instance_id, note)`, for the restart
    /// load to re-attach to its seeded record (matched by key, §12). Notes live in their own
    /// table (not on the `instances` row), so the daemon reads them alongside
    /// [`Self::load_dashboard`] and threads them into the seed.
    pub fn load_notes(&self) -> Result<Vec<(String, String, String)>, StoreError> {
        let mut stmt = self.conn.prepare(SELECT_NOTES)?;
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((row.get(0)?, row.get(1)?, row.get(2)?));
        }
        Ok(out)
    }

    // ----- status-event history (line 74) -----

    /// Append a status-history event (§12 `status_events`). `ts` is the Coordinator's own
    /// wall clock at receipt (§79). `detail` is stored **only** when `persist-detail` is
    /// in effect (the caller passes `None` otherwise, §12/§13); when present it is
    /// length-capped to `MAX_DETAIL_BYTES` (2048) on a UTF-8 boundary before persistence.
    pub fn append_status_event(
        &self,
        host_id: &str,
        instance_id: &str,
        ts: i64,
        status: &str,
        detail: Option<&str>,
    ) -> Result<(), StoreError> {
        let capped = detail.map(cap_detail);
        self.conn.execute(
            INSERT_STATUS_EVENT,
            rusqlite::params![host_id, instance_id, ts, status, capped],
        )?;
        Ok(())
    }

    /// Read an instance's status history in **chronological** order (oldest → newest, by
    /// the monotonic append `id` = receipt order, §79). `limit` keeps only the **most
    /// recent** N events (still returned chronologically); `None` returns the full history.
    pub fn get_history(
        &self,
        host_id: &str,
        instance_id: &str,
        limit: Option<u32>,
    ) -> Result<Vec<StatusEvent>, StoreError> {
        // `LIMIT -1` is "no limit" in SQLite; selecting newest-first + reversing yields the
        // most-recent N in chronological order in one query.
        let lim: i64 = limit.map_or(-1, i64::from);
        let mut stmt = self.conn.prepare(SELECT_HISTORY)?;
        let mut rows = stmt.query(rusqlite::params![host_id, instance_id, lim])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(read_status_event(row)?);
        }
        out.reverse(); // newest-first query → chronological
        Ok(out)
    }

    /// Prune an instance's status history per the retention policy (§12, "keep N days /
    /// M events per instance"): delete events older than `retention_days` **and** any
    /// beyond the most-recent `retention_events`. A `None` bound is unbounded for that
    /// dimension. `now_ms` is the Coordinator wall clock. Returns the rows deleted.
    ///
    /// Both passes run in a **single transaction** so a prune is all-or-nothing (no
    /// half-pruned intermediate state if interrupted).
    pub fn prune_history(
        &self,
        host_id: &str,
        instance_id: &str,
        retention_days: Option<u32>,
        retention_events: Option<u32>,
        now_ms: i64,
    ) -> Result<usize, StoreError> {
        // `unchecked_transaction` works on `&self` (Store methods are `&self` and the
        // connection is confined to one task, so there is no nested transaction).
        let tx = self.conn.unchecked_transaction()?;
        let mut deleted = 0;
        if let Some(days) = retention_days {
            let cutoff = now_ms.saturating_sub(i64::from(days).saturating_mul(MS_PER_DAY));
            deleted += tx.execute(
                DELETE_HISTORY_BY_AGE,
                rusqlite::params![host_id, instance_id, cutoff],
            )?;
        }
        if let Some(max_events) = retention_events {
            deleted += tx.execute(
                DELETE_HISTORY_BY_COUNT,
                rusqlite::params![host_id, instance_id, i64::from(max_events)],
            )?;
        }
        tx.commit()?;
        Ok(deleted)
    }

    // ----- persistence policy (§13 network-FS, line 74) -----

    /// `Some(fs_name)` if the DB lives on a network filesystem (NFS/SMB/…); `None` if
    /// local. Detected once at [`Self::open`].
    #[must_use]
    pub fn network_fs_warning(&self) -> Option<&'static str> {
        self.network_fs
    }

    /// The persistence opt-ins actually in effect, applying the §13 network-FS override:
    /// on a network filesystem the secret-bearing `persist-argv`/`persist-detail` are
    /// forced **off** (their durable 0600 files have no mode-bit/peer-cred guarantee
    /// there). The caller (daemon/handlers) uses these effective flags, not the raw config.
    #[must_use]
    pub fn effective_persist(&self, persist_argv: bool, persist_detail: bool) -> EffectivePersist {
        let (persist_argv, persist_detail) =
            effective_persist_flags(self.network_fs, persist_argv, persist_detail);
        EffectivePersist {
            persist_argv,
            persist_detail,
            network_fs: self.network_fs,
        }
    }
}

/// The `instances` columns [`read_instance_row`] reads (by name, so SELECT order is
/// irrelevant — the reads can't silently bind the wrong column).
const SELECT_DASHBOARD: &str = "\
SELECT host_id, instance_id, name, description, manual_label, program, argv_repr, cwd,
       first_seen, last_seen, last_status, exit_code, lifecycle, finalized_at,
       name_operator_set, description_operator_set
FROM instances
WHERE lifecycle IN ('active', 'lingering')
ORDER BY first_seen, instance_id";

const SELECT_BY_KEY: &str = "\
SELECT host_id, instance_id, name, description, manual_label, program, argv_repr, cwd,
       first_seen, last_seen, last_status, exit_code, lifecycle, finalized_at,
       name_operator_set, description_operator_set
FROM instances
WHERE host_id = ?1 AND instance_id = ?2";

const EXISTS_INSTANCE: &str =
    "SELECT 1 FROM instances WHERE host_id = ?1 AND instance_id = ?2 LIMIT 1";

/// Insert-or-refresh. `first_seen` is intentionally **absent** from the `DO UPDATE SET`
/// (preserved across re-writes), and the `WHERE` makes a `finalized` row immutable.
const UPSERT_INSTANCE: &str = "\
INSERT INTO instances
  (host_id, instance_id, name, description, manual_label, program, argv_repr, cwd,
   first_seen, last_seen, last_status, exit_code, lifecycle, finalized_at,
   name_operator_set, description_operator_set)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
ON CONFLICT(host_id, instance_id) DO UPDATE SET
   name = excluded.name,
   description = excluded.description,
   manual_label = excluded.manual_label,
   program = excluded.program,
   argv_repr = excluded.argv_repr,
   cwd = excluded.cwd,
   last_seen = excluded.last_seen,
   last_status = excluded.last_status,
   exit_code = excluded.exit_code,
   lifecycle = excluded.lifecycle,
   finalized_at = excluded.finalized_at,
   name_operator_set = excluded.name_operator_set,
   description_operator_set = excluded.description_operator_set
WHERE instances.lifecycle != 'finalized'";

/// Insert-or-refresh an operator note. `updated_at` is the Coordinator wall clock (§79).
const UPSERT_NOTE: &str = "\
INSERT INTO notes (host_id, instance_id, note, updated_at)
VALUES (?1, ?2, ?3, ?4)
ON CONFLICT(host_id, instance_id) DO UPDATE SET
   note = excluded.note,
   updated_at = excluded.updated_at";

const DELETE_NOTE: &str = "DELETE FROM notes WHERE host_id = ?1 AND instance_id = ?2";

const SELECT_NOTES: &str = "SELECT host_id, instance_id, note FROM notes";

const FINALIZE_EXITED: &str = "\
UPDATE instances SET lifecycle = 'finalized', finalized_at = ?3
WHERE host_id = ?1 AND instance_id = ?2 AND lifecycle != 'finalized'";

const INSERT_STATUS_EVENT: &str = "\
INSERT INTO status_events (host_id, instance_id, ts, status, detail)
VALUES (?1, ?2, ?3, ?4, ?5)";

/// Newest-first (so `LIMIT` keeps the most recent N); [`Store::get_history`] reverses to
/// chronological. `?3 = -1` means "no limit" in SQLite.
const SELECT_HISTORY: &str = "\
SELECT ts, status, detail FROM status_events
WHERE host_id = ?1 AND instance_id = ?2
ORDER BY id DESC LIMIT ?3";

const DELETE_HISTORY_BY_AGE: &str = "\
DELETE FROM status_events
WHERE host_id = ?1 AND instance_id = ?2 AND ts < ?3";

/// Keep only the most-recent `?3` events (by append `id`) for this instance.
const DELETE_HISTORY_BY_COUNT: &str = "\
DELETE FROM status_events
WHERE host_id = ?1 AND instance_id = ?2 AND id NOT IN (
    SELECT id FROM status_events
    WHERE host_id = ?1 AND instance_id = ?2
    ORDER BY id DESC LIMIT ?3
)";

/// Milliseconds per day, for the age-based retention cutoff.
const MS_PER_DAY: i64 = 24 * 60 * 60 * 1000;

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `Connection` isn't `Debug`; surface the durable identity instead.
        f.debug_struct("Store")
            .field("path", &self.path)
            .field("network_fs", &self.network_fs)
            .finish()
    }
}

/// The persisted lifecycle of an instance row (§11.4/§12). `active` (live/running),
/// `lingering` (EXITED but kept read-only-attachable), `finalized` (dismissed or
/// linger-timed-out). **On restart only `active`/`lingering` are loaded into the
/// dashboard**; `finalized` rows are retained solely for id-no-reuse + audit and are
/// never shown or re-staled (the HIGH-r7 anti-resurrection guarantee).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lifecycle {
    Active,
    Lingering,
    Finalized,
}

impl Lifecycle {
    /// The on-disk string (matches the `instances.lifecycle` `CHECK`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Lingering => "lingering",
            Self::Finalized => "finalized",
        }
    }

    /// Map a column value back to the enum. An unknown string (which the `CHECK`
    /// should make impossible) is treated as DB corruption and refused.
    fn from_db_str(s: &str) -> Result<Self, StoreError> {
        match s {
            "active" => Ok(Self::Active),
            "lingering" => Ok(Self::Lingering),
            "finalized" => Ok(Self::Finalized),
            other => Err(StoreError::Corrupt(format!("unknown lifecycle {other:?}"))),
        }
    }
}

/// The durable projection of one `instances` row (spec §12). Plain primitives so the
/// Store stays proto-free; the handler maps domain types (`HostId`/`InstanceId`/
/// `Status`/`ArgvRepr`) ↔ these when persisting/loading. Timestamps are epoch-ms in the
/// Coordinator wall-clock domain (§79); `name`/`description`/`manual_label` are the
/// persisted operator metadata (D17 precedence is applied on load by the caller).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceRow {
    pub host_id: String,
    pub instance_id: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub manual_label: Option<String>,
    pub program: String,
    pub argv_repr: String,
    pub cwd: String,
    pub first_seen: i64,
    pub last_seen: i64,
    pub last_status: String,
    pub exit_code: Option<i64>,
    pub lifecycle: Lifecycle,
    /// Set iff `lifecycle == Finalized` (the §12 invariant); `None` otherwise.
    pub finalized_at: Option<i64>,
    /// D17 provenance (migration 0003): `true` once an operator `SetName` set `name`, so the
    /// restart-load re-marks the seeded record operator-owned and a host re-`Register` cannot
    /// clobber it. Stored as `INTEGER` 0/1.
    pub name_operator_set: bool,
    /// D17 provenance twin of [`Self::name_operator_set`] for `description`.
    pub description_operator_set: bool,
}

/// One persisted `status_events` row (a status-history entry). `ts` is epoch-ms in the
/// Coordinator wall-clock domain (§79); `detail` is present only when `persist-detail`
/// was on at write time (length-capped to `MAX_DETAIL_BYTES` = 2048), else `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusEvent {
    pub ts: i64,
    pub status: String,
    pub detail: Option<String>,
}

/// The persistence opt-ins in effect for this Store, after the §13 network-FS override
/// (returned by [`Store::effective_persist`]). On a network filesystem both
/// secret-bearing opt-ins are forced **off** regardless of config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectivePersist {
    pub persist_argv: bool,
    pub persist_detail: bool,
    /// The network-FS name if the override applied (for the caller to surface), else `None`.
    pub network_fs: Option<&'static str>,
}

/// Pre-create the DB file at mode 0600 without following a symlink at the final
/// component (`O_NOFOLLOW` → fails closed if it is one). Never truncates an existing
/// database; tightens the mode to 0600 in case an older build created it looser. This
/// mirrors [`crawmux_core::host_identity`]'s 0600-file discipline so the durable file
/// is owner-only from birth (and the journal SQLite derives from its mode).
fn precreate_db_file(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true) // open-or-create; never `.truncate(true)` — it may hold data
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    // Enforce 0600 even when the file pre-existed with looser permission bits.
    f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

/// Read `PRAGMA user_version` (0 on a fresh database). A value outside `u32` range —
/// negative or huge, which this code never writes — means a corrupt/foreign file and
/// is **refused** ([`StoreError::InvalidSchemaVersion`]) rather than treated as fresh.
fn user_version(conn: &Connection) -> Result<u32, StoreError> {
    let v: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    u32::try_from(v).map_err(|_| StoreError::InvalidSchemaVersion { value: v })
}

/// Build an [`InstanceRow`] from a query row (columns read **by name**, so the SELECT's
/// column order is irrelevant). Fails closed ([`StoreError::Corrupt`]) on an unknown
/// `lifecycle` string or a row violating the §12 invariant (`finalized` ⇔ `finalized_at`
/// present) — which the schema `CHECK` cannot express, so a tampered/corrupt DB is caught
/// here rather than surfaced as a malformed record.
fn read_instance_row(row: &rusqlite::Row<'_>) -> Result<InstanceRow, StoreError> {
    let lifecycle = Lifecycle::from_db_str(&row.get::<_, String>("lifecycle")?)?;
    let finalized_at: Option<i64> = row.get("finalized_at")?;
    if (lifecycle == Lifecycle::Finalized) != finalized_at.is_some() {
        return Err(StoreError::Corrupt(format!(
            "lifecycle {:?} inconsistent with finalized_at {finalized_at:?}",
            lifecycle.as_str()
        )));
    }
    Ok(InstanceRow {
        host_id: row.get("host_id")?,
        instance_id: row.get("instance_id")?,
        name: row.get("name")?,
        description: row.get("description")?,
        manual_label: row.get("manual_label")?,
        program: row.get("program")?,
        argv_repr: row.get("argv_repr")?,
        cwd: row.get("cwd")?,
        first_seen: row.get("first_seen")?,
        last_seen: row.get("last_seen")?,
        last_status: row.get("last_status")?,
        exit_code: row.get("exit_code")?,
        lifecycle,
        finalized_at,
        // `INTEGER` 0/1 → `bool` (rusqlite reads any non-zero integer as `true`).
        name_operator_set: row.get("name_operator_set")?,
        description_operator_set: row.get("description_operator_set")?,
    })
}

/// Build a [`StatusEvent`] from a query row (`ts`, `status`, `detail` by name).
fn read_status_event(row: &rusqlite::Row<'_>) -> Result<StatusEvent, StoreError> {
    Ok(StatusEvent {
        ts: row.get("ts")?,
        status: row.get("status")?,
        detail: row.get("detail")?,
    })
}

/// Length-cap a persisted `detail` to [`MAX_DETAIL_BYTES`] on a UTF-8 char boundary
/// (never splits a code point), so an over-long secret-capable payload is bounded on disk
/// (§13). Returns a borrow when already within the cap.
fn cap_detail(detail: &str) -> &str {
    if detail.len() <= MAX_DETAIL_BYTES {
        return detail;
    }
    // Walk back to the last char boundary at or before the cap.
    let mut end = MAX_DETAIL_BYTES;
    while end > 0 && !detail.is_char_boundary(end) {
        end -= 1;
    }
    &detail[..end]
}

/// The §13 network-FS persistence override: on a network filesystem (`network_fs.is_some()`)
/// the secret-bearing `persist-argv`/`persist-detail` opt-ins are forced **off**; locally
/// they pass through unchanged. A pure function so the policy is unit-testable.
fn effective_persist_flags(
    network_fs: Option<&str>,
    persist_argv: bool,
    persist_detail: bool,
) -> (bool, bool) {
    if network_fs.is_some() {
        (false, false)
    } else {
        (persist_argv, persist_detail)
    }
}

/// Verify the migration list is `1, 2, …, n` (contiguous, ascending, from 1) — the
/// engine's precondition. A mis-edited static list (gap, reorder, duplicate) fails
/// closed here, in release builds too, *before* any DDL runs — so it can never
/// half-apply or corrupt a real database (data-loss is the worst outcome to risk).
fn validate_migration_sequence(migrations: &[Migration]) -> Result<(), StoreError> {
    for (i, m) in migrations.iter().enumerate() {
        let expected = u32::try_from(i + 1).unwrap_or(u32::MAX);
        if m.version != expected {
            return Err(StoreError::MalformedMigrations {
                index: i,
                found: m.version,
                expected,
            });
        }
    }
    Ok(())
}

/// Apply every not-yet-applied migration in [`MIGRATIONS`] to bring `conn` to the
/// latest schema; returns the resulting version. Refuses a DB from a newer build.
fn apply_migrations(conn: &mut Connection) -> Result<u32, StoreError> {
    run_migrations(conn, MIGRATIONS)
}

/// The migration engine, parameterized over the migration slice so it is exercised by
/// tests with multi-step lists (the real [`MIGRATIONS`] has a single baseline today).
///
/// The slice is first validated as `1, 2, …, n` (so the apply-if-greater loop below is
/// provably sound). Each pending migration (`version` > the DB's current `user_version`)
/// is then applied in its own transaction, with the `user_version` bump committed
/// atomically alongside the DDL. Already-applied migrations are skipped, so this is
/// idempotent and resumable.
fn run_migrations(conn: &mut Connection, migrations: &[Migration]) -> Result<u32, StoreError> {
    validate_migration_sequence(migrations)?;

    let current = user_version(conn)?;
    let latest = migrations.last().map_or(0, |m| m.version);

    // Fail closed if this DB was written by a newer Coordinator: an older binary
    // doesn't know that schema and must not operate on it.
    if current > latest {
        return Err(StoreError::FutureSchema {
            db_version: current,
            supported: latest,
        });
    }

    for m in migrations {
        if m.version > current {
            let tx = conn.transaction()?;
            tx.execute_batch(m.sql)?;
            // `user_version` lives in the DB header and is transactional — it commits
            // (or rolls back) with the DDL above, so the version never advances past a
            // migration that didn't fully apply.
            tx.pragma_update(None, "user_version", i64::from(m.version))?;
            tx.commit()?;
        }
    }

    user_version(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    // ----- migration-engine tests (in-memory; portable, no filesystem) -----

    /// The schema version this build ships (the latest [`MIGRATIONS`] entry).
    fn latest_version() -> u32 {
        MIGRATIONS.last().map_or(0, |m| m.version)
    }

    fn fresh_conn() -> Connection {
        Connection::open_in_memory().expect("in-memory db")
    }

    fn table_names(conn: &Connection) -> Vec<String> {
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .unwrap();
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        rows
    }

    #[test]
    fn the_real_migration_list_is_contiguous_and_ascending() {
        // Guards the GLOBAL RULE's structural half: versions must be 1, 2, 3, … with no
        // gaps or reorders, so `user_version` is an exact count of applied migrations.
        for (i, m) in MIGRATIONS.iter().enumerate() {
            let expected = u32::try_from(i + 1).unwrap();
            assert_eq!(
                m.version, expected,
                "MIGRATIONS[{i}] has version {} (expected {expected}) — append-only, no reorder",
                m.version
            );
            assert!(
                !m.sql.trim().is_empty(),
                "migration {} has empty SQL",
                m.version
            );
        }
        assert_eq!(latest_version(), MIGRATIONS.len() as u32);
    }

    #[test]
    fn fresh_db_migrates_to_latest_and_creates_the_schema() {
        let mut conn = fresh_conn();
        let v = apply_migrations(&mut conn).expect("migrate");
        assert_eq!(v, latest_version());
        assert_eq!(user_version(&conn).unwrap(), latest_version());

        let tables = table_names(&conn);
        for expected in ["instances", "notes", "status_events"] {
            assert!(
                tables.contains(&expected.to_string()),
                "missing table {expected}"
            );
        }
    }

    #[test]
    fn migrations_are_idempotent() {
        let mut conn = fresh_conn();
        let first = apply_migrations(&mut conn).unwrap();
        let second = apply_migrations(&mut conn).unwrap();
        assert_eq!(first, second);
        assert_eq!(second, latest_version());
    }

    #[test]
    fn a_future_schema_is_refused() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        // Pretend a newer Coordinator bumped the version past what we know.
        conn.pragma_update(None, "user_version", i64::from(latest_version() + 5))
            .unwrap();
        match apply_migrations(&mut conn) {
            Err(StoreError::FutureSchema {
                db_version,
                supported,
            }) => {
                assert_eq!(db_version, latest_version() + 5);
                assert_eq!(supported, latest_version());
            }
            other => panic!("expected FutureSchema, got {other:?}"),
        }
    }

    #[test]
    fn a_corrupt_negative_user_version_is_refused() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        // A negative header value is impossible from a crawmux write → fail closed,
        // never re-migrate a corrupt/foreign file as if fresh.
        conn.pragma_update(None, "user_version", -7_i64).unwrap();
        match user_version(&conn) {
            Err(StoreError::InvalidSchemaVersion { value }) => assert_eq!(value, -7),
            other => panic!("expected InvalidSchemaVersion, got {other:?}"),
        }
        assert!(matches!(
            apply_migrations(&mut conn),
            Err(StoreError::InvalidSchemaVersion { value: -7 })
        ));
    }

    #[test]
    fn the_engine_rejects_a_gapped_or_reordered_list() {
        // The engine must fail closed (release builds too) on a mis-edited list, before
        // touching the DB — a misordered/gapped migration set can never half-apply.
        const GAPPED: &[Migration] = &[
            Migration {
                version: 1,
                sql: "CREATE TABLE a (x INTEGER) STRICT;",
            },
            Migration {
                version: 3, // gap: 2 is missing
                sql: "CREATE TABLE b (x INTEGER) STRICT;",
            },
        ];
        const REORDERED: &[Migration] = &[
            Migration {
                version: 2,
                sql: "CREATE TABLE a (x INTEGER) STRICT;",
            },
            Migration {
                version: 1,
                sql: "CREATE TABLE b (x INTEGER) STRICT;",
            },
        ];

        for (bad, where_idx, found, expected) in
            [(GAPPED, 1usize, 3u32, 2u32), (REORDERED, 0, 2, 1)]
        {
            let mut conn = fresh_conn();
            match run_migrations(&mut conn, bad) {
                Err(StoreError::MalformedMigrations {
                    index,
                    found: f,
                    expected: e,
                }) => {
                    assert_eq!((index, f, e), (where_idx, found, expected));
                }
                other => panic!("expected MalformedMigrations, got {other:?}"),
            }
            // Nothing was applied (failed before any DDL).
            assert!(table_names(&conn).is_empty(), "no table should be created");
        }
    }

    #[test]
    fn the_engine_applies_a_multi_step_list_in_order() {
        // The real list has one baseline today; prove the *engine* applies several
        // additive steps in order, incrementally, and idempotently.
        const STEPS: &[Migration] = &[
            Migration {
                version: 1,
                sql: "CREATE TABLE t (a INTEGER) STRICT;",
            },
            Migration {
                version: 2,
                sql: "ALTER TABLE t ADD COLUMN b TEXT;",
            },
            Migration {
                version: 3,
                sql: "CREATE INDEX idx_t_a ON t (a);",
            },
        ];

        let mut conn = fresh_conn();

        // Apply only the first step, then the full list — proves incremental resume.
        let v1 = run_migrations(&mut conn, &STEPS[..1]).unwrap();
        assert_eq!(v1, 1);
        let v3 = run_migrations(&mut conn, STEPS).unwrap();
        assert_eq!(v3, 3);

        // Column `b` (added in step 2) and index `idx_t_a` (step 3) both exist.
        let cols: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info('t') ORDER BY cid")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(cols, vec!["a".to_string(), "b".to_string()]);
        let idx_count: i64 = conn
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_t_a'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(idx_count, 1);

        // Re-running the full list is a no-op.
        assert_eq!(run_migrations(&mut conn, STEPS).unwrap(), 3);
    }

    // ----- schema-shape tests -----

    #[test]
    fn instances_has_a_composite_primary_key() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        // pragma_table_info `pk` column: >0 for PK members, in key order.
        let pk: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info('instances') WHERE pk > 0 ORDER BY pk")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(pk, vec!["host_id".to_string(), "instance_id".to_string()]);
    }

    /// Insert a minimal instances row (NULL optional columns), defaulting lifecycle.
    fn insert_instance(
        conn: &Connection,
        host: &str,
        id: &str,
        lifecycle: Option<&str>,
    ) -> rusqlite::Result<usize> {
        match lifecycle {
            None => conn.execute(
                "INSERT INTO instances
                   (host_id, instance_id, program, argv_repr, cwd, first_seen, last_seen, last_status)
                 VALUES (?1, ?2, 'claude', 'claude+3', '/w', 1, 2, 'working')",
                rusqlite::params![host, id],
            ),
            Some(lc) => conn.execute(
                "INSERT INTO instances
                   (host_id, instance_id, program, argv_repr, cwd, first_seen, last_seen, last_status, lifecycle)
                 VALUES (?1, ?2, 'claude', 'claude+3', '/w', 1, 2, 'working', ?3)",
                rusqlite::params![host, id, lc],
            ),
        }
    }

    #[test]
    fn lifecycle_defaults_to_active() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        insert_instance(&conn, "h", "abc", None).unwrap();
        let lc: String = conn
            .query_row(
                "SELECT lifecycle FROM instances WHERE host_id='h' AND instance_id='abc'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(lc, "active");
    }

    #[test]
    fn lifecycle_check_constraint_rejects_unknown_values() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        for ok in ["active", "lingering", "finalized"] {
            insert_instance(&conn, "h", ok, Some(ok)).unwrap();
        }
        let err = insert_instance(&conn, "h", "bad", Some("zombie")).unwrap_err();
        // A CHECK violation surfaces as a SQLite constraint error.
        assert!(
            matches!(err, rusqlite::Error::SqliteFailure(e, _) if e.code == rusqlite::ErrorCode::ConstraintViolation),
            "expected a constraint violation, got {err:?}"
        );
    }

    #[test]
    fn duplicate_primary_key_is_rejected() {
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        insert_instance(&conn, "h", "dup", None).unwrap();
        let err = insert_instance(&conn, "h", "dup", None).unwrap_err();
        assert!(
            matches!(err, rusqlite::Error::SqliteFailure(e, _) if e.code == rusqlite::ErrorCode::ConstraintViolation),
            "expected a PK constraint violation, got {err:?}"
        );
    }

    // ----- lifecycle store-ops tests (line 73; in-memory, portable) -----

    /// A migrated in-memory Store, for testing the lifecycle ops without the on-disk
    /// secure-dir machinery (that path is covered by the on-disk tests below).
    fn in_memory_store() -> Store {
        let mut conn = Connection::open_in_memory().expect("in-memory db");
        apply_migrations(&mut conn).expect("migrate");
        Store {
            conn,
            path: PathBuf::from(":memory:"),
            network_fs: None,
        }
    }

    fn make_row(host: &str, id: &str, first_seen: i64, lifecycle: Lifecycle) -> InstanceRow {
        InstanceRow {
            host_id: host.into(),
            instance_id: id.into(),
            name: Some("alpha".into()),
            description: None,
            manual_label: None,
            program: "claude".into(),
            argv_repr: "claude+3".into(),
            cwd: "/w".into(),
            first_seen,
            last_seen: first_seen,
            last_status: "working".into(),
            exit_code: None,
            lifecycle,
            finalized_at: None,
            name_operator_set: false,
            description_operator_set: false,
        }
    }

    #[test]
    fn lifecycle_string_roundtrips_and_rejects_unknown() {
        for lc in [
            Lifecycle::Active,
            Lifecycle::Lingering,
            Lifecycle::Finalized,
        ] {
            assert_eq!(Lifecycle::from_db_str(lc.as_str()).unwrap(), lc);
        }
        assert!(matches!(
            Lifecycle::from_db_str("zombie"),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn upsert_then_get_roundtrips() {
        let s = in_memory_store();
        let row = make_row("h", "abc", 100, Lifecycle::Active);
        s.upsert_instance(&row).unwrap();
        assert_eq!(s.get_instance("h", "abc").unwrap().as_ref(), Some(&row));
        assert!(s.get_instance("h", "missing").unwrap().is_none());
    }

    #[test]
    fn upsert_preserves_first_seen_but_refreshes_live_columns() {
        let s = in_memory_store();
        s.upsert_instance(&make_row("h", "abc", 100, Lifecycle::Active))
            .unwrap();
        // Re-write with a different first_seen + advanced last_seen/status.
        let mut rewrite = make_row("h", "abc", 999, Lifecycle::Lingering);
        rewrite.last_seen = 500;
        rewrite.last_status = "exited".into();
        rewrite.exit_code = Some(0);
        s.upsert_instance(&rewrite).unwrap();

        let got = s.get_instance("h", "abc").unwrap().unwrap();
        assert_eq!(
            got.first_seen, 100,
            "first_seen is stamped once, never overwritten"
        );
        assert_eq!(got.last_seen, 500);
        assert_eq!(got.last_status, "exited");
        assert_eq!(got.exit_code, Some(0));
        assert_eq!(got.lifecycle, Lifecycle::Lingering);
    }

    #[test]
    fn finalize_exited_is_a_sticky_idempotent_marker() {
        let s = in_memory_store();
        s.upsert_instance(&make_row("h", "abc", 100, Lifecycle::Lingering))
            .unwrap();
        assert!(
            s.finalize_exited("h", "abc", 700).unwrap(),
            "first finalize transitions"
        );
        let got = s.get_instance("h", "abc").unwrap().unwrap();
        assert_eq!(got.lifecycle, Lifecycle::Finalized);
        assert_eq!(got.finalized_at, Some(700));

        // Re-finalize is a no-op and does NOT bump finalized_at.
        assert!(!s.finalize_exited("h", "abc", 999).unwrap());
        assert_eq!(
            s.get_instance("h", "abc").unwrap().unwrap().finalized_at,
            Some(700)
        );

        // Finalizing an absent row is false, not an error.
        assert!(!s.finalize_exited("h", "nope", 1).unwrap());
    }

    #[test]
    fn an_upsert_cannot_resurrect_a_finalized_row() {
        // The HIGH-r7 guarantee, enforced in SQL: once finalized, a stray write is a
        // no-op — the dismissed session cannot come back.
        let s = in_memory_store();
        s.upsert_instance(&make_row("h", "abc", 100, Lifecycle::Active))
            .unwrap();
        s.finalize_exited("h", "abc", 700).unwrap();

        let mut resurrect = make_row("h", "abc", 100, Lifecycle::Active);
        resurrect.name = Some("changed".into());
        resurrect.last_status = "starting".into();
        s.upsert_instance(&resurrect).unwrap(); // silently no-ops on the finalized row

        let got = s.get_instance("h", "abc").unwrap().unwrap();
        assert_eq!(got.lifecycle, Lifecycle::Finalized, "stays finalized");
        assert_eq!(got.finalized_at, Some(700));
        assert_eq!(
            got.name.as_deref(),
            Some("alpha"),
            "finalized row's data is immutable"
        );
        assert_eq!(
            got.last_status, "working",
            "finalized row's data is immutable"
        );
        assert!(
            s.load_dashboard().unwrap().is_empty(),
            "finalized never re-enters the dashboard"
        );
    }

    #[test]
    fn load_dashboard_returns_only_active_and_lingering_ordered_by_first_seen() {
        let s = in_memory_store();
        s.upsert_instance(&make_row("h", "c", 300, Lifecycle::Active))
            .unwrap();
        s.upsert_instance(&make_row("h", "a", 100, Lifecycle::Active))
            .unwrap();
        s.upsert_instance(&make_row("h", "b", 200, Lifecycle::Lingering))
            .unwrap();
        s.upsert_instance(&make_row("h", "z", 50, Lifecycle::Active))
            .unwrap();
        s.finalize_exited("h", "z", 60).unwrap(); // dismissed → excluded

        let ids: Vec<String> = s
            .load_dashboard()
            .unwrap()
            .into_iter()
            .map(|r| r.instance_id)
            .collect();
        assert_eq!(
            ids,
            vec!["a", "b", "c"],
            "finalized 'z' excluded; ordered by first_seen"
        );
    }

    #[test]
    fn contains_instance_protects_an_id_at_any_lifecycle() {
        let s = in_memory_store();
        assert!(!s.contains_instance("h", "abc").unwrap());
        s.upsert_instance(&make_row("h", "abc", 100, Lifecycle::Active))
            .unwrap();
        assert!(s.contains_instance("h", "abc").unwrap());
        s.finalize_exited("h", "abc", 700).unwrap();
        assert!(
            s.contains_instance("h", "abc").unwrap(),
            "a finalized id still protects against reuse (§12)"
        );
    }

    #[test]
    fn upsert_rejects_a_finalized_or_mis_stamped_row() {
        // The §12 invariant is enforced at the write boundary: upsert only ever writes a
        // live row, so finalize_exited is the sole writer of finalized/finalized_at and a
        // NULL-stamped tombstone can't be forged.
        let s = in_memory_store();

        let mut finalized = make_row("h", "a", 1, Lifecycle::Finalized);
        finalized.finalized_at = Some(2);
        assert!(matches!(
            s.upsert_instance(&finalized),
            Err(StoreError::InvalidInstanceRow(_))
        ));

        let mut live_with_ts = make_row("h", "b", 1, Lifecycle::Active);
        live_with_ts.finalized_at = Some(2);
        assert!(matches!(
            s.upsert_instance(&live_with_ts),
            Err(StoreError::InvalidInstanceRow(_))
        ));

        // Neither bad row was written.
        assert!(!s.contains_instance("h", "a").unwrap());
        assert!(!s.contains_instance("h", "b").unwrap());
    }

    #[test]
    fn read_fails_closed_on_a_broken_finalized_invariant() {
        // The schema CHECK validates the lifecycle *string* but not the finalized_at
        // pairing; a tampered/corrupt DB row is caught on read instead of surfacing a
        // malformed record. Insert raw (bypassing upsert's guard) to simulate it.
        let s = in_memory_store();
        s.conn
            .execute(
                "INSERT INTO instances
                   (host_id, instance_id, program, argv_repr, cwd, first_seen, last_seen,
                    last_status, lifecycle, finalized_at)
                 VALUES ('h', 'finNull', 'p', 'p+0', '/w', 1, 1, 'exited', 'finalized', NULL)",
                [],
            )
            .unwrap();
        assert!(matches!(
            s.get_instance("h", "finNull"),
            Err(StoreError::Corrupt(_))
        ));

        s.conn
            .execute(
                "INSERT INTO instances
                   (host_id, instance_id, program, argv_repr, cwd, first_seen, last_seen,
                    last_status, lifecycle, finalized_at)
                 VALUES ('h', 'liveTs', 'p', 'p+0', '/w', 1, 1, 'working', 'active', 99)",
                [],
            )
            .unwrap();
        assert!(matches!(
            s.get_instance("h", "liveTs"),
            Err(StoreError::Corrupt(_))
        ));
    }

    // ----- status-history + persistence-policy tests (line 74) -----

    fn column_names(conn: &Connection, table: &str) -> Vec<String> {
        conn.prepare(&format!(
            "SELECT name FROM pragma_table_info('{table}') ORDER BY cid"
        ))
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
    }

    #[test]
    fn migration_0002_adds_the_detail_column() {
        // Apply only through 0002 (not the whole list) so this asserts exactly what 0002
        // contributes — later migrations append further columns/versions.
        let mut conn = fresh_conn();
        let v = run_migrations(&mut conn, &MIGRATIONS[..2]).unwrap();
        assert_eq!(
            v, 2,
            "the additive persist-detail migration bumps to version 2"
        );
        assert!(
            column_names(&conn, "status_events").contains(&"detail".to_string()),
            "migration 0002 adds status_events.detail"
        );
    }

    #[test]
    fn an_existing_v1_database_upgrades_to_v2_preserving_rows() {
        // Simulate a real on-disk v1 DB (only migration 0001 applied), with a pre-v2
        // status_events row that has no `detail` column, then upgrade.
        let mut conn = fresh_conn();
        let v1 = run_migrations(&mut conn, &MIGRATIONS[..1]).unwrap();
        assert_eq!(v1, 1);
        assert!(!column_names(&conn, "status_events").contains(&"detail".to_string()));
        conn.execute(
            "INSERT INTO status_events (host_id, instance_id, ts, status)
             VALUES ('h', 'a', 10, 'working')",
            [],
        )
        .unwrap();

        // Upgrade v1 → v2 (the additive migration runs; v1 is skipped). Apply only through
        // 0002 so the assertion targets exactly the v1→v2 transition.
        let v2 = run_migrations(&mut conn, &MIGRATIONS[..2]).unwrap();
        assert_eq!(v2, 2);
        assert!(column_names(&conn, "status_events").contains(&"detail".to_string()));
        // The pre-existing row survived and its new `detail` reads NULL.
        let (status, detail): (String, Option<String>) = conn
            .query_row(
                "SELECT status, detail FROM status_events WHERE host_id='h' AND instance_id='a'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(status, "working");
        assert_eq!(detail, None, "back-filled column is NULL on the old row");
    }

    #[test]
    fn migration_0003_adds_the_operator_provenance_columns() {
        let mut conn = fresh_conn();
        let v = apply_migrations(&mut conn).unwrap();
        assert_eq!(v, 3, "the additive provenance migration bumps to version 3");
        let cols = column_names(&conn, "instances");
        assert!(
            cols.contains(&"name_operator_set".to_string())
                && cols.contains(&"description_operator_set".to_string()),
            "migration 0003 adds the two provenance columns"
        );
    }

    #[test]
    fn an_existing_v2_database_upgrades_to_v3_defaulting_provenance_false() {
        // Simulate a real on-disk v2 DB (migrations 0001+0002 applied) with a pre-v3 instance
        // row that has no provenance columns, then upgrade — the back-filled flags must be 0
        // (host provenance) so an old operator-renamed row does not falsely read operator-set.
        let mut conn = fresh_conn();
        let v2 = run_migrations(&mut conn, &MIGRATIONS[..2]).unwrap();
        assert_eq!(v2, 2);
        assert!(!column_names(&conn, "instances").contains(&"name_operator_set".to_string()));
        insert_instance(&conn, "h", "old", None).unwrap();

        let v3 = apply_migrations(&mut conn).unwrap();
        assert_eq!(v3, 3);
        let (n, d): (i64, i64) = conn
            .query_row(
                "SELECT name_operator_set, description_operator_set
                 FROM instances WHERE host_id='h' AND instance_id='old'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (n, d),
            (0, 0),
            "back-filled provenance defaults to host (0)"
        );
    }

    #[test]
    fn upsert_round_trips_operator_provenance() {
        // D17: the operator-set flags survive an upsert→get round-trip, and (like the live
        // columns) they refresh on a re-write so a later operator edit is not lost.
        let s = in_memory_store();
        let mut row = make_row("h", "abc", 100, Lifecycle::Active);
        row.name_operator_set = true;
        s.upsert_instance(&row).unwrap();
        let got = s.get_instance("h", "abc").unwrap().unwrap();
        assert!(got.name_operator_set);
        assert!(!got.description_operator_set);

        // A re-write that newly operator-sets the description is reflected.
        let mut rewrite = make_row("h", "abc", 100, Lifecycle::Active);
        rewrite.name_operator_set = true;
        rewrite.description_operator_set = true;
        s.upsert_instance(&rewrite).unwrap();
        let got = s.get_instance("h", "abc").unwrap().unwrap();
        assert!(got.name_operator_set && got.description_operator_set);
    }

    // ----- operator-notes tests (line 81) -----

    #[test]
    fn upsert_then_load_notes_round_trips() {
        let s = in_memory_store();
        s.upsert_note("h", "a", "first note", 100).unwrap();
        s.upsert_note("h", "b", "second note", 200).unwrap();
        let mut notes = s.load_notes().unwrap();
        notes.sort();
        assert_eq!(
            notes,
            vec![
                ("h".to_string(), "a".to_string(), "first note".to_string()),
                ("h".to_string(), "b".to_string(), "second note".to_string()),
            ]
        );
    }

    #[test]
    fn upsert_note_replaces_and_empty_clears() {
        let s = in_memory_store();
        s.upsert_note("h", "a", "v1", 100).unwrap();
        s.upsert_note("h", "a", "v2", 200).unwrap(); // replace
        assert_eq!(
            s.load_notes().unwrap(),
            vec![("h".to_string(), "a".to_string(), "v2".to_string())]
        );
        // An empty note deletes the row (the "remove the note" affordance).
        s.upsert_note("h", "a", "", 300).unwrap();
        assert!(
            s.load_notes().unwrap().is_empty(),
            "an empty note clears the row, so nothing reloads after a restart"
        );
        // Clearing an absent note is a harmless no-op.
        s.upsert_note("h", "missing", "", 400).unwrap();
    }

    #[test]
    fn finalize_reaps_the_operator_note() {
        // A finalized (dismissed) instance is gone from the dashboard forever, so its note is
        // dead data — finalize_exited must reap it so it cannot linger on disk or reload.
        let s = in_memory_store();
        s.upsert_instance(&make_row("h", "abc", 100, Lifecycle::Lingering))
            .unwrap();
        s.upsert_note("h", "abc", "context for abc", 150).unwrap();
        assert_eq!(s.load_notes().unwrap().len(), 1);

        assert!(s.finalize_exited("h", "abc", 200).unwrap());
        assert!(
            s.load_notes().unwrap().is_empty(),
            "finalizing reaps the operator note"
        );

        // A note for a different instance is untouched by an unrelated finalize.
        s.upsert_instance(&make_row("h", "keep", 100, Lifecycle::Lingering))
            .unwrap();
        s.upsert_note("h", "keep", "still here", 250).unwrap();
        s.upsert_instance(&make_row("h", "other", 100, Lifecycle::Lingering))
            .unwrap();
        assert!(s.finalize_exited("h", "other", 300).unwrap());
        assert_eq!(
            s.load_notes().unwrap(),
            vec![(
                "h".to_string(),
                "keep".to_string(),
                "still here".to_string()
            )],
            "only the finalized instance's note is reaped"
        );
    }

    #[test]
    fn provenance_check_constraint_rejects_out_of_range_values() {
        // The CHECK fails closed on a corrupt/tampered provenance value (STRICT enforces the
        // INTEGER type but not the 0/1 boolean range).
        let mut conn = fresh_conn();
        apply_migrations(&mut conn).unwrap();
        insert_instance(&conn, "h", "abc", None).unwrap();
        let err = conn
            .execute(
                "UPDATE instances SET name_operator_set = 2 WHERE host_id='h' AND instance_id='abc'",
                [],
            )
            .unwrap_err();
        assert!(
            matches!(err, rusqlite::Error::SqliteFailure(e, _) if e.code == rusqlite::ErrorCode::ConstraintViolation),
            "a non-0/1 provenance value is rejected by the CHECK, got {err:?}"
        );
    }

    #[test]
    fn append_and_get_history_is_chronological() {
        let s = in_memory_store();
        s.append_status_event("h", "a", 100, "starting", None)
            .unwrap();
        s.append_status_event("h", "a", 200, "working", None)
            .unwrap();
        s.append_status_event("h", "a", 300, "idle", None).unwrap();
        // A different instance's events must not leak in.
        s.append_status_event("h", "b", 150, "working", None)
            .unwrap();

        let hist = s.get_history("h", "a", None).unwrap();
        let statuses: Vec<&str> = hist.iter().map(|e| e.status.as_str()).collect();
        assert_eq!(statuses, vec!["starting", "working", "idle"]);
        assert_eq!(
            hist.iter().map(|e| e.ts).collect::<Vec<_>>(),
            vec![100, 200, 300]
        );
    }

    #[test]
    fn get_history_limit_returns_the_most_recent_in_chronological_order() {
        let s = in_memory_store();
        for (i, st) in ["s0", "s1", "s2", "s3", "s4"].iter().enumerate() {
            s.append_status_event("h", "a", 100 + i as i64, st, None)
                .unwrap();
        }
        let hist = s.get_history("h", "a", Some(2)).unwrap();
        let statuses: Vec<&str> = hist.iter().map(|e| e.status.as_str()).collect();
        assert_eq!(
            statuses,
            vec!["s3", "s4"],
            "two most-recent, still chronological"
        );
    }

    #[test]
    fn append_status_event_persists_and_caps_detail() {
        let s = in_memory_store();
        // 1000 × '€' (3 bytes each) = 3000 bytes, over the 2048 cap.
        let big: String = "€".repeat(1000);
        s.append_status_event("h", "a", 1, "working", Some(&big))
            .unwrap();
        s.append_status_event("h", "a", 2, "idle", None).unwrap();

        let hist = s.get_history("h", "a", None).unwrap();
        let d0 = hist[0].detail.as_ref().unwrap();
        assert!(
            d0.len() <= MAX_DETAIL_BYTES,
            "detail capped to {MAX_DETAIL_BYTES}"
        );
        assert!(
            d0.chars().all(|c| c == '€'),
            "cap is UTF-8 boundary-safe (no split code point)"
        );
        assert!(
            big.starts_with(d0.as_str()),
            "cap is a prefix of the original"
        );
        assert_eq!(hist[1].detail, None, "None detail stays NULL");
    }

    #[test]
    fn prune_history_by_age_drops_old_events() {
        let s = in_memory_store();
        let now = 10 * MS_PER_DAY;
        s.append_status_event("h", "a", now - 5 * MS_PER_DAY, "old", None)
            .unwrap();
        s.append_status_event("h", "a", now - 2 * MS_PER_DAY, "recent", None)
            .unwrap();
        // Keep 3 days; the 5-day-old event is pruned, the 2-day-old kept.
        let deleted = s.prune_history("h", "a", Some(3), None, now).unwrap();
        assert_eq!(deleted, 1);
        let statuses: Vec<String> = s
            .get_history("h", "a", None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        assert_eq!(statuses, vec!["recent"]);
    }

    #[test]
    fn prune_history_by_count_keeps_most_recent() {
        let s = in_memory_store();
        for i in 0..5 {
            s.append_status_event("h", "a", 100 + i, &format!("s{i}"), None)
                .unwrap();
        }
        let deleted = s.prune_history("h", "a", None, Some(2), 0).unwrap();
        assert_eq!(deleted, 3);
        let statuses: Vec<String> = s
            .get_history("h", "a", None)
            .unwrap()
            .into_iter()
            .map(|e| e.status)
            .collect();
        assert_eq!(statuses, vec!["s3", "s4"]);
    }

    #[test]
    fn prune_history_with_no_bounds_keeps_everything() {
        let s = in_memory_store();
        for i in 0..4 {
            s.append_status_event("h", "a", 100 + i, "s", None).unwrap();
        }
        assert_eq!(s.prune_history("h", "a", None, None, 0).unwrap(), 0);
        assert_eq!(s.get_history("h", "a", None).unwrap().len(), 4);
    }

    #[test]
    fn prune_history_is_isolated_to_the_target_instance() {
        // Pruning (h,a) must not touch a sibling instance (h,b) or another host (h2,a).
        let s = in_memory_store();
        for i in 0..5 {
            s.append_status_event("h", "a", 100 + i, "a", None).unwrap();
            s.append_status_event("h", "b", 100 + i, "b", None).unwrap();
            s.append_status_event("h2", "a", 100 + i, "c", None)
                .unwrap();
        }
        // Both bounds, only against (h,a).
        let deleted = s
            .prune_history("h", "a", Some(1), Some(2), 100 + 4)
            .unwrap();
        assert_eq!(deleted, 3, "5 → keep most-recent 2 of (h,a)");
        assert_eq!(s.get_history("h", "a", None).unwrap().len(), 2);
        assert_eq!(
            s.get_history("h", "b", None).unwrap().len(),
            5,
            "sibling instance untouched"
        );
        assert_eq!(
            s.get_history("h2", "a", None).unwrap().len(),
            5,
            "other host untouched"
        );
    }

    #[test]
    fn effective_persist_flags_pass_through_locally_but_disable_on_network_fs() {
        // Local: untouched.
        assert_eq!(effective_persist_flags(None, true, true), (true, true));
        assert_eq!(effective_persist_flags(None, false, true), (false, true));
        // Network FS: both forced off regardless of config.
        assert_eq!(
            effective_persist_flags(Some("NFS"), true, true),
            (false, false)
        );
        assert_eq!(
            effective_persist_flags(Some("CIFS/SMB"), true, false),
            (false, false)
        );
    }

    #[test]
    fn effective_persist_applies_the_network_fs_override() {
        // Local store (in_memory has network_fs = None): config honored.
        let local = in_memory_store();
        let eff = local.effective_persist(true, true);
        assert_eq!(
            (eff.persist_argv, eff.persist_detail, eff.network_fs),
            (true, true, None)
        );
        assert!(local.network_fs_warning().is_none());

        // A store that detected a network FS: both disabled, warning surfaced.
        let mut conn = Connection::open_in_memory().unwrap();
        apply_migrations(&mut conn).unwrap();
        let netfs = Store {
            conn,
            path: PathBuf::from(":memory:"),
            network_fs: Some("NFS"),
        };
        let eff = netfs.effective_persist(true, true);
        assert_eq!(
            (eff.persist_argv, eff.persist_detail, eff.network_fs),
            (false, false, Some("NFS"))
        );
        assert_eq!(netfs.network_fs_warning(), Some("NFS"));
    }

    // ----- on-disk security tests (need a secure 0700 base; skip if absent) -----

    /// A secure 0700 ancestor for the anchor walk, or `None` to skip (mirrors the
    /// `fsval` tests: the system tempdir is 1777 and fails the ancestor check, so we
    /// anchor under `$XDG_RUNTIME_DIR` when it itself validates).
    fn secure_base() -> Option<PathBuf> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        fsval::validate_dir(&base).ok()?;
        Some(base)
    }

    struct TmpDir {
        root: PathBuf,
    }
    impl TmpDir {
        fn new(base: &Path, tag: &str) -> Self {
            let root = base.join(format!("crawmux-store-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).unwrap();
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
            Self { root }
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    macro_rules! base_or_skip {
        () => {
            match secure_base() {
                Some(b) => b,
                None => {
                    eprintln!("skip: no secure $XDG_RUNTIME_DIR for the on-disk store test");
                    return;
                }
            }
        };
    }

    #[test]
    fn open_creates_a_0600_db_in_a_0700_dir_at_the_latest_version() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "open");
        let state = t.root.join("crawmux");

        let store = Store::open(&state).expect("open store");
        assert_eq!(store.schema_version().unwrap(), latest_version());
        assert_eq!(store.path(), state.join(DB_FILE_NAME));

        let dir_mode = std::fs::metadata(&state).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700, "state dir must be 0700");
        let db_mode = std::fs::metadata(store.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(db_mode, 0o600, "db file must be 0600");

        // The connection is usable (schema present).
        let n: i64 = store
            .conn
            .query_row("SELECT count(*) FROM instances", [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0);
    }

    #[test]
    fn reopen_preserves_data_and_version() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "reopen");
        let state = t.root.join("crawmux");

        {
            let store = Store::open(&state).unwrap();
            insert_instance(&store.conn, "h", "keep", None).unwrap();
        } // drop → close

        let store = Store::open(&state).expect("reopen");
        assert_eq!(store.schema_version().unwrap(), latest_version());
        let n: i64 = store
            .conn
            .query_row(
                "SELECT count(*) FROM instances WHERE instance_id='keep'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "row from the first open must survive a reopen");
    }

    #[test]
    fn open_refuses_a_symlinked_db_path() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "symdb");
        let state = t.root.join("crawmux");
        // Create the state dir ourselves and plant a symlink where the DB belongs.
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
        let elsewhere = t.root.join("real-target");
        std::fs::write(&elsewhere, b"").unwrap();
        std::os::unix::fs::symlink(&elsewhere, state.join(DB_FILE_NAME)).unwrap();

        match Store::open(&state) {
            Err(StoreError::DbFile(_)) => {} // O_NOFOLLOW → fails closed
            other => panic!("expected DbFile (symlink) error, got {other:?}"),
        }
    }

    #[test]
    fn open_refuses_a_group_writable_state_dir() {
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "perm");
        let state = t.root.join("crawmux");
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o770)).unwrap();
        match Store::open(&state) {
            Err(StoreError::Dir(_)) => {} // anchor walk rejects non-0700 target
            other => panic!("expected Dir (insecure) error, got {other:?}"),
        }
    }

    #[test]
    fn dismissed_session_does_not_reappear_after_restart() {
        // The §18 HIGH-r7 DoD assertion, end-to-end across a real reopen: a dismissed
        // (finalized) session is absent from the restored dashboard, yet its id is still
        // protected against reuse.
        let base = base_or_skip!();
        let t = TmpDir::new(&base, "restart");
        let state = t.root.join("crawmux");

        {
            let s = Store::open(&state).unwrap();
            s.upsert_instance(&make_row("h", "live", 100, Lifecycle::Active))
                .unwrap();
            s.upsert_instance(&make_row("h", "gone", 200, Lifecycle::Lingering))
                .unwrap();
            s.finalize_exited("h", "gone", 250).unwrap(); // operator Dismiss
        } // Coordinator "restart" → drop/close

        let s = Store::open(&state).expect("reopen after restart");
        let ids: Vec<String> = s
            .load_dashboard()
            .unwrap()
            .into_iter()
            .map(|r| r.instance_id)
            .collect();
        assert_eq!(ids, vec!["live"], "dismissed 'gone' must not reappear");
        assert!(
            s.contains_instance("h", "gone").unwrap(),
            "but its id is still reserved (no reuse / audit)"
        );
    }
}
