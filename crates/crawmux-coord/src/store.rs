//! The Coordinator's durable record: an embedded SQLite database (D11, spec §12).
//!
//! Live state is authoritative **in memory** (the [`crate::registry::Registry`]);
//! this Store is the durable copy that survives a Coordinator restart — instance
//! metadata, operator notes, and a status-event history. On restart the Coordinator
//! reloads only `active`/`lingering` rows into the dashboard; `finalized` rows are
//! retained **solely** for id-no-reuse + audit (the lifecycle marker — line 73).
//!
//! ## What this module owns (M4 line 72)
//! Schema **creation + versioning** only: the three tables ([`instances`], [`notes`],
//! [`status_events`]), the `PRAGMA user_version` migration runner, and the secure
//! on-disk footprint (0600 DB inside the 0700 state dir, §13). The store *operations*
//! — `GetHistory`, retention, the `persist-argv`/`persist-detail` switches, and the
//! load-into-Registry on startup — land in later M4 items (74/73); this module
//! deliberately exposes only `open` + `schema_version` so those build on a verified,
//! versioned schema.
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
//! The schema is created in-code as an **append-only** list of [`Migration`]s keyed by
//! `PRAGMA user_version`. **Never edit, reorder, or delete a released migration** — a
//! shipped DB has already applied it; changing it would silently diverge real
//! databases from the code. Schema changes are *only* ever a **new** migration
//! appended to [`MIGRATIONS`] with the next version (additive DDL: `CREATE TABLE`,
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

/// The append-only migration list. **GLOBAL RULE: never edit a released entry — only
/// append.** The last entry's `version` is the current schema version.
const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    sql: MIGRATION_0001_BASELINE,
}];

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
    /// The static [`MIGRATIONS`] list is not `1, 2, …, n` contiguous-ascending — a
    /// build/programming error caught before any DDL runs (fails closed in release too,
    /// so a mis-edited list can never half-apply or corrupt a real database).
    MalformedMigrations {
        index: usize,
        found: u32,
        expected: u32,
    },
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
            | Self::MalformedMigrations { .. } => None,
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

        Ok(Self { conn, path })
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
}

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // `Connection` isn't `Debug`; surface the durable identity instead.
        f.debug_struct("Store").field("path", &self.path).finish()
    }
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
}
