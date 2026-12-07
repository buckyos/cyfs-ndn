use crate::gc_types::*;
use log::{debug, warn};
use ndn_lib::{ChunkId, KnownStandardObject, NdnError, NdnResult, ObjId};
use rusqlite::types::{FromSql, FromSqlError, ToSql, ValueRef};
use rusqlite::{ffi, params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::cell::Cell;
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// Lock-wait budget of one write call, shared by in-process admission and
// SQLite's cross-connection/process write lock. It is not a deadline for the
// entire API call.
const WRITE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);

// SQLite's default busy handler backs off to one retry per 100ms. Writers that
// commit back-to-back release the lock for only microseconds, so such a waiter
// can starve for the whole budget. Retry at ~1ms (jittered) instead.
const BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(1);

thread_local! {
    // Deadline of the write call running on this thread. SQLite invokes the
    // busy handler synchronously on the thread executing the statement.
    static WRITE_DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
}

fn busy_handler(attempt: i32) -> bool {
    let remaining = match WRITE_DEADLINE.get() {
        Some(deadline) => deadline.saturating_duration_since(Instant::now()),
        // Statements outside a write call budget their sleeps like SQLite's
        // own handler does.
        None => WRITE_LOCK_TIMEOUT.saturating_sub(BUSY_RETRY_INTERVAL * attempt.max(0) as u32),
    };
    if remaining.is_zero() {
        return false;
    }
    // Sleep 0.5–1.5ms so retries do not alias with another writer's cadence.
    let jitter = RandomState::new().hash_one(attempt) % 1000;
    let delay = BUSY_RETRY_INTERVAL / 2 + Duration::from_micros(jitter);
    std::thread::sleep(delay.min(remaining));
    true
}

fn database_busy() -> NdnError {
    NdnError::SqliteError {
        code: ffi::SQLITE_BUSY,
        extended_code: ffi::SQLITE_BUSY,
        message: "database is locked".to_string(),
    }
}

type WriteGate = parking_lot::Mutex<()>;

/// Process-wide write gate shared by every connection to the same database file.
fn shared_write_gate(db_path: &str) -> Arc<WriteGate> {
    static GATES: OnceLock<Mutex<HashMap<PathBuf, Weak<WriteGate>>>> = OnceLock::new();
    // `:memory:` and other non-file databases are private to their connection.
    let Ok(path) = std::fs::canonicalize(db_path) else {
        return Arc::new(WriteGate::new(()));
    };
    let mut gates = GATES.get_or_init(Default::default).lock().unwrap();
    if let Some(gate) = gates.get(&path).and_then(Weak::upgrade) {
        return gate;
    }
    gates.retain(|_, gate| gate.strong_count() > 0);
    let gate = Arc::new(WriteGate::new(()));
    gates.insert(path, Arc::downgrade(&gate));
    gate
}

/// In-process write admission, held until the write statement or transaction
/// finishes. Writers in one process queue FIFO here instead of polling
/// SQLite's lock, which only arbitrates between processes.
struct WriteAdmission<'a> {
    guard: Option<parking_lot::MutexGuard<'a, ()>>,
}

impl Drop for WriteAdmission<'_> {
    fn drop(&mut self) {
        WRITE_DEADLINE.set(None);
        if let Some(guard) = self.guard.take() {
            // Hand the gate to the longest waiter; an unfair unlock would let
            // this thread's next write barge ahead of it.
            parking_lot::MutexGuard::unlock_fair(guard);
        }
    }
}

/// IMMEDIATE transaction holding write admission. Fields drop in declaration
/// order, so an uncommitted transaction rolls back before the gate is passed on.
struct WriteTransaction<'a> {
    tx: Transaction<'a>,
    _admission: WriteAdmission<'a>,
}

impl<'a> std::ops::Deref for WriteTransaction<'a> {
    type Target = Transaction<'a>;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl WriteTransaction<'_> {
    fn commit(self) -> rusqlite::Result<()> {
        self.tx.commit()
    }
}

fn db_error(error: rusqlite::Error) -> NdnError {
    match error {
        rusqlite::Error::SqliteFailure(code, detail) => NdnError::SqliteError {
            code: code.extended_code & 0xff,
            extended_code: code.extended_code,
            message: detail.unwrap_or_else(|| code.to_string()),
        },
        other => NdnError::DbError(other.to_string()),
    }
}

fn unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ────────────────────────────────────────────────────────────────
// ChunkLocalInfo / ChunkStoreState
// ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ChunkLocalInfo {
    #[serde(skip_serializing, default)]
    pub path: String,
    pub qcid: String,
    /// Size of the complete backing file, not the linked range/chunk size.
    pub source_file_size: u64,
    /// Backing file modification time as nanoseconds since Unix epoch.
    pub last_modify_time_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub range: Option<Range<u64>>,
}

impl Default for ChunkLocalInfo {
    fn default() -> Self {
        Self {
            path: String::new(),
            qcid: String::new(),
            source_file_size: 0,
            last_modify_time_ns: 0,
            range: None,
        }
    }
}

impl ChunkLocalInfo {
    pub fn modified_time_ns(metadata: &std::fs::Metadata) -> u64 {
        metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .and_then(|duration| u64::try_from(duration.as_nanos()).ok())
            .unwrap_or(0)
    }

    pub fn new(
        path: String,
        qcid: String,
        metadata: &std::fs::Metadata,
        range: Option<Range<u64>>,
    ) -> Self {
        Self {
            path,
            qcid,
            source_file_size: metadata.len(),
            last_modify_time_ns: Self::modified_time_ns(metadata),
            range,
        }
    }

    pub fn matches_metadata(&self, metadata: &std::fs::Metadata) -> bool {
        self.last_modify_time_ns != 0
            && self.source_file_size == metadata.len()
            && self.last_modify_time_ns == Self::modified_time_ns(metadata)
    }

    pub fn create_by_info_str(path: String, info_str: &str) -> NdnResult<Self> {
        let mut local_info: ChunkLocalInfo =
            serde_json::from_str(info_str).map_err(|e| NdnError::InvalidParam(e.to_string()))?;
        local_info.path = path;
        Ok(local_info)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ChunkStoreState {
    New,
    Completed,
    Disabled,
    NotExist,
    LocalLink(ChunkLocalInfo),
    SameAs(ObjId),
}

impl ChunkStoreState {
    pub fn from_str(s: &str) -> Option<Self> {
        Some(match s {
            "new" => ChunkStoreState::New,
            "completed" => ChunkStoreState::Completed,
            "disabled" => ChunkStoreState::Disabled,
            "not_exist" => ChunkStoreState::NotExist,
            "local_link" => ChunkStoreState::LocalLink(ChunkLocalInfo::default()),
            // SameAs target will be filled from local_info column when reading
            "same_as" => ChunkStoreState::SameAs(ObjId::new_by_raw(String::new(), Vec::new())),
            _ => return None,
        })
    }

    pub fn to_str(&self) -> String {
        match self {
            ChunkStoreState::New => "new".to_string(),
            ChunkStoreState::Completed => "completed".to_string(),
            ChunkStoreState::Disabled => "disabled".to_string(),
            ChunkStoreState::NotExist => "not_exist".to_string(),
            ChunkStoreState::LocalLink(_) => "local_link".to_string(),
            ChunkStoreState::SameAs(_) => "same_as".to_string(),
        }
    }

    pub fn can_open_reader(&self) -> bool {
        matches!(
            self,
            ChunkStoreState::Completed | ChunkStoreState::LocalLink(_) | ChunkStoreState::SameAs(_)
        )
    }

    pub fn can_open_writer(&self) -> bool {
        matches!(self, ChunkStoreState::New | ChunkStoreState::NotExist)
    }

    pub fn is_local_link(&self) -> bool {
        matches!(self, ChunkStoreState::LocalLink(_))
    }

    pub fn is_same_as(&self) -> bool {
        matches!(self, ChunkStoreState::SameAs(_))
    }
}

impl ToSql for ChunkStoreState {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        let s = match self {
            ChunkStoreState::New => "new",
            ChunkStoreState::Completed => "completed",
            ChunkStoreState::Disabled => "disabled",
            ChunkStoreState::NotExist => "not_exist",
            ChunkStoreState::LocalLink(_) => "local_link",
            ChunkStoreState::SameAs(_) => "same_as",
        };
        Ok(s.into())
    }
}

impl FromSql for ChunkStoreState {
    fn column_result(value: ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        let s = value.as_str()?;
        ChunkStoreState::from_str(s).ok_or_else(|| {
            FromSqlError::Other(
                format!(
                    "unsupported chunk_state {s:?}, expected one of new, completed, disabled, not_exist, local_link, same_as"
                )
                .into(),
            )
        })
    }
}

// ────────────────────────────────────────────────────────────────
// ChunkItem
// ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct ChunkItem {
    pub chunk_id: ChunkId,
    pub chunk_size: u64,
    pub chunk_state: ChunkStoreState,
    pub create_time: u64,
    pub update_time: u64,
}

impl ChunkItem {
    pub fn new(chunk_id: &ChunkId, chunk_size: u64) -> Self {
        let now_time = unix_timestamp();
        Self {
            chunk_id: chunk_id.clone(),
            chunk_size,
            chunk_state: ChunkStoreState::New,
            create_time: now_time,
            update_time: now_time,
        }
    }

    pub fn new_completed(chunk_id: &ChunkId, chunk_size: u64) -> Self {
        let mut result = Self::new(chunk_id, chunk_size);
        result.chunk_state = ChunkStoreState::Completed;
        result
    }

    pub fn new_local_file(
        chunk_id: &ChunkId,
        chunk_size: u64,
        chunk_local_info: &ChunkLocalInfo,
    ) -> Self {
        let mut result = Self::new(chunk_id, chunk_size);
        result.chunk_state = ChunkStoreState::LocalLink(chunk_local_info.clone());
        result
    }
}

// ────────────────────────────────────────────────────────────────
// NamedLocalStoreDB
// ────────────────────────────────────────────────────────────────

pub struct NamedLocalStoreDB {
    pub db_path: String,
    conn: Mutex<Connection>,
    write_gate: Arc<WriteGate>,
}

impl NamedLocalStoreDB {
    pub fn new(db_path: String) -> NdnResult<Self> {
        debug!("NamedLocalStoreDB: new db path: {}", db_path);
        let conn = Connection::open(&db_path).map_err(|e| {
            warn!("NamedLocalStoreDB: open db failed! {}", e.to_string());
            db_error(e)
        })?;

        // Make the contention policy explicit, including single-statement writes.
        conn.busy_handler(Some(busy_handler)).map_err(db_error)?;

        // Enable WAL for better concurrent read performance
        conn.execute_batch("PRAGMA journal_mode=WAL;")
            .map_err(db_error)?;

        let write_gate = shared_write_gate(&db_path);
        let db = Self {
            db_path,
            conn: Mutex::new(conn),
            write_gate,
        };
        db.init_tables()?;
        Ok(db)
    }

    /// Admit one write call: wait FIFO behind other writers to this file in
    /// this process, then let SQLite's busy handler wait for other processes,
    /// both within one WRITE_LOCK_TIMEOUT budget. Every write must hold this.
    fn admit_writer(&self) -> NdnResult<WriteAdmission<'_>> {
        let deadline = Instant::now() + WRITE_LOCK_TIMEOUT;
        let guard = self
            .write_gate
            .try_lock_until(deadline)
            .ok_or_else(database_busy)?;
        WRITE_DEADLINE.set(Some(deadline));
        Ok(WriteAdmission { guard: Some(guard) })
    }

    /// Acquire SQLite's cross-connection/process write lock before any reads.
    /// DEFERRED read-then-write transactions can fail to upgrade a WAL snapshot
    /// even with a busy timeout. IMMEDIATE waits at admission instead; once it
    /// succeeds, reads and writes share the current, exclusively writable state.
    /// A timeout is returned to the caller without replaying partial statements.
    fn write_transaction<'a>(
        &'a self,
        conn: &'a mut Connection,
    ) -> NdnResult<WriteTransaction<'a>> {
        let admission = self.admit_writer()?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        Ok(WriteTransaction {
            tx,
            _admission: admission,
        })
    }

    fn init_tables(&self) -> NdnResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "
            -- Objects table (extended with GC columns)
            CREATE TABLE IF NOT EXISTS objects (
                obj_id             TEXT PRIMARY KEY,
                obj_type           TEXT NOT NULL,
                obj_data           TEXT,
                create_time        INTEGER NOT NULL,
                last_access_time   INTEGER NOT NULL,
                state              TEXT    NOT NULL DEFAULT 'present',
                eviction_class     INTEGER NOT NULL DEFAULT 0,
                fs_anchor_count    INTEGER NOT NULL DEFAULT 0,
                logical_size       INTEGER NOT NULL DEFAULT 0,
                owned_bytes        INTEGER NOT NULL DEFAULT 0,
                children_expanded  INTEGER NOT NULL DEFAULT 0,
                home_epoch         INTEGER
            );

            -- Chunk items table (extended with GC columns)
            CREATE TABLE IF NOT EXISTS chunk_items (
                chunk_id           TEXT PRIMARY KEY,
                chunk_size         INTEGER NOT NULL,
                chunk_state        TEXT NOT NULL,
                local_path         TEXT,
                local_info         TEXT,
                create_time        INTEGER NOT NULL,
                update_time        INTEGER NOT NULL,
                state              TEXT    NOT NULL DEFAULT 'present',
                last_access_time   INTEGER NOT NULL DEFAULT 0,
                eviction_class     INTEGER NOT NULL DEFAULT 0,
                fs_anchor_count    INTEGER NOT NULL DEFAULT 0,
                logical_size       INTEGER NOT NULL DEFAULT 0,
                owned_bytes        INTEGER NOT NULL DEFAULT 0,
                children_expanded  INTEGER NOT NULL DEFAULT 0,
                home_epoch         INTEGER
            );

            -- Incoming references: only written by anchored cascade
            CREATE TABLE IF NOT EXISTS incoming_refs (
                referee        TEXT NOT NULL,
                referrer       TEXT NOT NULL,
                declared_epoch INTEGER NOT NULL,
                created_at     INTEGER NOT NULL,
                PRIMARY KEY (referee, referrer)
            );

            -- Edge outbox: durable cross-bucket side effects
            CREATE TABLE IF NOT EXISTS edge_outbox (
                seq          INTEGER PRIMARY KEY AUTOINCREMENT,
                op           TEXT NOT NULL,
                referee      TEXT NOT NULL,
                referrer     TEXT NOT NULL,
                target_epoch INTEGER NOT NULL,
                created_at   INTEGER NOT NULL,
                attempts     INTEGER NOT NULL DEFAULT 0,
                next_try_at  INTEGER NOT NULL DEFAULT 0
            );

            -- Pins
            CREATE TABLE IF NOT EXISTS pins (
                obj_id         TEXT NOT NULL,
                owner          TEXT NOT NULL,
                scope          TEXT NOT NULL,
                cascade_state  TEXT NOT NULL DEFAULT 'Pending',
                created_at     INTEGER NOT NULL,
                expires_at     INTEGER,
                PRIMARY KEY (obj_id, owner)
            );

            -- FS anchors
            CREATE TABLE IF NOT EXISTS fs_anchors (
                obj_id         TEXT    NOT NULL,
                inode_id       INTEGER NOT NULL,
                field_tag      INTEGER NOT NULL,
                cascade_state  TEXT    NOT NULL DEFAULT 'Pending',
                created_at     INTEGER NOT NULL,
                PRIMARY KEY (obj_id, inode_id, field_tag)
            );

            -- Indexes
            CREATE INDEX IF NOT EXISTS objects_lru_present
                ON objects(eviction_class, state, last_access_time);
            CREATE INDEX IF NOT EXISTS chunk_items_lru_present
                ON chunk_items(eviction_class, state, last_access_time);
            CREATE INDEX IF NOT EXISTS incoming_refs_by_referee
                ON incoming_refs(referee);
            CREATE INDEX IF NOT EXISTS edge_outbox_ready
                ON edge_outbox(next_try_at);
            CREATE INDEX IF NOT EXISTS pins_by_owner
                ON pins(owner);
            CREATE INDEX IF NOT EXISTS pins_by_expire
                ON pins(expires_at) WHERE expires_at IS NOT NULL;
            CREATE INDEX IF NOT EXISTS pins_recursive_by_obj
                ON pins(obj_id) WHERE scope = 'recursive';
            CREATE INDEX IF NOT EXISTS pins_skeleton_by_obj
                ON pins(obj_id) WHERE scope = 'skeleton';
            CREATE INDEX IF NOT EXISTS fs_anchors_by_obj
                ON fs_anchors(obj_id);
            ",
        )
        .map_err(|e| {
            warn!("NamedLocalStoreDB: init tables failed! {}", e.to_string());
            db_error(e)
        })?;
        Ok(())
    }

    // ================================================================
    // Original chunk / object CRUD (kept for backward compat)
    // ================================================================

    pub fn set_chunk_item(&self, chunk_item: &ChunkItem) -> NdnResult<()> {
        let conn = self.conn.lock().unwrap();
        let _admission = self.admit_writer()?;

        match &chunk_item.chunk_state {
            ChunkStoreState::LocalLink(local_info) => {
                let local_info_str = serde_json::to_string(local_info).unwrap();
                conn.execute(
                    "INSERT OR REPLACE INTO chunk_items
                    (chunk_id, chunk_size, chunk_state, local_path, local_info,
                     create_time, update_time, state, owned_bytes, logical_size)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'present', 0, ?2)",
                    params![
                        chunk_item.chunk_id.to_string(),
                        chunk_item.chunk_size as i64,
                        chunk_item.chunk_state,
                        local_info.path,
                        local_info_str,
                        chunk_item.create_time as i64,
                        chunk_item.update_time as i64,
                    ],
                )
                .map_err(|e| {
                    warn!("NamedLocalStoreDB: insert chunk failed! {}", e);
                    db_error(e)
                })?;
            }
            ChunkStoreState::SameAs(chunk_list_id) => {
                conn.execute(
                    "INSERT OR REPLACE INTO chunk_items
                    (chunk_id, chunk_size, chunk_state, local_info,
                     create_time, update_time, state, owned_bytes, logical_size)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'present', 0, ?2)",
                    params![
                        chunk_item.chunk_id.to_string(),
                        chunk_item.chunk_size as i64,
                        chunk_item.chunk_state,
                        chunk_list_id.to_string(),
                        chunk_item.create_time as i64,
                        chunk_item.update_time as i64,
                    ],
                )
                .map_err(|e| {
                    warn!("NamedLocalStoreDB: insert chunk failed! {}", e);
                    db_error(e)
                })?;
            }
            _ => {
                let state_str = if chunk_item.chunk_state == ChunkStoreState::Completed {
                    "present"
                } else {
                    "new"
                };
                let owned = if chunk_item.chunk_state == ChunkStoreState::Completed {
                    chunk_item.chunk_size as i64
                } else {
                    0i64
                };
                conn.execute(
                    "INSERT OR REPLACE INTO chunk_items
                    (chunk_id, chunk_size, chunk_state,
                     create_time, update_time, state, owned_bytes, logical_size)
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?2)",
                    params![
                        chunk_item.chunk_id.to_string(),
                        chunk_item.chunk_size as i64,
                        chunk_item.chunk_state,
                        chunk_item.create_time as i64,
                        chunk_item.update_time as i64,
                        state_str,
                        owned,
                    ],
                )
                .map_err(|e| {
                    warn!("NamedLocalStoreDB: insert chunk failed! {}", e);
                    db_error(e)
                })?;
            }
        }

        Ok(())
    }

    pub fn get_chunk_item(&self, chunk_id: &ChunkId) -> NdnResult<ChunkItem> {
        let conn = self.conn.lock().unwrap();
        Self::get_chunk_item_with_conn(&conn, chunk_id)
    }

    fn get_chunk_item_with_conn(conn: &Connection, chunk_id: &ChunkId) -> NdnResult<ChunkItem> {
        let mut stmt = conn
            .prepare(
                "SELECT chunk_size, chunk_state, create_time, update_time, local_path, local_info
                 FROM chunk_items WHERE chunk_id = ?1",
            )
            .map_err(db_error)?;

        let chunk = stmt
            .query_row(params![chunk_id.to_string()], |row| {
                let mut chunk_state: ChunkStoreState = row.get(1)?;
                if chunk_state.is_local_link() {
                    let local_path: String = row.get(4)?;
                    let local_info_str: String = row.get(5)?;
                    let local_info =
                        ChunkLocalInfo::create_by_info_str(local_path, local_info_str.as_str())
                            .map_err(|e| rusqlite::Error::InvalidColumnName(e.to_string()))?;
                    chunk_state = ChunkStoreState::LocalLink(local_info);
                } else if chunk_state.is_same_as() {
                    let target_str: String = row.get(5)?;
                    let target_id = ObjId::new(&target_str)
                        .map_err(|e| rusqlite::Error::InvalidColumnName(e.to_string()))?;
                    chunk_state = ChunkStoreState::SameAs(target_id);
                }

                Ok(ChunkItem {
                    chunk_id: chunk_id.clone(),
                    chunk_size: row.get::<_, i64>(0)? as u64,
                    chunk_state,
                    create_time: row.get::<_, i64>(2)? as u64,
                    update_time: row.get::<_, i64>(3)? as u64,
                })
            })
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => {
                    NdnError::NotFound(format!("chunk not found: {}", chunk_id.to_string()))
                }
                _ => {
                    warn!("NamedLocalStoreDB: get chunk failed! {}", e.to_string());
                    db_error(e)
                }
            })?;

        Ok(chunk)
    }

    pub fn remove_chunk(&self, chunk_id: &ChunkId) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;
        tx.execute(
            "DELETE FROM chunk_items WHERE chunk_id = ?1",
            params![chunk_id.to_string()],
        )
        .map_err(db_error)?;
        // Also clean up any incoming_refs / outbox referencing this chunk
        tx.execute(
            "DELETE FROM incoming_refs WHERE referee = ?1",
            params![chunk_id.to_string()],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(())
    }

    pub fn set_object(&self, obj_id: &ObjId, obj_type: &str, obj_str: &str) -> NdnResult<()> {
        let now_time = unix_timestamp();
        let logical_size = obj_str.len() as i64;
        let owned_bytes = obj_str.len() as i64;
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        Self::put_object_in_tx(
            &tx,
            obj_id,
            obj_type,
            obj_str,
            now_time,
            logical_size,
            owned_bytes,
        )?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    /// Core put_object logic inside a transaction, handling shadow→present promotion.
    fn put_object_in_tx(
        tx: &Transaction,
        obj_id: &ObjId,
        obj_type: &str,
        obj_str: &str,
        now_time: u64,
        logical_size: i64,
        owned_bytes: i64,
    ) -> NdnResult<bool> {
        // Check existing state
        let existing_state: Option<String> = tx
            .query_row(
                "SELECT state FROM objects WHERE obj_id = ?1",
                params![obj_id.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;

        match existing_state.as_deref() {
            Some("present") => {
                let stored: String = tx
                    .query_row(
                        "SELECT obj_data FROM objects WHERE obj_id = ?1",
                        params![obj_id.to_string()],
                        |row| row.get(0),
                    )
                    .map_err(db_error)?;

                if stored != obj_str {
                    return Err(NdnError::AlreadyExists(format!(
                        "object {} already exists with different content",
                        obj_id
                    )));
                }

                // Already present, just touch LRU
                tx.execute(
                    "UPDATE objects SET last_access_time = MAX(last_access_time, ?1)
                     WHERE obj_id = ?2",
                    params![now_time as i64, obj_id.to_string()],
                )
                .map_err(db_error)?;
                return Ok(false); // no state change
            }
            Some("shadow") => {
                // shadow → present: fill in content
                tx.execute(
                    "UPDATE objects SET obj_type = ?1, obj_data = ?2, state = 'present',
                     last_access_time = ?3, logical_size = ?4, owned_bytes = ?5
                     WHERE obj_id = ?6",
                    params![
                        obj_type,
                        obj_str,
                        now_time as i64,
                        logical_size,
                        owned_bytes,
                        obj_id.to_string()
                    ],
                )
                .map_err(db_error)?;
                // Promote cascade_state for anchors pointing at this obj
                Self::promote_anchor_cascade_state_on_present_tx(tx, obj_id)?;
                // Recompute + reconcile since state changed
                Self::recompute_eviction_class_tx(tx, &obj_id.to_string())?;
                Self::reconcile_expand_state_tx(tx, obj_id)?;
                return Ok(true); // state changed
            }
            Some(_) | None => {
                // New insert as present
                tx.execute(
                    "INSERT OR REPLACE INTO objects
                     (obj_id, obj_type, obj_data, create_time, last_access_time,
                      state, logical_size, owned_bytes)
                     VALUES (?1, ?2, ?3, ?4, ?5, 'present', ?6, ?7)",
                    params![
                        obj_id.to_string(),
                        obj_type,
                        obj_str,
                        now_time as i64,
                        now_time as i64,
                        logical_size,
                        owned_bytes,
                    ],
                )
                .map_err(db_error)?;
                // For new inserts, no anchors/pins exist yet, class stays 0
                return Ok(true);
            }
        }
    }

    pub fn get_object(&self, obj_id: &ObjId) -> NdnResult<(String, String)> {
        let conn = self.conn.lock().unwrap();
        Self::get_object_with_conn(&conn, obj_id)
    }

    fn get_object_with_conn(conn: &Connection, obj_id: &ObjId) -> NdnResult<(String, String)> {
        let mut stmt = conn
            .prepare("SELECT obj_type, obj_data, state FROM objects WHERE obj_id = ?1")
            .map_err(db_error)?;

        let result = stmt
            .query_row(params![obj_id.to_string()], |row| {
                let state: String = row.get(2)?;
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, state))
            })
            .map_err(|e| {
                warn!("NamedLocalStoreDB: query object failed! {}", e.to_string());
                db_error(e)
            })?;

        if result.2 == "shadow" {
            return Err(NdnError::NotFound(format!(
                "object is shadow: {}",
                obj_id.to_string()
            )));
        }

        Ok((result.0, result.1))
    }

    pub fn remove_object(&self, obj_id: &ObjId) -> NdnResult<()> {
        let conn = self.conn.lock().unwrap();
        let _admission = self.admit_writer()?;
        conn.execute(
            "DELETE FROM objects WHERE obj_id = ?1",
            params![obj_id.to_string()],
        )
        .map_err(db_error)?;
        Ok(())
    }

    // ================================================================
    // GC Core: shadow, eviction_class, reconcile
    // ================================================================

    /// Ensure a shadow row exists for the given obj_id. No-op if already present.
    fn upsert_shadow_if_absent_tx(tx: &Transaction, obj_id: &str) -> NdnResult<()> {
        let now = unix_timestamp() as i64;
        tx.execute(
            "INSERT OR IGNORE INTO objects
             (obj_id, obj_type, obj_data, create_time, last_access_time, state,
              eviction_class, fs_anchor_count, logical_size, owned_bytes, children_expanded)
             VALUES (?1, '', '', ?2, ?2, 'shadow', 0, 0, 0, 0, 0)",
            params![obj_id, now],
        )
        .map_err(db_error)?;
        // Also check chunk_items if this looks like a chunk
        // We unify: objects table holds all items for GC purposes.
        // Chunks also get shadow rows in the objects table for GC tracking.
        Ok(())
    }

    /// Check if obj_id has any active (non-expired) pin.
    fn has_active_pin_tx(tx: &Transaction, obj_id: &str) -> NdnResult<bool> {
        let now = unix_timestamp() as i64;
        let count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id, now],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        Ok(count > 0)
    }

    fn has_recursive_pin_tx(tx: &Transaction, obj_id: &str) -> NdnResult<bool> {
        let now = unix_timestamp() as i64;
        let count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1 AND scope = 'recursive'
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id, now],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        Ok(count > 0)
    }

    fn has_skeleton_pin_tx(tx: &Transaction, obj_id: &str) -> NdnResult<bool> {
        let now = unix_timestamp() as i64;
        let count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1 AND scope = 'skeleton'
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id, now],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        Ok(count > 0)
    }

    fn has_incoming_tx(tx: &Transaction, obj_id: &str) -> NdnResult<bool> {
        let count: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM incoming_refs WHERE referee = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        Ok(count > 0)
    }

    fn get_fs_anchor_count_tx(tx: &Transaction, obj_id: &str) -> NdnResult<i64> {
        let count: i64 = tx
            .query_row(
                "SELECT fs_anchor_count FROM objects WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?
            .unwrap_or(0);
        Ok(count)
    }

    fn get_item_state_tx(tx: &Transaction, obj_id: &str) -> NdnResult<Option<String>> {
        let state: Option<String> = tx
            .query_row(
                "SELECT state FROM objects WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        Ok(state)
    }

    fn get_children_expanded_tx(tx: &Transaction, obj_id: &str) -> NdnResult<bool> {
        let val: i64 = tx
            .query_row(
                "SELECT children_expanded FROM objects WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?
            .unwrap_or(0);
        Ok(val != 0)
    }

    /// Recompute eviction_class from current state.
    fn recompute_eviction_class_tx(tx: &Transaction, obj_id: &str) -> NdnResult<()> {
        let has_pin = Self::has_active_pin_tx(tx, obj_id)?;
        let fs_count = Self::get_fs_anchor_count_tx(tx, obj_id)?;
        let has_incoming = Self::has_incoming_tx(tx, obj_id)?;

        let class = if has_pin || fs_count > 0 {
            2
        } else if has_incoming {
            1
        } else {
            0
        };

        tx.execute(
            "UPDATE objects SET eviction_class = ?1 WHERE obj_id = ?2",
            params![class, obj_id],
        )
        .map_err(db_error)?;
        Ok(())
    }

    /// Parse children references from an object's stored content.
    fn parse_obj_refs_tx(tx: &Transaction, obj_id: &ObjId) -> NdnResult<Vec<ObjId>> {
        // Read obj_type and obj_data from objects table
        let result: Option<(String, String)> = tx
            .query_row(
                "SELECT obj_type, obj_data FROM objects WHERE obj_id = ?1 AND state = 'present'",
                params![obj_id.to_string()],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(db_error)?;

        if let Some((obj_type, obj_data)) = result {
            if !obj_type.is_empty() && !obj_data.is_empty() {
                // Use KnownStandardObject to extract children
                match KnownStandardObject::from_obj_data(obj_id, &obj_data) {
                    Ok(known) => {
                        let children = known.get_child_objs().unwrap_or_default();
                        return Ok(children.into_iter().map(|(id, _)| id).collect());
                    }
                    Err(_) => {
                        // Not a known container type; fall through
                    }
                }
            }
        }

        // For chunks: if it's a SameAs chunk, return the chunk_list_id as the single child ref.
        if obj_id.is_chunk() {
            let same_as_target: Option<String> = tx
                .query_row(
                    "SELECT local_info FROM chunk_items
                     WHERE chunk_id = ?1 AND chunk_state = 'same_as' AND state = 'present'",
                    params![obj_id.to_string()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(db_error)?;
            if let Some(target_str) = same_as_target {
                if let Ok(target_id) = ObjId::new(&target_str) {
                    return Ok(vec![target_id]);
                }
            }
        }

        Ok(Vec::new())
    }

    /// The central reconcile: compare should_expand vs children_expanded,
    /// enqueue outbox add/remove as needed.
    fn reconcile_expand_state_tx(tx: &Transaction, obj_id: &ObjId) -> NdnResult<()> {
        let obj_id_str = obj_id.to_string();

        let state = Self::get_item_state_tx(tx, &obj_id_str)?;
        let is_present = state.as_deref() == Some("present");

        let want = if !is_present {
            false
        } else {
            let has_skeleton = Self::has_skeleton_pin_tx(tx, &obj_id_str)?;
            if has_skeleton {
                false
            } else {
                let has_recursive = Self::has_recursive_pin_tx(tx, &obj_id_str)?;
                let fs_count = Self::get_fs_anchor_count_tx(tx, &obj_id_str)?;
                let has_incoming = Self::has_incoming_tx(tx, &obj_id_str)?;
                has_recursive || fs_count > 0 || has_incoming
            }
        };

        let have = Self::get_children_expanded_tx(tx, &obj_id_str)?;

        if want && !have {
            tx.execute(
                "UPDATE objects SET children_expanded = 1 WHERE obj_id = ?1",
                params![obj_id_str],
            )
            .map_err(db_error)?;

            let children = Self::parse_obj_refs_tx(tx, obj_id)?;
            let now = unix_timestamp() as i64;
            let epoch = 1i64; // P0: single epoch
            for child in &children {
                tx.execute(
                    "INSERT INTO edge_outbox (op, referee, referrer, target_epoch, created_at)
                     VALUES ('add', ?1, ?2, ?3, ?4)",
                    params![child.to_string(), obj_id_str, epoch, now],
                )
                .map_err(db_error)?;
            }
        }

        if !want && have {
            tx.execute(
                "UPDATE objects SET children_expanded = 0 WHERE obj_id = ?1",
                params![obj_id_str],
            )
            .map_err(db_error)?;

            let children = Self::parse_obj_refs_tx(tx, obj_id)?;
            let now = unix_timestamp() as i64;
            let epoch = 1i64;
            for child in &children {
                tx.execute(
                    "INSERT INTO edge_outbox (op, referee, referrer, target_epoch, created_at)
                     VALUES ('remove', ?1, ?2, ?3, ?4)",
                    params![child.to_string(), obj_id_str, epoch, now],
                )
                .map_err(db_error)?;
            }
        }

        Ok(())
    }

    /// Promote cascade_state from Pending to Materializing for all anchors/recursive pins
    /// that point at this obj_id. Called in the shadow→present transaction.
    fn promote_anchor_cascade_state_on_present_tx(
        tx: &Transaction,
        obj_id: &ObjId,
    ) -> NdnResult<()> {
        let obj_id_str = obj_id.to_string();
        tx.execute(
            "UPDATE pins SET cascade_state = 'Materializing'
             WHERE obj_id = ?1 AND scope = 'recursive' AND cascade_state = 'Pending'",
            params![obj_id_str],
        )
        .map_err(db_error)?;

        tx.execute(
            "UPDATE fs_anchors SET cascade_state = 'Materializing'
             WHERE obj_id = ?1 AND cascade_state = 'Pending'",
            params![obj_id_str],
        )
        .map_err(db_error)?;
        Ok(())
    }

    // ================================================================
    // Pin operations
    // ================================================================

    pub fn pin(
        &self,
        obj_id: &ObjId,
        owner: &str,
        scope: PinScope,
        ttl: Option<std::time::Duration>,
    ) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let obj_id_str = obj_id.to_string();
        Self::upsert_shadow_if_absent_tx(&tx, &obj_id_str)?;

        let now = unix_timestamp();
        let expires_at: Option<i64> = ttl.map(|d| (now + d.as_secs()) as i64);
        let is_present = Self::get_item_state_tx(&tx, &obj_id_str)?.as_deref() == Some("present");

        let cascade_state = if scope != PinScope::Recursive || is_present {
            "Materializing"
        } else {
            "Pending"
        };

        tx.execute(
            "INSERT INTO pins (obj_id, owner, scope, cascade_state, created_at, expires_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(obj_id, owner) DO UPDATE SET
                scope = excluded.scope,
                cascade_state = excluded.cascade_state,
                expires_at = excluded.expires_at",
            params![
                obj_id_str,
                owner,
                scope.as_str(),
                cascade_state,
                now as i64,
                expires_at,
            ],
        )
        .map_err(db_error)?;

        Self::recompute_eviction_class_tx(&tx, &obj_id_str)?;
        Self::reconcile_expand_state_tx(&tx, obj_id)?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    pub fn unpin(&self, obj_id: &ObjId, owner: &str) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let obj_id_str = obj_id.to_string();
        let deleted = tx
            .execute(
                "DELETE FROM pins WHERE obj_id = ?1 AND owner = ?2",
                params![obj_id_str, owner],
            )
            .map_err(db_error)?;

        if deleted > 0 {
            Self::recompute_eviction_class_tx(&tx, &obj_id_str)?;
            Self::reconcile_expand_state_tx(&tx, obj_id)?;
        }

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    /// Unpin all entries for an owner. Returns number of affected objects.
    pub fn unpin_owner(&self, owner: &str) -> NdnResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        // Collect affected obj_ids first
        let mut stmt = tx
            .prepare("SELECT DISTINCT obj_id FROM pins WHERE owner = ?1")
            .map_err(db_error)?;
        let obj_ids: Vec<String> = stmt
            .query_map(params![owner], |row| row.get(0))
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;
        drop(stmt);

        tx.execute("DELETE FROM pins WHERE owner = ?1", params![owner])
            .map_err(db_error)?;

        for oid_str in &obj_ids {
            Self::recompute_eviction_class_tx(&tx, oid_str)?;
            if let Ok(oid) = ObjId::new(oid_str) {
                Self::reconcile_expand_state_tx(&tx, &oid)?;
            }
        }

        let count = obj_ids.len();
        tx.commit().map_err(db_error)?;
        Ok(count)
    }

    /// Pins whose owner starts with `owner_prefix`, ordered by `(owner, obj_id)`,
    /// strictly after `after` (the last `(owner, obj_id)` of the previous page).
    pub fn list_pins_by_owner(
        &self,
        owner_prefix: &str,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> NdnResult<Vec<PinInfo>> {
        let conn = self.conn.lock().unwrap();
        let upper = format!("{owner_prefix}\u{10FFFF}");
        let (after_owner, after_obj) = after.unwrap_or(("", ""));
        let mut stmt = conn
            .prepare(
                "SELECT obj_id, owner, scope, created_at, expires_at FROM pins
                 WHERE owner >= ?1 AND owner < ?2 AND (owner, obj_id) > (?3, ?4)
                 ORDER BY owner, obj_id LIMIT ?5",
            )
            .map_err(db_error)?;
        let rows = stmt
            .query_map(
                params![owner_prefix, upper, after_owner, after_obj, limit as i64],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                    ))
                },
            )
            .map_err(db_error)?;
        let mut pins = Vec::new();
        for row in rows {
            let (obj_id, owner, scope, created_at, expires_at) = row.map_err(db_error)?;
            let (Ok(obj_id), Some(scope)) = (ObjId::new(&obj_id), PinScope::from_str(&scope))
            else {
                warn!(
                    "list_pins_by_owner: skip malformed pin {} {}",
                    obj_id, owner
                );
                continue;
            };
            pins.push(PinInfo {
                obj_id,
                owner,
                scope,
                created_at: created_at as u64,
                expires_at: expires_at.map(|v| v as u64),
            });
        }
        Ok(pins)
    }

    // ================================================================
    // fs_anchor operations
    // ================================================================

    pub fn fs_acquire(&self, obj_id: &ObjId, inode_id: u64, field_tag: u32) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let obj_id_str = obj_id.to_string();
        Self::upsert_shadow_if_absent_tx(&tx, &obj_id_str)?;

        let now = unix_timestamp() as i64;
        let is_present = Self::get_item_state_tx(&tx, &obj_id_str)?.as_deref() == Some("present");
        let cascade_state = if is_present {
            "Materializing"
        } else {
            "Pending"
        };

        let inserted = tx
            .execute(
                "INSERT OR IGNORE INTO fs_anchors (obj_id, inode_id, field_tag, cascade_state, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![obj_id_str, inode_id as i64, field_tag as i64, cascade_state, now],
            )
            .map_err(db_error)?;

        if inserted > 0 {
            tx.execute(
                "UPDATE objects SET fs_anchor_count = fs_anchor_count + 1 WHERE obj_id = ?1",
                params![obj_id_str],
            )
            .map_err(db_error)?;
        }

        Self::recompute_eviction_class_tx(&tx, &obj_id_str)?;
        Self::reconcile_expand_state_tx(&tx, obj_id)?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    pub fn fs_release(&self, obj_id: &ObjId, inode_id: u64, field_tag: u32) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let obj_id_str = obj_id.to_string();
        let deleted = tx
            .execute(
                "DELETE FROM fs_anchors WHERE obj_id = ?1 AND inode_id = ?2 AND field_tag = ?3",
                params![obj_id_str, inode_id as i64, field_tag as i64],
            )
            .map_err(db_error)?;

        if deleted > 0 {
            tx.execute(
                "UPDATE objects SET fs_anchor_count = MAX(0, fs_anchor_count - 1) WHERE obj_id = ?1",
                params![obj_id_str],
            )
            .map_err(db_error)?;
        }

        Self::recompute_eviction_class_tx(&tx, &obj_id_str)?;
        Self::reconcile_expand_state_tx(&tx, obj_id)?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    /// Release all fs_anchors for a given inode. Returns number of affected objects.
    pub fn fs_release_inode(&self, inode_id: u64) -> NdnResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let mut stmt = tx
            .prepare("SELECT DISTINCT obj_id FROM fs_anchors WHERE inode_id = ?1")
            .map_err(db_error)?;
        let obj_ids: Vec<String> = stmt
            .query_map(params![inode_id as i64], |row| row.get(0))
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;
        drop(stmt);

        // For each affected object, count how many anchors will be removed
        for oid_str in &obj_ids {
            let anchor_count: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM fs_anchors WHERE obj_id = ?1 AND inode_id = ?2",
                    params![oid_str, inode_id as i64],
                    |row| row.get(0),
                )
                .map_err(db_error)?;
            tx.execute(
                "UPDATE objects SET fs_anchor_count = MAX(0, fs_anchor_count - ?1) WHERE obj_id = ?2",
                params![anchor_count, oid_str],
            )
            .map_err(db_error)?;
        }

        tx.execute(
            "DELETE FROM fs_anchors WHERE inode_id = ?1",
            params![inode_id as i64],
        )
        .map_err(db_error)?;

        for oid_str in &obj_ids {
            Self::recompute_eviction_class_tx(&tx, oid_str)?;
            if let Ok(oid) = ObjId::new(oid_str) {
                Self::reconcile_expand_state_tx(&tx, &oid)?;
            }
        }

        let count = obj_ids.len();
        tx.commit().map_err(db_error)?;
        Ok(count)
    }

    // ================================================================
    // apply_edge
    // ================================================================

    pub fn apply_edge(&self, msg: &EdgeMsg) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        let referee_str = msg.referee.to_string();
        Self::upsert_shadow_if_absent_tx(&tx, &referee_str)?;

        match msg.op {
            EdgeOp::Add => {
                let now = unix_timestamp() as i64;
                tx.execute(
                    "INSERT OR IGNORE INTO incoming_refs (referee, referrer, declared_epoch, created_at)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![referee_str, msg.referrer.to_string(), msg.target_epoch as i64, now],
                )
                .map_err(db_error)?;
            }
            EdgeOp::Remove => {
                tx.execute(
                    "DELETE FROM incoming_refs WHERE referee = ?1 AND referrer = ?2",
                    params![referee_str, msg.referrer.to_string()],
                )
                .map_err(db_error)?;
            }
        }

        Self::recompute_eviction_class_tx(&tx, &referee_str)?;
        Self::reconcile_expand_state_tx(&tx, &msg.referee)?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    // ================================================================
    // Edge outbox
    // ================================================================

    /// Fetch ready outbox entries (next_try_at <= now), up to limit.
    pub fn fetch_outbox_ready(&self, limit: usize) -> NdnResult<Vec<OutboxEntry>> {
        let conn = self.conn.lock().unwrap();
        let now = unix_timestamp() as i64;
        let mut stmt = conn
            .prepare(
                "SELECT seq, op, referee, referrer, target_epoch, created_at, attempts, next_try_at
                 FROM edge_outbox WHERE next_try_at <= ?1
                 ORDER BY seq ASC LIMIT ?2",
            )
            .map_err(db_error)?;

        let entries = stmt
            .query_map(params![now, limit as i64], |row| {
                let op_str: String = row.get(1)?;
                let referee_str: String = row.get(2)?;
                let referrer_str: String = row.get(3)?;
                Ok((
                    row.get::<_, i64>(0)?,
                    op_str,
                    referee_str,
                    referrer_str,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            })
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?
            .into_iter()
            .filter_map(
                |(seq, op_str, referee_str, referrer_str, epoch, created, attempts, next_try)| {
                    let op = EdgeOp::from_str(&op_str)?;
                    let referee = ObjId::new(&referee_str).ok()?;
                    let referrer = ObjId::new(&referrer_str).ok()?;
                    Some(OutboxEntry {
                        seq,
                        msg: EdgeMsg {
                            op,
                            referee,
                            referrer,
                            target_epoch: epoch as u64,
                        },
                        attempts: attempts as u32,
                        next_try_at: next_try as u64,
                        created_at: created as u64,
                    })
                },
            )
            .collect();

        Ok(entries)
    }

    /// Mark outbox entry as completed (delete it).
    pub fn complete_outbox_entry(&self, seq: i64) -> NdnResult<()> {
        let conn = self.conn.lock().unwrap();
        let _admission = self.admit_writer()?;
        conn.execute("DELETE FROM edge_outbox WHERE seq = ?1", params![seq])
            .map_err(db_error)?;
        Ok(())
    }

    /// Bump retry for outbox entry with exponential backoff.
    pub fn retry_outbox_entry(&self, seq: i64) -> NdnResult<()> {
        let conn = self.conn.lock().unwrap();
        let _admission = self.admit_writer()?;
        let now = unix_timestamp() as i64;
        // Simple backoff: 2^attempts seconds, capped at 300s
        conn.execute(
            "UPDATE edge_outbox SET attempts = attempts + 1,
             next_try_at = ?1 + MIN(300, (1 << MIN(attempts, 8)))
             WHERE seq = ?2",
            params![now, seq],
        )
        .map_err(db_error)?;
        Ok(())
    }

    /// Count pending outbox entries.
    pub fn outbox_count(&self) -> NdnResult<u64> {
        let conn = self.conn.lock().unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM edge_outbox", [], |row| row.get(0))
            .map_err(db_error)?;
        Ok(count as u64)
    }

    // ================================================================
    // GC: LRU candidates & eviction
    // ================================================================

    /// List class-0, present, owned_bytes > 0 objects ordered by LRU.
    pub fn list_gc_candidates(&self, limit: usize) -> NdnResult<Vec<(String, u64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT obj_id, owned_bytes FROM objects
                 WHERE eviction_class = 0 AND state = 'present' AND owned_bytes > 0
                 ORDER BY last_access_time ASC
                 LIMIT ?1",
            )
            .map_err(db_error)?;

        let results = stmt
            .query_map(params![limit as i64], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
            })
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;

        Ok(results)
    }

    /// Unprotected completed chunks with owned bytes, least recently used
    /// first; a chunk written or read within `grace_secs` is never a candidate
    /// (uploads bind their roots after the chunks land).
    pub fn list_chunk_gc_candidates(
        &self,
        limit: usize,
        grace_secs: u64,
    ) -> NdnResult<Vec<(String, u64)>> {
        let now = unix_timestamp() as i64;
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT c.chunk_id, c.owned_bytes FROM chunk_items c
                 WHERE c.state = 'present' AND c.owned_bytes > 0
                   AND MAX(c.create_time, c.update_time, c.last_access_time) < ?2
                   AND NOT EXISTS (SELECT 1 FROM pins p WHERE p.obj_id = c.chunk_id
                                   AND (p.expires_at IS NULL OR p.expires_at > ?3))
                   AND NOT EXISTS (SELECT 1 FROM incoming_refs r WHERE r.referee = c.chunk_id)
                   AND COALESCE((SELECT o.fs_anchor_count FROM objects o WHERE o.obj_id = c.chunk_id), 0) = 0
                 ORDER BY MAX(c.create_time, c.last_access_time) ASC
                 LIMIT ?1",
            )
            .map_err(db_error)?;
        let results = stmt
            .query_map(params![limit as i64, now - grace_secs as i64, now], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64))
            })
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;
        Ok(results)
    }

    /// Drops an unprotected chunk's row; the caller removes its bytes from the
    /// backend. Returns the owned bytes freed, or 0 if it became protected.
    pub fn try_evict_chunk(&self, chunk_id: &str) -> NdnResult<u64> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;
        let has_pin = Self::has_active_pin_tx(&tx, chunk_id)?;
        let has_incoming = Self::has_incoming_tx(&tx, chunk_id)?;
        let fs_count = Self::get_fs_anchor_count_tx(&tx, chunk_id)?;
        if has_pin || has_incoming || fs_count > 0 {
            return Ok(0);
        }
        let owned: i64 = tx
            .query_row(
                "SELECT owned_bytes FROM chunk_items WHERE chunk_id = ?1 AND state = 'present'",
                params![chunk_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?
            .unwrap_or(0);
        if owned <= 0 {
            return Ok(0);
        }
        tx.execute(
            "DELETE FROM chunk_items WHERE chunk_id = ?1",
            params![chunk_id],
        )
        .map_err(db_error)?;
        tx.execute(
            "DELETE FROM objects WHERE obj_id = ?1 AND state = 'shadow'",
            params![chunk_id],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(owned as u64)
    }

    /// Try to evict a single object. Returns owned_bytes freed, or 0 if protected.
    pub fn try_evict_object(&self, obj_id_str: &str) -> NdnResult<u64> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        // Double-check: still class 0 with no protection?
        let has_pin = Self::has_active_pin_tx(&tx, obj_id_str)?;
        let has_incoming = Self::has_incoming_tx(&tx, obj_id_str)?;
        let fs_count = Self::get_fs_anchor_count_tx(&tx, obj_id_str)?;

        if has_pin || has_incoming || fs_count > 0 {
            // Drift correction: recompute class
            Self::recompute_eviction_class_tx(&tx, obj_id_str)?;
            tx.commit().map_err(db_error)?;
            return Ok(0);
        }

        let owned: i64 = tx
            .query_row(
                "SELECT owned_bytes FROM objects WHERE obj_id = ?1",
                params![obj_id_str],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?
            .unwrap_or(0);

        tx.execute("DELETE FROM objects WHERE obj_id = ?1", params![obj_id_str])
            .map_err(db_error)?;

        // Also remove from chunk_items if it's a chunk
        tx.execute(
            "DELETE FROM chunk_items WHERE chunk_id = ?1",
            params![obj_id_str],
        )
        .map_err(db_error)?;

        tx.commit().map_err(db_error)?;
        Ok(owned as u64)
    }

    /// Batch update last_access_time using MAX(old, new).
    pub fn batch_touch_last_access_with_max(&self, items: &[(String, u64)]) -> NdnResult<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        for (obj_id, ts) in items {
            tx.execute(
                "UPDATE objects SET last_access_time = MAX(last_access_time, ?1)
                 WHERE obj_id = ?2",
                params![*ts as i64, obj_id],
            )
            .map_err(db_error)?;
            tx.execute(
                "UPDATE chunk_items SET last_access_time = MAX(last_access_time, ?1)
                 WHERE chunk_id = ?2",
                params![*ts as i64, obj_id],
            )
            .map_err(db_error)?;
        }

        tx.commit().map_err(db_error)?;
        Ok(())
    }

    // ================================================================
    // Per-anchor completeness queries
    // ================================================================

    pub fn anchor_state(&self, obj_id: &ObjId, owner: &str) -> NdnResult<CascadeStateP0> {
        let conn = self.conn.lock().unwrap();
        let state_str: String = conn
            .query_row(
                "SELECT cascade_state FROM pins WHERE obj_id = ?1 AND owner = ?2",
                params![obj_id.to_string(), owner],
                |row| row.get(0),
            )
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => {
                    NdnError::NotFound(format!("pin not found: {} / {}", obj_id.to_string(), owner))
                }
                _ => db_error(e),
            })?;

        CascadeStateP0::from_str(&state_str)
            .ok_or_else(|| NdnError::InvalidData(format!("unknown cascade_state: {}", state_str)))
    }

    pub fn fs_anchor_state(
        &self,
        obj_id: &ObjId,
        inode_id: u64,
        field_tag: u32,
    ) -> NdnResult<CascadeStateP0> {
        let conn = self.conn.lock().unwrap();
        let state_str: String = conn
            .query_row(
                "SELECT cascade_state FROM fs_anchors
                 WHERE obj_id = ?1 AND inode_id = ?2 AND field_tag = ?3",
                params![obj_id.to_string(), inode_id as i64, field_tag as i64],
                |row| row.get(0),
            )
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => NdnError::NotFound(format!(
                    "fs_anchor not found: {} / {} / {}",
                    obj_id.to_string(),
                    inode_id,
                    field_tag
                )),
                _ => db_error(e),
            })?;

        CascadeStateP0::from_str(&state_str)
            .ok_or_else(|| NdnError::InvalidData(format!("unknown cascade_state: {}", state_str)))
    }

    // ================================================================
    // Debug / diagnostic queries
    // ================================================================

    pub fn debug_dump_expand_state(&self, obj_id: &ObjId) -> NdnResult<ExpandDebug> {
        let conn = self.conn.lock().unwrap();
        let obj_id_str = obj_id.to_string();

        let row = conn
            .query_row(
                "SELECT state, eviction_class, children_expanded, fs_anchor_count,
                        owned_bytes, logical_size, last_access_time
                 FROM objects WHERE obj_id = ?1",
                params![obj_id_str],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                        row.get::<_, i64>(6)?,
                    ))
                },
            )
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => {
                    NdnError::NotFound(format!("object not found: {}", obj_id_str))
                }
                _ => db_error(e),
            })?;
        let state = ItemState::from_str(&row.0).ok_or_else(|| {
            NdnError::InvalidData(format!(
                "unsupported object state {:?}, expected present or shadow",
                row.0
            ))
        })?;

        let incoming_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM incoming_refs WHERE referee = ?1",
                params![obj_id_str],
                |row| row.get(0),
            )
            .map_err(db_error)?;

        let now = unix_timestamp() as i64;
        let has_recursive: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1 AND scope = 'recursive'
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id_str, now],
                |row| Ok(row.get::<_, i64>(0)? > 0),
            )
            .map_err(db_error)?;

        let has_skeleton: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1 AND scope = 'skeleton'
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id_str, now],
                |row| Ok(row.get::<_, i64>(0)? > 0),
            )
            .map_err(db_error)?;

        let has_lease: bool = conn
            .query_row(
                "SELECT COUNT(*) FROM pins WHERE obj_id = ?1 AND scope = 'lease'
                 AND (expires_at IS NULL OR expires_at > ?2)",
                params![obj_id_str, now],
                |row| Ok(row.get::<_, i64>(0)? > 0),
            )
            .map_err(db_error)?;

        Ok(ExpandDebug {
            obj_id: obj_id.clone(),
            state,
            eviction_class: row.1 as u32,
            children_expanded: row.2 != 0,
            fs_anchor_count: row.3 as u32,
            incoming_refs_count: incoming_count as u32,
            has_recursive_pin: has_recursive,
            has_skeleton_pin: has_skeleton,
            has_lease_pin: has_lease,
            owned_bytes: row.4 as u64,
            logical_size: row.5 as u64,
            last_access_time: row.6 as u64,
        })
    }

    /// Expire pins past their TTL. Returns number of expired pins.
    pub fn expire_pins(&self) -> NdnResult<usize> {
        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;
        let now = unix_timestamp() as i64;

        let mut stmt = tx
            .prepare(
                "SELECT DISTINCT obj_id FROM pins
                 WHERE expires_at IS NOT NULL AND expires_at <= ?1",
            )
            .map_err(db_error)?;
        let obj_ids: Vec<String> = stmt
            .query_map(params![now], |row| row.get(0))
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;
        drop(stmt);

        tx.execute(
            "DELETE FROM pins WHERE expires_at IS NOT NULL AND expires_at <= ?1",
            params![now],
        )
        .map_err(db_error)?;

        for oid_str in &obj_ids {
            Self::recompute_eviction_class_tx(&tx, oid_str)?;
            if let Ok(oid) = ObjId::new(oid_str) {
                Self::reconcile_expand_state_tx(&tx, &oid)?;
            }
        }

        let count = obj_ids.len();
        tx.commit().map_err(db_error)?;
        Ok(count)
    }

    /// Check if an obj_id row exists in the objects table (any state).
    pub fn has_object_row(&self, obj_id: &str) -> NdnResult<bool> {
        let conn = self.conn.lock().unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM objects WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        Ok(count > 0)
    }

    /// Get the object's state string.
    pub fn get_object_state(&self, obj_id: &str) -> NdnResult<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let state: Option<String> = conn
            .query_row(
                "SELECT state FROM objects WHERE obj_id = ?1",
                params![obj_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        Ok(state)
    }

    /// Put object with full GC awareness (called from NamedLocalStore).
    /// Handles shadow→present and reconcile.
    pub fn put_object_gc_aware(
        &self,
        obj_id: &ObjId,
        obj_type: &str,
        obj_str: &str,
    ) -> NdnResult<()> {
        let now = unix_timestamp();
        let logical_size = obj_str.len() as i64;
        let owned_bytes = obj_str.len() as i64;

        let mut conn = self.conn.lock().unwrap();
        let tx = self.write_transaction(&mut conn)?;

        Self::put_object_in_tx(
            &tx,
            obj_id,
            obj_type,
            obj_str,
            now,
            logical_size,
            owned_bytes,
        )?;

        tx.commit().map_err(db_error)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "test_gc.rs"]
mod test_gc;
