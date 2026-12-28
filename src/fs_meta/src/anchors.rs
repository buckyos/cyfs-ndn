//! Tells NamedStore which objects this file system holds, so that its GC keeps
//! them.
//!
//! Every object named by a row of `nodes` or `dentries` is held by that row,
//! and has one fs anchor per row and column. The rows are the truth and the
//! anchors follow them. The two are in different databases, so each commit
//! goes through three steps, one commit at a time:
//!
//! 1. register what the transaction's rows hold and the committed ones do not,
//! 2. commit,
//! 3. release what the committed rows no longer hold.
//!
//! A crash or an error in between leaves an anchor too many, never one too
//! few. Those left over are found by comparing all anchors with the rows, which
//! needs no record of the interrupted change.

use crate::fs_meta_service::{init_connection, map_db_err, obj_id_from_blob, DENTRY_TARGET_OBJ};
use krpc::RPCErrors;
use log::{info, warn};
use named_store::{FsAnchor, NamedDataMgr};
use rusqlite::hooks::Action;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;
use tokio::runtime::Handle;

const SPACE_KEY: &str = "fs_anchor_space";

/// The low bits of a tag say which column holds the object.
const FIELD_BITS: u32 = 3;
const FIELD_ENTRY: u32 = 1;
const FIELD_BASE: u32 = 2;
const FIELD_LINKED: u32 = 3;
const FIELD_FINALIZED: u32 = 4;

/// Rows or anchors compared in one step; commits wait for a step at most.
const PAGE: usize = 500;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Row {
    Node(i64),
    Dentry(i64),
}

/// The rows of `nodes` and `dentries` written on a connection.
#[derive(Clone)]
pub(crate) struct TouchedRows(Arc<Mutex<BTreeSet<Row>>>);

impl TouchedRows {
    pub fn watch(conn: &Connection) -> Self {
        let rows = Arc::new(Mutex::new(BTreeSet::new()));
        let seen = rows.clone();
        conn.update_hook(Some(move |_: Action, _: &str, table: &str, id: i64| {
            let row = match table {
                "nodes" => Row::Node(id),
                "dentries" => Row::Dentry(id),
                _ => return,
            };
            seen.lock().unwrap_or_else(|e| e.into_inner()).insert(row);
        }));
        Self(rows)
    }

    fn take(&self) -> BTreeSet<Row> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

struct State {
    /// Sees only what is committed, also while a transaction is open.
    committed: Connection,
    /// Anchors without a row may be left in NamedStore.
    leftovers: bool,
}

pub(crate) struct Anchors {
    /// Several file systems can use one NamedStore and number their inodes
    /// alike. This number, kept in the database, tells their anchors apart.
    space: u32,
    /// Held from before a holding is registered until after the old one is
    /// released.
    state: Mutex<State>,
    store: OnceLock<Arc<NamedDataMgr>>,
    runtime: Handle,
}

impl Anchors {
    pub fn open(db_path: &str, runtime: Handle) -> Result<Self, RPCErrors> {
        let committed = Connection::open_with_flags(
            db_path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
        )
        .map_err(map_db_err)?;
        init_connection(&committed)?;
        let space = Self::ensure_space(&committed)?;
        Ok(Self {
            space,
            state: Mutex::new(State { committed, leftovers: true }),
            store: OnceLock::new(),
            runtime,
        })
    }

    fn ensure_space(conn: &Connection) -> Result<u32, RPCErrors> {
        let read = || {
            conn.query_row("SELECT v_int FROM kv WHERE k = ?1", params![SPACE_KEY], |row| {
                row.get::<_, u32>(0)
            })
            .optional()
            .map_err(map_db_err)
        };
        if let Some(space) = read()? {
            return Ok(space);
        }
        let random = RandomState::new().build_hasher().finish() as u32 >> FIELD_BITS;
        conn.execute(
            "INSERT OR IGNORE INTO kv (k, v_int) VALUES (?1, ?2)",
            params![SPACE_KEY, random.max(1)],
        )
        .map_err(map_db_err)?;
        read()?.ok_or_else(|| RPCErrors::ReasonError("fs_anchor_space was not kept".to_string()))
    }

    /// Starts registering holdings in `store`. What was held before is only
    /// registered by `register_all`, so nothing may be evicted until then.
    pub fn attach(&self, store: Arc<NamedDataMgr>) {
        store.pause_eviction(&self.owner());
        let _ = self.store.set(store);
    }

    pub fn runtime(&self) -> &Handle {
        &self.runtime
    }

    fn owner(&self) -> String {
        format!("fs_meta-{}", self.space)
    }

    fn tag(&self, field: u32) -> u32 {
        self.space << FIELD_BITS | field
    }

    fn tags(&self) -> RangeInclusive<u32> {
        self.tag(0)..=self.tag((1 << FIELD_BITS) - 1)
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, RPCErrors> {
        self.state
            .lock()
            .map_err(|e| RPCErrors::ReasonError(format!("anchors lock poisoned: {}", e)))
    }

    /// Runs `f` on a connection that has no transaction open, as one.
    pub fn write<T>(
        &self,
        conn: &Connection,
        f: impl FnOnce(&Connection) -> Result<T, RPCErrors>,
    ) -> Result<T, RPCErrors> {
        if self.store.get().is_none() {
            return f(conn);
        }
        conn.execute_batch("BEGIN IMMEDIATE").map_err(map_db_err)?;
        let touched = TouchedRows::watch(conn);
        let result = match f(conn) {
            Ok(value) => self.commit(conn, &touched).map(|_| value),
            Err(e) => {
                roll_back(conn);
                Err(e)
            }
        };
        conn.update_hook(None::<fn(Action, &str, &str, i64)>);
        result
    }

    /// Commits the transaction open on `conn`, or rolls it back and fails.
    /// Must not run on a thread of the async runtime.
    pub fn commit(&self, conn: &Connection, touched: &TouchedRows) -> Result<(), RPCErrors> {
        let rows = touched.take();
        let Some(store) = self.store.get().filter(|_| !rows.is_empty()) else {
            return commit_or_roll_back(conn);
        };
        let mut state = match self.lock() {
            Ok(state) => state,
            Err(e) => {
                roll_back(conn);
                return Err(e);
            }
        };
        let registered = self.held(&state.committed, &rows).and_then(|mut held| {
            let after = self.held(conn, &rows)?;
            let added: Vec<_> = after.difference(&held).cloned().collect();
            self.acquire(store, &added)?;
            held.extend(after);
            Ok(held)
        });
        let maybe_released = match registered {
            Ok(held) => held,
            Err(e) => {
                state.leftovers = true;
                roll_back(conn);
                return Err(e);
            }
        };
        let committed = commit_or_roll_back(conn);
        // Looks again instead of trusting the result of COMMIT.
        let released = self.held(&state.committed, &rows).and_then(|held| {
            let gone: Vec<_> = maybe_released.difference(&held).cloned().collect();
            self.release(store, &gone)
        });
        if let Err(e) = released {
            warn!("fsmeta: objects no longer used stay registered for now: {}", e);
            state.leftovers = true;
        }
        committed
    }

    fn acquire(&self, store: &NamedDataMgr, anchors: &[FsAnchor]) -> Result<(), RPCErrors> {
        if anchors.is_empty() {
            return Ok(());
        }
        self.runtime
            .block_on(store.fs_acquire_many(anchors))
            .map_err(|e| RPCErrors::ReasonError(format!("register held objects failed: {}", e)))
    }

    fn release(&self, store: &NamedDataMgr, anchors: &[FsAnchor]) -> Result<(), RPCErrors> {
        if anchors.is_empty() {
            return Ok(());
        }
        self.runtime
            .block_on(store.fs_release_many(anchors))
            .map_err(|e| RPCErrors::ReasonError(format!("release objects failed: {}", e)))
    }

    /// What `rows` hold as seen through `conn`.
    fn held(
        &self,
        conn: &Connection,
        rows: &BTreeSet<Row>,
    ) -> Result<HashSet<FsAnchor>, RPCErrors> {
        let mut node = conn
            .prepare_cached(
                "SELECT base_obj_id, linked_obj_id, finalized_obj_id FROM nodes WHERE inode_id = ?1",
            )
            .map_err(map_db_err)?;
        let mut dentry = conn
            .prepare_cached(
                "SELECT target_obj_id FROM dentries WHERE dentry_id = ?1 AND target_type = ?2",
            )
            .map_err(map_db_err)?;
        let mut held = HashSet::new();
        for row in rows {
            let (id, columns) = match *row {
                Row::Node(id) => {
                    let columns = node
                        .query_row(params![id], |row| {
                            Ok(vec![
                                (FIELD_BASE, row.get::<_, Option<Vec<u8>>>(0)?),
                                (FIELD_LINKED, row.get(1)?),
                                (FIELD_FINALIZED, row.get(2)?),
                            ])
                        })
                        .optional();
                    (id, columns)
                }
                Row::Dentry(id) => {
                    let columns = dentry
                        .query_row(params![id, DENTRY_TARGET_OBJ], |row| {
                            Ok(vec![(FIELD_ENTRY, row.get(0)?)])
                        })
                        .optional();
                    (id, columns)
                }
            };
            for (field, blob) in columns.map_err(map_db_err)?.unwrap_or_default() {
                let Some(blob) = blob else { continue };
                match obj_id_from_blob(blob) {
                    Ok(obj_id) => {
                        held.insert(FsAnchor {
                            obj_id,
                            inode_id: id as u64,
                            field_tag: self.tag(field),
                        });
                    }
                    // Nothing can read an object through this column either.
                    Err(e) => warn!("fsmeta: row {} names no object: {}", id, e),
                }
            }
        }
        Ok(held)
    }

    /// Registers everything the committed rows hold, then lets eviction go on.
    pub fn register_all(&self) -> Result<(), RPCErrors> {
        let Some(store) = self.store.get() else { return Ok(()) };
        let sources: [(&str, fn(i64) -> Row); 2] = [
            (
                "SELECT inode_id FROM nodes WHERE inode_id > ?1
                   AND (base_obj_id IS NOT NULL OR linked_obj_id IS NOT NULL
                        OR finalized_obj_id IS NOT NULL)
                 ORDER BY inode_id LIMIT ?2",
                Row::Node,
            ),
            (
                "SELECT dentry_id FROM dentries WHERE dentry_id > ?1
                   AND target_type = 1 ORDER BY dentry_id LIMIT ?2",
                Row::Dentry,
            ),
        ];
        let mut count = 0;
        for (sql, row) in sources {
            let mut after = 0i64;
            loop {
                let state = self.lock()?;
                let ids = state
                    .committed
                    .prepare_cached(sql)
                    .and_then(|mut stmt| {
                        stmt.query_map(params![after, PAGE as i64], |row| row.get(0))?
                            .collect::<rusqlite::Result<Vec<i64>>>()
                    })
                    .map_err(map_db_err)?;
                let Some(last) = ids.last() else { break };
                after = *last;
                let rows = ids.into_iter().map(row).collect();
                let held: Vec<_> = self.held(&state.committed, &rows)?.into_iter().collect();
                self.acquire(store, &held)?;
                count += held.len();
                drop(state);
                let_others_in();
            }
        }
        store.resume_eviction(&self.owner());
        info!("fsmeta: {} held objects are registered in the named store", count);
        Ok(())
    }

    /// Runs `release_unheld` if something may have been left registered.
    pub fn release_leftovers(&self) -> Result<(), RPCErrors> {
        if !std::mem::take(&mut self.lock()?.leftovers) {
            return Ok(());
        }
        let result = self.release_unheld();
        if result.is_err() {
            self.lock()?.leftovers = true;
        }
        result
    }

    /// Releases every anchor of this file system that no committed row stands
    /// for.
    pub fn release_unheld(&self) -> Result<(), RPCErrors> {
        let Some(store) = self.store.get() else { return Ok(()) };
        let mut after = None;
        loop {
            // A commit that has registered its objects holds this lock until
            // its rows are there.
            let state = self.lock()?;
            let page = self
                .runtime
                .block_on(store.list_fs_anchors(self.tags(), after.as_ref(), PAGE))
                .map_err(|e| RPCErrors::ReasonError(format!("list anchors failed: {}", e)))?;
            let entry = self.tag(FIELD_ENTRY);
            let rows = page
                .iter()
                .map(|a| match a.field_tag == entry {
                    true => Row::Dentry(a.inode_id as i64),
                    false => Row::Node(a.inode_id as i64),
                })
                .collect();
            let held = self.held(&state.committed, &rows)?;
            let gone: Vec<_> = page.iter().filter(|a| !held.contains(a)).cloned().collect();
            if !gone.is_empty() {
                info!("fsmeta: releasing {} objects left registered", gone.len());
                self.release(store, &gone)?;
            }
            if page.len() < PAGE {
                return Ok(());
            }
            after = page.last().cloned();
            drop(state);
            let_others_in();
        }
    }
}

/// The lock is not fair: a loop taking it again at once would keep it.
fn let_others_in() {
    std::thread::sleep(Duration::from_millis(1));
}

fn roll_back(conn: &Connection) {
    if let Err(e) = conn.execute_batch("ROLLBACK") {
        warn!("fsmeta: rollback failed: {}", e);
    }
}

fn commit_or_roll_back(conn: &Connection) -> Result<(), RPCErrors> {
    conn.execute_batch("COMMIT").map_err(|e| {
        if !conn.is_autocommit() {
            roll_back(conn);
        }
        RPCErrors::ReasonError(format!("commit failed: {}", e))
    })
}
