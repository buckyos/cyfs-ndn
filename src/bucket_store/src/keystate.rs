//! Key states and strict commits (buckyos `design/nfs_server/nfs-bucket-design.md` §3.1).
//!
//! Every bucket instance has an epoch. User-scope `documents` / `app_data` /
//! `collected` buckets also record the last change of every key, so a deleted
//! key is told apart from one that never existed. The record changes in the
//! transaction that changes the binding.

use crate::access::*;
use crate::db::*;
use crate::error::*;
use crate::store::{BucketStore, Op};
use crate::types::*;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::collections::HashSet;

/// Distinct keys one bucket records, deleted ones included.
pub const MAX_RECORDED_KEYS: u64 = 4 * DEFAULT_MAX_OBJECTS;

pub(crate) const KEY_STATE_ISSUE: &str = "key_state";

const HISTORY_COMPLETE: &str = "complete";
const HISTORY_PARTIAL: &str = "partial";

pub(crate) struct Guard {
    pub key: String,
    pub intent: CommitIntent,
    pub checkpoint: String,
}

fn new_epoch() -> String {
    format!("ep_{}", random_hex(16))
}

fn checkpoint(epoch: &str, key: &str, state: KeyStateKind, revision: u64) -> String {
    format!("ck1_{}", token_hash(&format!("{epoch}\n{}\n{revision}\n{key}", state.as_str())))
}

/// Starts the instance of a bucket whose whole history is recorded from here on.
pub(crate) fn create_instance(tx: &Transaction, id: &BucketId, now: i64) -> BucketResult<()> {
    insert_instance(tx, id, HISTORY_COMPLETE, now)
}

/// The bucket's content was put back from elsewhere: older checkpoints end here.
pub(crate) fn replace_instance(tx: &Transaction, id: &BucketId, now: i64) -> BucketResult<()> {
    drop_instance(tx, id)?;
    insert_instance(tx, id, HISTORY_PARTIAL, now)
}

/// Every bucket goes on in a new `partial` instance made from its current bindings: when Node
/// Updater adds instances to an older index, and after a whole index came back from a backup.
/// Binding versions stay; older checkpoints end here.
pub fn restart_instances(tx: &Transaction, now: i64) -> BucketResult<()> {
    let buckets: Vec<BucketInfo> =
        tx.prepare(&format!("SELECT {BUCKET_COLS} FROM buckets"))?.query_map([], bucket_from_row)?.collect::<rusqlite::Result<_>>()?;
    for bucket in &buckets {
        let id = bucket.bucket_id.to_string();
        exec(
            tx,
            "UPDATE buckets SET version_seq = MAX(version_seq, (SELECT COALESCE(MAX(version), 0) FROM bindings WHERE bucket_id = ?1)) WHERE bucket_id = ?1",
            params![id],
        )?;
        replace_instance(tx, &bucket.bucket_id, now)?;
        if !bucket.records_keys() {
            continue;
        }
        let recorded = exec(
            tx,
            "INSERT INTO bucket_key_states (epoch, key, revision, state, changed_at)
             SELECT i.epoch, b.key, s.version_seq + ROW_NUMBER() OVER (ORDER BY b.key), CASE b.is_delete_marker WHEN 0 THEN 'live' ELSE 'deleted' END, ?2
             FROM bindings b JOIN buckets s ON s.bucket_id = b.bucket_id JOIN bucket_instances i ON i.bucket_id = b.bucket_id
             WHERE b.bucket_id = ?1 AND b.is_current = 1",
            params![id, now],
        )?;
        exec(tx, "UPDATE buckets SET version_seq = version_seq + ?2 WHERE bucket_id = ?1", params![id, recorded as i64])?;
    }
    Ok(())
}

pub(crate) fn drop_instance(tx: &Transaction, id: &BucketId) -> BucketResult<()> {
    exec(
        tx,
        "DELETE FROM bucket_key_states WHERE epoch IN (SELECT epoch FROM bucket_instances WHERE bucket_id = ?1)",
        params![id.to_string()],
    )?;
    exec(tx, "DELETE FROM bucket_instances WHERE bucket_id = ?1", params![id.to_string()])?;
    Ok(())
}

fn insert_instance(tx: &Transaction, id: &BucketId, history: &str, now: i64) -> BucketResult<()> {
    exec(
        tx,
        "INSERT INTO bucket_instances (bucket_id, epoch, history, created_at) VALUES (?1, ?2, ?3, ?4)",
        params![id.to_string(), new_epoch(), history, now],
    )?;
    Ok(())
}

fn instance(conn: &Connection, id: &BucketId) -> BucketResult<(String, bool)> {
    conn.query_row("SELECT epoch, history FROM bucket_instances WHERE bucket_id = ?1", params![id.to_string()], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)? == HISTORY_COMPLETE))
    })
    .optional()?
    .ok_or_else(|| BucketError::IndexInconsistent(format!("{id} has no instance record")))
}

/// Records that the visible binding of `key` changed at `revision`.
pub(crate) fn record_key(tx: &Transaction, bucket: &BucketInfo, key: &str, live: bool, revision: u64, now: i64) -> BucketResult<()> {
    if !bucket.records_keys() {
        return Ok(());
    }
    let (epoch, _) = instance(tx, &bucket.bucket_id)?;
    let state = if live { KeyStateKind::Live } else { KeyStateKind::Deleted };
    exec(
        tx,
        "INSERT INTO bucket_key_states (epoch, key, revision, state, changed_at) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(epoch, key) DO UPDATE SET revision = excluded.revision, state = excluded.state, changed_at = excluded.changed_at",
        params![epoch, key, revision as i64, state.as_str(), now],
    )?;
    Ok(())
}

/// A key seen for the first time needs room for its record; deletes never do.
pub(crate) fn check_key_room(tx: &Transaction, bucket: &BucketInfo, key: &str) -> BucketResult<()> {
    if !bucket.records_keys() {
        return Ok(());
    }
    let seq: i64 = tx.query_row("SELECT version_seq FROM buckets WHERE bucket_id = ?1", params![bucket.bucket_id.to_string()], |r| r.get(0))?;
    if (seq as u64) < MAX_RECORDED_KEYS {
        return Ok(());
    }
    let (epoch, _) = instance(tx, &bucket.bucket_id)?;
    let known = tx
        .query_row("SELECT 1 FROM bucket_key_states WHERE epoch = ?1 AND key = ?2", params![epoch, key], |_| Ok(()))
        .optional()?
        .is_some();
    let recorded: i64 = tx.query_row("SELECT COUNT(*) FROM bucket_key_states WHERE epoch = ?1", params![epoch], |r| r.get(0))?;
    if !known && recorded as u64 >= MAX_RECORDED_KEYS {
        return Err(BucketError::QuotaExceeded(QuotaExceeded {
            level: QuotaLevel::Bucket,
            what: "keys".into(),
            limit: MAX_RECORDED_KEYS,
            usage: recorded as u64,
        }));
    }
    Ok(())
}

pub(crate) fn read_key(conn: &Connection, bucket: &BucketInfo, key: &str) -> BucketResult<KeyState> {
    let id = &bucket.bucket_id;
    let (epoch, complete) = instance(conn, id)?;
    let current = current_binding(conn, id, key)?;
    let marker = current.as_ref().is_some_and(|b| b.is_delete_marker);
    let binding = current.filter(|b| !b.is_delete_marker);
    let row: Option<(i64, String)> = conn
        .query_row("SELECT revision, state FROM bucket_key_states WHERE epoch = ?1 AND key = ?2", params![epoch, key], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let (state, revision) = match (row, binding.is_some()) {
        (Some((rev, s)), true) if s == KeyStateKind::Live.as_str() => (KeyStateKind::Live, rev as u64),
        (Some((rev, s)), false) if s == KeyStateKind::Deleted.as_str() => (KeyStateKind::Deleted, rev as u64),
        (None, false) if !marker && complete => (KeyStateKind::Never, 0),
        (None, false) if !marker => (KeyStateKind::Unknown, 0),
        _ => return Err(BucketError::IndexInconsistent(format!("the state of '{key}' in {id} does not match its binding"))),
    };
    Ok(KeyState { state, checkpoint: checkpoint(&epoch, key, state, revision), epoch, binding })
}

pub(crate) fn check_guard(tx: &Transaction, bucket: &BucketInfo, guard: &Guard) -> BucketResult<()> {
    let now = read_key(tx, bucket, &guard.key)?;
    let fits = match guard.intent {
        CommitIntent::CreateFirst => now.state == KeyStateKind::Never,
        CommitIntent::Replace | CommitIntent::Delete => now.state == KeyStateKind::Live,
        CommitIntent::Restore => now.state == KeyStateKind::Deleted,
        CommitIntent::Initialize => now.state == KeyStateKind::Unknown,
    };
    if !fits || now.checkpoint != guard.checkpoint {
        return Err(BucketError::PreconditionFailed(format!("'{}' changed since its checkpoint", guard.key)));
    }
    Ok(())
}

/// Keys whose record and current binding disagree.
pub(crate) fn mismatched_keys(conn: &Connection, bucket: &BucketInfo, limit: usize) -> BucketResult<Vec<String>> {
    if !bucket.records_keys() {
        return Ok(Vec::new());
    }
    let (epoch, _) = instance(conn, &bucket.bucket_id)?;
    let mut stmt = conn.prepare(
        "SELECT key FROM bindings WHERE bucket_id = ?1 AND is_current = 1 AND NOT EXISTS (SELECT 1 FROM bucket_key_states s
            WHERE s.epoch = ?2 AND s.key = bindings.key AND s.state = CASE bindings.is_delete_marker WHEN 0 THEN 'live' ELSE 'deleted' END)
         UNION
         SELECT key FROM bucket_key_states WHERE epoch = ?2 AND state = 'live' AND NOT EXISTS (SELECT 1 FROM bindings b
            WHERE b.bucket_id = ?1 AND b.key = bucket_key_states.key AND b.is_current = 1 AND b.is_delete_marker = 0)
         LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![bucket.bucket_id.to_string(), epoch, limit as i64], |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

impl BucketStore {
    fn strict_bucket(&self, id: &BucketId) -> BucketResult<BucketInfo> {
        let bucket = self.bucket(id)?;
        if !bucket.records_keys() {
            return Err(BucketError::PolicyViolation(format!("{id} does not record key states")));
        }
        Ok(bucket)
    }

    fn report_inconsistent(&self, id: &BucketId, e: &BucketError) {
        if let BucketError::IndexInconsistent(detail) = e {
            log::error!("bucket index: {detail}");
            if let Err(e) = self.db.write(|tx| record_issue(tx, id, KEY_STATE_ISSUE, KEY_STATE_ISSUE, detail, now_ms())) {
                log::warn!("record issue of {id}: {e}");
            }
        }
    }

    /// `bucket.key_state`: what is known about a key, and the checkpoint a strict commit needs.
    pub async fn key_state(&self, id: &BucketId, caller: &Caller, key: &str) -> BucketResult<KeyState> {
        validate_key(key)?;
        let bucket = self.strict_bucket(id)?;
        self.access().authorize(&bucket, caller, Action::Read, Target::Key(key)).await?;
        let state = self.db.read(|c| read_key(c, &bucket, key));
        if let Err(e) = &state {
            self.report_inconsistent(id, e);
        }
        state
    }

    /// `bucket.commit`: 1 to 100 distinct keys, each written only if it is still
    /// as its checkpoint says; all or nothing.
    pub async fn commit(&self, id: &BucketId, caller: &Caller, ops: Vec<CommitOp>) -> BucketResult<CommitResult> {
        if ops.is_empty() || ops.len() > MAX_BATCH_OPS {
            return Err(BucketError::InvalidArgument(format!("a commit has 1 to {MAX_BATCH_OPS} operations")));
        }
        let bucket = self.strict_bucket(id)?;
        let mut keys = HashSet::new();
        let mut prepared = Vec::with_capacity(ops.len());
        let mut guards = Vec::with_capacity(ops.len());
        for CommitOp { intent, checkpoint, put } in ops {
            validate_key(&put.key)?;
            if !keys.insert(put.key.clone()) {
                return Err(BucketError::InvalidArgument(format!("'{}' appears twice in one commit", put.key)));
            }
            self.access().authorize_any(&bucket, caller, &[Action::Read], Target::Key(&put.key), false).await?;
            if intent == CommitIntent::Replace {
                self.access().authorize_any(&bucket, caller, &[Action::Write], Target::Key(&put.key), false).await?;
            }
            guards.push(Guard { key: put.key.clone(), intent, checkpoint });
            prepared.push(match intent {
                CommitIntent::Delete => {
                    let decision = self.access().authorize(&bucket, caller, Action::Delete, Target::Key(&put.key)).await?;
                    Op::Delete { key: put.key, version: None, conditions: Default::default(), decision }
                }
                _ => Op::Put(self.prepare_put(&bucket, caller, put, false).await?),
            });
        }
        let applied = self.apply_guarded(&bucket, caller, prepared, &guards).await;
        if let Err(e) = &applied {
            self.report_inconsistent(id, e);
        }
        applied
    }
}
