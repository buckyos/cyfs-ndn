//! Removes inodes that no directory entry points to any more
//! (`doc/NamedFileSystem_Ops_v4.md` §3.7). Until then their rows go on holding
//! objects.
//!
//! There is no queue: an inode other than the root without `ref_by` is what
//! waits for removal. Each step is a short transaction and can be repeated.

use crate::anchors::Anchors;
use crate::fs_meta_service::{
    map_db_err, unix_timestamp, DENTRY_TARGET_INODE, NODE_STATE_COOLING, NODE_STATE_DIR_NORMAL,
    NODE_STATE_DIR_OVERLAY, NODE_STATE_LINKED, NODE_STATE_WORKING,
};
use cyfs::IndexNodeId;
use fs_buffer::FileBufferService;
use krpc::RPCErrors;
use log::{info, warn};
use ndn_lib::NdnError;
use rusqlite::{params, Connection};
use std::sync::{Arc, Mutex};

/// How long an inode stays after its last change. Leaves time to those who
/// still work with it: an open reader, or a caller about to link it.
pub(crate) const DETACHED_GRACE_SECS: u64 = 3600;

/// Rows removed in one transaction.
const ROWS_PER_STEP: usize = 256;

#[derive(Default)]
struct Step {
    rows: usize,
    inodes: usize,
    /// Buffers of files that were never turned into objects.
    buffers: Vec<String>,
}

/// Removes every inode that has been detached for `grace_secs` with all that is
/// below it, and returns how many.
///
/// A file being written, or one whose object still reads from its buffer, stays
/// until it leaves that state.
pub(crate) async fn remove_detached(
    conn: &Arc<Mutex<Connection>>,
    anchors: &Arc<Anchors>,
    buffer: Option<&Arc<dyn FileBufferService>>,
    root: IndexNodeId,
    grace_secs: u64,
) -> Result<usize, RPCErrors> {
    let has_buffer = buffer.is_some();
    let mut inodes = 0;
    loop {
        let (conn, anchors) = (conn.clone(), anchors.clone());
        let step = tokio::task::spawn_blocking(move || {
            let conn = conn
                .lock()
                .map_err(|e| RPCErrors::ReasonError(format!("conn lock poisoned: {}", e)))?;
            anchors.write(&conn, |conn| remove_some(conn, root, grace_secs, has_buffer))
        })
        .await
        .map_err(|e| RPCErrors::ReasonError(format!("db task join failed: {}", e)))??;
        if let Some(buffer) = buffer {
            for handle in &step.buffers {
                discard_buffer(buffer.as_ref(), handle).await;
            }
        }
        inodes += step.inodes;
        if step.rows == 0 {
            break;
        }
    }
    if inodes > 0 {
        info!("fsmeta: removed {} detached inodes", inodes);
    }
    Ok(inodes)
}

fn remove_some(
    conn: &Connection,
    root: IndexNodeId,
    grace_secs: u64,
    has_buffer: bool,
) -> Result<Step, RPCErrors> {
    let now = unix_timestamp() as i64;
    let waiting = conn
        .prepare_cached(
            "SELECT inode_id, state, fb_handle FROM nodes n
             WHERE ref_by IS NULL AND inode_id != ?1 AND updated_at <= ?2
               AND (lease_expire_at IS NULL OR lease_expire_at <= ?3)
               AND state NOT IN (?4, ?5) AND (state != ?6 OR ?7)
               AND NOT EXISTS (SELECT 1 FROM dentries d WHERE d.target_inode_id = n.inode_id)
             LIMIT ?8",
        )
        .and_then(|mut stmt| {
            stmt.query_map(
                params![
                    root as i64,
                    now - grace_secs as i64,
                    now,
                    NODE_STATE_WORKING,
                    NODE_STATE_LINKED,
                    NODE_STATE_COOLING,
                    has_buffer,
                    ROWS_PER_STEP as i64
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?
            .collect::<rusqlite::Result<Vec<(i64, i64, Option<String>)>>>()
        })
        .map_err(map_db_err)?;

    let mut step = Step::default();
    for (inode_id, state, fb_handle) in waiting {
        if matches!(state, NODE_STATE_DIR_NORMAL | NODE_STATE_DIR_OVERLAY)
            && !remove_entries(conn, inode_id, &mut step)?
        {
            break;
        }
        step.rows += conn
            .execute("DELETE FROM nodes WHERE inode_id = ?1", params![inode_id])
            .map_err(map_db_err)?;
        step.inodes += 1;
        if state == NODE_STATE_COOLING {
            step.buffers.extend(fb_handle);
        }
        if step.rows >= ROWS_PER_STEP {
            break;
        }
    }
    Ok(step)
}

/// Removes entries of a detached directory and detaches the inodes they point
/// to. False if some are left for the next step.
fn remove_entries(conn: &Connection, dir: i64, step: &mut Step) -> Result<bool, RPCErrors> {
    let entries = conn
        .prepare_cached(
            "SELECT dentry_id, target_type, target_inode_id FROM dentries
             WHERE parent_inode_id = ?1 LIMIT ?2",
        )
        .and_then(|mut stmt| {
            stmt.query_map(params![dir, ROWS_PER_STEP as i64], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<Vec<(i64, i64, Option<i64>)>>>()
        })
        .map_err(map_db_err)?;
    for (dentry_id, target_type, inode_id) in &entries {
        if *target_type == DENTRY_TARGET_INODE {
            // `updated_at` stays: the grace period counts from its own last change.
            conn.execute(
                "UPDATE nodes SET ref_by = NULL WHERE inode_id = ?1 AND ref_by = ?2",
                params![inode_id, dentry_id],
            )
            .map_err(map_db_err)?;
        }
        step.rows += conn
            .execute("DELETE FROM dentries WHERE dentry_id = ?1", params![dentry_id])
            .map_err(map_db_err)?;
    }
    Ok(entries.len() < ROWS_PER_STEP)
}

async fn discard_buffer(buffer: &dyn FileBufferService, handle: &str) {
    let result = match buffer.get_buffer(handle).await {
        Ok(record) => buffer.remove(&record).await,
        Err(e) => Err(e),
    };
    match result {
        Ok(()) | Err(NdnError::NotFound(_)) => {}
        Err(e) => warn!("fsmeta: buffer {} of a removed file was not discarded: {}", handle, e),
    }
}
