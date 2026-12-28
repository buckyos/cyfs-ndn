//! The GC steps that need every bucket of a manager at once.
//!
//! A reference is stored with the child (`incoming_refs`), the message that
//! creates it with the parent (`edge_outbox`), and the two can be in different
//! buckets. So no single bucket can tell whether an object is unreferenced or
//! its reference is still on the way. Each step here locks all buckets, looks
//! at the state they are in together, and commits.

use crate::gc_types::{EdgeOp, FsAnchor, GcReport};
use crate::named_store::NamedStore;
use crate::store_db::{ChunkItem, ChunkStoreState, NamedLocalStoreDB, WriteTransaction};
use crate::store_layout::StoreLayout;
use log::warn;
use ndn_lib::{ChunkId, ChunkList, NdnError, NdnResult, ObjId};
use std::collections::HashSet;

/// Edges written in one locked step; bounds how long other writers wait.
const EDGE_BATCH: usize = 256;
/// Items looked at in one locked step of a repair or an eviction.
const ITEM_BATCH: usize = 100;

pub(crate) struct Buckets {
    /// Ordered by store ID.
    stores: Vec<NamedStore>,
    layout: StoreLayout,
}

#[derive(Default)]
pub(crate) struct Delivery {
    pub delivered: u64,
    pub retried: u64,
}

/// What one eviction step removed; the chunks' files are still there.
#[derive(Default)]
pub(crate) struct Evicted {
    pub report: GcReport,
    pub chunks: Vec<ChunkId>,
}

impl Buckets {
    pub fn new(mut stores: Vec<NamedStore>, layout: StoreLayout) -> Self {
        stores.sort_by(|a, b| a.store_id().cmp(b.store_id()));
        Self { stores, layout }
    }

    pub fn stores(&self) -> &[NamedStore] {
        &self.stores
    }

    fn locked<R>(
        &self,
        f: impl FnOnce(&[WriteTransaction<'_>]) -> NdnResult<R>,
    ) -> NdnResult<R> {
        let dbs: Vec<_> = self.stores.iter().map(|store| store.db()).collect();
        NamedLocalStoreDB::write_all(&dbs, f)
    }

    /// The bucket an ID belongs to.
    fn home(&self, id: &ObjId) -> Option<usize> {
        let target = self.layout.select_primary_target(id)?;
        self.stores.iter().position(|store| store.store_id() == target.store_id)
    }

    pub fn fs_acquire_many(&self, anchors: &[FsAnchor]) -> NdnResult<()> {
        let mut by_home = vec![Vec::new(); self.stores.len()];
        for anchor in anchors {
            let home = self.home(&anchor.obj_id).ok_or_else(|| {
                NdnError::NotFound(format!("no store for {}", anchor.obj_id.to_string()))
            })?;
            by_home[home].push(anchor.clone());
        }
        for (store, anchors) in self.stores.iter().zip(by_home) {
            store.db().fs_acquire_many(&anchors)?;
        }
        Ok(())
    }

    /// Makes the recorded reference agree with what the parent holds at this
    /// moment. The order, age and number of the messages that lead here do not
    /// matter. False if the child's bucket is not available.
    fn sync_edge(
        &self,
        txs: &[WriteTransaction<'_>],
        referee: &ObjId,
        referrer: &ObjId,
    ) -> NdnResult<bool> {
        let Some(home) = self.home(referee) else { return Ok(false) };
        let held = held_by(txs, referrer, referee)?;
        NamedLocalStoreDB::set_incoming_tx(&txs[home], referee, referrer, held)?;
        Ok(true)
    }

    /// Delivers one batch of edge messages. References are let go only once no
    /// new one is waiting anywhere.
    pub fn deliver(&self, limit: usize) -> NdnResult<Delivery> {
        let (delivered, failed) = self.locked(|txs| {
            let mut op = EdgeOp::Remove;
            for tx in txs {
                if NamedLocalStoreDB::has_undelivered_add(tx)? {
                    op = EdgeOp::Add;
                }
            }
            let mut delivered = vec![Vec::new(); txs.len()];
            let mut failed = vec![Vec::new(); txs.len()];
            let mut room = limit;
            for (bucket, tx) in txs.iter().enumerate() {
                let entries = NamedLocalStoreDB::ready_edges(tx, Some(op), room)?;
                room -= entries.len();
                for entry in entries {
                    if self.sync_edge(txs, &entry.msg.referee, &entry.msg.referrer)? {
                        delivered[bucket].push(entry.seq);
                    } else {
                        warn!("no bucket for {}, edge seq={} waits", entry.msg.referee, entry.seq);
                        failed[bucket].push(entry.seq);
                    }
                }
            }
            Ok((delivered, failed))
        })?;
        // Only now that every bucket has committed: until then a repeated
        // delivery is what makes up for one that did not.
        for (bucket, store) in self.stores.iter().enumerate() {
            store.db().settle_outbox(&delivered[bucket], &failed[bucket])?;
        }
        Ok(Delivery {
            delivered: delivered.iter().map(|seqs| seqs.len() as u64).sum(),
            retried: failed.iter().map(|seqs| seqs.len() as u64).sum(),
        })
    }

    /// Delivers until nothing is ready, or `cap` messages went out.
    pub async fn deliver_up_to(&self, cap: u64) -> NdnResult<Delivery> {
        let mut total = Delivery::default();
        while total.delivered < cap {
            let round = self.deliver(EDGE_BATCH.min((cap - total.delivered) as usize))?;
            total.delivered += round.delivered;
            total.retried += round.retried;
            if round.delivered == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(total)
    }

    /// Evicts one batch of unprotected items from one bucket. None, and
    /// nothing evicted, while a new reference is on its way in any bucket: the
    /// subtree below it cannot be told from garbage yet.
    pub fn evict_batch(
        &self,
        bucket: usize,
        grace_secs: u64,
        target_bytes: u64,
    ) -> NdnResult<Option<Evicted>> {
        let db = self.stores[bucket].db();
        let objects = db.list_gc_candidates(ITEM_BATCH, grace_secs)?;
        let chunks = db.list_chunk_gc_candidates(ITEM_BATCH, grace_secs)?;
        self.locked(|txs| {
            for tx in txs {
                if NamedLocalStoreDB::has_undelivered_add(tx)? {
                    return Ok(None);
                }
            }
            let tx = &txs[bucket];
            let mut evicted = Evicted::default();
            let report = &mut evicted.report;
            let reached = |freed: u64| target_bytes > 0 && freed >= target_bytes;
            for (id, _) in &objects {
                if reached(report.freed_bytes) {
                    break;
                }
                match NamedLocalStoreDB::evict_object_tx(tx, id, grace_secs)? {
                    Some(freed) => {
                        report.evicted_objects += 1;
                        report.freed_bytes += freed;
                    }
                    None => report.skipped_protected += 1,
                }
            }
            for (id, _) in &chunks {
                if reached(report.freed_bytes) {
                    break;
                }
                match NamedLocalStoreDB::evict_chunk_tx(tx, id, grace_secs)? {
                    Some(freed) => {
                        report.evicted_chunks += 1;
                        report.freed_bytes += freed;
                        evicted.chunks.push(ChunkId::new(id)?);
                    }
                    None => report.skipped_protected += 1,
                }
            }
            Ok(Some(evicted))
        })
    }

    /// Brings `incoming_refs` and `children_expanded` in line with the pins,
    /// anchors and content that are stored. Older versions lost references to
    /// late messages and never expanded SameAs chunks. Corrected in place and
    /// in small steps: protection only grows until the stale rest is dropped,
    /// so it can stop anywhere and start over.
    pub async fn repair_references(&self) -> NdnResult<()> {
        for bucket in 0..self.stores.len() {
            let mut cursor = String::new();
            while let Some(last) = self.locked(|txs| self.repair_page(txs, bucket, &cursor))? {
                cursor = last;
                tokio::task::yield_now().await;
            }
        }
        for bucket in 0..self.stores.len() {
            let mut cursor = Default::default();
            while let Some(last) = self.locked(|txs| {
                let page = NamedLocalStoreDB::incoming_page_tx(&txs[bucket], &cursor, EDGE_BATCH)?;
                for (referee, referrer) in &page {
                    let (referee, referrer) = (ObjId::new(referee)?, ObjId::new(referrer)?);
                    if !held_by(txs, &referrer, &referee)? {
                        NamedLocalStoreDB::set_incoming_tx(&txs[bucket], &referee, &referrer, false)?;
                    }
                }
                Ok(page.into_iter().last())
            })? {
                cursor = last;
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }

    fn repair_page(
        &self,
        txs: &[WriteTransaction<'_>],
        bucket: usize,
        cursor: &str,
    ) -> NdnResult<Option<String>> {
        let mut last = None;
        let mut edges = 0;
        for id in NamedLocalStoreDB::retention_page_tx(&txs[bucket], cursor, ITEM_BATCH)? {
            let parent = ObjId::new(&id)?;
            for child in NamedLocalStoreDB::repair_item_tx(&txs[bucket], &parent)? {
                self.sync_edge(txs, &child, &parent)?;
                edges += 1;
            }
            last = Some(id);
            if edges >= EDGE_BATCH {
                break;
            }
        }
        Ok(last)
    }

    /// Maps `chunk_id` to a chunk list that is stored and does not lead back to
    /// the chunk itself: retained objects on a cycle would keep each other.
    pub fn map_same_as(&self, chunk_id: &ChunkId, size: u64, list_id: &ObjId) -> NdnResult<()> {
        let home = self
            .home(&chunk_id.to_obj_id())
            .ok_or_else(|| NdnError::NotFound("no store for same_as".to_string()))?;
        self.locked(|txs| {
            let mut pending = vec![list_id.clone()];
            let mut seen = HashSet::new();
            while let Some(list_id) = pending.pop() {
                if !list_id.is_chunk_list() {
                    return Err(NdnError::InvalidObjType(format!(
                        "SameAs target must be a ChunkList, got {list_id}"
                    )));
                }
                if !seen.insert(list_id.to_string()) {
                    continue;
                }
                let mut body = None;
                for tx in txs {
                    body = body.or(NamedLocalStoreDB::object_data_tx(tx, &list_id.to_string())?);
                }
                let body = body.ok_or_else(|| NdnError::NotFound(list_id.to_string()))?;
                for part in ChunkList::from_json(&body)?.body {
                    if part == *chunk_id {
                        return Err(NdnError::InvalidData(format!(
                            "chunk {} would be made of itself",
                            chunk_id.to_string()
                        )));
                    }
                    for tx in txs {
                        pending.extend(NamedLocalStoreDB::children_tx(tx, &part.to_obj_id())?);
                    }
                }
            }
            let mut item = ChunkItem::new(chunk_id, size);
            item.chunk_state = ChunkStoreState::SameAs(list_id.clone());
            NamedLocalStoreDB::set_chunk_item_tx(&txs[home], &item)
        })
    }
}

/// Whether `referrer` holds `referee` in whatever bucket it is stored.
fn held_by(txs: &[WriteTransaction<'_>], referrer: &ObjId, referee: &ObjId) -> NdnResult<bool> {
    for tx in txs {
        if NamedLocalStoreDB::holds_child_tx(tx, referrer, referee)? {
            return Ok(true);
        }
    }
    Ok(false)
}
