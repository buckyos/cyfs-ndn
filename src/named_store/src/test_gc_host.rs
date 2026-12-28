//! GC across buckets: a readable file has to stay readable, byte for byte,
//! whatever state its references are in. Every case runs with one bucket and
//! with three, there with each parent and child in different buckets.

use super::*;
use ndn_lib::{ChunkHasher, ChunkType};
use rusqlite::{params, Connection};
use serde_json::json;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

const PAST_GRACE: u64 = 2 * GC_GRACE_SECS;
const BACKOFF: i64 = 300;

struct Zone {
    dir: TempDir,
    mgr: NamedDataMgr,
    buckets: usize,
}

/// `file -> list -> chunks`, or `file -> mapped (SameAs) -> list -> chunks`.
struct Tree {
    file: ObjId,
    mapped: Option<ChunkId>,
    list: ObjId,
    chunks: Vec<ChunkId>,
    bytes: Vec<u8>,
}

fn chunk_of(data: &[u8]) -> ChunkId {
    let hash = ChunkHasher::new(None).unwrap().calc_from_bytes(data);
    ChunkId::from_mix_hash_result(data.len() as u64, &hash, ChunkType::Mix256)
}

impl Zone {
    async fn new(buckets: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let stores: Vec<_> = (0..buckets).map(|i| json!({"store_id": format!("s{i}"), "path": format!("s{i}")})).collect();
        std::fs::write(dir.path().join("layout.json"), json!({"epoch": 1, "stores": stores}).to_string()).unwrap();
        let mgr = open(&dir).await;
        Self { dir, mgr, buckets }
    }

    /// What another process, or this one after a restart, works with.
    async fn another_mgr(&self) -> NamedDataMgr {
        open(&self.dir).await
    }

    fn db(&self, bucket: usize) -> Connection {
        let db = Connection::open(self.dir.path().join(format!("s{bucket}/named_store.db"))).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db
    }

    fn sql(&self, sql: &str) {
        for bucket in 0..self.buckets {
            self.db(bucket).execute_batch(sql).unwrap();
        }
    }

    fn count(&self, sql: &str) -> i64 {
        (0..self.buckets).map(|bucket| self.db(bucket).query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap()).sum()
    }

    /// Makes everything stored so far older than the grace period.
    fn age(&self) {
        self.sql(&format!(
            "UPDATE objects SET create_time = create_time - {PAST_GRACE}, last_access_time = last_access_time - {PAST_GRACE};
             UPDATE chunk_items SET create_time = create_time - {PAST_GRACE}, update_time = update_time - {PAST_GRACE}, last_access_time = 0;"
        ));
    }

    /// The state after failed attempts to deliver what is waiting.
    fn back_off(&self) {
        self.sql(&format!("UPDATE edge_outbox SET attempts = 3, next_try_at = {}", now() + BACKOFF));
    }

    fn end_back_off(&self) {
        self.sql("UPDATE edge_outbox SET next_try_at = 0");
    }

    fn apart(&self, layout: &StoreLayout, parent: &ObjId, child: &ObjId) -> bool {
        let home = |id| layout.select_primary_target(id).unwrap().store_id;
        self.buckets == 1 || home(parent) != home(child)
    }

    async fn write(&self, name: &str, same_as: bool) -> Tree {
        let tree = self.plan(name, same_as).await;
        self.store(&tree).await;
        tree
    }

    /// Picks contents so that no edge stays within one bucket.
    async fn plan(&self, name: &str, same_as: bool) -> Tree {
        let layout = self.mgr.current_layout().await.unwrap();
        for salt in 0.. {
            let parts = [format!("{name} {salt} first half,").into_bytes(), format!("and the second of {name}").into_bytes()];
            let tree = tree_of(&parts, same_as);
            let content = tree.mapped.as_ref().map(|chunk| chunk.to_obj_id());
            let apart = tree.chunks.iter().all(|chunk| self.apart(&layout, &tree.list, &chunk.to_obj_id()))
                && match &content {
                    Some(mapped) => self.apart(&layout, &tree.file, mapped) && self.apart(&layout, mapped, &tree.list),
                    None => self.apart(&layout, &tree.file, &tree.list),
                };
            if apart {
                return tree;
            }
        }
        unreachable!()
    }

    async fn store(&self, tree: &Tree) {
        let mut offset = 0;
        for chunk in &tree.chunks {
            let end = offset + chunk.get_length().unwrap() as usize;
            self.mgr.put_chunk(chunk, &tree.bytes[offset..end]).await.unwrap();
            offset = end;
        }
        self.mgr.put_object(&tree.list, &list_text(&tree.chunks)).await.unwrap();
        if let Some(mapped) = &tree.mapped {
            self.mgr.add_chunk_by_same_as(mapped, tree.bytes.len() as u64, &tree.list).await.unwrap();
        }
        let content = tree.mapped.as_ref().map_or(tree.list.to_string(), |chunk| chunk.to_string());
        let (id, text) = file_of(tree.bytes.len(), content);
        assert_eq!(id, tree.file);
        self.mgr.put_object(&id, &text).await.unwrap();
    }

    async fn hold(&self, tree: &Tree) {
        self.mgr.pin(&tree.file, "holder", PinScope::Recursive, None).await.unwrap();
    }

    async fn let_go(&self, tree: &Tree) {
        self.mgr.unpin(&tree.file, "holder").await.unwrap();
    }

    /// Collects like the GC host does, until there is nothing left to collect.
    async fn collect_all(&self) {
        collect_all(&self.mgr).await;
    }

    async fn assert_readable(&self, tree: &Tree) {
        let (mut reader, _) = self.mgr.open_reader(&tree.file, None).await.unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, tree.bytes);
    }

    /// Nothing is stored, referred to or waiting any more.
    fn assert_empty(&self) {
        for sql in [
            "SELECT COUNT(*) FROM objects WHERE state = 'present'",
            "SELECT COUNT(*) FROM objects WHERE children_expanded != 0 OR eviction_class != 0",
            "SELECT COUNT(*) FROM chunk_items",
            "SELECT COUNT(*) FROM incoming_refs",
            "SELECT COUNT(*) FROM edge_outbox",
        ] {
            assert_eq!(self.count(sql), 0, "{sql}");
        }
        for bucket in 0..self.buckets {
            assert_eq!(files_in(&self.dir.path().join(format!("s{bucket}/chunks"))), 0);
        }
    }

    /// The file is the only thing left, and goes once it is let go.
    async fn assert_kept_then_collected(&self, tree: &Tree) {
        self.age();
        self.collect_all().await;
        self.assert_readable(tree).await;
        self.let_go(tree).await;
        self.collect_all().await;
        self.assert_empty();
    }

    fn holders_of(&self, id: &ObjId) -> i64 {
        self.count(&format!("SELECT COUNT(*) FROM incoming_refs WHERE referee = '{}'", id.to_string()))
    }
}

async fn open(dir: &TempDir) -> NamedDataMgr {
    NamedDataMgr::get_store_mgr(&dir.path().join("layout.json"), &HashMap::new()).await.unwrap()
}

async fn collect_all(mgr: &NamedDataMgr) {
    for _ in 0..20 {
        let gc = mgr.maintenance_round(true).await.unwrap().gc;
        assert!(!gc.deferred);
        if gc.evicted_objects + gc.evicted_chunks == 0 {
            return;
        }
    }
    panic!("still collecting");
}

fn tree_of(parts: &[Vec<u8>], same_as: bool) -> Tree {
    let bytes = parts.concat();
    let chunks: Vec<_> = parts.iter().map(|part| chunk_of(part)).collect();
    let list = ChunkList::from_chunk_list(chunks.clone()).unwrap().gen_obj_id().0;
    let mapped = same_as.then(|| chunk_of(&bytes));
    let content = mapped.as_ref().map_or(list.to_string(), |chunk| chunk.to_string());
    Tree { file: file_of(bytes.len(), content).0, mapped, list, chunks, bytes }
}

fn file_of(size: usize, content: String) -> (ObjId, String) {
    use ndn_lib::NamedObject;
    let mut file = FileObject::default();
    file.size = size as u64;
    file.content = content;
    file.gen_obj_id()
}

fn list_text(chunks: &[ChunkId]) -> String {
    ChunkList::from_chunk_list(chunks.to_vec()).unwrap().gen_obj_id().1
}

fn files_in(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    entries
        .map(|entry| entry.unwrap().path())
        .map(|path| if path.is_dir() { files_in(&path) } else { 1 })
        .sum()
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64
}

#[tokio::test]
async fn a_retained_file_stays_readable_and_goes_after_its_last_holder() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("kept", same_as).await;
            zone.hold(&tree).await;
            zone.mgr.fs_acquire(&tree.file, 7, 0).await.unwrap();
            zone.age();
            zone.collect_all().await;
            zone.let_go(&tree).await;
            zone.collect_all().await;
            zone.assert_readable(&tree).await;
            zone.mgr.fs_release(&tree.file, 7, 0).await.unwrap();
            zone.collect_all().await;
            zone.assert_empty();
        }
    }
}

#[tokio::test]
async fn a_forced_collection_right_after_the_pin_keeps_the_subtree() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("forced", same_as).await;
            zone.age();
            zone.hold(&tree).await;
            assert!(matches!(zone.mgr.forced_gc_until(1).await, Err(NdnError::IoError(_))));
            zone.assert_readable(&tree).await;
            zone.assert_kept_then_collected(&tree).await;
        }
    }
}

#[tokio::test]
async fn a_reference_waiting_for_its_retry_holds_off_every_collection() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("retry", same_as).await;
            zone.age();
            zone.hold(&tree).await;
            zone.back_off();

            let gc = zone.mgr.maintenance_round(true).await.unwrap().gc;
            assert!(gc.deferred);
            assert_eq!((gc.evicted_objects, gc.evicted_chunks), (0, 0));
            assert!(matches!(zone.mgr.forced_gc_until(1).await, Err(NdnError::NotReady(_))));
            assert!(zone.mgr.evict_unprotected(Duration::ZERO, 0).await.unwrap().deferred);
            zone.assert_readable(&tree).await;

            zone.end_back_off();
            zone.assert_kept_then_collected(&tree).await;
        }
    }
}

#[tokio::test]
async fn a_round_that_reached_its_delivery_limit_evicts_nothing() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("limit", same_as).await;
            zone.age();
            zone.hold(&tree).await;
            let set = zone.mgr.buckets().await.unwrap();
            let edges = if same_as { 4 } else { 3 };
            for _ in 0..edges {
                for bucket in 0..buckets {
                    assert!(set.evict_batch(bucket, GC_GRACE_SECS, 0).unwrap().is_none());
                }
                assert_eq!(set.deliver_up_to(1).await.unwrap().delivered, 1);
            }
            for bucket in 0..buckets {
                let evicted = set.evict_batch(bucket, GC_GRACE_SECS, 0).unwrap().unwrap().report;
                assert_eq!((evicted.evicted_objects, evicted.evicted_chunks), (0, 0));
            }
            zone.assert_kept_then_collected(&tree).await;
        }
    }
}

#[tokio::test]
async fn a_pin_taken_between_delivery_and_eviction_is_seen() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("between", same_as).await;
            zone.age();
            zone.mgr.maintenance_round(false).await.unwrap();
            let set = zone.mgr.buckets().await.unwrap();
            // From another process, as the pinning service is.
            let other = zone.another_mgr().await;
            other.pin(&tree.file, "holder", PinScope::Recursive, None).await.unwrap();
            for bucket in 0..buckets {
                assert!(set.evict_batch(bucket, GC_GRACE_SECS, 0).unwrap().is_none());
            }
            zone.assert_kept_then_collected(&tree).await;
        }
    }
}

#[tokio::test]
async fn a_late_remove_does_not_undo_a_new_reference() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("late remove", same_as).await;
            zone.hold(&tree).await;
            zone.mgr.maintenance_round(false).await.unwrap();
            zone.let_go(&tree).await;
            zone.back_off();
            zone.hold(&tree).await;
            zone.mgr.maintenance_round(false).await.unwrap();
            assert_eq!(zone.count("SELECT COUNT(*) FROM edge_outbox WHERE op = 'remove'"), 1);
            zone.end_back_off();
            zone.mgr.maintenance_round(false).await.unwrap();
            assert_eq!(zone.mgr.outbox_count().await.unwrap(), 0);
            assert_eq!(zone.mgr.debug_dump_expand_state(&tree.list).await.unwrap().eviction_class, 1);
            zone.assert_kept_then_collected(&tree).await;
        }
    }
}

#[tokio::test]
async fn a_late_add_does_not_bring_back_a_reference() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("late add", same_as).await;
            zone.hold(&tree).await;
            zone.back_off();
            zone.let_go(&tree).await;
            // The remove waits for the add, which would undo it otherwise.
            zone.mgr.maintenance_round(false).await.unwrap();
            assert_eq!(zone.mgr.outbox_count().await.unwrap(), 2);
            zone.end_back_off();
            zone.mgr.maintenance_round(false).await.unwrap();
            assert_eq!(zone.count("SELECT COUNT(*) FROM incoming_refs"), 0);
            zone.age();
            zone.collect_all().await;
            zone.assert_empty();
        }
    }
}

#[tokio::test]
async fn messages_delivered_again_after_a_restart_change_nothing() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let tree = zone.write("replay", same_as).await;
            let mut sent: Vec<Vec<(String, String, String)>> = vec![Vec::new(); buckets];
            let keep_a_copy = |sent: &mut Vec<Vec<(String, String, String)>>| {
                for bucket in 0..buckets {
                    let db = zone.db(bucket);
                    let mut stmt = db.prepare("SELECT op, referee, referrer FROM edge_outbox ORDER BY seq").unwrap();
                    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
                    sent[bucket].extend(rows.map(|row| row.unwrap()));
                }
            };
            let send_again = |sent: &Vec<Vec<(String, String, String)>>| {
                for bucket in 0..buckets {
                    for (op, referee, referrer) in &sent[bucket] {
                        zone.db(bucket)
                            .execute(
                                "INSERT INTO edge_outbox (op, referee, referrer, target_epoch, created_at) VALUES (?1, ?2, ?3, 1, 0)",
                                params![op, referee, referrer],
                            )
                            .unwrap();
                    }
                }
            };
            for held in [true, false, true] {
                if held { zone.hold(&tree).await } else { zone.let_go(&tree).await }
                let set = zone.mgr.buckets().await.unwrap();
                loop {
                    keep_a_copy(&mut sent);
                    if set.deliver(1).unwrap().delivered == 0 {
                        break;
                    }
                }
            }
            assert!(sent.iter().flatten().any(|(op, ..)| op == "remove"));
            // Everything ever sent arrives once more, at a restarted host.
            send_again(&sent);
            let mgr = zone.another_mgr().await;
            zone.age();
            collect_all(&mgr).await;
            zone.assert_readable(&tree).await;
            zone.let_go(&tree).await;
            send_again(&sent);
            collect_all(&mgr).await;
            zone.assert_empty();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_hosts_and_holders_agree_in_the_end() {
    for buckets in [1, 3] {
        for same_as in [false, true] {
            let zone = Zone::new(buckets).await;
            let kept = zone.write("kept throughout", same_as).await;
            zone.hold(&kept).await;
            let flipped = zone.write("held on and off", same_as).await;
            zone.age();
            let mut hosts = Vec::new();
            for _ in 0..2 {
                let mgr = zone.another_mgr().await;
                hosts.push(tokio::spawn(async move {
                    for _ in 0..40 {
                        mgr.maintenance_round(false).await.unwrap();
                    }
                }));
            }
            let evictor = zone.another_mgr().await;
            hosts.push(tokio::spawn(async move {
                for _ in 0..40 {
                    evictor.evict_unprotected(Duration::from_secs(GC_GRACE_SECS), 0).await.unwrap();
                }
            }));
            zone.mgr.pin(&flipped.file, "extra", PinScope::Lease, None).await.unwrap();
            for _ in 0..40 {
                zone.hold(&flipped).await;
                tokio::task::yield_now().await;
                zone.let_go(&flipped).await;
            }
            zone.hold(&flipped).await;
            for host in hosts {
                host.await.unwrap();
            }
            // Its content was garbage for a while and may be gone.
            zone.store(&flipped).await;
            zone.age();
            zone.collect_all().await;
            zone.assert_readable(&kept).await;
            zone.assert_readable(&flipped).await;
            assert_eq!(zone.holders_of(&kept.list), 1);
            assert_eq!(zone.holders_of(&flipped.list), 1);
            zone.mgr.unpin(&flipped.file, "extra").await.unwrap();
            zone.let_go(&flipped).await;
            zone.let_go(&kept).await;
            zone.collect_all().await;
            zone.assert_empty();
        }
    }
}

#[tokio::test]
async fn a_same_as_file_pinned_before_it_arrives_is_kept() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.plan("arrives later", true).await;
        zone.hold(&tree).await;
        zone.mgr.maintenance_round(false).await.unwrap();
        // The file first: its content is known by ID long before its bytes.
        let (id, text) = file_of(tree.bytes.len(), tree.mapped.as_ref().unwrap().to_string());
        zone.mgr.put_object(&id, &text).await.unwrap();
        zone.mgr.maintenance_round(false).await.unwrap();
        zone.store(&tree).await;
        zone.assert_kept_then_collected(&tree).await;
    }
}

#[tokio::test]
async fn a_replaced_mapping_moves_its_protection() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        // The same content cut differently: the first part is in both lists.
        let (tree, other) = loop_until_apart(&zone).await;
        zone.store(&tree).await;
        zone.hold(&tree).await;
        zone.mgr.maintenance_round(false).await.unwrap();
        zone.age();

        zone.store(&other).await;
        zone.back_off();
        assert_eq!(zone.holders_of(&tree.list), 1, "the old list is held until the new one is");
        assert!(zone.mgr.maintenance_round(true).await.unwrap().gc.deferred);
        zone.end_back_off();
        zone.age();
        zone.collect_all().await;
        zone.assert_readable(&other).await;
        assert_eq!((zone.holders_of(&tree.list), zone.holders_of(&other.list)), (0, 1));
        assert!(!zone.mgr.is_object_exist(&tree.list).await.unwrap());
        assert!(!zone.mgr.have_chunk(&tree.chunks[1]).await);

        // Bytes of its own instead of a list, and no content at all.
        zone.mgr.put_chunk(tree.mapped.as_ref().unwrap(), &tree.bytes).await.unwrap();
        zone.age();
        zone.collect_all().await;
        zone.assert_readable(&tree).await;
        assert_eq!(zone.count("SELECT COUNT(*) FROM chunk_items"), 1);
        zone.let_go(&tree).await;
        zone.collect_all().await;
        zone.assert_empty();
    }
}

async fn loop_until_apart(zone: &Zone) -> (Tree, Tree) {
    let layout = zone.mgr.current_layout().await.unwrap();
    for salt in 0.. {
        let first = format!("shared start {salt},").into_bytes();
        let tree = tree_of(&[first.clone(), b"one tail".to_vec()], true);
        let other = tree_of(&[first, b"one ".to_vec(), b"tail".to_vec()], true);
        assert_eq!((&tree.file, &tree.mapped), (&other.file, &other.mapped));
        let mapped = tree.mapped.as_ref().unwrap().to_obj_id();
        if zone.apart(&layout, &tree.file, &mapped)
            && [&tree, &other].iter().all(|t| {
                zone.apart(&layout, &mapped, &t.list)
                    && t.chunks.iter().all(|chunk| zone.apart(&layout, &t.list, &chunk.to_obj_id()))
            })
        {
            return (tree, other);
        }
    }
    unreachable!()
}

#[tokio::test]
async fn a_chunk_shared_by_two_files_goes_with_the_last_one() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let (tree, _) = loop_until_apart(&zone).await;
        zone.store(&tree).await;
        zone.hold(&tree).await;
        // A plain file of the same list beside the mapped one.
        let (plain, text) = file_of(tree.bytes.len(), tree.list.to_string());
        zone.mgr.put_object(&plain, &text).await.unwrap();
        zone.mgr.pin(&plain, "second", PinScope::Recursive, None).await.unwrap();
        zone.age();
        zone.collect_all().await;
        assert_eq!(zone.holders_of(&tree.list), 2);
        zone.mgr.unpin(&plain, "second").await.unwrap();
        zone.assert_kept_then_collected(&tree).await;
    }
}

#[tokio::test]
async fn a_mapping_that_would_contain_itself_is_refused() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.write("cycle", true).await;
        let mapped = tree.mapped.clone().unwrap();
        let list = |parts: Vec<ChunkId>| ChunkList::from_chunk_list(parts).unwrap().gen_obj_id();

        let (direct, text) = list(vec![mapped.clone()]);
        zone.mgr.put_object(&direct, &text).await.unwrap();
        let size = tree.bytes.len() as u64;
        assert!(matches!(zone.mgr.add_chunk_by_same_as(&mapped, size, &direct).await, Err(NdnError::InvalidData(_))));

        // Through a second mapped chunk.
        let outer = ChunkId::from_mix_hash_result(size + 1, &[9; 32], ChunkType::Mix256);
        let (outer_list, text) = list(vec![mapped.clone(), tree.chunks[0].clone()]);
        zone.mgr.put_object(&outer_list, &text).await.unwrap();
        zone.mgr.add_chunk_by_same_as(&outer, size + 1, &outer_list).await.unwrap();
        let (through, text) = list(vec![outer.clone()]);
        zone.mgr.put_object(&through, &text).await.unwrap();
        assert!(matches!(zone.mgr.add_chunk_by_same_as(&mapped, size, &through).await, Err(NdnError::InvalidData(_))));

        let missing = list(vec![chunk_of(b"never stored as a list")]).0;
        assert!(matches!(zone.mgr.add_chunk_by_same_as(&mapped, size, &missing).await, Err(NdnError::NotFound(_))));
        zone.assert_readable(&tree).await;
    }
}

#[tokio::test]
async fn an_object_under_an_id_that_is_not_its_own_is_refused() {
    let zone = Zone::new(1).await;
    let dir = |tag: &str| ObjId::new(&format!("cydir:{:0<64}", tag)).unwrap();
    let (a, b) = (dir("a"), dir("b"));
    let naming = |child: &ObjId| {
        let mut dir = DirObject::new(Some("d".into()));
        dir.object_map.insert("child".into(), SimpleMapItem::ObjId(child.clone()));
        dir.gen_obj_id().unwrap()
    };
    // A -> B -> A needs an ID that its content does not give.
    for (id, child) in [(&a, &b), (&b, &a)] {
        let (own, text) = naming(child);
        assert!(matches!(zone.mgr.put_object(id, &text).await, Err(NdnError::InvalidId(_))));
        zone.mgr.put_object(&own, &text).await.unwrap();
    }
    let chunk = chunk_of(b"x").to_obj_id();
    assert!(matches!(zone.mgr.put_object(&chunk, "{}").await, Err(NdnError::InvalidObjType(_))));
    assert_eq!(zone.count("SELECT COUNT(*) FROM objects"), 2);
}

/// Turns the store into what versions before the fix left behind.
fn lose_references(zone: &Zone, tree: &Tree) {
    let list = tree.list.to_string();
    // A late remove took the list's only reference, and the list let go of its
    // chunks. For a SameAs file the chunk was never expanded to begin with.
    zone.sql(&format!(
        "DELETE FROM incoming_refs WHERE referee = '{list}' OR referrer = '{list}';
         UPDATE objects SET eviction_class = 0, children_expanded = 0 WHERE obj_id = '{list}';"
    ));
    if let Some(mapped) = &tree.mapped {
        zone.sql(&format!("UPDATE objects SET children_expanded = 0 WHERE obj_id = '{}'", mapped.to_string()));
        zone.sql(&format!("DELETE FROM objects WHERE obj_id = '{list}' AND state = 'shadow'"));
    }
    for chunk in &tree.chunks {
        zone.sql(&format!("DELETE FROM objects WHERE obj_id = '{}'", chunk.to_string()));
    }
}

#[tokio::test]
async fn references_lost_by_older_versions_are_repaired_before_the_first_eviction() {
    for buckets in [1, 3] {
        for forced in [false, true] {
            let zone = Zone::new(buckets).await;
            let plain = zone.write("lost to a late remove", false).await;
            let mapped = zone.write("never expanded", true).await;
            for tree in [&plain, &mapped] {
                zone.hold(tree).await;
            }
            zone.mgr.maintenance_round(false).await.unwrap();
            // One that is there although its parent holds nothing, and one
            // whose row went with an older `remove_object`.
            let loose = zone.write("released long ago", false).await;
            zone.sql(&format!(
                "INSERT INTO incoming_refs VALUES ('{}', '{}', 1, 0);
                 UPDATE objects SET eviction_class = 1 WHERE obj_id = '{}'",
                loose.list.to_string(), loose.file.to_string(), loose.list.to_string()
            ));
            zone.age();
            for tree in [&plain, &mapped] {
                lose_references(&zone, tree);
            }

            let mgr = zone.another_mgr().await;
            if forced {
                assert!(matches!(mgr.forced_gc_until(u64::MAX).await, Err(NdnError::IoError(_))));
            } else {
                mgr.maintenance_round(true).await.unwrap();
            }
            collect_all(&mgr).await;
            for tree in [&plain, &mapped] {
                zone.assert_readable(tree).await;
                assert_eq!(zone.holders_of(&tree.list), 1);
                assert_eq!(zone.holders_of(&tree.chunks[0].to_obj_id()), 1);
            }
            assert_eq!(zone.holders_of(&loose.list), 0);
            assert!(!zone.mgr.is_object_exist(&loose.list).await.unwrap());
            for tree in [&plain, &mapped] {
                zone.let_go(tree).await;
            }
            collect_all(&mgr).await;
            zone.sql("DELETE FROM incoming_refs WHERE referrer LIKE 'none'");
            zone.assert_empty();
        }
    }
}

#[tokio::test]
async fn an_eviction_waits_for_a_repair_that_fails() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.write("unreadable neighbour", true).await;
        zone.hold(&tree).await;
        zone.mgr.maintenance_round(false).await.unwrap();
        zone.age();
        lose_references(&zone, &tree);
        // Sorts after everything, so the pass is well under way when it stops.
        zone.sql("INSERT INTO pins (obj_id, owner, scope, created_at) VALUES ('~', 'x', 'lease', 0)");
        let mgr = zone.another_mgr().await;
        for _ in 0..2 {
            assert!(mgr.maintenance_round(true).await.is_err());
            assert!(mgr.forced_gc_until(1).await.is_err());
        }
        zone.assert_readable(&tree).await;
        zone.sql("DELETE FROM pins WHERE obj_id = '~'");
        collect_all(&mgr).await;
        zone.assert_kept_then_collected(&tree).await;
    }
}

#[tokio::test]
async fn unbound_objects_and_chunks_get_the_same_grace_period() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let fresh = zone.write("just written", true).await;
        zone.collect_all().await;
        zone.assert_readable(&fresh).await;

        // Found stored, and so not written again, counts as written.
        zone.age();
        assert!(zone.mgr.is_object_stored(&fresh.file, None).await.unwrap());
        zone.collect_all().await;
        zone.assert_readable(&fresh).await;

        zone.age();
        zone.store(&fresh).await;
        zone.collect_all().await;
        zone.assert_readable(&fresh).await;

        zone.age();
        zone.collect_all().await;
        zone.assert_empty();
    }
}

#[tokio::test]
async fn a_pin_that_ran_out_lets_go_of_the_subtree() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.write("for a while", true).await;
        let mapped = tree.mapped.as_ref().unwrap().to_obj_id();
        zone.mgr.pin(&mapped, "t", PinScope::Recursive, Some(Duration::from_secs(3600))).await.unwrap();
        zone.mgr.maintenance_round(true).await.unwrap();
        zone.age();
        zone.sql("UPDATE pins SET expires_at = 1");
        // Evicted before the pin's own row is expired, it still lets go.
        let gc = zone.mgr.evict_unprotected(Duration::from_secs(GC_GRACE_SECS), 0).await.unwrap();
        assert_eq!((gc.evicted_objects, gc.evicted_chunks), (1, 1));
        zone.collect_all().await;
        zone.assert_empty();
    }
}

#[tokio::test]
async fn content_written_back_under_its_pin_protects_its_children_again() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.write("removed and restored", true).await;
        zone.hold(&tree).await;
        zone.mgr.maintenance_round(false).await.unwrap();
        zone.mgr.remove_object(&tree.file).await.unwrap();
        zone.mgr.remove_chunk(tree.mapped.as_ref().unwrap()).await.unwrap();
        zone.mgr.remove_object(&tree.list).await.unwrap();
        zone.mgr.maintenance_round(false).await.unwrap();
        assert!(!zone.mgr.is_object_exist(&tree.file).await.unwrap());
        assert_eq!(zone.count("SELECT COUNT(*) FROM incoming_refs"), 0);
        assert_eq!(zone.mgr.anchor_state(&tree.file, "holder").await.unwrap(), CascadeStateP0::Pending);
        zone.store(&tree).await;
        assert_eq!(zone.mgr.anchor_state(&tree.file, "holder").await.unwrap(), CascadeStateP0::Materializing);
        zone.assert_kept_then_collected(&tree).await;
    }
}

#[tokio::test]
async fn children_embedded_in_a_directory_protect_their_content() {
    for buckets in [1, 3] {
        let zone = Zone::new(buckets).await;
        let tree = zone.write("inside", true).await;
        let text = zone.mgr.get_object(&tree.file).await.unwrap();
        let mut dir = DirObject::new(Some("d".into()));
        dir.object_map.insert("f".into(), SimpleMapItem::Object("cyfile".into(), serde_json::from_str(&text).unwrap()));
        let dir_id = dir.gen_obj_id().unwrap().0;
        zone.mgr.put_object(&dir_id, &serde_json::to_string(&dir).unwrap()).await.unwrap();
        zone.mgr.remove_object(&tree.file).await.unwrap();
        zone.mgr.pin(&dir_id, "holder", PinScope::Recursive, None).await.unwrap();
        zone.age();
        zone.collect_all().await;
        assert!(zone.mgr.is_object_stored(&dir_id, None).await.unwrap());
        assert_eq!(zone.mgr.get_chunk_data(tree.mapped.as_ref().unwrap()).await.unwrap(), tree.bytes);
    }
}

#[tokio::test]
async fn a_target_is_met_with_as_few_evictions_as_it_takes() {
    let zone = Zone::new(3).await;
    for index in 0..250 {
        let body = format!("garbage {index}").into_bytes();
        zone.mgr.put_chunk(&chunk_of(&body), &body).await.unwrap();
    }
    assert!(matches!(zone.mgr.forced_gc_until(1).await, Err(NdnError::IoError(_))), "all of it is fresh");
    zone.age();
    let freed = zone.mgr.forced_gc_until(100).await.unwrap();
    assert!((100..115).contains(&freed), "{freed}");
    zone.collect_all().await;
    zone.assert_empty();
}
