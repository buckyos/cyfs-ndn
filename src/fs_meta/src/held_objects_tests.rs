//! What a path leads to stays readable through any GC, and is collected once no
//! path leads to it. GC here ignores the grace period, which would otherwise
//! hide a missing registration for a day.

use crate::anchors::Anchors;
use crate::detached::remove_detached;
use crate::fs_meta_service::FSMetaService;
use cyfs::{
    CommitPolicy, DentryTarget, FsMetaClient, NamedFileMgr, NodeState, OpenWriteFlag, PathKind,
    ReadOptions,
};
use fs_buffer::{FileBufferService, LocalFileBufferService};
use named_store::{
    FsAnchor, NamedDataMgr, NamedLocalStore, StoreLayout, StoreTarget, GC_GRACE_SECS,
};
use ndn_lib::{
    ChunkHasher, ChunkId, ChunkList, ChunkType, FileObject, NamedObject, NfsPath, ObjId,
};
use rusqlite::Connection;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

fn p(path: &str) -> NfsPath {
    NfsPath::new(path)
}

struct Fixture {
    fs: Arc<NamedFileMgr>,
    buffer: Arc<LocalFileBufferService>,
    meta: Arc<FsMetaClient>,
    store: Arc<NamedDataMgr>,
    anchors: Arc<Anchors>,
    conn: Arc<Mutex<Connection>>,
    dir: TempDir,
}

async fn open_store(dir: &Path, buckets: usize) -> Arc<NamedDataMgr> {
    let store = Arc::new(NamedDataMgr::new());
    let mut targets = Vec::new();
    for i in 0..buckets {
        let local = NamedLocalStore::get_named_store_by_path(dir.join(format!("s{i}"))).await.unwrap();
        targets.push(StoreTarget {
            store_id: local.store_id().to_string(),
            device_did: String::new(),
            capacity: None,
            used: None,
            readonly: false,
            enabled: true,
            weight: 1,
        });
        store.register_store(Arc::new(tokio::sync::Mutex::new(local))).await;
    }
    store.add_layout(StoreLayout::new(1, targets, 0, 0)).await;
    store
}

impl Fixture {
    async fn new(buckets: usize) -> Self {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), buckets).await;
        Self::open(dir, store, true)
    }

    /// With `registers` false the service works like one that knows nothing of
    /// the store's GC.
    fn open(dir: TempDir, store: Arc<NamedDataMgr>, registers: bool) -> Self {
        let buffer = Arc::new(
            LocalFileBufferService::new(dir.path().to_owned(), 0).with_named_store_mgr(store.clone()),
        );
        let mut service = FSMetaService::new(dir.path().join("meta.db").to_str().unwrap())
            .unwrap()
            .with_buffer("test".into(), buffer.clone());
        if registers {
            service = service.with_named_store(store.clone());
        }
        let (anchors, conn) = (service.anchors.clone(), service.conn.clone());
        let meta = Arc::new(FsMetaClient::new_in_process(Box::new(service)));
        let fs = Arc::new(NamedFileMgr::with_layout_mgr(
            "test".into(),
            meta.clone(),
            buffer.clone(),
            None,
            CommitPolicy::Staged,
            store.clone(),
        ));
        Self { fs, buffer, meta, store, anchors, conn, dir }
    }

    /// A restart, with the store as it is.
    fn reopen(self) -> Self {
        let Self { dir, store, .. } = self;
        Self::open(dir, store, true)
    }

    /// What the service does on its own after a start, to its end.
    async fn upkeep(&self) {
        let anchors = self.anchors.clone();
        tokio::task::spawn_blocking(move || {
            anchors.register_all()?;
            anchors.release_unheld()
        })
        .await
        .unwrap()
        .unwrap();
    }

    /// Writes a file through the path interface and turns it into an object.
    async fn write(&self, path: &str, bytes: &[u8]) -> ObjId {
        self.fs.append(&p(path), bytes).await.unwrap();
        let Some(NodeState::Cooling(cooling)) = self.fs.stat(&p(path)).await.unwrap().state else {
            panic!("expected Cooling")
        };
        let _ = self.buffer.set_fsmeta_client(self.meta.clone());
        let record = self.buffer.get_buffer(&cooling.fb_handle).await.unwrap();
        assert!(self.buffer.cacl_name(&record).await.unwrap());
        self.fs.stat(&p(path)).await.unwrap().obj_id.unwrap()
    }

    /// Puts `file -> list -> two chunks` into the store without any path.
    async fn put(&self, text: &str) -> (ObjId, Vec<u8>) {
        let parts = [format!("{text}, first half; "), format!("{text}, second half")];
        let mut chunks = Vec::new();
        for part in &parts {
            let hash = ChunkHasher::new(None).unwrap().calc_from_bytes(part.as_bytes());
            let id = ChunkId::from_mix_hash_result(part.len() as u64, &hash, ChunkType::Mix256);
            self.store.put_chunk(&id, part.as_bytes()).await.unwrap();
            chunks.push(id);
        }
        let (list, body) = ChunkList::from_chunk_list(chunks).unwrap().gen_obj_id();
        self.store.put_object(&list, &body).await.unwrap();
        let bytes = parts.concat().into_bytes();
        let mut file = FileObject::default();
        file.size = bytes.len() as u64;
        file.content = list.to_string();
        let (id, body) = file.gen_obj_id();
        self.store.put_object(&id, &body).await.unwrap();
        (id, bytes)
    }

    async fn read(&self, path: &str) -> Vec<u8> {
        let (mut reader, _) = self.fs.open_reader(&p(path), ReadOptions::default()).await.unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        bytes
    }

    /// Collects until there is nothing left to collect.
    async fn collect(&self) {
        for _ in 0..50 {
            self.store.maintenance_round(false).await.unwrap();
            let gc = self.store.evict_unprotected(Duration::ZERO, 0).await.unwrap();
            assert!(!gc.deferred);
            if gc.evicted_objects + gc.evicted_chunks == 0 {
                return;
            }
        }
        panic!("still collecting");
    }

    /// Like the periodic upkeep once the grace period of the deleted is over.
    async fn forget_deleted(&self) -> usize {
        let buffer: Arc<dyn FileBufferService> = self.buffer.clone();
        remove_detached(&self.conn, &self.anchors, Some(&buffer), 1, 0).await.unwrap()
    }

    async fn registered(&self) -> BTreeSet<String> {
        let all = self.store.list_fs_anchors(0..=u32::MAX, None, 10_000).await.unwrap();
        all.iter().map(|a| format!("{} {} {}", a.obj_id.to_string(), a.inode_id, a.field_tag & 7)).collect()
    }

    /// What the rows of the metadata say should be registered.
    fn in_rows(&self) -> BTreeSet<String> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT target_obj_id, dentry_id, 1 FROM dentries WHERE target_type = 1
                 UNION ALL SELECT base_obj_id, inode_id, 2 FROM nodes WHERE base_obj_id IS NOT NULL
                 UNION ALL SELECT linked_obj_id, inode_id, 3 FROM nodes WHERE linked_obj_id IS NOT NULL
                 UNION ALL SELECT finalized_obj_id, inode_id, 4 FROM nodes WHERE finalized_obj_id IS NOT NULL",
            )
            .unwrap();
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)))
            .unwrap();
        rows.map(|row| {
            let (blob, id, field) = row.unwrap();
            format!("{} {} {}", ObjId::from_bytes(&blob).unwrap().to_string(), id, field)
        })
        .collect()
    }

    async fn assert_in_step(&self) {
        assert_eq!(self.registered().await, self.in_rows());
    }

    async fn assert_nothing_stored(&self) {
        assert_eq!(self.registered().await, BTreeSet::new());
        for entry in std::fs::read_dir(self.dir.path()).unwrap() {
            let db = entry.unwrap().path().join("named_store.db");
            if !db.exists() {
                continue;
            }
            let db = Connection::open(db).unwrap();
            for sql in [
                "SELECT COUNT(*) FROM objects WHERE state = 'present'",
                "SELECT COUNT(*) FROM chunk_items",
                "SELECT COUNT(*) FROM incoming_refs",
            ] {
                assert_eq!(db.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(), 0, "{sql}");
            }
        }
    }
}

#[tokio::test]
async fn gc_retains_live_file() {
    for buckets in [1, 3] {
        let f = Fixture::new(buckets).await;
        f.write("/f", b"keep").await;
        f.upkeep().await;
        f.collect().await;
        assert_eq!(f.read("/f").await, b"keep");
        f.assert_in_step().await;

        f.fs.delete(&p("/f")).await.unwrap();
        assert_eq!(f.forget_deleted().await, 1);
        f.collect().await;
        f.assert_nothing_stored().await;
    }
}

/// An anchor somebody else took under the same inode number is left alone.
#[tokio::test]
async fn anchor_control() {
    let f = Fixture::new(1).await;
    let id = f.write("/f", b"keep").await;
    let inode = f.fs.stat(&p("/f")).await.unwrap().inode_id.unwrap();
    f.store.fs_acquire(&id, inode, 4).await.unwrap();
    f.fs.delete(&p("/f")).await.unwrap();
    f.forget_deleted().await;
    f.upkeep().await;
    f.collect().await;
    assert!(f.store.get_object(&id).await.is_ok());
    assert_eq!(f.registered().await.len(), 1);
}

#[tokio::test]
async fn deleting_one_of_two_paths_keeps_the_other() {
    for buckets in [1, 3] {
        let f = Fixture::new(buckets).await;
        f.upkeep().await;
        let (id, bytes) = f.put("shared").await;
        f.fs.set_file(&p("/a"), id.clone()).await.unwrap();
        f.fs.set_file(&p("/d/b"), id.clone()).await.unwrap();
        f.assert_in_step().await;

        f.fs.delete(&p("/a")).await.unwrap();
        f.collect().await;
        assert_eq!(f.read("/d/b").await, bytes);

        f.fs.move_path(&p("/d/b"), &p("/c")).await.unwrap();
        f.collect().await;
        assert_eq!(f.read("/c").await, bytes);
        f.assert_in_step().await;

        f.fs.delete(&p("/c")).await.unwrap();
        f.collect().await;
        f.assert_nothing_stored().await;
    }
}

#[tokio::test]
async fn a_snapshot_outlives_its_source() {
    for buckets in [1, 3] {
        let f = Fixture::new(buckets).await;
        f.upkeep().await;
        f.write("/d/a", b"in the snapshot").await;
        let (id, bytes) = f.put("large").await;
        f.fs.set_file(&p("/d/b"), id).await.unwrap();
        f.fs.publish_dir(&p("/d")).await.unwrap();
        f.fs.snapshot(&p("/d"), &p("/snap")).await.unwrap();
        // The source goes on changing, then disappears.
        f.fs.delete(&p("/d/a")).await.unwrap();
        f.write("/d/new", b"not in the snapshot").await;
        f.fs.publish_dir(&p("/d")).await.unwrap();
        f.fs.delete(&p("/d")).await.unwrap();
        f.forget_deleted().await;
        f.collect().await;
        assert_eq!(f.read("/snap/a").await, b"in the snapshot");
        assert_eq!(f.read("/snap/b").await, bytes);
        assert_eq!(f.registered().await.len(), 1);

        f.fs.delete(&p("/snap")).await.unwrap();
        f.collect().await;
        f.assert_nothing_stored().await;
    }
}

/// Files below a deleted directory are let go although nothing touched them.
#[tokio::test]
async fn a_deleted_tree_is_collected() {
    let f = Fixture::new(3).await;
    f.upkeep().await;
    f.write("/keep/x", b"kept").await;
    for i in 0..5 {
        f.write(&format!("/d/sub{i}/deeper/f"), format!("file {i}").as_bytes()).await;
    }
    // More entries than one step removes.
    let (id, _) = f.put("many names").await;
    for i in 0..600 {
        f.fs.set_file(&p(&format!("/d/many/{i}")), id.clone()).await.unwrap();
    }
    // Written and closed, but never made an object: its buffer goes too.
    f.fs.append(&p("/d/cooling"), b"in the buffer").await.unwrap();
    let Some(NodeState::Cooling(cooling)) = f.fs.stat(&p("/d/cooling")).await.unwrap().state else {
        panic!("expected Cooling")
    };
    // Still being written: not removed under its writer.
    let (mut writer, open_id) =
        f.fs.open_file_writer(&p("/d/open"), OpenWriteFlag::CreateExclusive, None).await.unwrap();

    f.fs.delete(&p("/d")).await.unwrap();
    f.assert_in_step().await;
    f.forget_deleted().await;
    f.collect().await;
    f.assert_in_step().await;
    assert_eq!(f.registered().await.len(), 1);
    assert_eq!(f.read("/keep/x").await, b"kept");
    assert!(f.buffer.get_buffer(&cooling.fb_handle).await.is_err());

    writer.write_all(b"late").await.unwrap();
    writer.flush().await.unwrap();
    drop(writer);
    f.fs.close_file(open_id).await.unwrap();
    assert_eq!(f.forget_deleted().await, 1);

    // Root, "keep" and its file are all that is left.
    let rows = f.conn.lock().unwrap().query_row("SELECT COUNT(*) FROM nodes", [], |row| row.get::<_, i64>(0));
    assert_eq!(rows.unwrap(), 3);
}

/// An inode that was allocated and is about to be linked is not detached.
#[tokio::test]
async fn a_recent_change_keeps_an_inode() {
    let f = Fixture::new(1).await;
    f.write("/f", b"x").await;
    f.fs.delete(&p("/f")).await.unwrap();
    let removed = remove_detached(&f.conn, &f.anchors, None, 1, 60).await.unwrap();
    assert_eq!(removed, 0);
}

#[tokio::test]
async fn publishing_and_reopening_a_directory_keeps_its_files() {
    for buckets in [1, 3] {
        let f = Fixture::new(buckets).await;
        f.upkeep().await;
        f.write("/d/a", b"a").await;
        f.write("/d/b", b"b").await;
        f.fs.publish_dir(&p("/d")).await.unwrap();
        f.forget_deleted().await;
        f.collect().await;
        f.assert_in_step().await;
        assert_eq!(f.registered().await.len(), 1);
        assert_eq!((f.read("/d/a").await, f.read("/d/b").await), (b"a".to_vec(), b"b".to_vec()));

        f.write("/d/c", b"c").await;
        let f = f.reopen();
        f.upkeep().await;
        f.collect().await;
        f.assert_in_step().await;
        assert_eq!((f.read("/d/a").await, f.read("/d/c").await), (b"a".to_vec(), b"c".to_vec()));
    }
}

/// Replacing the content lets the old version go.
#[tokio::test]
async fn an_overwritten_version_is_collected() {
    let f = Fixture::new(3).await;
    f.upkeep().await;
    let old = f.write("/f", b"old").await;
    let (mut writer, id) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateOrTruncate, None).await.unwrap();
    writer.write_all(b"new").await.unwrap();
    writer.flush().await.unwrap();
    drop(writer);
    f.fs.close_file(id).await.unwrap();
    f.collect().await;
    assert_eq!(f.read("/f").await, b"new");
    assert!(f.store.get_object(&old).await.is_err());
    f.assert_in_step().await;
}

#[tokio::test]
async fn a_rolled_back_transaction_registers_nothing() {
    let f = Fixture::new(3).await;
    f.upkeep().await;
    let (a, bytes) = f.put("bound").await;
    let (b, _) = f.put("never bound").await;
    f.fs.set_file(&p("/f"), a.clone()).await.unwrap();
    let root = f.meta.root_dir().await.unwrap();
    for commit in [false, true] {
        let txid = Some(f.meta.begin_txn().await.unwrap());
        let rev = f.meta.get_inode(root, txid.clone()).await.unwrap().unwrap().rev.unwrap_or(0);
        f.meta
            .replace_target(root, "f".into(), DentryTarget::ObjId(a.clone()), DentryTarget::ObjId(b.clone()), rev, txid.clone())
            .await
            .unwrap();
        assert_eq!(f.read("/f").await, bytes);
        f.assert_in_step().await;
        if commit {
            f.meta.commit(txid).await.unwrap();
        } else {
            f.meta.rollback(txid).await.unwrap();
        }
        f.assert_in_step().await;
    }
    f.collect().await;
    assert!(f.store.get_object(&a).await.is_err());
    assert!(f.store.get_object(&b).await.is_ok());
}

/// Without a registration there must be no path either.
#[tokio::test]
async fn a_path_is_not_bound_if_its_object_cannot_be_registered() {
    let f = Fixture::new(1).await;
    f.upkeep().await;
    let (id, bytes) = f.put("x").await;
    let store_id = f.store.current_layout().await.unwrap().targets[0].store_id.clone();
    let bucket = f.store.get_store(&store_id).await.unwrap();
    f.store.unregister_store(&store_id).await;
    assert!(f.fs.set_file(&p("/f"), id.clone()).await.is_err());
    assert_eq!(f.fs.stat(&p("/f")).await.unwrap().kind, PathKind::NotFound);
    // The failed commit does not block the ones after it.
    f.fs.create_dir(&p("/d")).await.unwrap();

    f.store.register_store(bucket).await;
    f.fs.set_file(&p("/f"), id.clone()).await.unwrap();
    f.collect().await;
    assert_eq!(f.read("/f").await, bytes);

    // Releasing may wait, the deletion does not depend on it.
    let bucket = f.store.get_store(&store_id).await.unwrap();
    f.store.unregister_store(&store_id).await;
    f.fs.delete(&p("/f")).await.unwrap();
    f.store.register_store(bucket).await;
    f.upkeep().await;
    f.assert_in_step().await;
    f.collect().await;
    f.assert_nothing_stored().await;
}

/// The two states a crash between the databases can leave.
#[tokio::test]
async fn anchors_left_by_a_crash_are_released_on_restart() {
    for buckets in [1, 3] {
        let f = Fixture::new(buckets).await;
        f.upkeep().await;
        let (bound, bytes) = f.put("bound").await;
        f.fs.set_file(&p("/f"), bound).await.unwrap();
        // Registered, then the commit did not happen; or committed, then the
        // old version was not released. More of them than one page.
        let (stray, _) = f.put("stray").await;
        let template = f.store.list_fs_anchors(0..=u32::MAX, None, 1).await.unwrap().remove(0);
        let left: Vec<_> = (0..1200)
            .map(|i| FsAnchor {
                obj_id: stray.clone(),
                inode_id: 1 + i / 4,
                field_tag: (template.field_tag & !7) + 1 + (i % 4) as u32,
            })
            .collect();
        f.store.fs_acquire_many(&left).await.unwrap();
        assert_eq!(f.registered().await.len(), 1201);
        f.collect().await;
        assert!(f.store.get_object(&stray).await.is_ok());

        let f = f.reopen();
        f.upkeep().await;
        f.assert_in_step().await;
        f.collect().await;
        assert_eq!(f.read("/f").await, bytes);
        assert!(f.store.get_object(&stray).await.is_err());
    }
}

/// Paths bound before holdings were registered: nothing is evicted until all of
/// them are.
#[tokio::test]
async fn eviction_waits_for_the_startup_check() {
    for buckets in [1, 3] {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), buckets).await;
        let f = Fixture::open(dir, store, false);
        f.write("/written", b"written").await;
        let (id, bytes) = f.put("set").await;
        f.fs.set_file(&p("/d/set"), id).await.unwrap();
        f.fs.publish_dir(&p("/d")).await.unwrap();
        for i in 0..700 {
            let (id, _) = f.put(&format!("number {i}")).await;
            f.fs.set_file(&p(&format!("/many/{i}")), id).await.unwrap();
        }
        assert_eq!(f.registered().await, BTreeSet::new());

        // Not started yet: the state in the middle of a start.
        f.anchors.attach(f.store.clone());
        let gc = f.store.evict_unprotected(Duration::ZERO, 0).await.unwrap();
        assert!(gc.deferred);
        assert_eq!((gc.evicted_objects, gc.evicted_chunks), (0, 0));
        assert!(f.store.maintenance_round(true).await.unwrap().gc.deferred);

        let f = f.reopen();
        f.upkeep().await;
        f.assert_in_step().await;
        f.collect().await;
        assert_eq!(f.read("/written").await, b"written");
        assert_eq!(f.read("/d/set").await, bytes);
        for i in [0, 350, 699] {
            assert!(!f.read(&format!("/many/{i}")).await.is_empty());
        }
    }
}

/// The service does the startup check by itself.
#[tokio::test]
async fn a_started_service_registers_what_it_holds() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 3).await;
    let f = Fixture::open(dir, store, false);
    f.write("/f", b"keep").await;
    let f = f.reopen();
    tokio::time::timeout(Duration::from_secs(10), async {
        while f.store.evict_unprotected(Duration::ZERO, 0).await.unwrap().deferred {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    f.collect().await;
    assert_eq!(f.read("/f").await, b"keep");
}

/// Two file systems in one store number their inodes alike.
#[tokio::test]
async fn file_systems_sharing_a_store_do_not_release_for_each_other() {
    let a = Fixture::new(3).await;
    a.upkeep().await;
    let b = Fixture::open(TempDir::new().unwrap(), a.store.clone(), true);
    b.upkeep().await;
    let (id, bytes) = a.put("both").await;
    a.fs.set_file(&p("/f"), id.clone()).await.unwrap();
    b.fs.set_file(&p("/f"), id.clone()).await.unwrap();
    a.fs.delete(&p("/f")).await.unwrap();
    let a = a.reopen();
    a.upkeep().await;
    a.collect().await;
    assert_eq!(b.read("/f").await, bytes);
}

/// Many writers rebind the same few names while GC runs without a pause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn anchors_stay_in_step_under_concurrent_changes_and_gc() {
    let f = Arc::new(Fixture::new(3).await);
    f.upkeep().await;
    let mut objects = Vec::new();
    for i in 0..4 {
        let (id, bytes) = f.put(&format!("object {i}")).await;
        f.fs.set_file(&p(&format!("/base/{i}")), id.clone()).await.unwrap();
        objects.push((id, bytes));
    }
    let gc = {
        let f = f.clone();
        tokio::spawn(async move {
            loop {
                f.store.maintenance_round(false).await.unwrap();
                f.store.evict_unprotected(Duration::ZERO, 0).await.unwrap();
                tokio::task::yield_now().await;
            }
        })
    };
    let mut writers = Vec::new();
    for w in 0..4usize {
        let (f, objects) = (f.clone(), objects.clone());
        writers.push(tokio::spawn(async move {
            let mut done = 0;
            for round in 0..40usize {
                let name = format!("/shared{}", (w + round) % 2);
                let (id, _) = &objects[(w * 7 + round) % 4];
                done += match round % 3 {
                    0 => f.fs.set_file(&p(&name), id.clone()).await.is_ok(),
                    1 => f.fs.move_path(&p(&name), &p(&format!("/own{w}-{round}"))).await.is_ok(),
                    _ => f.fs.delete(&p(&name)).await.is_ok(),
                } as usize;
            }
            done
        }));
    }
    let mut done = 0;
    for writer in writers {
        done += writer.await.unwrap();
    }
    assert!(done > 20, "only {done} changes went through");
    gc.abort();
    let _ = gc.await;
    f.assert_in_step().await;
    for i in 0..objects.len() {
        f.fs.delete(&p(&format!("/base/{i}"))).await.unwrap();
    }
    f.collect().await;
    f.assert_in_step().await;
    let names: Vec<String> = {
        let conn = f.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT name FROM dentries WHERE target_type = 1").unwrap();
        let names = stmt.query_map([], |row| row.get(0)).unwrap().map(Result::unwrap).collect();
        names
    };
    for name in names {
        let bytes = f.read(&format!("/{name}")).await;
        assert!(objects.iter().any(|(_, b)| *b == bytes), "{name}");
    }
}

/// The periodic round leaves new objects alone even before a path is bound.
#[tokio::test]
async fn an_object_waits_for_its_path_within_the_grace_period() {
    let f = Fixture::new(3).await;
    f.upkeep().await;
    let (id, bytes) = f.put("on its way").await;
    f.store.maintenance_round(true).await.unwrap();
    f.store.evict_unprotected(Duration::from_secs(GC_GRACE_SECS), 0).await.unwrap();
    f.fs.set_file(&p("/f"), id).await.unwrap();
    f.collect().await;
    assert_eq!(f.read("/f").await, bytes);
}
