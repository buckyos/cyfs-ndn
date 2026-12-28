use super::*;
use crate::StoreTarget;

fn create_test_obj_id(obj_type: &str, hash_hex: &str) -> ObjId {
    ObjId::new(&format!("{}:{}", obj_type, hash_hex)).unwrap()
}

fn create_test_target(store_id: &str, weight: u32, enabled: bool, readonly: bool) -> StoreTarget {
    StoreTarget {
        store_id: store_id.to_string(),
        device_did: String::new(),
        capacity: Some(1000),
        used: Some(100),
        readonly,
        enabled,
        weight,
    }
}

fn create_layout_with_epoch(epoch: u64, targets: Vec<StoreTarget>) -> StoreLayout {
    StoreLayout::new(epoch, targets, 10000, 1000)
}

#[test]
fn test_resolve_next_obj_cache_put_get() {
    let mut cache = ResolveNextObjCache::new(4);
    let src_obj_id = create_test_obj_id("cydir", "01");
    let next_obj_id = create_test_obj_id("cyfile", "02");

    cache.put(
        &src_obj_id,
        "/a/b",
        ResolveNextObjCacheValue {
            next_obj_id: next_obj_id.clone(),
            next_path: Some("/c".to_string()),
            next_obj_str: Some("{\"k\":\"v\"}".to_string()),
        },
    );

    let cached = cache.get(&src_obj_id, "/a/b").unwrap();
    assert_eq!(cached.next_obj_id, next_obj_id);
    assert_eq!(cached.next_path, Some("/c".to_string()));
    assert_eq!(cached.next_obj_str, Some("{\"k\":\"v\"}".to_string()));
}

#[test]
fn test_resolve_next_obj_cache_lru() {
    let mut cache = ResolveNextObjCache::new(2);
    let obj_a = create_test_obj_id("cydir", "0a");
    let obj_b = create_test_obj_id("cydir", "0b");
    let obj_c = create_test_obj_id("cydir", "0c");

    cache.put(
        &obj_a,
        "/a",
        ResolveNextObjCacheValue {
            next_obj_id: create_test_obj_id("cyfile", "10"),
            next_path: None,
            next_obj_str: None,
        },
    );
    cache.put(
        &obj_b,
        "/b",
        ResolveNextObjCacheValue {
            next_obj_id: create_test_obj_id("cyfile", "11"),
            next_path: None,
            next_obj_str: None,
        },
    );

    // Refresh obj_a so obj_b becomes LRU.
    assert!(cache.get(&obj_a, "/a").is_some());

    cache.put(
        &obj_c,
        "/c",
        ResolveNextObjCacheValue {
            next_obj_id: create_test_obj_id("cyfile", "12"),
            next_path: None,
            next_obj_str: None,
        },
    );

    assert!(cache.get(&obj_a, "/a").is_some());
    assert!(cache.get(&obj_b, "/b").is_none());
    assert!(cache.get(&obj_c, "/c").is_some());
}

#[tokio::test]
async fn test_resolve_next_obj_reuse_cached_subpath() {
    let mgr = NamedDataMgr::new();

    let dir1 = DirObject::new(Some("dir1".to_string()));
    let (dir1_obj_id, dir1_obj_str) = dir1.gen_obj_id().unwrap();
    let final_obj_id = create_test_obj_id("cyfile", "13");

    {
        let mut cache = mgr.resolve_next_obj_cache.lock().await;
        cache.put(
            &dir1_obj_id,
            "/dir3/filename",
            ResolveNextObjCacheValue {
                next_obj_id: final_obj_id.clone(),
                next_path: None,
                next_obj_str: None,
            },
        );
    }

    let mut dir2 = DirObject::new(Some("dir2".to_string()));
    dir2.object_map.insert(
        "dir1".to_string(),
        SimpleMapItem::Object(
            "cydir".to_string(),
            serde_json::from_str(dir1_obj_str.as_str()).unwrap(),
        ),
    );
    let dir2_obj_id = create_test_obj_id("cydir", "21");
    let dir2_obj_str = serde_json::to_string(&dir2).unwrap();

    let resolved = mgr
        .resolve_next_obj(&dir2_obj_id, dir2_obj_str.as_str(), "/dir1/dir3/filename")
        .await
        .unwrap();

    assert_eq!(resolved.0, final_obj_id);
    assert_eq!(resolved.1, None);
    assert_eq!(resolved.2, None);

    let nested_hit = {
        let mut cache = mgr.resolve_next_obj_cache.lock().await;
        cache.get(&dir2_obj_id, "/dir1/dir3/filename")
    };
    assert!(nested_hit.is_some());
}

#[tokio::test]
async fn test_store_layout_mgr_basic() {
    let mgr = NamedDataMgr::new();

    // Initially empty
    assert_eq!(mgr.version_count().await, 0);
    assert!(mgr.current_layout().await.is_none());
    assert!(mgr.current_epoch().await.is_none());
}

#[tokio::test]
async fn test_store_layout_mgr_add_versions() {
    let mgr = NamedDataMgr::new();

    let targets1 = vec![create_test_target("store1", 1, true, false)];
    let layout1 = create_layout_with_epoch(1, targets1);
    mgr.add_layout(layout1).await;

    assert_eq!(mgr.version_count().await, 1);
    assert_eq!(mgr.current_epoch().await, Some(1));

    // Add newer version
    let targets2 = vec![
        create_test_target("store1", 1, true, false),
        create_test_target("store2", 1, true, false),
    ];
    let layout2 = create_layout_with_epoch(2, targets2);
    mgr.add_layout(layout2).await;

    assert_eq!(mgr.version_count().await, 2);
    assert_eq!(mgr.current_epoch().await, Some(2));

    // Add even newer version
    let targets3 = vec![
        create_test_target("store1", 1, true, false),
        create_test_target("store2", 1, true, false),
        create_test_target("store3", 1, true, false),
    ];
    let layout3 = create_layout_with_epoch(3, targets3);
    mgr.add_layout(layout3).await;

    assert_eq!(mgr.version_count().await, 3);
    assert_eq!(mgr.current_epoch().await, Some(3));

    // Adding a 4th version should trim the oldest
    let targets4 = vec![
        create_test_target("store1", 1, true, false),
        create_test_target("store2", 1, true, false),
        create_test_target("store3", 1, true, false),
        create_test_target("store4", 1, true, false),
    ];
    let layout4 = create_layout_with_epoch(4, targets4);
    mgr.add_layout(layout4).await;

    assert_eq!(mgr.version_count().await, 3); // Still 3, oldest trimmed
    assert_eq!(mgr.current_epoch().await, Some(4));

    // Verify version 1 is gone
    assert!(mgr.get_layout(1).await.is_none());
    assert!(mgr.get_layout(2).await.is_some());
    assert!(mgr.get_layout(3).await.is_some());
    assert!(mgr.get_layout(4).await.is_some());
}

#[tokio::test]
async fn test_store_layout_mgr_version_ordering() {
    let mgr = NamedDataMgr::new();

    // Add versions out of order
    let targets2 = vec![create_test_target("store1", 1, true, false)];
    let layout2 = create_layout_with_epoch(2, targets2);
    mgr.add_layout(layout2).await;

    let targets1 = vec![create_test_target("store1", 1, true, false)];
    let layout1 = create_layout_with_epoch(1, targets1);
    mgr.add_layout(layout1).await;

    let targets3 = vec![create_test_target("store1", 1, true, false)];
    let layout3 = create_layout_with_epoch(3, targets3);
    mgr.add_layout(layout3).await;

    // Current should be the newest (epoch 3)
    assert_eq!(mgr.current_epoch().await, Some(3));

    // Versions should be ordered newest first
    let versions = mgr.all_versions().await;
    assert_eq!(versions.len(), 3);
    assert_eq!(versions[0].epoch, 3);
    assert_eq!(versions[1].epoch, 2);
    assert_eq!(versions[2].epoch, 1);
}

#[tokio::test]
async fn test_store_layout_mgr_compact() {
    let mgr = NamedDataMgr::new();

    for epoch in 1..=3 {
        let targets = vec![create_test_target("store1", 1, true, false)];
        let layout = create_layout_with_epoch(epoch, targets);
        mgr.add_layout(layout).await;
    }

    assert_eq!(mgr.version_count().await, 3);

    mgr.compact().await;

    assert_eq!(mgr.version_count().await, 1);
    assert_eq!(mgr.current_epoch().await, Some(3));
}

#[tokio::test]
async fn test_store_layout_mgr_custom_max_versions() {
    let mgr = NamedDataMgr::with_max_versions(2);

    for epoch in 1..=5 {
        let targets = vec![create_test_target("store1", 1, true, false)];
        let layout = create_layout_with_epoch(epoch, targets);
        mgr.add_layout(layout).await;
    }

    // Should only keep 2 versions
    assert_eq!(mgr.version_count().await, 2);
    assert_eq!(mgr.current_epoch().await, Some(5));

    // Only epochs 4 and 5 should exist
    assert!(mgr.get_layout(3).await.is_none());
    assert!(mgr.get_layout(4).await.is_some());
    assert!(mgr.get_layout(5).await.is_some());
}

#[tokio::test]
async fn test_store_layout_mgr_replace_same_epoch() {
    let mgr = NamedDataMgr::new();

    let targets1 = vec![create_test_target("store1", 1, true, false)];
    let layout1 = create_layout_with_epoch(1, targets1);
    mgr.add_layout(layout1).await;

    assert_eq!(mgr.version_count().await, 1);

    // Add layout with same epoch should replace
    let targets1_updated = vec![
        create_test_target("store1", 1, true, false),
        create_test_target("store2", 1, true, false),
    ];
    let layout1_updated = create_layout_with_epoch(1, targets1_updated);
    mgr.add_layout(layout1_updated).await;

    // Should still be 1 version, not 2
    assert_eq!(mgr.version_count().await, 1);

    // The updated layout should have 2 targets
    let current = mgr.current_layout().await.unwrap();
    assert_eq!(current.targets.len(), 2);
}

#[tokio::test]
async fn same_as_reader_preserves_order_offsets_and_rejects_cycles() {
    use ndn_lib::{ChunkType, NamedObject};
    use tokio::io::AsyncReadExt;

    let root = tempfile::tempdir().unwrap();
    let store = NamedStore::get_named_store_by_path(root.path().to_path_buf())
        .await
        .unwrap();
    let store_id = store.store_id().to_string();
    let mgr = NamedDataMgr::new();
    mgr.register_store(Arc::new(Mutex::new(store))).await;
    mgr.add_layout(create_layout_with_epoch(
        1,
        vec![create_test_target(&store_id, 1, true, false)],
    ))
    .await;
    let first = b"first chunk";
    let second = b"second chunk";
    let first_id = {
        let hash = ndn_lib::ChunkHasher::new(None).unwrap();
        ChunkId::from_mix_hash_result(
            first.len() as u64,
            &hash.calc_from_bytes(first),
            ChunkType::Mix256,
        )
    };
    let second_id = {
        let hash = ndn_lib::ChunkHasher::new(None).unwrap();
        ChunkId::from_mix_hash_result(
            second.len() as u64,
            &hash.calc_from_bytes(second),
            ChunkType::Mix256,
        )
    };
    mgr.put_chunk(&first_id, first).await.unwrap();
    mgr.put_chunk(&second_id, second).await.unwrap();
    let bytes = [first.as_slice(), second.as_slice()].concat();
    let parent = ChunkId::from_mix_hash_result(bytes.len() as u64, &[3; 32], ChunkType::Mix256);
    let (list_id, body) = ChunkList::from_chunk_list(vec![first_id.clone(), second_id.clone()])
        .unwrap()
        .gen_obj_id();
    mgr.put_object(&list_id, &body).await.unwrap();
    mgr.add_chunk_by_same_as(&parent, bytes.len() as u64, &list_id)
        .await
        .unwrap();
    for offset in [
        0,
        first.len() as u64 - 1,
        first.len() as u64,
        bytes.len() as u64,
    ] {
        let (mut reader, total) = mgr.open_chunk_reader(&parent, offset).await.unwrap();
        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).await.unwrap();
        assert_eq!(total, bytes.len() as u64);
        assert_eq!(actual, bytes[offset as usize..]);
    }
    assert!(matches!(
        mgr.open_chunk_reader(&parent, bytes.len() as u64 + 1).await,
        Err(NdnError::OffsetTooLarge(_))
    ));
    let mut file = FileObject::default();
    file.content = parent.to_string();
    file.size = bytes.len() as u64;
    let (file_id, file_body) = file.gen_obj_id();
    mgr.put_object(&file_id, &file_body).await.unwrap();
    let (mut reader, _) = mgr.open_reader(&file_id, None).await.unwrap();
    let mut actual = Vec::new();
    reader.read_to_end(&mut actual).await.unwrap();
    assert_eq!(actual, bytes);

    let nested = ChunkId::from_mix_hash_result(
        (bytes.len() + first.len()) as u64,
        &[4; 32],
        ChunkType::Mix256,
    );
    let (nested_id, body) = ChunkList::from_chunk_list(vec![parent.clone(), first_id])
        .unwrap()
        .gen_obj_id();
    mgr.put_object(&nested_id, &body).await.unwrap();
    mgr.add_chunk_by_same_as(&nested, (bytes.len() + first.len()) as u64, &nested_id)
        .await
        .unwrap();
    let (mut reader, _) = mgr.open_chunk_reader(&nested, 0).await.unwrap();
    let mut actual = Vec::new();
    reader.read_to_end(&mut actual).await.unwrap();
    assert_eq!(actual, [bytes.as_slice(), first.as_slice()].concat());

    mgr.add_chunk_by_same_as(&parent, bytes.len() as u64 + 1, &list_id)
        .await
        .unwrap();
    assert!(matches!(
        mgr.open_chunk_reader(&parent, 0).await,
        Err(NdnError::InvalidData(_))
    ));
    let (cyclic_id, body) = ChunkList::from_chunk_list(vec![parent.clone()])
        .unwrap()
        .gen_obj_id();
    mgr.put_object(&cyclic_id, &body).await.unwrap();
    assert!(matches!(
        mgr.add_chunk_by_same_as(&parent, bytes.len() as u64, &cyclic_id).await,
        Err(NdnError::InvalidData(_))
    ));
    // Older versions accepted it.
    let mut item = crate::ChunkItem::new(&parent, bytes.len() as u64);
    item.chunk_state = ChunkStoreState::SameAs(cyclic_id);
    let store = mgr.select_store_for_write(&parent.to_obj_id()).await.unwrap();
    store.lock().await.db().set_chunk_item(&item).unwrap();
    assert!(matches!(
        mgr.open_chunk_reader(&parent, 0).await,
        Err(NdnError::InvalidData(_))
    ));
}

#[tokio::test]
async fn extract_object_chunklist_directory_and_cleanup() {
    use ndn_lib::{ChunkType, NamedObject};
    let root = tempfile::tempdir().unwrap();
    let store = NamedStore::get_named_store_by_path(root.path().join("store")).await.unwrap();
    let store_id = store.store_id().to_string();
    let mgr = NamedDataMgr::new();
    mgr.register_store(Arc::new(Mutex::new(store))).await;
    mgr.add_layout(create_layout_with_epoch(1, vec![create_test_target(&store_id, 1, true, false)])).await;
    let mut chunks = Vec::new();
    for data in [b"first".as_slice(), b"second".as_slice()] {
        let hash = ndn_lib::ChunkHasher::new(None).unwrap().calc_from_bytes(data);
        let chunk = ChunkId::from_mix_hash_result(data.len() as u64, &hash, ChunkType::Mix256);
        mgr.put_chunk(&chunk, data).await.unwrap();
        chunks.push(chunk);
    }
    let (list_id, list_json) = ChunkList::from_chunk_list(chunks).unwrap().gen_obj_id();
    mgr.put_object(&list_id, &list_json).await.unwrap();
    let file = FileObject::new("hello.txt".into(), 11, list_id.to_string());
    let (file_id, file_json) = file.gen_obj_id();
    mgr.put_object(&file_id, &file_json).await.unwrap();
    let empty = DirObject::new(Some("empty".into()));
    let (empty_id, empty_json) = empty.gen_obj_id().unwrap();
    mgr.put_object(&empty_id, &empty_json).await.unwrap();
    let mut dir = DirObject::new(Some("root".into()));
    dir.object_map.body.insert("hello.txt".into(), SimpleMapItem::ObjId(file_id.clone()));
    dir.object_map.body.insert("empty".into(), SimpleMapItem::ObjId(empty_id));
    let (id, body) = dir.gen_obj_id().unwrap();
    mgr.put_object(&id, &body).await.unwrap();
    let destination = root.path().join("output");
    mgr.extract_object(&id, &destination).await.unwrap();
    assert_eq!(std::fs::read(destination.join("hello.txt")).unwrap(), b"firstsecond");
    assert!(destination.join("empty").is_dir());
    assert!(mgr.extract_object(&id, &destination).await.is_err());
    assert_eq!(std::fs::read(destination.join("hello.txt")).unwrap(), b"firstsecond");
    let mut invalid = DirObject::new(None);
    invalid.object_map.body.insert("../escape".into(), SimpleMapItem::ObjId(file_id));
    let (invalid_id, invalid_json) = invalid.gen_obj_id().unwrap();
    mgr.put_object(&invalid_id, &invalid_json).await.unwrap();
    let invalid_destination = root.path().join("invalid");
    assert!(mgr.extract_object(&invalid_id, &invalid_destination).await.is_err());
    assert!(!invalid_destination.exists());
    assert!(!root.path().join("escape").exists());
    let bad_size = FileObject::new("bad.txt".into(), 12, list_id.to_string());
    let (bad_id, bad_json) = bad_size.gen_obj_id();
    mgr.put_object(&bad_id, &bad_json).await.unwrap();
    assert!(mgr.extract_object(&bad_id, &invalid_destination).await.is_err());
    assert!(!invalid_destination.exists());
    let empty_file = FileObject::new("zero".into(), 0, String::new());
    let (empty_file_id, empty_file_json) = empty_file.gen_obj_id();
    mgr.put_object(&empty_file_id, &empty_file_json).await.unwrap();
    mgr.extract_object(&empty_file_id, &invalid_destination).await.unwrap();
    assert_eq!(std::fs::metadata(invalid_destination).unwrap().len(), 0);
}
