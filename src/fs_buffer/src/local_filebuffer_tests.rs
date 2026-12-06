use super::*;
use named_store::{NamedLocalStore, StoreLayout, StoreTarget};
use ndn_lib::{
    calc_quick_hash_by_buffer, ChunkHasher, ChunkList, ChunkType, FileObject, NamedObject,
    CHUNK_DEFAULT_SIZE,
};
use tempfile::tempdir;

fn test_lease() -> WriteLease {
    WriteLease {
        session: crate::SessionId("s1".to_string()),
        session_seq: 1,
        expires_at: 0,
    }
}

async fn create_test_store_mgr(base_dir: &std::path::Path) -> Arc<NamedDataMgr> {
    let store = NamedLocalStore::get_named_store_by_path(base_dir.join("named_store"))
        .await
        .unwrap();
    let store_id = store.store_id().to_string();
    let store_mgr = NamedDataMgr::new();
    store_mgr
        .register_store(Arc::new(tokio::sync::Mutex::new(store)))
        .await;
    store_mgr
        .add_layout(StoreLayout::new(
            1,
            vec![StoreTarget {
                store_id,
                device_did: String::new(),
                capacity: None,
                used: None,
                readonly: false,
                enabled: true,
                weight: 1,
            }],
            0,
            0,
        ))
        .await;
    Arc::new(store_mgr)
}

#[tokio::test]
async fn test_alloc_get_flush_reload_diff_state() {
    let dir = tempdir().unwrap();
    let base = dir.path().to_path_buf();

    let service = LocalFileBufferService::new(base.clone(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/a.txt".to_string()),
            100,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    {
        let mut state = fb.diff_state.write().unwrap();
        state.chunk_indices = vec![1, 3];
        state.diff_chunk_sizes = vec![128, 256];
        state.base_chunk_sizes = vec![1024, 1024, 1024, 1024];
        state.merged_chunk_sizes = vec![1024, 1024, 1024, 1024];
        state.total_size = 4096;
        state.position = 384;
        state.append_merge_last_chunk = true;
    }

    service.flush(&fb).await.unwrap();

    let reloaded_service = LocalFileBufferService::new(base, 0);
    let loaded = reloaded_service.get_buffer(&fb.handle_id).await.unwrap();
    let loaded_state = loaded.diff_state.read().unwrap().clone();
    assert_eq!(loaded_state.chunk_indices, vec![1, 3]);
    assert_eq!(loaded_state.diff_chunk_sizes, vec![128, 256]);
    assert_eq!(loaded_state.total_size, 4096);
    assert_eq!(loaded_state.position, 384);
    assert!(loaded_state.append_merge_last_chunk);
}

#[tokio::test]
async fn test_append_for_none_base_reader() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/b.txt".to_string()),
            101,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    service.append(&fb, b"hello").await.unwrap();
    service.append(&fb, b" world").await.unwrap();
    service.flush(&fb).await.unwrap();

    let bytes = fs::read(&fb.diff_file_path).await.unwrap();
    assert_eq!(bytes, b"hello world");

    let state = fb.diff_state.read().unwrap().clone();
    assert_eq!(state.total_size, 11);
    assert_eq!(state.position, 11);
}

#[tokio::test]
async fn test_remove_cleans_file_and_db() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/c.txt".to_string()),
            102,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    assert!(fb.diff_file_path.exists());
    service.remove(&fb).await.unwrap();
    assert!(!fb.diff_file_path.exists());
    assert!(service.get_buffer(&fb.handle_id).await.is_err());
}

#[tokio::test]
async fn test_cacl_name_and_finalize_for_none_base_reader() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/d.txt".to_string()),
            103,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    service.append(&fb, b"linked-data").await.unwrap();
    service.close(&fb).await.unwrap();

    let finalized = service.cacl_name(&fb).await.unwrap();
    assert!(finalized);

    let record = service.get_buffer(&fb.handle_id).await.unwrap();
    let finalized_state = record.diff_state.read().unwrap().clone();
    assert!(finalized_state.linked_obj_id.is_some());
    assert!(finalized_state.linked_qcid.is_some());
    assert!(finalized_state.linked_at.is_some());
    assert!(finalized_state.finalized_at.is_some());
    assert!(record.read_only);
    assert!(!record.diff_file_path.exists());

    // idempotent
    service.finalize(fb.handle_id.clone()).await.unwrap();
}

// A file written through a buffer is named `inode-N`: only its bytes can tell the type.
#[tokio::test]
async fn test_finalized_file_object_carries_the_common_meta() {
    let dir = tempdir().unwrap();
    let store_mgr = create_test_store_mgr(dir.path()).await;
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0)
        .with_named_store_mgr(store_mgr.clone());
    let fb = service
        .alloc_buffer(&NfsPath("/photo.gif".to_string()), 110, vec![], &test_lease(), Some(64))
        .await
        .unwrap();
    let gif = b"GIF89a\x03\x00\x02\x00\x00\x00\x00";
    service.append(&fb, gif).await.unwrap();
    service.close(&fb).await.unwrap();
    assert!(service.cacl_name(&fb).await.unwrap());

    let mut file_obj = FileObject::new(
        format!("inode-{}", fb.file_inode_id),
        gif.len() as u64,
        ChunkHasher::new(None)
            .unwrap()
            .calc_mix_chunk_id_from_bytes(gif)
            .unwrap()
            .to_obj_id()
            .to_string(),
    );
    file_obj.apply_media_meta(&MediaMeta {
        mime: Some("image/gif".to_string()),
        width: Some(3),
        height: Some(2),
        ..MediaMeta::default()
    });
    let record = service.get_buffer(&fb.handle_id).await.unwrap();
    let linked = record.diff_state.read().unwrap().linked_obj_id.clone();
    assert_eq!(linked, Some(file_obj.gen_obj_id().0));
}

// Overlay: the bytes come from the diff file, read through the merged view.
#[tokio::test]
async fn test_overlay_file_object_probes_the_merged_view() {
    let dir = tempdir().unwrap();
    let store_mgr = create_test_store_mgr(dir.path()).await;
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0)
        .with_named_store_mgr(store_mgr.clone());
    let base_chunk_bytes = b"base-chunk";
    let base_chunk = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(base_chunk_bytes)
        .unwrap();
    store_mgr
        .put_chunk(&base_chunk, base_chunk_bytes)
        .await
        .unwrap();
    let gif = b"GIF89a\x03\x00\x02\x00\x00\x00\x00";
    let fb = service
        .alloc_buffer(
            &NfsPath("/overlay.gif".to_string()),
            111,
            vec![base_chunk.clone()],
            &test_lease(),
            None,
        )
        .await
        .unwrap();
    fs::write(&fb.diff_file_path, gif).await.unwrap();
    {
        let mut state = fb.diff_state.write().unwrap();
        state.chunk_indices = vec![0];
        state.diff_chunk_sizes = vec![gif.len() as u64];
        state.base_chunk_sizes = vec![base_chunk.get_length().unwrap()];
        state.merged_chunk_sizes = vec![gif.len() as u64];
        state.total_size = gif.len() as u64;
        state.position = state.total_size;
    }
    service.flush(&fb).await.unwrap();
    assert!(service.cacl_name(&fb).await.unwrap());

    let dirty_chunk = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(gif)
        .unwrap();
    let mut file_obj = FileObject::new(
        format!("inode-{}", fb.file_inode_id),
        gif.len() as u64,
        dirty_chunk.to_obj_id().to_string(),
    );
    file_obj.apply_media_meta(&MediaMeta {
        mime: Some("image/gif".to_string()),
        width: Some(3),
        height: Some(2),
        ..MediaMeta::default()
    });
    let record = service.get_buffer(&fb.handle_id).await.unwrap();
    let linked = record.diff_state.read().unwrap().linked_obj_id.clone();
    assert_eq!(linked, Some(file_obj.gen_obj_id().0));
}

#[tokio::test]
async fn test_cacl_name_supports_overlay_mode_with_dirty_diff() {
    let dir = tempdir().unwrap();
    let store_mgr = create_test_store_mgr(dir.path()).await;
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0)
        .with_named_store_mgr(store_mgr.clone());
    let base_chunk_bytes = b"base-chunk";
    let base_chunk = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(base_chunk_bytes)
        .unwrap();
    store_mgr
        .put_chunk(&base_chunk, base_chunk_bytes)
        .await
        .unwrap();
    let dirty_chunk_bytes = b"diff-chunk";
    let fb = service
        .alloc_buffer(
            &NfsPath("/e.txt".to_string()),
            104,
            vec![base_chunk.clone()],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    fs::write(&fb.diff_file_path, dirty_chunk_bytes)
        .await
        .unwrap();
    {
        let mut state = fb.diff_state.write().unwrap();
        state.chunk_indices = vec![0];
        state.diff_chunk_sizes = vec![dirty_chunk_bytes.len() as u64];
        state.base_chunk_sizes = vec![base_chunk.get_length().unwrap()];
        state.merged_chunk_sizes = vec![dirty_chunk_bytes.len() as u64];
        state.total_size = dirty_chunk_bytes.len() as u64;
        state.position = state.total_size;
    }
    service.flush(&fb).await.unwrap();

    let finalized = service.cacl_name(&fb).await.unwrap();
    assert!(finalized);

    let record = service.get_buffer(&fb.handle_id).await.unwrap();
    let state = record.diff_state.read().unwrap().clone();
    assert!(state.finalized_at.is_some());
    assert!(record.read_only);
    assert!(!record.diff_file_path.exists());

    let dirty_chunk = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(dirty_chunk_bytes)
        .unwrap();
    let file_obj = FileObject::new(
        format!("inode-{}", fb.file_inode_id),
        dirty_chunk_bytes.len() as u64,
        dirty_chunk.to_obj_id().to_string(),
    );
    let (expected_file_obj_id, _) = file_obj.gen_obj_id();
    assert_eq!(state.linked_obj_id.unwrap(), expected_file_obj_id);
    assert_eq!(
        state.linked_qcid.unwrap(),
        calc_quick_hash_by_buffer(dirty_chunk_bytes).unwrap()
    );
}

#[tokio::test]
async fn test_overlay_cacl_name_linked_then_finalize() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let huge_size = DIRECT_FINALIZE_FILE_SIZE + 1;
    let base_chunk = ChunkId::from_mix_hash_result(huge_size, &[0x11; 32], ChunkType::Mix256);
    let fb = service
        .alloc_buffer(
            &NfsPath("/overlay-linked.txt".to_string()),
            107,
            vec![base_chunk.clone()],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    let finalized = service.cacl_name(&fb).await.unwrap();
    assert!(!finalized);

    let linked = service.get_buffer(&fb.handle_id).await.unwrap();
    let linked_state = linked.diff_state.read().unwrap().clone();
    assert!(linked_state.linked_obj_id.is_some());
    // The synthetic base chunk is not present in a NamedDataMgr, so the
    // logical overlay bytes cannot be sampled for a canonical QCID.
    assert!(linked_state.linked_qcid.is_none());
    assert!(linked_state.linked_at.is_some());
    assert!(linked_state.finalized_at.is_none());
    assert!(linked.diff_file_path.exists());

    service.finalize(fb.handle_id.clone()).await.unwrap();
    let finalized_record = service.get_buffer(&fb.handle_id).await.unwrap();
    let finalized_state = finalized_record.diff_state.read().unwrap().clone();
    assert!(finalized_state.finalized_at.is_some());
    assert!(!finalized_record.diff_file_path.exists());
    assert!(finalized_record.read_only);
}

#[tokio::test]
async fn test_cacl_name_uses_chunk_list_when_file_exceeds_default_chunk_size() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/big.txt".to_string()),
            105,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    let first = vec![0x11u8; CHUNK_DEFAULT_SIZE as usize];
    let second = vec![0x22u8; 19];
    service.append(&fb, &first).await.unwrap();
    service.append(&fb, &second).await.unwrap();
    service.close(&fb).await.unwrap();

    let finalized = service.cacl_name(&fb).await.unwrap();
    assert!(finalized);
    let linked = service.get_buffer(&fb.handle_id).await.unwrap();
    let linked_obj_id = linked
        .diff_state
        .read()
        .unwrap()
        .linked_obj_id
        .clone()
        .unwrap();
    assert!(linked.diff_state.read().unwrap().finalized_at.is_some());

    let chunk_1 = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(&first)
        .unwrap();
    let chunk_2 = ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(&second)
        .unwrap();
    let simple_chunk_list = ChunkList::from_chunk_list(vec![chunk_1, chunk_2]).unwrap();
    let (content_obj_id, _) = simple_chunk_list.gen_obj_id();
    assert!(content_obj_id.is_chunk_list());

    let file_obj = FileObject::new(
        format!("inode-{}", fb.file_inode_id),
        (first.len() + second.len()) as u64,
        content_obj_id.to_string(),
    );
    let (expected_file_obj_id, _) = file_obj.gen_obj_id();
    assert_eq!(linked_obj_id, expected_file_obj_id);
}

#[tokio::test]
async fn test_cacl_name_enters_linked_state_when_file_exceeds_direct_finalize_limit() {
    let dir = tempdir().unwrap();
    let service = LocalFileBufferService::new(dir.path().to_path_buf(), 0);
    let fb = service
        .alloc_buffer(
            &NfsPath("/linked-big.txt".to_string()),
            106,
            vec![],
            &test_lease(),
            None,
        )
        .await
        .unwrap();

    let first = vec![0x31u8; CHUNK_DEFAULT_SIZE as usize];
    let second = vec![0x32u8; CHUNK_DEFAULT_SIZE as usize];
    let third = vec![0x33u8; 19];
    assert!((first.len() + second.len() + third.len()) as u64 > DIRECT_FINALIZE_FILE_SIZE);

    service.append(&fb, &first).await.unwrap();
    service.append(&fb, &second).await.unwrap();
    service.append(&fb, &third).await.unwrap();
    service.close(&fb).await.unwrap();

    let finalized = service.cacl_name(&fb).await.unwrap();
    assert!(!finalized);

    let linked = service.get_buffer(&fb.handle_id).await.unwrap();
    let linked_state = linked.diff_state.read().unwrap().clone();
    assert!(linked_state.linked_obj_id.is_some());
    assert!(linked_state.linked_qcid.is_some());
    assert!(linked_state.linked_at.is_some());
    assert!(linked_state.finalized_at.is_none());
    assert!(linked.diff_file_path.exists());
}
