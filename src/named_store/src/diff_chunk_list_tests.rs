use super::*;
use crate::{NamedLocalStore, StoreLayout, StoreTarget};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

fn calc_mix_chunk_id(data: &[u8]) -> ChunkId {
    ChunkHasher::new(None)
        .unwrap()
        .calc_mix_chunk_id_from_bytes(data)
        .unwrap()
}

fn clone_chunk_list(chunk_list: &ChunkList) -> ChunkList {
    ChunkList {
        total_size: chunk_list.total_size,
        body: chunk_list.body.clone(),
    }
}

fn default_target(store_id: &str) -> StoreTarget {
    StoreTarget {
        store_id: store_id.to_string(),
        device_did: String::new(),
        capacity: Some(1024 * 1024 * 1024),
        used: Some(0),
        readonly: false,
        enabled: true,
        weight: 1,
    }
}

async fn create_mgr_with_store(
    store_id: &str,
) -> (
    TempDir,
    Arc<NamedDataMgr>,
    Arc<tokio::sync::Mutex<NamedLocalStore>>,
) {
    let temp_dir = TempDir::new().unwrap();
    let store_root = temp_dir.path().join(store_id);
    tokio::fs::create_dir_all(&store_root).await.unwrap();

    let store = NamedLocalStore::get_named_store_by_path(store_root)
        .await
        .unwrap();
    let store = Arc::new(tokio::sync::Mutex::new(store));

    let store_mgr = Arc::new(NamedDataMgr::new());
    store_mgr.register_store(store.clone()).await;
    let layout = StoreLayout::new(1, vec![default_target(store_id)], 0, 0);
    store_mgr.add_layout(layout).await;

    (temp_dir, store_mgr, store)
}

async fn setup_base_chunk_list(
    store: &Arc<tokio::sync::Mutex<NamedLocalStore>>,
    chunks: &[Vec<u8>],
) -> ChunkList {
    let chunk_ids: Vec<ChunkId> = chunks
        .iter()
        .map(|chunk| calc_mix_chunk_id(chunk))
        .collect();

    {
        let store = store.lock().await;
        for (chunk_id, data) in chunk_ids.iter().zip(chunks.iter()) {
            store.put_chunk(chunk_id, data).await.unwrap();
        }
    }

    ChunkList::from_chunk_list(chunk_ids).unwrap()
}

#[tokio::test]
async fn test_diff_chunk_list_reader_merge_and_seek() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"aaaa".to_vec(), b"bbbb".to_vec(), b"cc".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("diff.bin");
    fs::write(&diff_file_path, b"BBBB").await.unwrap();
    let diff_chunk_list = DiffChunkList {
        base_chunk_list: base_chunk_list_id,
        diff_file_path: diff_file_path.clone(),
        chunk_indices: vec![1],
        chunk_ids: None,
    };

    let mut reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    let mut merged = Vec::new();
    reader.read_to_end(&mut merged).await.unwrap();
    assert_eq!(merged, b"aaaaBBBBcc".to_vec());

    reader.seek(SeekFrom::Start(3)).await.unwrap();
    let mut tail = Vec::new();
    reader.read_to_end(&mut tail).await.unwrap();
    assert_eq!(tail, b"aBBBBcc".to_vec());
}

#[tokio::test]
async fn test_diff_chunk_list_writer_cow_and_append_optimize() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"ABCD".to_vec(), b"E".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("writer-diff.bin");
    let options = DiffChunkListWriterOptions::default().with_fixed_chunk_size(4);
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        options,
    )
    .await
    .unwrap();

    writer.seek(SeekFrom::Start(1)).unwrap();
    writer.write_all(b"Z").await.unwrap();
    writer.seek(SeekFrom::End(0)).unwrap();
    writer.write_all(b"FGH").await.unwrap();

    let (diff_chunk_list, merged_chunk_list) = writer.finalize(false).await.unwrap();
    assert_eq!(merged_chunk_list.body.len(), 2);
    assert_eq!(diff_chunk_list.chunk_indices, vec![0, 1]);
    assert!(diff_chunk_list.chunk_ids.is_none());

    let mut reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    let mut merged = Vec::new();
    reader.read_to_end(&mut merged).await.unwrap();
    assert_eq!(merged, b"AZCDEFGH".to_vec());
}

#[tokio::test]
async fn test_diff_chunk_list_writer_close_then_reader_before_finalize() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"ABCD".to_vec(), b"E".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("writer-close-reader.bin");
    let options = DiffChunkListWriterOptions::default().with_fixed_chunk_size(4);
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        options,
    )
    .await
    .unwrap();

    writer.seek(SeekFrom::Start(1)).unwrap();
    writer.write_all(b"Z").await.unwrap();
    writer.seek(SeekFrom::End(0)).unwrap();
    writer.write_all(b"FGH").await.unwrap();

    let state = writer.close().await.unwrap();
    assert_eq!(state.chunk_indices, vec![0, 1]);
    assert_eq!(state.diff_chunk_sizes, vec![4, 4]);

    let loaded_state = DiffChunkListWriter::load_state(&diff_file_path)
        .await
        .unwrap();
    assert_eq!(loaded_state.chunk_indices, state.chunk_indices);
    assert_eq!(loaded_state.diff_chunk_sizes, state.diff_chunk_sizes);

    let mut reader = DiffChunkListReader::from_writer_state(
        store_mgr.clone(),
        clone_chunk_list(&base_chunk_list),
        &state,
        SeekFrom::Start(0),
        None,
    )
    .await
    .unwrap();
    let mut merged = Vec::new();
    reader.read_to_end(&mut merged).await.unwrap();
    assert_eq!(merged, b"AZCDEFGH".to_vec());

    let mut reader_by_file = DiffChunkListReader::from_writer_state_file(
        store_mgr.clone(),
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        SeekFrom::Start(0),
        None,
    )
    .await
    .unwrap();
    let mut merged2 = Vec::new();
    reader_by_file.read_to_end(&mut merged2).await.unwrap();
    assert_eq!(merged2, b"AZCDEFGH".to_vec());

    let (_diff_chunk_list, _merged_chunk_list) = writer.finalize(false).await.unwrap();
    let state_path = DiffChunkListWriter::state_file_path_for(&diff_file_path);
    assert!(!state_path.exists());
}

#[tokio::test]
async fn test_rebuild_merged_state_from_writer_state() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"ABCD".to_vec(), b"E".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("writer-rebuild-state.bin");
    let options = DiffChunkListWriterOptions::default().with_fixed_chunk_size(4);
    let mut writer = DiffChunkListWriter::new(
        store_mgr,
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        options,
    )
    .await
    .unwrap();

    writer.seek(SeekFrom::Start(1)).unwrap();
    writer.write_all(b"Z").await.unwrap();
    writer.seek(SeekFrom::End(0)).unwrap();
    writer.write_all(b"FGH").await.unwrap();

    let state = writer.close().await.unwrap();
    let rebuilt = DiffChunkListWriter::rebuild_merged_state_from_writer_state(
        &base_chunk_list.body,
        &state,
    )
    .await
    .unwrap();

    assert_eq!(rebuilt.merged_chunk_list.body.len(), 2);
    assert_eq!(
        rebuilt.merged_chunk_list.body[0],
        calc_mix_chunk_id(b"AZCD")
    );
    assert_eq!(
        rebuilt.merged_chunk_list.body[1],
        calc_mix_chunk_id(b"EFGH")
    );
    assert_eq!(rebuilt.merged_chunk_sizes, vec![4, 4]);
    assert_eq!(rebuilt.dirty_chunks.len(), 2);
    assert_eq!(rebuilt.dirty_chunks[0].chunk_index, 0);
    assert_eq!(rebuilt.dirty_chunks[0].diff_file_offset, 0);
    assert_eq!(rebuilt.dirty_chunks[0].chunk_size, 4);
    assert_eq!(rebuilt.dirty_chunks[1].chunk_index, 1);
    assert_eq!(rebuilt.dirty_chunks[1].diff_file_offset, 4);
    assert_eq!(rebuilt.dirty_chunks[1].chunk_size, 4);
}

#[tokio::test]
async fn test_diff_chunk_list_writer_reopen_from_state_and_continue() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"ABCD".to_vec(), b"E".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("writer-reopen.bin");
    let options = DiffChunkListWriterOptions::default().with_fixed_chunk_size(4);
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        options,
    )
    .await
    .unwrap();

    writer.seek(SeekFrom::Start(1)).unwrap();
    writer.write_all(b"Z").await.unwrap();
    let _state1 = writer.close().await.unwrap();

    let state = DiffChunkListWriter::load_state(&diff_file_path)
        .await
        .unwrap();
    let mut reopened = DiffChunkListWriter::open_from_state(
        store_mgr.clone(),
        clone_chunk_list(&base_chunk_list),
        state,
        None,
    )
    .await
    .unwrap();

    reopened.seek(SeekFrom::End(0)).unwrap();
    reopened.write_all(b"FGH").await.unwrap();
    let state2 = reopened.close().await.unwrap();
    assert_eq!(state2.chunk_indices, vec![0, 1]);

    let mut reader = DiffChunkListReader::from_writer_state(
        store_mgr.clone(),
        clone_chunk_list(&base_chunk_list),
        &state2,
        SeekFrom::Start(0),
        None,
    )
    .await
    .unwrap();
    let mut merged = Vec::new();
    reader.read_to_end(&mut merged).await.unwrap();
    assert_eq!(merged, b"AZCDEFGH".to_vec());

    let (diff_chunk_list, _merged_chunk_list) = reopened.finalize(false).await.unwrap();
    let mut reader_after_finalize = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();
    let mut merged_after_finalize = Vec::new();
    reader_after_finalize
        .read_to_end(&mut merged_after_finalize)
        .await
        .unwrap();
    assert_eq!(merged_after_finalize, b"AZCDEFGH".to_vec());
}

#[tokio::test]
async fn test_reader_build_simple_chunk_list() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let base_chunks = vec![b"1111".to_vec(), b"2222".to_vec(), b"3333".to_vec()];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("build-list.bin");
    fs::write(&diff_file_path, b"ABCD").await.unwrap();
    let diff_chunk_list = DiffChunkList {
        base_chunk_list: base_chunk_list_id,
        diff_file_path,
        chunk_indices: vec![1],
        chunk_ids: None,
    };

    let reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    let merged = reader.build_simple_chunk_list(false).await.unwrap();
    assert_eq!(merged.body.len(), 3);
    assert_eq!(merged.body[0], base_chunk_list.body[0]);
    assert_eq!(merged.body[2], base_chunk_list.body[2]);
    assert_eq!(merged.body[1], calc_mix_chunk_id(b"ABCD"));
}

#[tokio::test]
async fn test_overlay_single_dirty_chunk_compact_like() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let chunk_size = 1024usize;
    let base_chunks = vec![vec![b'x'; chunk_size]];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("overlay-single-dirty.bin");
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        DiffChunkListWriterOptions::default(),
    )
    .await
    .unwrap();

    writer.write_all(b"abc").await.unwrap();
    let (diff_chunk_list, _merged_chunk_list) = writer.finalize(true).await.unwrap();

    assert_eq!(diff_chunk_list.chunk_indices, vec![0]);
    let meta = fs::metadata(&diff_file_path).await.unwrap();
    assert_eq!(meta.len(), chunk_size as u64);

    let mut reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    let mut head = [0u8; 3];
    reader.read_exact(&mut head).await.unwrap();
    assert_eq!(&head, b"abc");

    let mut untouched = [0u8; 3];
    reader.read_exact(&mut untouched).await.unwrap();
    assert_eq!(&untouched, b"xxx");
}

#[tokio::test]
async fn test_overlay_dirty_then_clean_read_across_chunks() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let chunk_size = 1024u64;
    let base_chunks = vec![
        vec![0x00; chunk_size as usize],
        vec![0x11; chunk_size as usize],
    ];
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();

    let diff_file_path = temp_dir.path().join("overlay-dirty-clean.bin");
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        DiffChunkListWriterOptions::default(),
    )
    .await
    .unwrap();

    writer.seek(SeekFrom::Start(10)).unwrap();
    writer.write_all(b"DIRTY").await.unwrap();
    let (diff_chunk_list, _merged_chunk_list) = writer.finalize(true).await.unwrap();

    assert_eq!(diff_chunk_list.chunk_indices, vec![0]);

    let mut reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    reader.seek(SeekFrom::Start(chunk_size - 4)).await.unwrap();
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf[..4], &[0x00, 0x00, 0x00, 0x00]);
    assert_eq!(&buf[4..], &[0x11, 0x11, 0x11, 0x11]);
}

#[tokio::test]
async fn test_overlay_complex_write_read() {
    let (temp_dir, store_mgr, store) = create_mgr_with_store("store-main").await;

    let chunk_size = 4096u64;
    let mut base_chunks = Vec::new();
    for idx in 0..16u64 {
        let len = if idx == 15 {
            chunk_size - 256
        } else {
            chunk_size
        };
        base_chunks.push(vec![idx as u8; len as usize]);
    }
    let base_chunk_list = setup_base_chunk_list(&store, &base_chunks).await;
    let (base_chunk_list_id, _) = clone_chunk_list(&base_chunk_list).gen_obj_id();
    let base_size = chunk_size * 16 - 256;

    let diff_file_path = temp_dir.path().join("diff-complex-overlay.bin");
    let mut writer = DiffChunkListWriter::new(
        store_mgr.clone(),
        base_chunk_list_id,
        clone_chunk_list(&base_chunk_list),
        &diff_file_path,
        DiffChunkListWriterOptions::default(),
    )
    .await
    .unwrap();

    let chunk_middle = chunk_size / 2;
    writer
        .seek(SeekFrom::Start(5 * chunk_size + chunk_middle))
        .unwrap();
    writer.write_all(b"HELLO").await.unwrap();

    writer.seek(SeekFrom::Start(2 * chunk_size)).unwrap();
    writer.write_all(b"WORLD").await.unwrap();

    writer.seek(SeekFrom::Start(base_size)).unwrap();
    writer.write_all(&vec![0xffu8; 512]).await.unwrap();

    let (diff_chunk_list, _merged_chunk_list) = writer.finalize(true).await.unwrap();
    assert_eq!(diff_chunk_list.chunk_indices, vec![2, 5, 15, 16]);

    let mut reader = DiffChunkListReader::new(
        store_mgr,
        clone_chunk_list(&base_chunk_list),
        diff_chunk_list,
        SeekFrom::Start(0),
        false,
    )
    .await
    .unwrap();

    let mut head = vec![0u8; 256];
    reader.read_exact(&mut head).await.unwrap();
    assert!(head.iter().all(|b| *b == 0));

    reader.seek(SeekFrom::Start(2 * chunk_size)).await.unwrap();
    let mut world = [0u8; 5];
    reader.read_exact(&mut world).await.unwrap();
    assert_eq!(&world, b"WORLD");

    reader
        .seek(SeekFrom::Start(5 * chunk_size + chunk_middle))
        .await
        .unwrap();
    let mut hello = [0u8; 5];
    reader.read_exact(&mut hello).await.unwrap();
    assert_eq!(&hello, b"HELLO");

    reader.seek(SeekFrom::Start(base_size)).await.unwrap();
    let mut tail = vec![0u8; 512];
    reader.read_exact(&mut tail).await.unwrap();
    assert!(tail.iter().all(|b| *b == 0xff));

    let _ = fs::remove_file(&diff_file_path).await;
}
