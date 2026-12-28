//! CYFS 端到端评审的复现用例。按评审文档复制到临时副本的 fs_meta/tests 运行。
//! 断言表达期望契约，当前版本出现失败是评审结果。所有文件和数据库均在临时目录内。
use cyfs::{
    CommitPolicy, FsMetaClient, NamedFileMgr, NodeState, OpenWriteFlag, PathKind, ReadOptions,
};
use fs_buffer::{FileBufferRecord, FileBufferService, LocalFileBufferService};
use fs_meta::fs_meta_service::FSMetaService;
use named_store::{NamedDataMgr, NamedLocalStore, StoreLayout, StoreTarget};
use ndn_lib::{DirObject, NfsPath, ObjId, CHUNK_DEFAULT_SIZE};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;

fn p(path: &str) -> NfsPath {
    NfsPath::new(path)
}

struct Fixture {
    fs: NamedFileMgr,
    buffer: Arc<LocalFileBufferService>,
    meta: Arc<FsMetaClient>,
    store: Arc<NamedDataMgr>,
    dir: TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::open(TempDir::new().unwrap()).await
    }

    async fn open(dir: TempDir) -> Self {
        let local = NamedLocalStore::get_named_store_by_path(dir.path().join("store"))
            .await
            .unwrap();
        let target = StoreTarget {
            store_id: local.store_id().to_string(),
            device_did: String::new(),
            capacity: None,
            used: None,
            readonly: false,
            enabled: true,
            weight: 1,
        };
        let store = Arc::new(NamedDataMgr::new());
        store
            .register_store(Arc::new(tokio::sync::Mutex::new(local)))
            .await;
        store
            .add_layout(StoreLayout::new(1, vec![target], 0, 0))
            .await;
        let buffer = Arc::new(
            LocalFileBufferService::new(dir.path().to_owned(), 0)
                .with_named_store_mgr(store.clone()),
        );
        let service = FSMetaService::new(dir.path().join("meta.db").to_str().unwrap())
            .unwrap()
            .with_buffer("review".into(), buffer.clone())
            .with_named_store(store.clone());
        let meta = Arc::new(FsMetaClient::new_in_process(Box::new(service)));
        let fs = NamedFileMgr::with_layout_mgr(
            "review".into(),
            meta.clone(),
            buffer.clone(),
            None,
            CommitPolicy::Staged,
            store.clone(),
        );
        Self {
            fs,
            buffer,
            meta,
            store,
            dir,
        }
    }

    // 在显式推进文件生命周期时才接上反向回调，避免重开服务的用例持有循环引用。
    async fn cooling(&self, path: &str) -> FileBufferRecord {
        let state = self.fs.stat(&p(path)).await.unwrap().state;
        let Some(NodeState::Cooling(c)) = state else {
            panic!("expected Cooling, got {state:?}")
        };
        self.buffer.set_fsmeta_client(self.meta.clone()).unwrap();
        self.buffer.get_buffer(&c.fb_handle).await.unwrap()
    }

    async fn freeze_small(&self, path: &str, bytes: &[u8]) -> ObjId {
        self.fs.append(&p(path), bytes).await.unwrap();
        let fb = self.cooling(path).await;
        assert!(self.buffer.cacl_name(&fb).await.unwrap());
        self.fs.stat(&p(path)).await.unwrap().obj_id.unwrap()
    }

    async fn read(&self, path: &str) -> Vec<u8> {
        let (mut reader, size) = self
            .fs
            .open_reader(&p(path), ReadOptions::default())
            .await
            .unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(size, bytes.len() as u64);
        bytes
    }

    async fn list(&self, path: &str) -> Vec<String> {
        let session = self.fs.start_list(&p(path)).await.unwrap();
        let mut names = Vec::new();
        loop {
            let page = self.fs.list_next(session, 1).await.unwrap();
            if page.is_empty() {
                break;
            }
            names.extend(page.into_iter().map(|(name, _)| name));
        }
        self.fs.stop_list(session).await.unwrap();
        names
    }
}

#[tokio::test]
async fn reopen_cooling_control() {
    let f = Fixture::new().await;
    f.fs.append(&p("/f"), b"first").await.unwrap();
    let Fixture {
        dir,
        fs,
        buffer,
        meta,
        store,
    } = f;
    drop((fs, buffer, meta, store));
    let fresh = Fixture::open(dir).await;
    assert_eq!(fresh.read("/f").await, b"first");
}

#[tokio::test]
async fn append_cooling() {
    let f = Fixture::new().await;
    f.fs.append(&p("/f"), b"A").await.unwrap();
    assert_eq!(f.read("/f").await, b"A");
    f.fs.append(&p("/f"), b"B").await.unwrap();
    assert_eq!(f.read("/f").await, b"AB");
}

#[tokio::test]
async fn append_object() {
    let f = Fixture::new().await;
    let id = f.freeze_small("/seed", b"prefix-").await;
    f.fs.set_file(&p("/f"), id).await.unwrap();
    assert_eq!(f.read("/f").await, b"prefix-");
    f.fs.append(&p("/f"), b"tail").await.unwrap();
    assert_eq!(f.read("/f").await, b"prefix-tail");
}

#[tokio::test]
async fn close_without_writer_flush() {
    let f = Fixture::new().await;
    let (mut w, id) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateExclusive, None)
            .await
            .unwrap();
    w.write_all(b"A").await.unwrap();
    if f.fs.close_file(id).await.is_ok() {
        drop(w);
        assert_eq!(f.read("/f").await, b"A");
    }
}

#[tokio::test]
async fn stale_close() {
    let f = Fixture::new().await;
    f.fs.append(&p("/f"), b"A").await.unwrap();
    let old_id = f.fs.stat(&p("/f")).await.unwrap().inode_id.unwrap();
    let (_w, id) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateOrTruncate, None)
            .await
            .unwrap();
    assert_eq!(old_id, id);
    let retry = f.fs.close_file(old_id).await;
    let state = f.fs.stat(&p("/f")).await.unwrap().state;
    assert!(
        matches!(state, Some(NodeState::Working(_))),
        "retry={retry:?} state={state:?}"
    );
}

#[tokio::test]
async fn resume_expired_writer() {
    let f = Fixture::new().await;
    let (mut w, id) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateExclusive, None)
            .await
            .unwrap();
    w.write_all(b"A").await.unwrap();
    w.flush().await.unwrap();
    drop(w);
    // 只让这条测试租约提前过期。由新服务的首轮清理执行真实 Working → Cooling。
    let Fixture {
        dir,
        fs,
        buffer,
        meta,
        store,
    } = f;
    drop((fs, buffer, meta, store));
    let db = rusqlite::Connection::open(dir.path().join("meta.db")).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE nodes SET lease_expire_at = 1 WHERE inode_id = ?1",
            [id]
        )
        .unwrap(),
        1
    );
    drop(db);
    let fresh = Fixture::open(dir).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if matches!(
                fresh.fs.stat(&p("/f")).await.unwrap().state,
                Some(NodeState::Cooling(_))
            ) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let (_w, next_id) = fresh
        .fs
        .open_file_writer(&p("/f"), OpenWriteFlag::ContinueWrite, None)
        .await
        .unwrap();
    assert_eq!(id, next_id);
}

#[tokio::test]
async fn stale_finalize() {
    let f = Fixture::new().await;
    f.fs.append(&p("/f"), b"A").await.unwrap();
    let a = f.cooling("/f").await;
    let (mut w, id) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateOrTruncate, None)
            .await
            .unwrap();
    assert_eq!(id, a.file_inode_id);
    w.write_all(b"B").await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(f.read("/f").await, b"B");
    let result = f.buffer.cacl_name(&a).await;
    let state = f.fs.stat(&p("/f")).await.unwrap().state;
    assert_eq!(
        f.read("/f").await,
        b"B",
        "old task={result:?} state={state:?}"
    );
}

#[tokio::test]
async fn linked_finalize() {
    let f = Fixture::new().await;
    let mut data = vec![1u8; (2 * CHUNK_DEFAULT_SIZE + 1) as usize];
    data[CHUNK_DEFAULT_SIZE as usize..].fill(2);
    *data.last_mut().unwrap() = 3;
    f.fs.append(&p("/f"), &data).await.unwrap();
    let fb = f.cooling("/f").await;
    assert!(!f.buffer.cacl_name(&fb).await.unwrap());
    assert!(f.read("/f").await == data);
    f.buffer.finalize(fb.handle_id).await.unwrap();
    eprintln!(
        "after finalize: {:?}, diff exists={}",
        f.fs.stat(&p("/f")).await.unwrap().state,
        fb.diff_file_path.exists()
    );
    assert!(f.read("/f").await == data);
}

#[tokio::test]
async fn gc_retains_live_file() {
    let f = Fixture::new().await;
    f.freeze_small("/f", b"keep").await;
    assert_eq!(f.read("/f").await, b"keep");
    let report = f.store.maintenance_round(true).await.unwrap();
    eprintln!("evicted objects={}", report.gc.evicted_objects);
    assert_eq!(f.read("/f").await, b"keep");
}

#[tokio::test]
async fn deleted_entry_stays_hidden() {
    let f = Fixture::new().await;
    f.freeze_small("/d/a", b"a").await;
    f.fs.publish_dir(&p("/d")).await.unwrap();
    f.fs.delete(&p("/d/a")).await.unwrap();
    assert_eq!(
        f.fs.stat(&p("/d/a")).await.unwrap().kind,
        PathKind::NotFound
    );
    assert_eq!(f.list("/d").await, Vec::<String>::new());
}

#[tokio::test]
async fn inner_stat() {
    let f = Fixture::new().await;
    f.freeze_small("/d/a", b"a").await;
    let root = f.fs.publish_dir(&p("/d")).await.unwrap();
    f.fs.set_dir(&p("/other"), root).await.unwrap();
    assert_eq!(f.read("/other/a").await, b"a");
    assert_eq!(
        f.fs.stat(&p("/other/a")).await.unwrap().kind,
        PathKind::File
    );
}

#[tokio::test]
async fn missing_base_is_not_absence() {
    let f = Fixture::new().await;
    // 远端目录中已有子目录 a。本地只绑定目录 ID，不放入目录体。
    let child = DirObject::new(Some("a".into())).gen_obj_id().unwrap().0;
    let mut remote = DirObject::new(Some("remote".into()));
    remote.add_directory("a".into(), child, 0).unwrap();
    let id = remote.gen_obj_id().unwrap().0;
    f.fs.set_dir(&p("/d"), id).await.unwrap();
    let result =
        f.fs.open_file_writer(&p("/d/a"), OpenWriteFlag::CreateExclusive, None)
            .await;
    assert!(result.is_err(), "created a name without checking the base");
}

#[tokio::test]
async fn failed_move_no_mutation() {
    let f = Fixture::new().await;
    f.fs.create_dir(&p("/d")).await.unwrap();
    assert!(f.fs.move_path(&p("/d"), &p("/d/sub/d")).await.is_err());
    assert_eq!(f.list("/d").await, Vec::<String>::new());
}

#[tokio::test]
async fn publish_preserves_link_or_rejects() {
    let f = Fixture::new().await;
    f.fs.symlink(&p("/d/link"), &p("/target")).await.unwrap();
    assert_eq!(f.list("/d").await, ["link"]);
    let result = f.fs.publish_dir(&p("/d")).await;
    assert_eq!(f.list("/d").await, ["link"], "publish={result:?}");
}

#[tokio::test]
async fn publish_preserves_child_delta() {
    let f = Fixture::new().await;
    f.fs.create_dir(&p("/p/sub")).await.unwrap();
    f.fs.publish_dir(&p("/p/sub")).await.unwrap();
    f.freeze_small("/p/sub/new", b"new").await;
    assert_eq!(f.list("/p/sub").await, ["new"]);
    let result = f.fs.publish_dir(&p("/p")).await;
    let live = f.list("/p/sub").await;
    if let Ok(root) = result {
        // 另行挂载本轮返回的根，避免源目录仍有 Upper 时掩盖错误快照。
        f.fs.set_dir(&p("/published"), root).await.unwrap();
        let frozen = f.list("/published/sub").await;
        assert_eq!(frozen, ["new"], "live={live:?}");
        assert_eq!(f.read("/published/sub/new").await, b"new");
    }
    assert_eq!(live, ["new"]);
}

#[tokio::test]
async fn failed_publish_releases_transaction() {
    let f = Fixture::new().await;
    f.fs.append(&p("/d/f"), b"A").await.unwrap();
    assert!(f.fs.publish_dir(&p("/d")).await.is_err());
    f.fs.create_dir(&p("/independent")).await.unwrap();
}

#[tokio::test]
async fn snapshot_is_read_only() {
    let f = Fixture::new().await;
    f.fs.create_dir(&p("/d")).await.unwrap();
    f.fs.publish_dir(&p("/d")).await.unwrap();
    f.fs.snapshot(&p("/d"), &p("/copy")).await.unwrap();
    assert!(f.fs.create_dir(&p("/copy/new")).await.is_err());
}

#[tokio::test]
async fn reader_one_version() {
    let f = Fixture::new().await;
    let (mut w, _) =
        f.fs.open_file_writer(&p("/f"), OpenWriteFlag::CreateExclusive, None)
            .await
            .unwrap();
    w.write_all(b"AAAA").await.unwrap();
    w.write_all(b"BBBB").await.unwrap();
    w.flush().await.unwrap();
    let (mut reader, _) =
        f.fs.open_reader(&p("/f"), ReadOptions::default())
            .await
            .unwrap();
    let mut result = [0u8; 8];
    reader.read_exact(&mut result[..4]).await.unwrap();
    w.seek(std::io::SeekFrom::Start(0)).await.unwrap();
    w.write_all(b"CCCCDDDD").await.unwrap();
    w.flush().await.unwrap();
    assert_eq!(f.read("/f").await, b"CCCCDDDD");
    reader.read_exact(&mut result[4..]).await.unwrap();
    assert_eq!(&result, b"AAAABBBB");
}

#[tokio::test]
async fn anchor_control() {
    let f = Fixture::new().await;
    let id = f.freeze_small("/f", b"keep").await;
    let inode = f.fs.stat(&p("/f")).await.unwrap().inode_id.unwrap();
    f.store.fs_acquire(&id, inode, 1).await.unwrap();
    f.store.maintenance_round(true).await.unwrap();
    assert_eq!(f.read("/f").await, b"keep");
}

#[tokio::test]
async fn move_upper_control() {
    let f = Fixture::new().await;
    f.fs.append(&p("/a/x"), b"ok").await.unwrap();
    let id = f.fs.stat(&p("/a/x")).await.unwrap().inode_id.unwrap();
    f.fs.create_dir(&p("/b")).await.unwrap();
    f.fs.move_path(&p("/a/x"), &p("/b/y")).await.unwrap();
    assert_eq!(
        f.fs.stat(&p("/a/x")).await.unwrap().kind,
        PathKind::NotFound
    );
    assert_eq!(f.fs.stat(&p("/b/y")).await.unwrap().inode_id, Some(id));
    assert_eq!(f.read("/b/y").await, b"ok");
}

#[tokio::test]
async fn move_base() {
    let f = Fixture::new().await;
    f.freeze_small("/d/a", b"a").await;
    f.fs.publish_dir(&p("/d")).await.unwrap();
    assert_eq!(f.read("/d/a").await, b"a");
    f.fs.move_path(&p("/d/a"), &p("/d/b")).await.unwrap();
    assert_eq!(f.read("/d/b").await, b"a");
    assert_eq!(f.list("/d").await, ["b"]);
}

#[tokio::test]
async fn expansion_preserves_roots() {
    let f = Fixture::new().await;
    let original = f.store.current_layout().await.unwrap().targets[0]
        .store_id
        .clone();
    let mut roots = Vec::new();
    for n in 0..32 {
        let path = p(&format!("/d{n}"));
        let (id, body) = DirObject::new(Some(format!("album{n}")))
            .gen_obj_id()
            .unwrap();
        f.store.put_object(&id, &body).await.unwrap();
        f.fs.set_dir(&path, id.clone()).await.unwrap();
        assert!(f.fs.get_object_by_path(&path).await.is_ok());
        roots.push((path, id));
    }
    for i in 2..=4 {
        let name = format!("store{i}");
        f.fs.expand_store(cyfs::StoreTarget {
            path: f.dir.path().join(&name).to_str().unwrap().to_owned(),
            store_id: name,
        })
        .await
        .unwrap();
        for (path, id) in &roots {
            if let Err(e) = f.fs.get_object_by_path(path).await {
                let local = f.store.get_store(&original).await.unwrap();
                let present = local.lock().await.get_object(id).await.is_ok();
                panic!(
                    "epoch={i}, path={}, original_present={present}, error={e}",
                    path.as_str()
                );
            }
        }
    }
}

#[tokio::test]
async fn published_copy_control() {
    let f = Fixture::new().await;
    f.freeze_small("/album/a", b"photo").await;
    f.fs.publish_dir(&p("/album")).await.unwrap();
    f.fs.copy_dir(&p("/album"), &p("/copy"), Default::default())
        .await
        .unwrap();
    f.fs.append(&p("/copy/b"), b"another").await.unwrap();
    assert_eq!(f.list("/album").await, ["a"]);
    assert_eq!(f.list("/copy").await, ["a", "b"]);
    assert_eq!(f.read("/copy/a").await, b"photo");
    assert_eq!(f.read("/copy/b").await, b"another");
}

#[tokio::test]
async fn copy_includes_overlay() {
    let f = Fixture::new().await;
    f.fs.create_dir(&p("/album")).await.unwrap();
    f.fs.publish_dir(&p("/album")).await.unwrap();
    f.freeze_small("/album/new", b"photo").await;
    assert_eq!(f.list("/album").await, ["new"]);
    // 可以拒绝尚未完整发布的源。若成功，目标必须包含可见的变更。
    if f.fs
        .copy_dir(&p("/album"), &p("/copy"), Default::default())
        .await
        .is_ok()
    {
        assert_eq!(f.list("/copy").await, ["new"]);
    }
}
