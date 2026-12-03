//! `CyfsNdnClient::pull_dir_resumable` / `release_pulled_dir`, and the `pull_to_local_file*`
//! paths, against an in-process `NdnDirServer` whose store holds hand-built objects with small
//! chunks (so a file has many chunks).

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use named_store::{ChunkStoreState, NamedDataMgr};
use ndn_lib::{
    ChunkId, ChunkList, DirObject, FileObject, NdnError, NdnResult, ObjId, SimpleMapItem,
    OBJ_TYPE_FILE,
};
use tempfile::TempDir;
use url::Url;

use crate::cyfs_ndn_client::{
    CyfsHttpTransport, CyfsNdnClient, CyfsTransportRequest, CyfsTransportResponse,
    InsecureFreshOnlyVerifier,
};
use crate::cyfs_ndn_dir_pull::{release_pulled_dir, DirPullOptions, DirPullProgress};
use crate::cyfs_ndn_dir_server::NdnDirServer;
use crate::cyfs_tests::{
    create_test_store_mgr, deterministic_bytes, make_server_client_pair, mix256_from_bytes,
    pseudo_random_bytes, InProcServerTransport,
};

const BASE: &str = "http://local.test/ndn";
const OWNER: &str = "test-owner";
const SMALL_CHUNK: usize = 1024;

// =====================================================================
// Fixtures
// =====================================================================

/// Requests per object id; failing, stalling, delaying or corrupting chunk requests on demand.
#[derive(Default)]
struct Faults {
    hits: HashMap<String, u32>,
    chunk_answers: u32,
    fail_chunks_after: Option<u32>,
    stall_chunks_after: Option<u32>,
    stalled: u32,
    corrupt: HashMap<String, u32>,
    delay: Option<Duration>,
    saw_authorization: bool,
}

impl Faults {
    fn hits(&self, id: &str) -> u32 {
        self.hits.get(id).copied().unwrap_or(0)
    }
}

enum Action {
    Pass { corrupt: bool },
    Fail,
    Stall,
}

#[derive(Clone)]
struct FaultyTransport {
    inner: InProcServerTransport,
    faults: Arc<Mutex<Faults>>,
}

impl CyfsHttpTransport for FaultyTransport {
    fn send(
        &self,
        request: CyfsTransportRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = NdnResult<CyfsTransportResponse>> + Send + '_>> {
        Box::pin(async move {
            let url = Url::parse(&request.url).unwrap();
            let key = url.path_segments().and_then(|mut s| s.next_back()).unwrap_or("").to_string();
            let is_chunk = ObjId::new(&key).map(|id| id.is_chunk()).unwrap_or(false);
            let (action, delay) = {
                let mut faults = self.faults.lock().unwrap();
                if request.headers.contains_key(reqwest::header::AUTHORIZATION) {
                    faults.saw_authorization = true;
                }
                *faults.hits.entry(key.clone()).or_default() += 1;
                let action = if !is_chunk {
                    Action::Pass { corrupt: false }
                } else if faults.fail_chunks_after.is_some_and(|n| faults.chunk_answers >= n) {
                    Action::Fail
                } else if faults.stall_chunks_after.is_some_and(|n| faults.chunk_answers >= n) {
                    faults.stalled += 1;
                    Action::Stall
                } else {
                    faults.chunk_answers += 1;
                    let corrupt = match faults.corrupt.get_mut(&key) {
                        Some(left) if *left > 0 => {
                            *left -= 1;
                            true
                        }
                        _ => false,
                    };
                    Action::Pass { corrupt }
                };
                (action, if is_chunk { faults.delay } else { None })
            };
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            match action {
                Action::Fail => Err(NdnError::RemoteError("network down".to_string())),
                Action::Stall => std::future::pending().await,
                Action::Pass { corrupt } => {
                    let mut response = self.inner.send(request).await?;
                    if corrupt {
                        let mut body = Vec::new();
                        tokio::io::AsyncReadExt::read_to_end(&mut response.body, &mut body).await?;
                        body[0] ^= 0xff;
                        response.body = Box::pin(std::io::Cursor::new(body));
                    }
                    Ok(response)
                }
            }
        })
    }
}

struct Env {
    _tmp: TempDir,
    server: Arc<NdnDirServer>,
    remote: Arc<NamedDataMgr>,
    local: Arc<NamedDataMgr>,
    faults: Arc<Mutex<Faults>>,
    client: CyfsNdnClient,
    target: std::path::PathBuf,
}

impl Env {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let (server, _, remote) = make_server_client_pair(&tmp.path().join("server")).await;
        let local = create_test_store_mgr(&tmp.path().join("client")).await;
        let faults = Arc::new(Mutex::new(Faults::default()));
        let client = CyfsNdnClient::builder()
            .transport(FaultyTransport {
                inner: InProcServerTransport::new(server.clone()),
                faults: faults.clone(),
            })
            .path_verifier(InsecureFreshOnlyVerifier::default())
            .session_token("zone-session-token")
            .build()
            .unwrap();
        let target = tmp.path().join("weights");
        Self { _tmp: tmp, server, remote, local, faults, client, target }
    }

    fn reset_faults(&self) {
        *self.faults.lock().unwrap() = Faults::default();
    }

    fn hits(&self, id: &str) -> u32 {
        self.faults.lock().unwrap().hits(id)
    }

    async fn pull(&self, dir_id: &ObjId, opts: DirPullOptions) -> NdnResult<crate::DirPullResult> {
        self.client
            .pull_dir_resumable(BASE, dir_id, &self.target, &self.local, opts)
            .await
    }
}

fn fast_opts() -> DirPullOptions {
    DirPullOptions {
        concurrency: 3,
        chunk_timeout: Duration::from_secs(10),
        retry_initial: Duration::from_millis(5),
        retry_max: Duration::from_millis(20),
        max_attempts_per_chunk: 3,
        pin_owner: Some(OWNER.to_string()),
        ..Default::default()
    }
}

struct Published {
    dir_id: ObjId,
    /// path → (file id, bytes, chunks)
    files: HashMap<String, (ObjId, Vec<u8>, Vec<ChunkId>)>,
}

async fn put_file(store: &NamedDataMgr, name: &str, bytes: &[u8]) -> (ObjId, Vec<ChunkId>) {
    let mut chunks = Vec::new();
    for piece in bytes.chunks(SMALL_CHUNK) {
        let chunk = mix256_from_bytes(piece);
        store.put_chunk(&chunk, piece).await.unwrap();
        chunks.push(chunk);
    }
    let content = match chunks.len() {
        0 => String::new(),
        1 => chunks[0].to_string(),
        _ => {
            let (list_id, list_str) = ChunkList::from_chunk_list(chunks.clone()).unwrap().gen_obj_id();
            store.put_object(&list_id, &list_str).await.unwrap();
            list_id.to_string()
        }
    };
    let value = serde_json::to_value(FileObject::new(name.to_string(), bytes.len() as u64, content)).unwrap();
    let (file_id, file_str) = ndn_lib::build_named_object_by_json(OBJ_TYPE_FILE, &value);
    store.put_object(&file_id, &file_str).await.unwrap();
    (file_id, chunks)
}

/// A DirObject (children by id) holding `files` (`/`-separated paths), stored in `store`.
async fn publish(store: &NamedDataMgr, files: &[(&str, Vec<u8>)]) -> Published {
    let mut published = HashMap::new();
    let dir_id = publish_dir(store, "model", "", files, &mut published).await;
    Published { dir_id, files: published }
}

#[async_recursion::async_recursion]
async fn publish_dir(
    store: &NamedDataMgr,
    name: &str,
    prefix: &str,
    files: &[(&str, Vec<u8>)],
    published: &mut HashMap<String, (ObjId, Vec<u8>, Vec<ChunkId>)>,
) -> ObjId {
    let mut dir = DirObject::new(Some(name.to_string()));
    let mut sub_dirs: Vec<String> = Vec::new();
    for (path, bytes) in files {
        let Some(rest) = path.strip_prefix(prefix) else { continue };
        match rest.split_once('/') {
            None => {
                let (file_id, chunks) = put_file(store, rest, bytes).await;
                dir.file_size += bytes.len() as u64;
                dir.file_count += 1;
                dir.total_size += bytes.len() as u64;
                dir.object_map.insert(rest.to_string(), SimpleMapItem::ObjId(file_id.clone()));
                published.insert(path.to_string(), (file_id, bytes.clone(), chunks));
            }
            Some((sub, _)) if !sub_dirs.contains(&sub.to_string()) => sub_dirs.push(sub.to_string()),
            Some(_) => {}
        }
    }
    for sub in sub_dirs {
        let sub_prefix = format!("{prefix}{sub}/");
        let sub_id = publish_dir(store, &sub, &sub_prefix, files, published).await;
        let sub_obj: DirObject = serde_json::from_str(&store.get_object(&sub_id).await.unwrap()).unwrap();
        dir.add_directory(sub, sub_id, sub_obj.total_size).unwrap();
    }
    let (dir_id, dir_str) = dir.gen_obj_id().unwrap();
    store.put_object(&dir_id, &dir_str).await.unwrap();
    dir_id
}

/// Every chunk distinct, so hits per chunk id are hits per chunk.
fn sample_files() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("a.bin", pseudo_random_bytes(10 * SMALL_CHUNK + 300, 1)),
        ("empty.txt", Vec::new()),
        ("sub/b.bin", pseudo_random_bytes(500, 2)),
        ("sub/deeper/c.bin", pseudo_random_bytes(3 * SMALL_CHUNK, 3)),
    ]
}

fn progress_records(target: &Path, name: &str) -> Vec<usize> {
    let text = std::fs::read_to_string(target.join(format!("{name}.part.progress"))).unwrap();
    text.lines().skip(1).map(|line| line.parse().unwrap()).collect()
}

async fn assert_pulled(env: &Env, published: &Published) {
    for (path, (file_id, bytes, chunks)) in published.files.iter() {
        let on_disk = std::fs::read(env.target.join(path)).unwrap();
        assert_eq!(&on_disk, bytes, "{path}");
        assert!(!env.target.join(format!("{path}.part")).exists());
        assert!(!env.target.join(format!("{path}.part.progress")).exists());
        env.local.get_object(file_id).await.unwrap();
        let mut offset = 0usize;
        for chunk in chunks {
            let data = env.local.get_chunk_data(chunk).await.unwrap();
            assert_eq!(data, bytes[offset..offset + data.len()], "{path}");
            offset += data.len();
            let (state, _) = env.local.query_chunk_state(chunk).await.unwrap();
            assert!(matches!(state, ChunkStoreState::LocalLink(_)), "{path}");
        }
    }
    env.local.get_object(&published.dir_id).await.unwrap();
    assert!(env.local.is_object_stored(&published.dir_id, None).await.unwrap());
}

// =====================================================================
// L3-1
// =====================================================================

#[tokio::test]
async fn pull_dir_writes_nested_files_registers_links_and_pins() {
    let env = Env::new().await;
    let mut files = sample_files();
    // the same chunk three times in one file
    files.push(("zeros.bin", vec![0u8; 3 * SMALL_CHUNK]));
    let published = publish(&env.remote, &files).await;
    let seen: Arc<Mutex<Vec<DirPullProgress>>> = Arc::default();
    let sink = seen.clone();
    let mut opts = fast_opts();
    opts.progress = Some(Arc::new(move |p| sink.lock().unwrap().push(p)));

    let result = env.pull(&published.dir_id, opts).await.unwrap();

    let names: Vec<&str> = result.files.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(names, vec!["a.bin", "empty.txt", "sub/b.bin", "sub/deeper/c.bin", "zeros.bin"]);
    assert_eq!(result.dir_id, published.dir_id);
    assert_eq!(result.total_bytes, published.files.values().map(|f| f.1.len() as u64).sum::<u64>());
    assert_eq!(result.reused_bytes, 0);
    for file in result.files.iter() {
        assert_eq!(file.file_id, published.files[&file.name].0);
        assert_eq!(file.path, env.target.join(&file.name));
    }
    assert_pulled(&env, &published).await;

    let pins = env.local.list_pins_by_owner(OWNER, None, 10).await.unwrap();
    assert_eq!(pins.len(), 1);
    assert_eq!(pins[0].obj_id, published.dir_id);

    let seen = seen.lock().unwrap();
    let last = seen.last().unwrap();
    assert_eq!(last.done_bytes, result.total_bytes);
    assert_eq!(last.done_chunks, last.total_chunks);
    assert_eq!(last.total_chunks, 11 + 1 + 3 + 3);
    assert!(seen.windows(2).all(|w| w[0].done_chunks <= w[1].done_chunks));

    // the client has a session token; none of these requests carries it
    assert!(!env.faults.lock().unwrap().saw_authorization);
}

#[tokio::test]
async fn interrupted_pull_resumes_without_refetching_done_chunks() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    env.faults.lock().unwrap().fail_chunks_after = Some(5);

    let err = env.pull(&published.dir_id, fast_opts()).await.unwrap_err();
    assert!(matches!(err, NdnError::RemoteError(_)), "{err}");
    assert!(!env.target.join("a.bin").exists());
    let done = progress_records(&env.target, "a.bin");
    assert!(!done.is_empty() && done.len() < 11, "{done:?}");
    // nothing registered before the whole directory is in place
    assert!(env.local.get_object(&published.dir_id).await.is_err());

    env.reset_faults();
    env.pull(&published.dir_id, fast_opts()).await.unwrap();
    let chunks = &published.files["a.bin"].2;
    for (index, chunk) in chunks.iter().enumerate() {
        let expected = if done.contains(&index) { 0 } else { 1 };
        assert_eq!(env.hits(&chunk.to_string()), expected, "chunk {index}");
    }
    assert_pulled(&env, &published).await;
}

#[tokio::test]
async fn killed_pull_restarted_does_not_refetch_completed_chunks() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    env.faults.lock().unwrap().stall_chunks_after = Some(6);

    // the pull hangs on dead connections; dropping it then is what a killed process leaves behind
    let all_stalled = async {
        while env.faults.lock().unwrap().stalled < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = env.pull(&published.dir_id, fast_opts()) => panic!("the pull ended: {result:?}"),
        _ = all_stalled => {}
    }
    let done = progress_records(&env.target, "a.bin");
    assert!(!done.is_empty(), "{done:?}");
    assert!(env.target.join("a.bin.part").exists());

    env.reset_faults();
    let result = env.pull(&published.dir_id, fast_opts()).await.unwrap();
    assert_eq!(result.reused_bytes, 0);
    let chunks = &published.files["a.bin"].2;
    for index in done.iter() {
        assert_eq!(env.hits(&chunks[*index].to_string()), 0, "chunk {index}");
    }
    assert_pulled(&env, &published).await;
}

#[tokio::test]
async fn progress_of_another_file_starts_over() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    env.faults.lock().unwrap().fail_chunks_after = Some(4);
    env.pull(&published.dir_id, fast_opts()).await.unwrap_err();
    assert!(!progress_records(&env.target, "a.bin").is_empty());

    let progress = env.target.join("a.bin.part.progress");
    let text = std::fs::read_to_string(&progress).unwrap();
    let other = published.files["sub/b.bin"].0.to_string();
    let a = published.files["a.bin"].0.to_string();
    std::fs::write(&progress, text.replacen(&a, &other, 1)).unwrap();

    env.reset_faults();
    env.pull(&published.dir_id, fast_opts()).await.unwrap();
    for chunk in published.files["a.bin"].2.iter() {
        assert_eq!(env.hits(&chunk.to_string()), 1);
    }
    assert_pulled(&env, &published).await;
}

#[tokio::test]
async fn chunk_with_wrong_bytes_is_discarded_and_refetched() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    let bad = published.files["a.bin"].2[2].to_string();
    env.faults.lock().unwrap().corrupt.insert(bad.clone(), 1);

    env.pull(&published.dir_id, fast_opts()).await.unwrap();
    assert_eq!(env.hits(&bad), 2);
    assert_eq!(env.hits(&published.files["a.bin"].2[3].to_string()), 1);
    assert_pulled(&env, &published).await;
}

#[tokio::test]
async fn file_failing_whole_file_check_is_not_renamed_nor_registered() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    let mut opts = fast_opts();
    opts.concurrency = 1;
    env.faults.lock().unwrap().fail_chunks_after = Some(5);
    env.pull(&published.dir_id, opts.clone()).await.unwrap_err();
    let done = progress_records(&env.target, "a.bin");
    assert!(done.contains(&0), "{done:?}");

    // a recorded chunk goes bad on disk
    let part = env.target.join("a.bin.part");
    let mut bytes = std::fs::read(&part).unwrap();
    bytes[10] ^= 0xff;
    std::fs::write(&part, bytes).unwrap();

    env.reset_faults();
    let err = env.pull(&published.dir_id, opts.clone()).await.unwrap_err();
    assert!(matches!(err, NdnError::VerifyError(_)), "{err}");
    assert!(!env.target.join("a.bin").exists());
    assert!(part.exists());
    let (file_id, _, chunks) = &published.files["a.bin"];
    assert!(env.local.get_object(file_id).await.is_err());
    assert!(env.local.get_object(&published.dir_id).await.is_err());
    let (state, _) = env.local.query_chunk_state(&chunks[1]).await.unwrap();
    assert_eq!(state, ChunkStoreState::NotExist);
    assert!(!progress_records(&env.target, "a.bin").contains(&0));

    env.reset_faults();
    env.pull(&published.dir_id, opts).await.unwrap();
    assert_eq!(env.hits(&chunks[0].to_string()), 1);
    for chunk in chunks.iter().skip(1) {
        assert_eq!(env.hits(&chunk.to_string()), 0);
    }
    assert_pulled(&env, &published).await;
}

#[tokio::test]
async fn cancel_stops_the_pull_within_a_second() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    env.faults.lock().unwrap().delay = Some(Duration::from_millis(100));
    let cancel = Arc::new(AtomicBool::new(false));
    let cancelled_at: Arc<Mutex<Option<Instant>>> = Arc::default();
    let (flag, at) = (cancel.clone(), cancelled_at.clone());
    let mut opts = fast_opts();
    opts.cancel = Some(cancel.clone());
    opts.progress = Some(Arc::new(move |p: DirPullProgress| {
        if p.done_chunks >= 1 && !flag.swap(true, Ordering::Relaxed) {
            *at.lock().unwrap() = Some(Instant::now());
        }
    }));

    let err = env.pull(&published.dir_id, opts).await.unwrap_err();
    assert!(matches!(&err, NdnError::InvalidState(msg) if msg.contains("cancel")), "{err}");
    let cancelled_at = cancelled_at.lock().unwrap().expect("cancelled during the pull");
    assert!(cancelled_at.elapsed() < Duration::from_secs(1));
    assert!(!env.target.join("a.bin").exists());
    assert!(env.local.get_object(&published.dir_id).await.is_err());
}

#[tokio::test]
async fn complete_files_already_in_place_are_reused() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    let first = env.pull(&published.dir_id, fast_opts()).await.unwrap();

    // one file is damaged, the rest are intact; a fresh store has nothing
    let damaged = env.target.join("sub/b.bin");
    let mut bytes = std::fs::read(&damaged).unwrap();
    bytes[0] ^= 1;
    std::fs::write(&damaged, bytes).unwrap();
    env.reset_faults();
    let fresh = create_test_store_mgr(&env._tmp.path().join("fresh-client")).await;
    let result = env
        .client
        .pull_dir_resumable(BASE, &published.dir_id, &env.target, &fresh, fast_opts())
        .await
        .unwrap();

    assert_eq!(result.reused_bytes, first.total_bytes - 500);
    for (path, (_, _, chunks)) in published.files.iter() {
        let expected = if path == "sub/b.bin" { 1 } else { 0 };
        for chunk in chunks {
            assert_eq!(env.hits(&chunk.to_string()), expected, "{path}");
        }
    }
    assert_eq!(std::fs::read(&damaged).unwrap(), published.files["sub/b.bin"].1);
    assert!(fresh.is_object_stored(&published.dir_id, None).await.unwrap());
}

#[tokio::test]
async fn release_removes_files_links_objects_and_pin() {
    let env = Env::new().await;
    let published = publish(&env.remote, &sample_files()).await;
    env.pull(&published.dir_id, fast_opts()).await.unwrap();

    release_pulled_dir(&env.local, &published.dir_id, &env.target, OWNER).await.unwrap();

    assert!(!env.target.exists());
    assert!(env.local.get_object(&published.dir_id).await.is_err());
    for (file_id, _, chunks) in published.files.values() {
        assert!(env.local.get_object(file_id).await.is_err());
        for chunk in chunks {
            let (state, _) = env.local.query_chunk_state(chunk).await.unwrap();
            assert_eq!(state, ChunkStoreState::NotExist);
        }
    }
    assert!(env.local.list_pins_by_owner(OWNER, None, 10).await.unwrap().is_empty());
    // releasing again is harmless
    release_pulled_dir(&env.local, &published.dir_id, &env.target, OWNER).await.unwrap();
}

#[tokio::test]
async fn child_names_that_leave_the_target_are_refused() {
    let env = Env::new().await;
    let (file_id, _) = put_file(&env.remote, "x", b"escape").await;
    let mut dir = DirObject::new(Some("model".to_string()));
    dir.file_count = 1;
    dir.file_size = 6;
    dir.total_size = 6;
    dir.object_map.insert("..".to_string(), SimpleMapItem::ObjId(file_id));
    let (dir_id, dir_str) = dir.gen_obj_id().unwrap();
    env.remote.put_object(&dir_id, &dir_str).await.unwrap();

    let err = env.pull(&dir_id, fast_opts()).await.unwrap_err();
    assert!(matches!(err, NdnError::InvalidData(_)), "{err}");
    assert!(!env.target.exists());
}

// =====================================================================
// pull_to_local_file*
// =====================================================================

#[tokio::test]
async fn pull_to_local_file_writes_a_single_chunk_file() {
    let env = Env::new().await;
    let root = env.server.config().semantic_root.clone();
    let bytes = deterministic_bytes(5000);
    tokio::fs::write(root.join("readme.bin"), &bytes).await.unwrap();
    env.server.scan_and_objectify().await.unwrap();

    let out = env.target.join("readme.bin");
    // outside `/ndn/`: the server answers the R-Link with the chunk and the FileObject as its parent
    let result = env.client.get("http://local.test/readme.bin").pull_to_local_file(&out).await.unwrap();
    assert_eq!(result.total_size, bytes.len() as u64);
    assert_eq!(std::fs::read(&out).unwrap(), bytes);
}

#[tokio::test]
async fn pull_to_local_file_with_named_store_links_every_chunk() {
    let env = Env::new().await;
    let bytes = deterministic_bytes(4 * SMALL_CHUNK + 10);
    let (file_id, chunks) = put_file(&env.remote, "model.bin", &bytes).await;

    let out = env.target.join("model.bin");
    let result = env
        .client
        .get(format!("{BASE}/{}", file_id.to_string()))
        .pull_to_local_file_with_named_store(&out, &env.local)
        .await
        .unwrap();
    assert_eq!(result.obj_id, Some(file_id.clone()));
    assert_eq!(result.chunk_count, chunks.len());
    assert_eq!(std::fs::read(&out).unwrap(), bytes);
    env.local.get_object(&file_id).await.unwrap();
    let mut offset = 0usize;
    for chunk in chunks.iter() {
        let data = env.local.get_chunk_data(chunk).await.unwrap();
        assert_eq!(data, bytes[offset..offset + data.len()]);
        offset += data.len();
    }
}

#[tokio::test]
async fn pull_to_local_file_rejects_a_chunk_with_wrong_bytes() {
    let env = Env::new().await;
    let bytes = deterministic_bytes(3 * SMALL_CHUNK);
    let (file_id, chunks) = put_file(&env.remote, "model.bin", &bytes).await;
    env.faults.lock().unwrap().corrupt.insert(chunks[1].to_string(), 1);

    let err = env
        .client
        .get(format!("{BASE}/{}", file_id.to_string()))
        .pull_to_local_file_with_named_store(env.target.join("model.bin"), &env.local)
        .await
        .unwrap_err();
    assert!(matches!(err, NdnError::VerifyError(_)), "{err}");
    let (state, _) = env.local.query_chunk_state(&chunks[0]).await.unwrap();
    assert_eq!(state, ChunkStoreState::NotExist);
}
