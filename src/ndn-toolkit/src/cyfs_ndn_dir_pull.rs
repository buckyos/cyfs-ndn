//! Resumable pull of a `cydir` into a local directory.
//!
//! Every chunk is one request: read whole, verified against its id, written at its offset in
//! `<name>.part`, synced, then recorded in `<name>.part.progress`. A pull that stops for any
//! reason (error, cancel, killed process) continues from the recorded chunks. Only when every
//! file is complete and verified are the files registered in the named store as Local Links,
//! the objects of the closure stored and the `cydir` pinned.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use log::{info, warn};
use named_store::{ChunkLocalInfo, NamedDataMgr, PinScope};
use ndn_lib::{
    calculate_qcid_from_file_with_metadata, try_build_named_object_by_json, ChunkHasher, ChunkId,
    ChunkList, NdnError, NdnResult, ObjId, OBJ_TYPE_CHUNK_LIST, OBJ_TYPE_DIR, OBJ_TYPE_FILE,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use crate::cyfs_ndn_client::{verify_chunk_bytes, CyfsNdnClient};

const PART_SUFFIX: &str = ".part";
const PROGRESS_SUFFIX: &str = ".part.progress";
const PROGRESS_VERSION: &str = "cydir-pull-progress v1";
const READ_PIECE: usize = 256 * 1024;
const VERIFY_PIECE: usize = 4 * 1024 * 1024;
const CANCEL_POLL: Duration = Duration::from_millis(250);
const PROGRESS_INTERVAL: Duration = Duration::from_secs(1);
/// The same bounds a PIKG `dir` sub package has.
const MAX_DIR_DEPTH: usize = 64;
const MAX_DIR_ENTRIES: usize = 100_000;

pub type DirPullProgressCallback = Arc<dyn Fn(DirPullProgress) + Send + Sync>;

#[derive(Clone)]
pub struct DirPullOptions {
    /// Chunks fetched at the same time.
    pub concurrency: usize,
    /// One request (an object or a chunk), connect to end of body.
    pub chunk_timeout: Duration,
    /// Backoff after a failed request, doubling up to `retry_max`.
    pub retry_initial: Duration,
    pub retry_max: Duration,
    /// Attempts per chunk (and per object); then the pull fails, resumable later.
    pub max_attempts_per_chunk: u32,
    /// Pin the `cydir` (`PinScope::Recursive`) under this owner at the end.
    pub pin_owner: Option<String>,
    /// Checked at least once a second; a cancelled pull returns `NdnError::InvalidState`.
    pub cancel: Option<Arc<AtomicBool>>,
    pub progress: Option<DirPullProgressCallback>,
}

impl Default for DirPullOptions {
    fn default() -> Self {
        Self {
            concurrency: 4,
            chunk_timeout: Duration::from_secs(1800),
            retry_initial: Duration::from_secs(30),
            retry_max: Duration::from_secs(30 * 60),
            max_attempts_per_chunk: 8,
            pin_owner: None,
            cancel: None,
            progress: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DirPullProgress {
    pub total_bytes: u64,
    /// Verified bytes on disk plus the bytes of chunks being received.
    pub done_bytes: u64,
    pub total_chunks: u64,
    pub done_chunks: u64,
    /// The file being fetched (`/`-separated path under the target directory).
    pub file: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PulledFile {
    /// `/`-separated path under the target directory, the names the `cydir` gives.
    pub name: String,
    pub path: PathBuf,
    pub file_id: ObjId,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirPullResult {
    pub dir_id: ObjId,
    pub files: Vec<PulledFile>,
    pub total_bytes: u64,
    /// Bytes of files that were already complete in the target directory.
    pub reused_bytes: u64,
}

impl CyfsNdnClient {
    /// Pull the `cydir` `dir_id` into `target_dir`.
    ///
    /// `base_url`: GET `<base_url>/<obj id>?resp=raw` returns an object, GET
    /// `<base_url>/<chunk id>` a chunk. Requests carry no session token.
    /// Writes the cydir's files (flat or nested, upstream names) under `target_dir`;
    /// `<name>.part` + a progress file while running; at the end registers Local Links,
    /// stores cydir/cyfile/clist objects, pins.
    ///
    /// The future is not `Send`: run it on a single-thread `LocalSet`.
    pub async fn pull_dir_resumable(
        &self,
        base_url: &str,
        dir_id: &ObjId,
        target_dir: &Path,
        store: &NamedDataMgr,
        opts: DirPullOptions,
    ) -> NdnResult<DirPullResult> {
        if dir_id.obj_type != OBJ_TYPE_DIR {
            return Err(NdnError::InvalidParam(format!("{} is not a cydir", dir_id.to_string())));
        }
        let cancel = opts.cancel.clone();
        let pull = DirPull {
            client: self.without_credentials(),
            base_url: base_url.trim_end_matches('/').to_string(),
            opts: &opts,
            inflight: Rc::new(Cell::new(0)),
        };
        tokio::select! {
            biased;
            _ = wait_cancelled(cancel) => Err(NdnError::InvalidState("pull cancelled".to_string())),
            result = pull.run(dir_id, target_dir, store) => result,
        }
    }
}

/// Undo a pull: unpin, remove the chunk Local Links and stored objects of the closure,
/// delete `target_dir`. Objects already missing from the store are skipped.
pub async fn release_pulled_dir(
    store: &NamedDataMgr,
    dir_id: &ObjId,
    target_dir: &Path,
    pin_owner: &str,
) -> NdnResult<()> {
    store.unpin(dir_id, pin_owner).await?;

    let mut objects: Vec<ObjId> = Vec::new();
    let mut chunks: Vec<ChunkId> = Vec::new();
    let mut seen: HashSet<ObjId> = HashSet::new();
    let mut stack = vec![dir_id.clone()];
    while let Some(id) = stack.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let value = match stored_object(store, &id).await? {
            Some(value) => value,
            None => continue,
        };
        if id.obj_type == OBJ_TYPE_DIR {
            stack.extend(dir_children(&id, &value)?.into_iter().map(|(_, child)| child));
        } else if id.obj_type == OBJ_TYPE_FILE {
            let (_, content) = file_size_and_content(&id, &value)?;
            if let Some(content) = content {
                if content.is_chunk() {
                    chunks.push(ChunkId::from_obj_id(&content));
                } else if content.obj_type == OBJ_TYPE_CHUNK_LIST && seen.insert(content.clone()) {
                    if let Some(list) = stored_object(store, &content).await? {
                        chunks.extend(ChunkList::from_json_value(list)?.body);
                    }
                    objects.push(content);
                }
            }
        }
        objects.push(id);
    }
    for chunk in chunks.iter() {
        store.remove_chunk(chunk).await?;
    }
    for id in objects.iter() {
        store.remove_object(id).await?;
    }
    match tokio::fs::remove_dir_all(target_dir).await {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}

async fn stored_object(store: &NamedDataMgr, id: &ObjId) -> NdnResult<Option<Value>> {
    match store.get_object(id).await {
        Ok(text) => serde_json::from_str(&text)
            .map(Some)
            .map_err(|e| NdnError::DecodeError(format!("stored object {} is not JSON: {}", id.to_string(), e))),
        Err(NdnError::NotFound(_)) => Ok(None),
        Err(err) => Err(err),
    }
}

async fn wait_cancelled(cancel: Option<Arc<AtomicBool>>) {
    let Some(flag) = cancel else {
        return std::future::pending().await;
    };
    while !flag.load(Ordering::Relaxed) {
        tokio::time::sleep(CANCEL_POLL).await;
    }
}

// =====================================================================
// The closure
// =====================================================================

struct PlannedFile {
    name: String,
    file_id: ObjId,
    size: u64,
    chunks: Vec<ChunkId>,
}

struct PullPlan {
    files: Vec<PlannedFile>,
    /// Canonical text of every object of the closure, children before parents.
    objects: Vec<(ObjId, String)>,
    total_bytes: u64,
    total_chunks: u64,
}

fn validate_child_name(dir_id: &ObjId, name: &str) -> NdnResult<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\', '\0']) {
        return Err(NdnError::InvalidData(format!(
            "dir {} has a child name that is not a plain name: {name:?}",
            dir_id.to_string()
        )));
    }
    Ok(())
}

/// A DirObject's children, each referenced by its object id.
fn dir_children(dir_id: &ObjId, value: &Value) -> NdnResult<Vec<(String, ObjId)>> {
    let object = value
        .as_object()
        .ok_or_else(|| NdnError::InvalidData(format!("dir {} is not a JSON object", dir_id.to_string())))?;
    let Some(body) = object.get("body") else {
        return Ok(Vec::new());
    };
    let body = body
        .as_object()
        .ok_or_else(|| NdnError::InvalidData(format!("dir {} body is not a map", dir_id.to_string())))?;
    let mut children = Vec::with_capacity(body.len());
    for (name, child) in body {
        validate_child_name(dir_id, name)?;
        let child = child
            .as_str()
            .and_then(|text| ObjId::new(text).ok().filter(|id| id.to_string() == text))
            .filter(|id| id.obj_type == OBJ_TYPE_DIR || id.obj_type == OBJ_TYPE_FILE)
            .ok_or_else(|| {
                NdnError::Unsupported(format!(
                    "dir {} child {name:?} is not a cyfile or cydir id",
                    dir_id.to_string()
                ))
            })?;
        children.push((name.clone(), child));
    }
    Ok(children)
}

/// A FileObject's size and content id (none for an empty file).
fn file_size_and_content(file_id: &ObjId, value: &Value) -> NdnResult<(u64, Option<ObjId>)> {
    let invalid = |what: &str| NdnError::InvalidData(format!("file {} {what}", file_id.to_string()));
    let size = match value.get("size") {
        None => 0,
        Some(size) => size.as_u64().ok_or_else(|| invalid("has an invalid size"))?,
    };
    let content = match value.get("content") {
        None => None,
        Some(content) => {
            let text = content.as_str().ok_or_else(|| invalid("has an invalid content"))?;
            if text.is_empty() {
                None
            } else {
                Some(ObjId::new(text)?)
            }
        }
    };
    if content.is_none() && size != 0 {
        return Err(invalid("has a size but no content"));
    }
    Ok((size, content))
}

fn canonical_text(id: &ObjId, value: &Value) -> NdnResult<String> {
    if id.obj_type == OBJ_TYPE_CHUNK_LIST {
        Ok(ChunkList::from_json_value(value.clone())?.gen_obj_id().1)
    } else {
        Ok(try_build_named_object_by_json(&id.obj_type, value)?.1)
    }
}

fn chunk_length(chunk: &ChunkId) -> NdnResult<u64> {
    chunk
        .get_length()
        .filter(|_| chunk.chunk_type.is_mix())
        .ok_or_else(|| NdnError::Unsupported(format!("chunk {} does not carry its length", chunk.to_string())))
}

fn local_path(target_dir: &Path, name: &str) -> PathBuf {
    name.split('/').fold(target_dir.to_path_buf(), |path, part| path.join(part))
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut text = path.as_os_str().to_os_string();
    text.push(suffix);
    PathBuf::from(text)
}

async fn remove_if_exists(path: &Path) -> NdnResult<()> {
    match tokio::fs::remove_file(path).await {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}

// =====================================================================
// Pull
// =====================================================================

struct DirPull<'a> {
    client: CyfsNdnClient,
    base_url: String,
    opts: &'a DirPullOptions,
    /// Bytes received of the chunks being fetched.
    inflight: Rc<Cell<u64>>,
}

struct Tracker {
    callback: Option<DirPullProgressCallback>,
    total_bytes: u64,
    total_chunks: u64,
    done_bytes: u64,
    done_chunks: u64,
    inflight: Rc<Cell<u64>>,
}

impl Tracker {
    fn add(&mut self, bytes: u64, chunks: u64) {
        self.done_bytes += bytes;
        self.done_chunks += chunks;
    }

    fn report(&self, file: Option<&str>) {
        if let Some(callback) = self.callback.as_ref() {
            callback(DirPullProgress {
                total_bytes: self.total_bytes,
                done_bytes: (self.done_bytes + self.inflight.get()).min(self.total_bytes),
                total_chunks: self.total_chunks,
                done_chunks: self.done_chunks,
                file: file.map(str::to_string),
            });
        }
    }
}

/// Counts the bytes of one chunk being received into the pull's in-flight total.
struct InflightBytes {
    mine: Rc<Cell<u64>>,
    total: Rc<Cell<u64>>,
}

impl InflightBytes {
    fn add(&self, bytes: u64) {
        self.mine.set(self.mine.get() + bytes);
        self.total.set(self.total.get() + bytes);
    }

    fn reset(&self) {
        self.total.set(self.total.get() - self.mine.replace(0));
    }
}

impl Drop for InflightBytes {
    fn drop(&mut self) {
        self.reset();
    }
}

impl DirPull<'_> {
    fn url(&self, id: &ObjId) -> String {
        format!("{}/{}", self.base_url, id.to_string())
    }

    async fn retry<T, F, Fut>(&self, what: &str, mut attempt: F) -> NdnResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = NdnResult<T>>,
    {
        let max_attempts = self.opts.max_attempts_per_chunk.max(1);
        let mut delay = self.opts.retry_initial;
        let mut tried = 1u32;
        loop {
            let result = match tokio::time::timeout(self.opts.chunk_timeout, attempt()).await {
                Ok(result) => result,
                Err(_) => Err(NdnError::RemoteError(format!(
                    "{what} timed out after {}s",
                    self.opts.chunk_timeout.as_secs()
                ))),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(err) if tried >= max_attempts => return Err(err),
                Err(err) => warn!("pull {what}: attempt {tried} failed: {err}; retrying in {}s", delay.as_secs()),
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2).min(self.opts.retry_max);
            tried += 1;
        }
    }

    /// An object by id, verified against it; with its canonical text.
    async fn fetch_object(&self, id: &ObjId) -> NdnResult<(Value, String)> {
        let this = self;
        let value = self
            .retry(&id.to_string(), move || async move {
                let (_, value) = this
                    .client
                    .get(this.url(id))
                    .raw()
                    .obj_id(id.clone())
                    .timeout(this.opts.chunk_timeout)
                    .send()
                    .await?
                    .object()
                    .await?;
                Ok(value)
            })
            .await?;
        let text = canonical_text(id, &value)?;
        Ok((value, text))
    }

    async fn fetch_chunk_once(&self, chunk: &ChunkId, counter: &InflightBytes) -> NdnResult<Vec<u8>> {
        let length = chunk_length(chunk)?;
        let mut reader = self
            .client
            .get(self.url(&chunk.to_obj_id()))
            .obj_id(chunk.to_obj_id())
            .timeout(self.opts.chunk_timeout)
            .send()
            .await?
            .reader();
        let mut bytes = Vec::with_capacity(length as usize);
        let mut piece = vec![0u8; READ_PIECE];
        loop {
            let read = reader.read(&mut piece).await?;
            if read == 0 {
                break;
            }
            if bytes.len() as u64 + read as u64 > length {
                return Err(NdnError::VerifyError(format!(
                    "chunk {} is longer than {length} bytes",
                    chunk.to_string()
                )));
            }
            bytes.extend_from_slice(&piece[..read]);
            counter.add(read as u64);
        }
        verify_chunk_bytes(chunk, &bytes)?;
        Ok(bytes)
    }

    /// Fetch, verify and write one chunk at its offset of `part`, synced.
    async fn pull_chunk(&self, part: &Path, offset: u64, chunk: &ChunkId) -> NdnResult<()> {
        let counter = InflightBytes {
            mine: Rc::new(Cell::new(0)),
            total: self.inflight.clone(),
        };
        let (this, counter_ref) = (self, &counter);
        let bytes = self
            .retry(&chunk.to_string(), move || {
                counter_ref.reset();
                this.fetch_chunk_once(chunk, counter_ref)
            })
            .await?;
        let mut file = tokio::fs::OpenOptions::new().write(true).open(part).await?;
        file.seek(SeekFrom::Start(offset)).await?;
        file.write_all(&bytes).await?;
        file.flush().await?;
        file.sync_data().await?;
        Ok(())
    }

    async fn plan(&self, root: &ObjId) -> NdnResult<PullPlan> {
        let mut files = Vec::new();
        let mut objects = Vec::new();
        let mut dirs = Vec::new();
        let mut dir_cache: HashMap<ObjId, Vec<(String, ObjId)>> = HashMap::new();
        let mut file_cache: HashMap<ObjId, (u64, Vec<ChunkId>)> = HashMap::new();
        let mut entries = 0usize;
        let mut stack = vec![(root.clone(), String::new(), 0usize)];
        while let Some((dir_id, prefix, depth)) = stack.pop() {
            if depth > MAX_DIR_DEPTH {
                return Err(NdnError::InvalidData(format!("cydir is nested deeper than {MAX_DIR_DEPTH}")));
            }
            let children = match dir_cache.get(&dir_id) {
                Some(children) => children.clone(),
                None => {
                    let (value, text) = self.fetch_object(&dir_id).await?;
                    let children = dir_children(&dir_id, &value)?;
                    dir_cache.insert(dir_id.clone(), children.clone());
                    dirs.push((dir_id.clone(), text));
                    children
                }
            };
            for (name, child) in children {
                entries += 1;
                if entries > MAX_DIR_ENTRIES {
                    return Err(NdnError::InvalidData(format!("cydir has more than {MAX_DIR_ENTRIES} entries")));
                }
                let path = if prefix.is_empty() { name } else { format!("{prefix}/{name}") };
                if child.obj_type == OBJ_TYPE_DIR {
                    stack.push((child, path, depth + 1));
                    continue;
                }
                let (size, chunks) = match file_cache.get(&child) {
                    Some(known) => known.clone(),
                    None => {
                        let known = self.plan_file(&child, &mut objects).await?;
                        file_cache.insert(child.clone(), known.clone());
                        known
                    }
                };
                files.push(PlannedFile { name: path, file_id: child, size, chunks });
            }
        }
        dirs.reverse();
        objects.extend(dirs);
        files.sort_by(|a, b| a.name.cmp(&b.name));

        let names: HashSet<&str> = files.iter().map(|file| file.name.as_str()).collect();
        for file in files.iter() {
            for suffix in [PART_SUFFIX, PROGRESS_SUFFIX] {
                if names.contains(format!("{}{suffix}", file.name).as_str()) {
                    return Err(NdnError::Unsupported(format!(
                        "cydir has both {} and {}{suffix}",
                        file.name, file.name
                    )));
                }
            }
        }
        let total_bytes = files.iter().map(|file| file.size).sum();
        let total_chunks = files.iter().map(|file| file.chunks.len() as u64).sum();
        Ok(PullPlan { files, objects, total_bytes, total_chunks })
    }

    async fn plan_file(&self, file_id: &ObjId, objects: &mut Vec<(ObjId, String)>) -> NdnResult<(u64, Vec<ChunkId>)> {
        let (value, text) = self.fetch_object(file_id).await?;
        let (size, content) = file_size_and_content(file_id, &value)?;
        let chunks = match content {
            None => Vec::new(),
            Some(content) if content.is_chunk() => vec![ChunkId::from_obj_id(&content)],
            Some(content) if content.obj_type == OBJ_TYPE_CHUNK_LIST => {
                let (list, list_text) = self.fetch_object(&content).await?;
                objects.push((content, list_text));
                ChunkList::from_json_value(list)?.body
            }
            Some(content) => {
                return Err(NdnError::Unsupported(format!(
                    "file {} content {} is not a chunk or chunk list",
                    file_id.to_string(),
                    content.to_string()
                )))
            }
        };
        let mut sum = 0u64;
        for chunk in chunks.iter() {
            sum = sum.saturating_add(chunk_length(chunk)?);
        }
        if sum != size {
            return Err(NdnError::VerifyError(format!(
                "file {} says {size} bytes, its chunks hold {sum}",
                file_id.to_string()
            )));
        }
        objects.push((file_id.clone(), text));
        Ok((size, chunks))
    }

    async fn run(&self, dir_id: &ObjId, target_dir: &Path, store: &NamedDataMgr) -> NdnResult<DirPullResult> {
        let target_dir = std::path::absolute(target_dir)?;
        let plan = self.plan(dir_id).await?;
        info!(
            "pull {}: {} files, {} bytes into {}",
            dir_id.to_string(),
            plan.files.len(),
            plan.total_bytes,
            target_dir.display()
        );
        tokio::fs::create_dir_all(&target_dir).await?;
        let mut tracker = Tracker {
            callback: self.opts.progress.clone(),
            total_bytes: plan.total_bytes,
            total_chunks: plan.total_chunks,
            done_bytes: 0,
            done_chunks: 0,
            inflight: self.inflight.clone(),
        };
        tracker.report(None);

        let mut files = Vec::with_capacity(plan.files.len());
        let mut reused_bytes = 0u64;
        for file in plan.files.iter() {
            let path = local_path(&target_dir, &file.name);
            if self.place_file(file, &path, &mut tracker).await? {
                reused_bytes += file.size;
            }
            files.push(PulledFile {
                name: file.name.clone(),
                path,
                file_id: file.file_id.clone(),
                size: file.size,
            });
        }

        // Objects first: a crash before the links leaves objects a release can still walk.
        for (id, text) in plan.objects.iter() {
            store.put_object(id, text).await?;
        }
        for (file, pulled) in plan.files.iter().zip(files.iter()) {
            register_local_links(store, &pulled.path, &file.chunks).await?;
        }
        if !store.is_object_stored(dir_id, None).await? {
            return Err(NdnError::InvalidState(format!(
                "{} is not complete in the named store after the pull",
                dir_id.to_string()
            )));
        }
        if let Some(owner) = self.opts.pin_owner.as_deref() {
            store.pin(dir_id, owner, PinScope::Recursive, None).await?;
        }
        tracker.report(None);
        info!("pull {}: done, {} bytes reused", dir_id.to_string(), reused_bytes);
        Ok(DirPullResult {
            dir_id: dir_id.clone(),
            files,
            total_bytes: plan.total_bytes,
            reused_bytes,
        })
    }

    /// Put one file in place; `true` when it was already complete there.
    async fn place_file(&self, file: &PlannedFile, path: &Path, tracker: &mut Tracker) -> NdnResult<bool> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let part = with_suffix(path, PART_SUFFIX);
        let progress = with_suffix(path, PROGRESS_SUFFIX);
        let chunk_count = file.chunks.len() as u64;

        if let Ok(meta) = tokio::fs::metadata(path).await {
            if meta.is_dir() {
                return Err(NdnError::AlreadyExists(format!("{} is a directory", path.display())));
            }
            if meta.len() == file.size && bad_chunks(path, file).await?.is_empty() {
                remove_if_exists(&part).await?;
                remove_if_exists(&progress).await?;
                tracker.add(file.size, chunk_count);
                tracker.report(Some(&file.name));
                return Ok(true);
            }
            tokio::fs::remove_file(path).await?;
        }

        if file.size == 0 {
            tokio::fs::File::create(path).await?.sync_all().await?;
            return Ok(false);
        }

        let mut done = match load_progress(&part, &progress, file).await {
            Some(done) => done,
            None => {
                start_over(&part, &progress, file).await?;
                vec![false; file.chunks.len()]
            }
        };
        for (index, chunk) in file.chunks.iter().enumerate() {
            if done[index] {
                tracker.add(chunk_length(chunk)?, 1);
            }
        }
        tracker.report(Some(&file.name));

        self.pull_file_chunks(file, &part, &progress, &mut done, tracker).await?;

        let bad = bad_chunks(&part, file).await?;
        if !bad.is_empty() {
            for index in bad.iter() {
                done[*index] = false;
            }
            write_progress(&progress, file, &done).await?;
            return Err(NdnError::VerifyError(format!(
                "{} failed its whole-file check: {} of {} chunks will be fetched again",
                file.name,
                bad.len(),
                chunk_count
            )));
        }
        tokio::fs::rename(&part, path).await?;
        remove_if_exists(&progress).await?;
        Ok(false)
    }

    async fn pull_file_chunks(
        &self,
        file: &PlannedFile,
        part: &Path,
        progress: &Path,
        done: &mut [bool],
        tracker: &mut Tracker,
    ) -> NdnResult<()> {
        let mut offsets = Vec::with_capacity(file.chunks.len());
        let mut offset = 0u64;
        for chunk in file.chunks.iter() {
            offsets.push(offset);
            offset += chunk_length(chunk)?;
        }
        let mut queue = (0..file.chunks.len()).filter(|index| !done[*index]).collect::<Vec<_>>().into_iter();
        let mut running = FuturesUnordered::new();
        let mut log = tokio::fs::OpenOptions::new().append(true).open(progress).await?;
        let mut ticker = tokio::time::interval(PROGRESS_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            while running.len() < self.opts.concurrency.max(1) {
                let Some(index) = queue.next() else { break };
                running.push(
                    self.pull_chunk(part, offsets[index], &file.chunks[index])
                        .map(move |result| (index, result)),
                );
            }
            if running.is_empty() {
                return Ok(());
            }
            tokio::select! {
                Some((index, result)) = running.next() => {
                    result?;
                    log.write_all(format!("{index}\n").as_bytes()).await?;
                    log.flush().await?;
                    log.sync_data().await?;
                    done[index] = true;
                    tracker.add(chunk_length(&file.chunks[index])?, 1);
                    tracker.report(Some(&file.name));
                }
                _ = ticker.tick() => tracker.report(Some(&file.name)),
            }
        }
    }
}

fn progress_header(file: &PlannedFile) -> String {
    format!("{PROGRESS_VERSION} {} {}\n", file.file_id.to_string(), file.size)
}

/// The chunks recorded done, when `part` and `progress` belong to this file.
async fn load_progress(part: &Path, progress: &Path, file: &PlannedFile) -> Option<Vec<bool>> {
    let text = tokio::fs::read_to_string(progress).await.ok()?;
    let records = text.strip_prefix(progress_header(file).as_str())?;
    let part_len = tokio::fs::metadata(part).await.ok()?.len();
    if part_len != file.size {
        return None;
    }
    let mut done = vec![false; file.chunks.len()];
    // A line cut short by a crash has no newline: ignored.
    for line in records.split_inclusive('\n') {
        if let Some(index) = line.strip_suffix('\n').and_then(|line| line.parse::<usize>().ok()) {
            if index < done.len() {
                done[index] = true;
            }
        }
    }
    Some(done)
}

async fn start_over(part: &Path, progress: &Path, file: &PlannedFile) -> NdnResult<()> {
    // The progress record goes first, so no crash leaves one that vouches for a fresh part.
    remove_if_exists(progress).await?;
    let part_file = tokio::fs::File::create(part).await?;
    part_file.set_len(file.size).await?;
    part_file.sync_all().await?;
    write_progress(progress, file, &vec![false; file.chunks.len()]).await
}

async fn write_progress(progress: &Path, file: &PlannedFile, done: &[bool]) -> NdnResult<()> {
    let mut text = progress_header(file);
    for (index, _) in done.iter().enumerate().filter(|(_, done)| **done) {
        text.push_str(&format!("{index}\n"));
    }
    let mut out = tokio::fs::File::create(progress).await?;
    out.write_all(text.as_bytes()).await?;
    out.flush().await?;
    out.sync_all().await?;
    Ok(())
}

/// The chunks of `file` whose bytes in `path` do not match their ids (all of them when the
/// size is wrong).
async fn bad_chunks(path: &Path, file: &PlannedFile) -> NdnResult<Vec<usize>> {
    let mut reader = tokio::fs::File::open(path).await?;
    if reader.metadata().await?.len() != file.size {
        return Ok((0..file.chunks.len()).collect());
    }
    let mut piece = vec![0u8; VERIFY_PIECE];
    let mut bad = Vec::new();
    for (index, chunk) in file.chunks.iter().enumerate() {
        let mut hasher = ChunkHasher::new_with_hash_method(chunk.chunk_type.to_hash_method()?)?;
        let mut left = chunk_length(chunk)?;
        while left > 0 {
            let want = left.min(piece.len() as u64) as usize;
            reader.read_exact(&mut piece[..want]).await?;
            hasher.update_from_bytes(&piece[..want]);
            left -= want as u64;
        }
        let actual = if chunk.chunk_type.is_mix() {
            hasher.finalize_mix_chunk_id()?
        } else {
            hasher.finalize_chunk_id()
        };
        if actual != *chunk {
            bad.push(index);
        }
    }
    Ok(bad)
}

/// Each chunk as a Local Link to its range of `path`; the quick hash is taken on the final file.
async fn register_local_links(store: &NamedDataMgr, path: &Path, chunks: &[ChunkId]) -> NdnResult<()> {
    if chunks.is_empty() {
        return Ok(());
    }
    let (qcid, metadata) = calculate_qcid_from_file_with_metadata(path).await?;
    let path_text = path.to_string_lossy().to_string();
    let mut offset = 0u64;
    for chunk in chunks {
        let length = chunk_length(chunk)?;
        let info = ChunkLocalInfo::new(path_text.clone(), qcid.to_string(), &metadata, Some(offset..offset + length));
        store.add_chunk_by_link_to_local_file(chunk, length, &info).await?;
        offset += length;
    }
    Ok(())
}
