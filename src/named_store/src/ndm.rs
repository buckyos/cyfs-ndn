/// NamedStoreMgr manages multiple versions of StoreLayout for seamless data migration
///
/// During layout changes (e.g., adding/removing stores), objects may still exist
/// in locations determined by older layouts. This manager maintains up to 3 versions:
/// - versions[0]: current layout (newest)
/// - versions[1]: previous layout  
/// - versions[2]: oldest layout being migrated from
///
/// When getting an object:
/// 1. Try current layout first
/// 2. If NotFound, try previous layouts
/// 3. Return the first successful result or final error
use crate::gc_host::{Buckets, Evicted};
use crate::gc_types::{
    CascadeStateP0, EdgeMsg, ExpandDebug, FsAnchor, GcReport, MaintenanceReport, PinInfo, PinScope,
};
use crate::{
    ChunkLocalInfo, ChunkStoreState, ChunkWriteOutcome, HttpBackendConfig, LayoutVersion,
    NamedDataStoreBackend, NamedLocalConfig, NamedStore, NamedStoreHttpBackend, ObjectState,
    SimpleChunkListReader, StoreLayout, StoreTarget, GC_GRACE_SECS,
};
use log::{info, warn};
use ndn_lib::{
    extract_objid_by_path, load_named_obj, load_named_object_from_obj_str, ChunkId, ChunkList,
    ChunkReader, DirObject, FileObject, NdnError, NdnResult, ObjId, SimpleMapItem,
};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct StoreLayoutConfigFile {
    epoch: u64,
    stores: Vec<StoreConfigEntry>,
    total_capacity: Option<u64>,
    total_used: Option<u64>,
}

impl Default for StoreLayoutConfigFile {
    fn default() -> Self {
        Self {
            epoch: 1,
            stores: Vec::new(),
            total_capacity: None,
            total_used: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
struct StoreConfigEntry {
    store_id: Option<String>,
    path: PathBuf,
    device_did: String,
    capacity: Option<u64>,
    used: Option<u64>,
    readonly: bool,
    enabled: bool,
    weight: u32,
}

impl Default for StoreConfigEntry {
    fn default() -> Self {
        Self {
            store_id: None,
            path: PathBuf::new(),
            device_did: String::new(),
            capacity: None,
            used: None,
            readonly: false,
            enabled: true,
            weight: 1,
        }
    }
}

fn read_json_config<T: serde::de::DeserializeOwned>(path: &Path) -> NdnResult<T> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| NdnError::IoError(format!("read {} failed: {}", path.display(), e)))?;
    serde_json::from_str::<T>(&content)
        .map_err(|e| NdnError::InvalidData(format!("parse {} failed: {}", path.display(), e)))
}

fn resolve_store_id(entry: &StoreConfigEntry, index: usize) -> String {
    if let Some(store_id) = entry.store_id.as_ref().filter(|v| !v.is_empty()) {
        return store_id.clone();
    }
    entry
        .path
        .file_name()
        .and_then(|v| v.to_str())
        .filter(|v| !v.is_empty())
        .map(|v| v.to_string())
        .unwrap_or_else(|| format!("store-{}", index + 1))
}

fn should_use_local_backend(
    entry: &StoreConfigEntry,
    http_backend_links: &HashMap<String, String>,
) -> bool {
    !http_backend_links.contains_key(&entry.device_did)
}

fn resolve_remote_store_base_url(
    entry: &StoreConfigEntry,
    http_backend_links: &HashMap<String, String>,
) -> NdnResult<String> {
    let base_url = http_backend_links.get(&entry.device_did).ok_or_else(|| {
        NdnError::InvalidParam(format!(
            "remote store {} missing http backend prefix for device_did '{}'",
            entry.store_id.clone().unwrap_or_default(),
            entry.device_did
        ))
    })?;

    let base_url = base_url.trim();
    if base_url.is_empty() {
        return Err(NdnError::InvalidParam(format!(
            "remote store {} has empty http backend prefix for device_did '{}'",
            entry.store_id.clone().unwrap_or_default(),
            entry.device_did
        )));
    }

    Ok(base_url.to_string())
}

const DEFAULT_RESOLVE_NEXT_OBJ_CACHE_MAX_ENTRIES: usize = 10000;
type ResolveNextObjCacheEntryId = u64;

#[derive(Clone, Hash, Eq, PartialEq)]
struct ResolveNextObjCacheKey {
    obj_id: ObjId,
    path: String,
}

#[derive(Clone)]
struct ResolveNextObjCacheValue {
    next_obj_id: ObjId,
    next_path: Option<String>,
    next_obj_str: Option<String>,
}

struct ResolveNextObjCacheEntry {
    value: ResolveNextObjCacheValue,
    entry_id: ResolveNextObjCacheEntryId,
}

struct ResolveNextObjCache {
    entries: HashMap<ResolveNextObjCacheKey, ResolveNextObjCacheEntry>,
    lru_order: BTreeMap<ResolveNextObjCacheEntryId, ResolveNextObjCacheKey>,
    next_entry_id: ResolveNextObjCacheEntryId,
    max_entries: usize,
}

impl ResolveNextObjCache {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            lru_order: BTreeMap::new(),
            next_entry_id: 0,
            max_entries,
        }
    }

    fn get(&mut self, obj_id: &ObjId, path: &str) -> Option<ResolveNextObjCacheValue> {
        let key = ResolveNextObjCacheKey {
            obj_id: obj_id.clone(),
            path: path.to_string(),
        };

        let entry = self.entries.get_mut(&key)?;
        self.lru_order.remove(&entry.entry_id);

        let new_entry_id = self.next_entry_id;
        self.next_entry_id = self.next_entry_id.wrapping_add(1);
        self.lru_order.insert(new_entry_id, key);
        entry.entry_id = new_entry_id;

        Some(entry.value.clone())
    }

    fn put(&mut self, obj_id: &ObjId, path: &str, value: ResolveNextObjCacheValue) {
        if self.max_entries == 0 {
            return;
        }

        let key = ResolveNextObjCacheKey {
            obj_id: obj_id.clone(),
            path: path.to_string(),
        };

        if let Some(old) = self.entries.remove(&key) {
            self.lru_order.remove(&old.entry_id);
        }

        let entry_id = self.next_entry_id;
        self.next_entry_id = self.next_entry_id.wrapping_add(1);
        self.lru_order.insert(entry_id, key.clone());
        self.entries
            .insert(key, ResolveNextObjCacheEntry { value, entry_id });

        while self.entries.len() > self.max_entries {
            let Some((oldest_entry_id, oldest_key)) = self
                .lru_order
                .iter()
                .next()
                .map(|(id, key)| (*id, key.clone()))
            else {
                break;
            };

            self.lru_order.remove(&oldest_entry_id);
            self.entries.remove(&oldest_key);
        }
    }
}

/// Bounds the delivery work of one maintenance round.
const MAX_EDGES_PER_ROUND: u64 = 100_000;

//Named Data Manager (NDM)
#[derive(Clone)]
pub struct NamedDataMgr {
    /// Store layouts ordered by epoch (newest first)
    /// Maximum 3 versions: [current, previous, oldest]
    versions: Arc<RwLock<Vec<LayoutVersion>>>,

    /// Store instances keyed by store_id
    stores: Arc<RwLock<HashMap<String, Arc<tokio::sync::Mutex<NamedStore>>>>>,

    /// Maximum number of layout versions to keep
    max_versions: usize,

    /// Cache for resolve_next_obj results by (obj_id, inner_path).
    resolve_next_obj_cache: Arc<Mutex<ResolveNextObjCache>>,

    /// Whether the references recorded in the current stores were checked, see
    /// `Buckets::repair_references`. Held during an eviction: one at a time.
    references_checked: Arc<Mutex<bool>>,

    /// Who paused eviction, see `pause_eviction`.
    eviction_paused_by: Arc<std::sync::Mutex<HashSet<String>>>,
}

/// Random access to the content of a stored file: its chunk or chunk list.
pub struct NamedContentByteSource<'a> {
    ndm: &'a NamedDataMgr,
    content: ObjId,
    size: u64,
}

impl<'a> NamedContentByteSource<'a> {
    pub fn new(ndm: &'a NamedDataMgr, content: ObjId, size: u64) -> Self {
        Self { ndm, content, size }
    }
}

#[async_trait::async_trait]
impl ndn_lib::MediaByteSource for NamedContentByteSource<'_> {
    fn size(&self) -> u64 {
        self.size
    }

    async fn read_at(&self, offset: u64, length: usize) -> std::io::Result<Vec<u8>> {
        let opened = if self.content.is_chunk() {
            let chunk_id = ChunkId::from_obj_id(&self.content);
            self.ndm.open_chunk_reader(&chunk_id, offset).await
        } else {
            self.ndm.open_chunklist_reader(&self.content, offset).await
        };
        let (mut reader, _) = opened.map_err(|e| std::io::Error::other(e.to_string()))?;
        let mut out = vec![0u8; length];
        tokio::io::AsyncReadExt::read_exact(&mut reader, &mut out).await?;
        Ok(out)
    }
}

impl NamedDataMgr {
    pub async fn get_store_mgr(
        store_config_path: &Path,
        http_backend_links: &HashMap<String, String>,
    ) -> NdnResult<Self> {
        let store_config: StoreLayoutConfigFile = read_json_config(store_config_path)?;
        if store_config.stores.len() < 1 {
            return Err(NdnError::InvalidParam(format!(
                "store config {} must include at least 1 stores",
                store_config_path.display()
            )));
        }

        let store_mgr = Self::new();
        let mut targets = Vec::with_capacity(store_config.stores.len());
        let mut total_capacity = 0u64;
        let mut total_used = 0u64;
        let mut store_id_set = HashSet::new();

        let config_dir = store_config_path.parent().unwrap_or_else(|| Path::new("."));

        for (index, entry) in store_config.stores.iter().enumerate() {
            if entry.path.as_os_str().is_empty() {
                return Err(NdnError::InvalidParam(format!(
                    "store config {} has empty path at index {}",
                    store_config_path.display(),
                    index
                )));
            }

            let store_path = if entry.path.is_absolute() {
                entry.path.clone()
            } else {
                config_dir.join(&entry.path)
            };

            std::fs::create_dir_all(&store_path).map_err(|e| {
                NdnError::IoError(format!(
                    "create store dir {} failed: {}",
                    store_path.display(),
                    e
                ))
            })?;

            let store_id = resolve_store_id(entry, index);
            let config = NamedLocalConfig {
                read_only: entry.readonly,
                ..Default::default()
            };
            let store = if should_use_local_backend(entry, http_backend_links) {
                NamedStore::from_config(Some(store_id.clone()), store_path, config).await?
            } else {
                let base_url = resolve_remote_store_base_url(entry, http_backend_links)?;
                let backend = Arc::new(NamedStoreHttpBackend::new(HttpBackendConfig {
                    base_url: base_url.clone(),
                })) as Arc<dyn NamedDataStoreBackend>;

                info!(
                    "store {} mapped to remote backend: device_did={}, base_url={}",
                    store_id, entry.device_did, base_url
                );

                NamedStore::from_config_with_backend(
                    Some(store_id.clone()),
                    store_path,
                    config,
                    backend,
                )
                .await?
            };

            let actual_store_id = store.store_id().to_string();
            if actual_store_id != store_id {
                warn!(
                    "store id mismatch, configured={}, actual={}, using actual",
                    store_id, actual_store_id
                );
            }
            if !store_id_set.insert(actual_store_id.clone()) {
                return Err(NdnError::InvalidParam(format!(
                    "duplicate store_id '{}' in {}",
                    actual_store_id,
                    store_config_path.display()
                )));
            }

            let store_ref = Arc::new(tokio::sync::Mutex::new(store));
            store_mgr.register_store(store_ref).await;

            total_capacity += entry.capacity.unwrap_or(0);
            total_used += entry.used.unwrap_or(0);
            targets.push(StoreTarget {
                store_id: actual_store_id,
                device_did: entry.device_did.clone(),
                capacity: entry.capacity,
                used: entry.used,
                readonly: entry.readonly,
                enabled: entry.enabled,
                weight: entry.weight,
            });
        }

        let layout = StoreLayout::new(
            store_config.epoch.max(1),
            targets,
            store_config.total_capacity.unwrap_or(total_capacity),
            store_config.total_used.unwrap_or(total_used),
        );
        store_mgr.add_layout(layout).await;
        Ok(store_mgr)
    }

    /// Create a new NamedStoreMgr
    pub fn new() -> Self {
        Self {
            versions: Arc::new(RwLock::new(Vec::new())),
            stores: Arc::new(RwLock::new(HashMap::new())),
            max_versions: 3,
            resolve_next_obj_cache: Arc::new(Mutex::new(ResolveNextObjCache::new(
                DEFAULT_RESOLVE_NEXT_OBJ_CACHE_MAX_ENTRIES,
            ))),
            references_checked: Default::default(),
            eviction_paused_by: Default::default(),
        }
    }

    /// Create with custom max versions
    pub fn with_max_versions(max_versions: usize) -> Self {
        Self {
            versions: Arc::new(RwLock::new(Vec::new())),
            stores: Arc::new(RwLock::new(HashMap::new())),
            max_versions: max_versions.max(1),
            resolve_next_obj_cache: Arc::new(Mutex::new(ResolveNextObjCache::new(
                DEFAULT_RESOLVE_NEXT_OBJ_CACHE_MAX_ENTRIES,
            ))),
            references_checked: Default::default(),
            eviction_paused_by: Default::default(),
        }
    }

    /// Register a store instance
    pub async fn register_store(&self, store: Arc<tokio::sync::Mutex<NamedStore>>) {
        let store_id = {
            let guard = store.lock().await;
            guard.store_id().to_string()
        };
        *self.references_checked.lock().await = false;
        let mut stores = self.stores.write().await;
        stores.insert(store_id, store);
    }

    /// Unregister a store instance
    pub async fn unregister_store(&self, store_id: &str) {
        let mut stores = self.stores.write().await;
        stores.remove(store_id);
    }

    /// Add a new layout version
    /// If epoch is newer than current, it becomes the new current version
    /// Old versions are kept up to max_versions limit
    pub async fn add_layout(&self, layout: StoreLayout) {
        let epoch = layout.epoch;
        let version = LayoutVersion { epoch, layout };
        *self.references_checked.lock().await = false;

        let mut versions = self.versions.write().await;

        // Find insertion position (maintain descending epoch order)
        let pos = versions
            .iter()
            .position(|v| v.epoch < epoch)
            .unwrap_or(versions.len());

        // Check if this epoch already exists
        if versions.iter().any(|v| v.epoch == epoch) {
            // Replace existing version with same epoch
            if let Some(idx) = versions.iter().position(|v| v.epoch == epoch) {
                versions[idx] = version;
            }
        } else {
            versions.insert(pos, version);
        }

        // Trim to max_versions
        while versions.len() > self.max_versions {
            versions.pop();
        }
    }

    /// Get current layout (newest version)
    pub async fn current_layout(&self) -> Option<StoreLayout> {
        let versions = self.versions.read().await;
        versions.first().map(|v| v.layout.clone())
    }

    /// Get layout by epoch
    pub async fn get_layout(&self, epoch: u64) -> Option<StoreLayout> {
        let versions = self.versions.read().await;
        versions
            .iter()
            .find(|v| v.epoch == epoch)
            .map(|v| v.layout.clone())
    }

    /// Get all layout versions (newest first)
    pub async fn all_versions(&self) -> Vec<LayoutVersion> {
        let versions = self.versions.read().await;
        versions.clone()
    }

    /// Get object from stores, trying layouts from newest to oldest
    ///
    /// Algorithm:
    /// 1. For each layout version (newest first):
    ///    a. Use layout.select_primary_target(obj_id) to find target store
    ///    b. Get the store instance by store_id
    ///    c. Try store.get_object_impl(obj_id)
    ///    d. If found, return success
    ///    e. If NotFound, continue to next layout version
    /// 2. If all layouts exhausted, return NotFound
    pub async fn get_object(&self, obj_id: &ObjId) -> NdnResult<String> {
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Err(NdnError::NotFound(
                "no layout versions available".to_string(),
            ));
        }

        let mut last_error: Option<NdnError> = None;
        let mut tried_stores: Vec<String> = Vec::new();

        for version in versions.iter() {
            // Select target store from this layout version
            let target = match version.layout.select_primary_target(obj_id) {
                Some(t) => t,
                None => continue, // No target in this layout, try next
            };

            // Skip if we already tried this store
            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.push(target.store_id.clone());

            // Get store instance
            let store = match stores.get(&target.store_id) {
                Some(s) => s,
                None => {
                    last_error = Some(NdnError::NotFound(format!(
                        "store {} not registered",
                        target.store_id
                    )));
                    continue;
                }
            };

            // Try to get object from this store
            let store_guard = store.lock().await;
            match store_guard.get_object(obj_id).await {
                Ok(obj) => return Ok(obj),
                Err(NdnError::NotFound(_)) => {
                    // NotFound in this store, try next layout version
                    last_error = Some(NdnError::NotFound(format!(
                        "object not found in store {}",
                        target.store_id
                    )));
                    continue;
                }
                Err(e) => {
                    // Other error, still try next layout but record this error
                    last_error = Some(e);
                    continue;
                }
            }
        }

        // All layouts exhausted
        Err(last_error.unwrap_or_else(|| {
            NdnError::NotFound(format!(
                "object {:?} not found in any layout version",
                obj_id
            ))
        }))
    }

    pub async fn open_object(
        &self,
        obj_id: &ObjId,
        inner_path: Option<String>,
    ) -> NdnResult<String> {
        let mut current_obj_id = obj_id.clone();
        let mut current_path = Self::normalize_inner_path(inner_path);
        let mut current_obj_str: Option<String> = None;

        loop {
            if current_obj_id.is_chunk() {
                return Err(NdnError::InvalidObjType(format!(
                    "{} is chunk",
                    current_obj_id.to_string()
                )));
            }

            let obj_str = match current_obj_str.take() {
                Some(obj_str) => obj_str,
                None => self.get_object(&current_obj_id).await?,
            };

            if current_path.is_none() {
                return Ok(obj_str);
            }

            let path = current_path.as_ref().unwrap().as_str();
            let (next_obj_id, next_path, next_obj_str) = self
                .resolve_next_obj(&current_obj_id, obj_str.as_str(), path)
                .await?;
            current_obj_id = next_obj_id;
            current_path = next_path;
            current_obj_str = next_obj_str;
        }
    }

    /// Resolve one child from a DirObject by name.
    ///
    /// For embedded child objects (Object/ObjectJwt), this method persists the
    /// generated object data into store so later lookups by `obj_id` can use
    /// regular `get_object` APIs.
    pub async fn get_dir_child(&self, dir_obj_id: &ObjId, item_name: &str) -> NdnResult<ObjId> {
        if !dir_obj_id.is_dir_object() {
            return Err(NdnError::InvalidObjType("must be dirobject".to_string()));
        }

        let dir_obj_str = self.get_object(dir_obj_id).await?;
        let dir_obj: DirObject = load_named_obj(dir_obj_str.as_str())?;
        let item = dir_obj.get(item_name).ok_or_else(|| {
            NdnError::NotFound(format!(
                "child {} not found in dir {}",
                item_name, dir_obj_id
            ))
        })?;
        let (obj_id, obj_str) = item.get_obj_id()?;
        if !obj_str.is_empty() {
            self.put_object(&obj_id, obj_str.as_str()).await?;
        }
        Ok(obj_id)
    }

    /// Select primary store for a new object (uses current layout)
    pub async fn select_store_for_write(
        &self,
        obj_id: &ObjId,
    ) -> Option<Arc<tokio::sync::Mutex<NamedStore>>> {
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        let current = versions.first()?;
        let target = current.layout.select_primary_target(obj_id)?;
        stores.get(&target.store_id).cloned()
    }

    /// Get number of active layout versions
    pub async fn version_count(&self) -> usize {
        let versions = self.versions.read().await;
        versions.len()
    }

    /// Get current epoch
    pub async fn current_epoch(&self) -> Option<u64> {
        let versions = self.versions.read().await;
        versions.first().map(|v| v.epoch)
    }

    /// Remove old layout versions, keeping only the newest one
    pub async fn compact(&self) {
        let mut versions = self.versions.write().await;
        if versions.len() > 1 {
            versions.truncate(1);
        }
    }

    // ==================== Object Operations ====================

    pub async fn is_object_stored(
        &self,
        obj_id: &ObjId,
        inner_path: Option<String>,
    ) -> NdnResult<bool> {
        //TODO这个函数的开销还是很大的，应考虑结合GC相关状态做短路返回（尤其是一些热点Object一旦完成扫描，在下一次GC前的状态其实是可以复用的)

        // 判断对象和其所有的children是否都已经在store里了
        let mut current_obj_id = obj_id.clone();
        let mut current_path = Self::normalize_inner_path(inner_path);
        let mut current_obj_str: Option<String> = None;

        // Follow inner_path to resolve the target object
        loop {
            if current_path.is_none() {
                break;
            }

            if current_obj_id.is_chunk() {
                return Err(NdnError::InvalidParam(format!(
                    "chunk {} does not support inner path",
                    current_obj_id.to_string()
                )));
            }

            let obj_str = match current_obj_str.take() {
                Some(s) => s,
                None => self.get_object(&current_obj_id).await?,
            };

            let path = current_path.as_ref().unwrap().as_str();
            let (next_obj_id, next_path, next_obj_str) = self
                .resolve_next_obj(&current_obj_id, obj_str.as_str(), path)
                .await?;
            current_obj_id = next_obj_id;
            current_path = next_path;
            current_obj_str = next_obj_str;
        }

        // Now check if the resolved object and all its dependencies are stored
        let mut found = Vec::new();
        let stored = self
            .is_object_fully_stored(&current_obj_id, current_obj_str, &mut found)
            .await;
        self.refresh_access(found).await;
        stored
    }

    /// Whoever finds an object stored may go on to bind it without writing it
    /// again, so it gets the same grace period as one just written.
    async fn refresh_access(&self, found: Vec<ObjId>) {
        let mut by_store: HashMap<String, Vec<String>> = HashMap::new();
        for version in self.versions.read().await.iter() {
            for obj_id in &found {
                if let Some(target) = version.layout.select_primary_target(obj_id) {
                    by_store.entry(target.store_id).or_default().push(obj_id.to_string());
                }
            }
        }
        for (store_id, ids) in by_store {
            let Some(store) = self.get_store(&store_id).await else { continue };
            let store = store.lock().await;
            if let Err(e) = store.refresh_access(&ids) {
                warn!("refresh access time of {} items in {} failed: {}", ids.len(), store_id, e);
            }
        }
    }

    /// Recursively check if an object and all its strong-referenced children are stored.
    /// Collects what it finds in `found`.
    fn is_object_fully_stored<'a>(
        &'a self,
        obj_id: &'a ObjId,
        obj_str_hint: Option<String>,
        found: &'a mut Vec<ObjId>,
    ) -> Pin<Box<dyn Future<Output = NdnResult<bool>> + Send + 'a>> {
        Box::pin(async move {
            if obj_id.is_chunk() {
                let chunk_id = ChunkId::from_obj_id(obj_id);
                let (state, _size) = self.query_chunk_state(&chunk_id).await?;
                if state.can_open_reader() {
                    found.push(obj_id.clone());
                }
                return match state {
                    ChunkStoreState::Completed | ChunkStoreState::LocalLink(_) => Ok(true),
                    ChunkStoreState::SameAs(chunk_list_id) => {
                        self.is_object_fully_stored(&chunk_list_id, None, found).await
                    }
                    ChunkStoreState::NotExist => {
                        info!("is_object_stored=false: chunk not found, obj_id={}", obj_id);
                        Ok(false)
                    }
                    _ => Ok(false),
                };
            }

            if obj_id.is_chunk_list() {
                let obj_str = match obj_str_hint {
                    Some(s) => s,
                    None => self.get_object(obj_id).await?,
                };
                found.push(obj_id.clone());
                let chunk_list = ChunkList::from_json(obj_str.as_str())?;
                for chunk_id in chunk_list.body.iter() {
                    let sub_obj_id = chunk_id.to_obj_id();
                    if !self.is_object_fully_stored(&sub_obj_id, None, found).await? {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }

            // Object must exist in store
            let obj_str = match obj_str_hint {
                Some(s) => s,
                None => match self.query_object_by_id(obj_id).await? {
                    ObjectState::Object(s) => s,
                    ObjectState::NotExist => {
                        info!(
                            "is_object_stored=false: object not found, obj_id={}",
                            obj_id
                        );
                        return Ok(false);
                    }
                },
            };

            found.push(obj_id.clone());
            if obj_id.is_file_object() {
                let file_obj: FileObject = load_named_obj(obj_str.as_str())?;
                if file_obj.content.is_empty() {
                    return Ok(true);
                }
                let content_obj_id = ObjId::new(file_obj.content.as_str())?;
                return self.is_object_fully_stored(&content_obj_id, None, found).await;
            }

            if obj_id.is_dir_object() {
                let dir_obj: DirObject = load_named_obj(obj_str.as_str())?;
                for item in dir_obj.values() {
                    let (child_obj_id, child_obj_str) = item.get_obj_id()?;
                    let hint = if child_obj_str.is_empty() {
                        None
                    } else {
                        Some(child_obj_str)
                    };
                    if !self.is_object_fully_stored(&child_obj_id, hint, found).await? {
                        return Ok(false);
                    }
                }
                return Ok(true);
            }

            // For other object types, just being present in store is sufficient
            Ok(true)
        })
    }

    /// Check if object exists (tries all layout versions)
    pub async fn is_object_exist(&self, obj_id: &ObjId) -> NdnResult<bool> {
        let obj_state = self.query_object_by_id(obj_id).await?;
        let exists = !matches!(obj_state, ObjectState::NotExist);
        if exists {
            self.refresh_access(vec![obj_id.clone()]).await;
        }
        Ok(exists)
    }

    /// Query object state by id (tries all layout versions)
    pub async fn query_object_by_id(&self, obj_id: &ObjId) -> NdnResult<ObjectState> {
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Ok(ObjectState::NotExist);
        }

        let mut tried_stores: Vec<String> = Vec::new();

        for version in versions.iter() {
            let target = match version.layout.select_primary_target(obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.push(target.store_id.clone());

            let store = match stores.get(&target.store_id) {
                Some(s) => s,
                None => continue,
            };

            let store_guard = store.lock().await;
            let state = store_guard.query_object_by_id(obj_id).await?;
            if !matches!(state, ObjectState::NotExist) {
                return Ok(state);
            }
        }

        Ok(ObjectState::NotExist)
    }

    /// Put object to the appropriate store (uses current layout)
    pub async fn put_object(&self, obj_id: &ObjId, obj_data: &str) -> NdnResult<()> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no available store for write".to_string()))?;

        let store_guard = store.lock().await;
        store_guard.put_object(obj_id, obj_data).await
    }

    /// Remove object from all possible layout targets (best-effort)
    pub async fn remove_object(&self, obj_id: &ObjId) -> NdnResult<()> {
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Ok(());
        }

        let mut tried_stores: HashSet<String> = HashSet::new();
        for version in versions.iter() {
            let target = match version.layout.select_primary_target(obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.insert(target.store_id.clone());

            if let Some(store) = stores.get(&target.store_id) {
                let store_guard = store.lock().await;
                let _ = store_guard.remove_object(obj_id).await;
            }
        }

        Ok(())
    }

    // ==================== Chunk State Operations ====================

    /// Check if chunk and all its dependencies are stored.
    pub async fn have_chunk(&self, chunk_id: &ChunkId) -> bool {
        let obj_id = chunk_id.to_obj_id();
        self.is_object_stored(&obj_id, None).await.unwrap_or(false)
    }

    /// Query chunk state (tries all layout versions)
    pub async fn query_chunk_state(&self, chunk_id: &ChunkId) -> NdnResult<(ChunkStoreState, u64)> {
        let obj_id = chunk_id.to_obj_id();
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Ok((ChunkStoreState::NotExist, 0));
        }

        let mut tried_stores: Vec<String> = Vec::new();

        for version in versions.iter() {
            let target = match version.layout.select_primary_target(&obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.push(target.store_id.clone());

            let store = match stores.get(&target.store_id) {
                Some(s) => s,
                None => continue,
            };

            let store_guard = store.lock().await;
            let (state, size) = store_guard.query_chunk_state(chunk_id).await?;
            if state != ChunkStoreState::NotExist {
                return Ok((state, size));
            }
        }

        Ok((ChunkStoreState::NotExist, 0))
    }

    // ==================== Chunk Read Operations ====================

    /// Open chunk reader (tries all layout versions)
    pub async fn open_chunk_reader(
        &self,
        chunk_id: &ChunkId,
        offset: u64,
    ) -> NdnResult<(ChunkReader, u64)> {
        let obj_id = chunk_id.to_obj_id();
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Err(NdnError::NotFound(
                "no layout versions available".to_string(),
            ));
        }

        let mut last_error: Option<NdnError> = None;
        let mut tried_stores: Vec<String> = Vec::new();

        for version in versions.iter() {
            let target = match version.layout.select_primary_target(&obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.push(target.store_id.clone());

            let store = match stores.get(&target.store_id) {
                Some(s) => s,
                None => {
                    last_error = Some(NdnError::NotFound(format!(
                        "store {} not registered",
                        target.store_id
                    )));
                    continue;
                }
            };

            let store_guard = store.lock().await;
            match store_guard.open_chunk_reader(chunk_id, offset).await {
                Ok(result) => return Ok(result),
                Err(NdnError::NotFound(_)) | Err(NdnError::InComplete(_)) => {
                    last_error = Some(NdnError::NotFound(format!(
                        "chunk not found in store {}",
                        target.store_id
                    )));
                    continue;
                }
                Err(e) => {
                    if let Ok((ChunkStoreState::SameAs(_), size)) =
                        store_guard.query_chunk_state(chunk_id).await
                    {
                        drop(store_guard);
                        drop(stores);
                        drop(versions);
                        return self.open_same_as_reader(chunk_id, size, offset).await;
                    }
                    last_error = Some(e);
                    continue;
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            NdnError::NotFound(format!(
                "chunk {} not found in any store",
                chunk_id.to_string()
            ))
        }))
    }

    async fn open_same_as_reader(
        &self,
        chunk_id: &ChunkId,
        size: u64,
        offset: u64,
    ) -> NdnResult<(ChunkReader, u64)> {
        if offset > size {
            return Err(NdnError::OffsetTooLarge(chunk_id.to_string()));
        }
        let mut pending = vec![(chunk_id.clone(), Vec::<ChunkId>::new())];
        let mut chunks = Vec::new();
        while let Some((current, mut ancestors)) = pending.pop() {
            if ancestors.contains(&current) || ancestors.len() >= 64 {
                return Err(NdnError::InvalidData(
                    "cyclic or excessive SameAs nesting".to_string(),
                ));
            }
            let (state, stored_size) = self.query_chunk_state(&current).await?;
            if let ChunkStoreState::SameAs(target) = state {
                if !target.is_chunk_list() {
                    return Err(NdnError::InvalidObjType(
                        "SameAs target must be a ChunkList".to_string(),
                    ));
                }
                let body = self.get_object(&target).await?;
                let list = ChunkList::from_json(&body)?;
                if list.total_size != stored_size
                    || current
                        .get_length()
                        .is_some_and(|length| length != stored_size)
                {
                    return Err(NdnError::InvalidData(
                        "SameAs chunk size differs from ChunkList".to_string(),
                    ));
                }
                ancestors.push(current);
                pending.extend(
                    list.body
                        .into_iter()
                        .rev()
                        .map(|child| (child, ancestors.clone())),
                );
            } else {
                chunks.push(current);
            }
        }
        let list = ChunkList::from_chunk_list(chunks)?;
        if list.total_size != size {
            return Err(NdnError::InvalidData(
                "resolved SameAs size differs from chunk".to_string(),
            ));
        }
        let reader = SimpleChunkListReader::new(
            Arc::new(self.clone()),
            list,
            std::io::SeekFrom::Start(offset),
        )
        .await?;
        Ok((Box::pin(reader), size))
    }

    /// Open chunklist reader by chunklist object id.
    pub async fn open_chunklist_reader(
        &self,
        chunklist_id: &ObjId,
        offset: u64,
    ) -> NdnResult<(ChunkReader, u64)> {
        if !chunklist_id.is_chunk_list() {
            return Err(NdnError::InvalidObjType(format!(
                "{} is not chunklist",
                chunklist_id.to_string()
            )));
        }

        let chunklist_json = self.get_object(chunklist_id).await?;
        let vec_chunk_id: Vec<ChunkId> = load_named_obj(chunklist_json.as_str())?;
        let chunk_list = ChunkList::from_chunk_list(vec_chunk_id)?;

        let total_size = chunk_list.total_size;
        let reader = SimpleChunkListReader::new(
            Arc::new(self.clone()),
            chunk_list,
            std::io::SeekFrom::Start(offset),
        )
        .await?;

        Ok((Box::pin(reader), total_size))
    }

    async fn open_chunklist_reader_by_obj_str(
        &self,
        chunklist_json: &str,
        offset: u64,
    ) -> NdnResult<(ChunkReader, u64)> {
        let vec_chunk_id: Vec<ChunkId> = load_named_obj(chunklist_json)?;
        let chunk_list = ChunkList::from_chunk_list(vec_chunk_id)?;
        let total_size = chunk_list.total_size;
        let reader = SimpleChunkListReader::new(
            Arc::new(self.clone()),
            chunk_list,
            std::io::SeekFrom::Start(offset),
        )
        .await?;
        Ok((Box::pin(reader), total_size))
    }

    /// Open a generic reader by object id and optional inner path.
    pub async fn open_reader(
        &self,
        obj_id: &ObjId,
        inner_path: Option<String>,
    ) -> NdnResult<(ChunkReader, u64)> {
        let (reader, total, _resolved) = self.open_reader_with_resolved(obj_id, inner_path).await?;
        Ok((reader, total))
    }

    pub async fn extract_object(&self, obj_id: &ObjId, destination: &Path) -> NdnResult<()> {
        if !obj_id.is_file_object() && !obj_id.is_dir_object() {
            return Err(NdnError::InvalidObjType("extraction requires a file or directory".into()));
        }
        let mut owned = false;
        let result = async {
            let mut pending = vec![(obj_id.clone(), destination.to_path_buf(), None, 0usize)];
            while let Some((id, path, inline, depth)) = pending.pop() {
                if depth > 256 {
                    return Err(NdnError::InvalidData("directory nesting exceeds 256".into()));
                }
                let body = match inline {
                    Some(body) => body,
                    None => self.get_object(&id).await?,
                };
                if id.is_dir_object() {
                    let dir: DirObject = load_named_obj(&body)?;
                    tokio::fs::create_dir(&path).await?;
                    if path == destination { owned = true; }
                    for (name, child) in dir.object_map.body {
                        if name.is_empty() || name == "." || name == ".."
                            || name.contains(['/', '\\', '\0', ':'])
                        {
                            return Err(NdnError::InvalidData(format!("unsafe directory entry: {name:?}")));
                        }
                        let (child_id, inline) = child.get_obj_id()?;
                        if !child_id.is_file_object() && !child_id.is_dir_object() {
                            return Err(NdnError::InvalidObjType(format!("unsupported directory entry: {child_id}")));
                        }
                        pending.push((child_id, path.join(name), (!inline.is_empty()).then_some(inline), depth + 1));
                    }
                } else {
                    let file: FileObject = load_named_obj(&body)?;
                    let mut output = tokio::fs::OpenOptions::new().write(true).create_new(true).open(&path).await?;
                    if path == destination { owned = true; }
                    if file.content.is_empty() && file.size == 0 { continue; }
                    let content = ObjId::new(&file.content)?;
                    if !content.is_chunk() && !content.is_chunk_list() {
                        return Err(NdnError::InvalidObjType("file content must be a chunk or chunk list".into()));
                    }
                    let (mut input, size) = self.open_reader(&content, None).await?;
                    if size != file.size || tokio::io::copy(&mut input, &mut output).await? != file.size {
                        return Err(NdnError::InComplete(format!("file size mismatch: {id}")));
                    }
                    output.sync_all().await?;
                }
            }
            Ok(())
        }.await;
        if result.is_err() && owned {
            if obj_id.is_dir_object() { let _ = tokio::fs::remove_dir_all(destination).await; }
            else { let _ = tokio::fs::remove_file(destination).await; }
        }
        result
    }

    /// Same as [`open_reader`] but also returns the resolved terminal `ObjId`
    /// (the chunk or chunklist that actually backs the reader) so callers
    /// (e.g. NDM Proxy gateway) can surface it as protocol metadata.
    pub async fn open_reader_with_resolved(
        &self,
        obj_id: &ObjId,
        inner_path: Option<String>,
    ) -> NdnResult<(ChunkReader, u64, ObjId)> {
        let mut current_obj_id = obj_id.clone();
        let mut current_path = Self::normalize_inner_path(inner_path);
        let mut current_obj_str: Option<String> = None;

        loop {
            if current_path.is_none() {
                if current_obj_id.is_chunk() {
                    let chunk_id = ChunkId::from_obj_id(&current_obj_id);
                    let (reader, total) = self.open_chunk_reader(&chunk_id, 0).await?;
                    return Ok((reader, total, current_obj_id));
                }

                if current_obj_id.is_chunk_list() {
                    let (reader, total) = if let Some(obj_str) = current_obj_str.take() {
                        self.open_chunklist_reader_by_obj_str(obj_str.as_str(), 0)
                            .await?
                    } else {
                        self.open_chunklist_reader(&current_obj_id, 0).await?
                    };
                    return Ok((reader, total, current_obj_id));
                }

                if current_obj_id.is_file_object() {
                    let obj_str = match current_obj_str.take() {
                        Some(obj_str) => obj_str,
                        None => self.get_object(&current_obj_id).await?,
                    };
                    let file_obj: FileObject = load_named_obj(obj_str.as_str())?;
                    let content_obj_id = ObjId::new(file_obj.content.as_str())?;
                    if content_obj_id.is_chunk() {
                        let chunk_id = ChunkId::from_obj_id(&content_obj_id);
                        let (reader, total) = self.open_chunk_reader(&chunk_id, 0).await?;
                        return Ok((reader, total, content_obj_id));
                    }
                    if content_obj_id.is_chunk_list() {
                        let (reader, total) =
                            self.open_chunklist_reader(&content_obj_id, 0).await?;
                        return Ok((reader, total, content_obj_id));
                    }
                    return Err(NdnError::InvalidObjType(format!(
                        "file object content {} is not chunk or chunklist",
                        content_obj_id.to_string()
                    )));
                }

                return Err(NdnError::InvalidObjType(format!(
                    "{} does not support open_reader",
                    current_obj_id.to_string()
                )));
            }

            if current_obj_id.is_chunk() {
                return Err(NdnError::InvalidParam(format!(
                    "chunk {} does not support inner path",
                    current_obj_id.to_string()
                )));
            }

            let obj_str = match current_obj_str.take() {
                Some(obj_str) => obj_str,
                None => self.get_object(&current_obj_id).await?,
            };

            let path = current_path.as_ref().unwrap().as_str();
            let (next_obj_id, next_path, next_obj_str) = self
                .resolve_next_obj(&current_obj_id, obj_str.as_str(), path)
                .await?;
            current_obj_id = next_obj_id;
            current_path = next_path;
            current_obj_str = next_obj_str;
        }
    }

    /// Remove chunk from all possible layout targets (best-effort)
    pub async fn remove_chunk(&self, chunk_id: &ChunkId) -> NdnResult<()> {
        let obj_id = chunk_id.to_obj_id();
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        if versions.is_empty() {
            return Ok(());
        }

        let mut tried_stores: HashSet<String> = HashSet::new();
        for version in versions.iter() {
            let target = match version.layout.select_primary_target(&obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.insert(target.store_id.clone());

            if let Some(store) = stores.get(&target.store_id) {
                let store_guard = store.lock().await;
                let _ = store_guard.remove_chunk(chunk_id).await;
            }
        }

        Ok(())
    }

    /// Get chunk data (tries all layout versions)
    pub async fn get_chunk_data(&self, chunk_id: &ChunkId) -> NdnResult<Vec<u8>> {
        let (mut chunk_reader, chunk_size) = self.open_chunk_reader(chunk_id, 0).await?;
        let mut buffer = Vec::with_capacity(chunk_size as usize);
        use tokio::io::AsyncReadExt;
        chunk_reader
            .read_to_end(&mut buffer)
            .await
            .map_err(|e| NdnError::IoError(format!("read chunk data failed: {}", e)))?;
        Ok(buffer)
    }

    /// Get chunk piece (tries all layout versions)
    pub async fn get_chunk_piece(
        &self,
        chunk_id: &ChunkId,
        offset: u64,
        piece_size: u32,
    ) -> NdnResult<Vec<u8>> {
        let (mut reader, chunk_size) = self.open_chunk_reader(chunk_id, offset).await?;
        if offset > chunk_size {
            return Err(NdnError::OffsetTooLarge(chunk_id.to_string()));
        }
        let mut buffer = vec![0u8; piece_size as usize];
        use tokio::io::AsyncReadExt;
        reader
            .read_exact(&mut buffer)
            .await
            .map_err(|e| NdnError::IoError(format!("read chunk piece failed: {}", e)))?;
        Ok(buffer)
    }

    // ==================== Chunk Write Operations ====================

    /// 原子写入 chunk：一次性从 reader 读取全部数据，backend 自动 hash 校验。
    /// chunk_size 不能超过 CHUNK_DEFAULT_SIZE（32MB）。
    pub async fn put_chunk_by_reader(
        &self,
        chunk_id: &ChunkId,
        chunk_size: u64,
        reader: ChunkReader,
    ) -> NdnResult<ChunkWriteOutcome> {
        let obj_id = chunk_id.to_obj_id();
        let store = self
            .select_store_for_write(&obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no available store for write".to_string()))?;

        let store_guard = store.lock().await;
        store_guard
            .put_chunk_by_reader(chunk_id, chunk_size, reader)
            .await
    }

    /// 原子写入 chunk 字节数据。backend 自动进行 hash 校验。
    /// chunk_data 长度不能超过 CHUNK_DEFAULT_SIZE（32MB）。
    pub async fn put_chunk(&self, chunk_id: &ChunkId, chunk_data: &[u8]) -> NdnResult<()> {
        let obj_id = chunk_id.to_obj_id();
        let store = self
            .select_store_for_write(&obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no available store for write".to_string()))?;

        let store_guard = store.lock().await;
        store_guard.put_chunk(chunk_id, chunk_data).await
    }

    /// Add chunk by link to local file (uses current layout for write target)
    pub async fn add_chunk_by_link_to_local_file(
        &self,
        chunk_id: &ChunkId,
        chunk_size: u64,
        chunk_local_info: &ChunkLocalInfo,
    ) -> NdnResult<()> {
        let obj_id = chunk_id.to_obj_id();
        let store = self
            .select_store_for_write(&obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no available store for write".to_string()))?;

        let store_guard = store.lock().await;
        store_guard
            .add_chunk_by_link_to_local_file(chunk_id, chunk_size, chunk_local_info)
            .await
    }

    // ==================== GC / Edge Operations ====================

    /// Route an edge message to the bucket owning `msg.referee`.
    pub async fn apply_edge(&self, msg: EdgeMsg) -> NdnResult<()> {
        let store = self
            .select_store_for_write(&msg.referee)
            .await
            .ok_or_else(|| NdnError::NotFound(format!("no store for referee {}", msg.referee)))?;
        let store_guard = store.lock().await;
        store_guard.apply_edge(msg).await
    }

    /// Pin an object in the bucket owning `obj_id`.
    pub async fn pin(
        &self,
        obj_id: &ObjId,
        owner: &str,
        scope: PinScope,
        ttl: Option<Duration>,
    ) -> NdnResult<()> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for pin".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.pin(obj_id, owner, scope, ttl).await
    }

    /// Unpin an object in the bucket owning `obj_id`.
    pub async fn unpin(&self, obj_id: &ObjId, owner: &str) -> NdnResult<()> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for unpin".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.unpin(obj_id, owner).await
    }

    /// Unpin all objects owned by `owner` across all stores.
    pub async fn unpin_owner(&self, owner: &str) -> NdnResult<usize> {
        let stores = self.stores.read().await;
        let mut total = 0usize;
        for store in stores.values() {
            let store_guard = store.lock().await;
            total += store_guard.unpin_owner(owner).await?;
        }
        Ok(total)
    }

    /// Pins whose owner starts with `owner_prefix` across all stores, ordered by
    /// `(owner, obj_id)` and strictly after `after`; page with the last item.
    pub async fn list_pins_by_owner(
        &self,
        owner_prefix: &str,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> NdnResult<Vec<PinInfo>> {
        let stores = self.stores.read().await;
        let mut pins = Vec::new();
        for store in stores.values() {
            let store_guard = store.lock().await;
            pins.extend(store_guard.list_pins_by_owner(owner_prefix, after, limit).await?);
        }
        pins.sort_by(|a, b| (&a.owner, a.obj_id.to_string()).cmp(&(&b.owner, b.obj_id.to_string())));
        pins.truncate(limit);
        Ok(pins)
    }

    /// Record a read of `obj_id` for LRU (flushed by the GC host).
    pub async fn touch(&self, obj_id: &ObjId) {
        if let Some(store) = self.select_store_for_write(obj_id).await {
            store.lock().await.touch(obj_id);
        }
    }

    /// Every store with the layout that says which objects belong to it.
    async fn buckets(&self) -> NdnResult<Buckets> {
        let layout = self
            .current_layout()
            .await
            .ok_or_else(|| NdnError::NotFound("no store layout".to_string()))?;
        let handles: Vec<_> = self.stores.read().await.values().cloned().collect();
        let mut stores = Vec::with_capacity(handles.len());
        for store in handles {
            stores.push(store.lock().await.clone());
        }
        Ok(Buckets::new(stores, layout))
    }

    /// Delivers up to `batch` ready edges of the stores to the store owning
    /// each referee. Returns the numbers delivered and put off.
    pub async fn deliver_outbox(&self, batch: usize) -> NdnResult<(u64, u64)> {
        let delivery = self.buckets().await?.deliver(batch)?;
        Ok((delivery.delivered, delivery.retried))
    }

    /// One round of the Zone's GC host: flush LRU, expire pins, drain cascade
    /// edges, and (only with `evict`) evict what nothing protects.
    pub async fn maintenance_round(&self, evict: bool) -> NdnResult<MaintenanceReport> {
        let buckets = self.buckets().await?;
        let mut report = MaintenanceReport::default();
        for store in buckets.stores() {
            store.flush_lru().await?;
            report.pins_expired += store.expire_pins().await? as u64;
        }
        let delivery = buckets.deliver_up_to(MAX_EDGES_PER_ROUND).await?;
        report.edges_delivered = delivery.delivered;
        report.edges_retried = delivery.retried;
        if evict {
            report.gc = self.evict_unprotected(Duration::from_secs(GC_GRACE_SECS), 0).await?;
        }
        Ok(report)
    }

    /// Evicts objects and chunks that nothing protects and that were not
    /// written or read within `grace`: one batch per store, or with
    /// `target_bytes` as many as it takes to free those. This is the only way
    /// to evict, for the periodic round as for any manual one.
    ///
    /// Stops with `deferred` while a new reference cannot reach its store, or
    /// while eviction is paused.
    pub async fn evict_unprotected(
        &self,
        grace: Duration,
        target_bytes: u64,
    ) -> NdnResult<GcReport> {
        let mut references_checked = self.references_checked.lock().await;
        let buckets = self.buckets().await?;
        if !*references_checked {
            buckets.repair_references().await?;
            *references_checked = true;
        }
        let mut report = GcReport::default();
        for (index, bucket) in buckets.stores().iter().enumerate() {
            let Some(store) = self.get_store(bucket.store_id()).await else { continue };
            // Keeps a chunk from being written again before its file is gone.
            let store = store.lock().await;
            loop {
                let remaining = target_bytes.saturating_sub(report.freed_bytes);
                if target_bytes > 0 && remaining == 0 {
                    return Ok(report);
                }
                if self.eviction_paused() {
                    report.deferred = true;
                    return Ok(report);
                }
                let Some(evicted) =
                    Self::evict_when_settled(&buckets, index, grace.as_secs(), remaining).await?
                else {
                    report.deferred = true;
                    return Ok(report);
                };
                for chunk_id in &evicted.chunks {
                    if let Err(e) = store.backend().remove_chunk(chunk_id).await {
                        warn!("GC: chunk {} row dropped but its bytes were not removed: {}", chunk_id.to_string(), e);
                    }
                }
                let evicted = evicted.report;
                report.freed_bytes += evicted.freed_bytes;
                report.evicted_objects += evicted.evicted_objects;
                report.evicted_chunks += evicted.evicted_chunks;
                report.skipped_protected += evicted.skipped_protected;
                if target_bytes == 0 || evicted.evicted_objects + evicted.evicted_chunks == 0 {
                    break;
                }
            }
        }
        Ok(report)
    }

    /// Nothing is evicted through this manager until `owner` calls
    /// `resume_eviction`: for a holder of objects that has yet to register
    /// what it holds. Pausing twice is the same as once.
    pub fn pause_eviction(&self, owner: &str) {
        self.eviction_paused_by.lock().unwrap().insert(owner.to_string());
    }

    pub fn resume_eviction(&self, owner: &str) {
        self.eviction_paused_by.lock().unwrap().remove(owner);
    }

    fn eviction_paused(&self) -> bool {
        let owners = self.eviction_paused_by.lock().unwrap();
        if !owners.is_empty() {
            info!("GC: eviction is paused by {:?}", owners);
        }
        !owners.is_empty()
    }

    /// Pins taken since the last delivery leave new edges behind; those are
    /// delivered here, a few times over if more keep coming.
    async fn evict_when_settled(
        buckets: &Buckets,
        index: usize,
        grace_secs: u64,
        target_bytes: u64,
    ) -> NdnResult<Option<Evicted>> {
        for _ in 0..8 {
            if let Some(evicted) = buckets.evict_batch(index, grace_secs, target_bytes)? {
                return Ok(Some(evicted));
            }
            if buckets.deliver_up_to(MAX_EDGES_PER_ROUND).await?.delivered == 0 {
                break;
            }
        }
        warn!("GC: references are still being delivered, eviction deferred");
        Ok(None)
    }

    /// Acquire an fs anchor in the bucket owning `obj_id`.
    pub async fn fs_acquire(&self, obj_id: &ObjId, inode_id: u64, field_tag: u32) -> NdnResult<()> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for fs_acquire".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.fs_acquire(obj_id, inode_id, field_tag).await
    }

    /// Release an fs anchor in the bucket owning `obj_id`.
    pub async fn fs_release(&self, obj_id: &ObjId, inode_id: u64, field_tag: u32) -> NdnResult<()> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for fs_release".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.fs_release(obj_id, inode_id, field_tag).await
    }

    /// Registers many fs anchors, each in the bucket owning its object.
    pub async fn fs_acquire_many(&self, anchors: &[FsAnchor]) -> NdnResult<()> {
        self.buckets().await?.fs_acquire_many(anchors)
    }

    /// Releases many fs anchors, in whichever bucket they are.
    pub async fn fs_release_many(&self, anchors: &[FsAnchor]) -> NdnResult<()> {
        for store in self.buckets().await?.stores() {
            store.db().fs_release_many(anchors)?;
        }
        Ok(())
    }

    /// Up to `limit` fs anchors with a tag in `tags`, continuing past `after`.
    /// Fewer than `limit` means there are no more.
    pub async fn list_fs_anchors(
        &self,
        tags: RangeInclusive<u32>,
        after: Option<&FsAnchor>,
        limit: usize,
    ) -> NdnResult<Vec<FsAnchor>> {
        let mut page = Vec::new();
        for store in self.buckets().await?.stores() {
            page.extend(store.db().list_fs_anchors(&tags, after, limit)?);
        }
        page.sort_by_cached_key(|a| (a.obj_id.to_string(), a.inode_id, a.field_tag));
        page.dedup();
        page.truncate(limit);
        Ok(page)
    }

    /// Release all fs anchors for a given inode across all stores.
    pub async fn fs_release_inode(&self, inode_id: u64) -> NdnResult<usize> {
        let stores = self.stores.read().await;
        let mut total = 0usize;
        for store in stores.values() {
            let store_guard = store.lock().await;
            total += store_guard.fs_release_inode(inode_id).await?;
        }
        Ok(total)
    }

    /// Query fs anchor state for (obj_id, inode_id, field_tag) — routes to owning bucket.
    pub async fn fs_anchor_state(
        &self,
        obj_id: &ObjId,
        inode_id: u64,
        field_tag: u32,
    ) -> NdnResult<CascadeStateP0> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for fs_anchor_state".to_string()))?;
        let store_guard = store.lock().await;
        store_guard
            .fs_anchor_state(obj_id, inode_id, field_tag)
            .await
    }

    /// Evicts until `target_bytes` are freed, under the same conditions as a
    /// maintenance round.
    pub async fn forced_gc_until(&self, target_bytes: u64) -> NdnResult<u64> {
        if target_bytes == 0 {
            return Ok(0);
        }
        self.maintenance_round(false).await?;
        let report = self
            .evict_unprotected(Duration::from_secs(GC_GRACE_SECS), target_bytes)
            .await?;
        if report.freed_bytes >= target_bytes {
            Ok(report.freed_bytes)
        } else if report.deferred {
            Err(NdnError::NotReady(format!(
                "freed {} bytes of {}; eviction is deferred, try again",
                report.freed_bytes, target_bytes
            )))
        } else {
            Err(NdnError::IoError(format!(
                "ENOSPC: freed {} bytes but needed {}; no class-0 owned bytes left to evict",
                report.freed_bytes, target_bytes
            )))
        }
    }

    /// Register a SameAs relationship: big_chunk_id content equals chunk_list_id.
    /// The list has to be stored first.
    pub async fn add_chunk_by_same_as(
        &self,
        big_chunk_id: &ChunkId,
        big_chunk_size: u64,
        chunk_list_id: &ObjId,
    ) -> NdnResult<()> {
        let store = self
            .select_store_for_write(&big_chunk_id.to_obj_id())
            .await
            .ok_or_else(|| NdnError::NotFound("no store for same_as".to_string()))?;
        store.lock().await.ensure_writable()?;
        self.buckets().await?.map_same_as(big_chunk_id, big_chunk_size, chunk_list_id)
    }

    /// Sum of outbox counts across all stores.
    pub async fn outbox_count(&self) -> NdnResult<u64> {
        let stores = self.stores.read().await;
        let mut total = 0u64;
        for store in stores.values() {
            let store_guard = store.lock().await;
            total += store_guard.outbox_count().await?;
        }
        Ok(total)
    }

    /// Debug: dump expand state for an object (routes to owning bucket).
    pub async fn debug_dump_expand_state(&self, obj_id: &ObjId) -> NdnResult<ExpandDebug> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for expand_state".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.debug_dump_expand_state(obj_id).await
    }

    /// Query anchor state for (obj_id, owner) — routes to owning bucket.
    pub async fn anchor_state(&self, obj_id: &ObjId, owner: &str) -> NdnResult<CascadeStateP0> {
        let store = self
            .select_store_for_write(obj_id)
            .await
            .ok_or_else(|| NdnError::NotFound("no store for anchor_state".to_string()))?;
        let store_guard = store.lock().await;
        store_guard.anchor_state(obj_id, owner).await
    }

    // ==================== Store Access ====================

    /// Get store by store_id
    pub async fn get_store(&self, store_id: &str) -> Option<Arc<tokio::sync::Mutex<NamedStore>>> {
        let stores = self.stores.read().await;
        stores.get(store_id).cloned()
    }

    /// Get all registered store ids
    pub async fn get_store_ids(&self) -> Vec<String> {
        let stores = self.stores.read().await;
        stores.keys().cloned().collect()
    }

    /// Select store for an object (read operation - tries all layout versions)
    /// Returns the first store that has the object
    pub async fn select_store_for_read(
        &self,
        obj_id: &ObjId,
    ) -> Option<Arc<tokio::sync::Mutex<NamedStore>>> {
        let versions = self.versions.read().await;
        let stores = self.stores.read().await;

        let mut tried_stores: Vec<String> = Vec::new();

        for version in versions.iter() {
            let target = match version.layout.select_primary_target(obj_id) {
                Some(t) => t,
                None => continue,
            };

            if tried_stores.contains(&target.store_id) {
                continue;
            }
            tried_stores.push(target.store_id.clone());

            if let Some(store) = stores.get(&target.store_id) {
                let store_guard = store.lock().await;
                let state = store_guard.query_object_by_id(obj_id).await.ok()?;
                if !matches!(state, ObjectState::NotExist) {
                    drop(store_guard);
                    return Some(store.clone());
                }
            }
        }

        None
    }

    fn normalize_inner_path(inner_path: Option<String>) -> Option<String> {
        let path = match inner_path {
            Some(path) => path.trim().to_string(),
            None => return None,
        };
        if path.is_empty() || path == "/" {
            return None;
        }
        if path.starts_with('/') {
            Some(path)
        } else {
            Some(format!("/{}", path))
        }
    }

    fn split_first_segment(path: &str) -> NdnResult<(String, Option<String>)> {
        let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
        if segments.is_empty() {
            return Err(NdnError::InvalidParam("empty inner path".to_string()));
        }
        let first = segments[0].to_string();
        let rest = if segments.len() > 1 {
            Some(format!("/{}", segments[1..].join("/")))
        } else {
            None
        };
        Ok((first, rest))
    }

    async fn resolve_next_obj(
        &self,
        obj_id: &ObjId,
        obj_str: &str,
        path: &str,
    ) -> NdnResult<(ObjId, Option<String>, Option<String>)> {
        let mut current_obj_id = obj_id.clone();
        let mut current_obj_str = obj_str.to_string();
        let mut current_path = path.to_string();
        let mut pending_cache_keys: Vec<ResolveNextObjCacheKey> = Vec::new();

        loop {
            if let Some(cached) = {
                let mut cache = self.resolve_next_obj_cache.lock().await;
                cache.get(&current_obj_id, current_path.as_str())
            } {
                let resolved = (cached.next_obj_id, cached.next_path, cached.next_obj_str);
                if !pending_cache_keys.is_empty() {
                    let mut cache = self.resolve_next_obj_cache.lock().await;
                    for key in pending_cache_keys {
                        cache.put(
                            &key.obj_id,
                            key.path.as_str(),
                            ResolveNextObjCacheValue {
                                next_obj_id: resolved.0.clone(),
                                next_path: resolved.1.clone(),
                                next_obj_str: resolved.2.clone(),
                            },
                        );
                    }
                }
                return Ok(resolved);
            }

            if current_obj_id.is_chunk() {
                return Err(NdnError::InvalidParam(format!(
                    "chunk {} does not support inner path",
                    current_obj_id.to_string()
                )));
            }

            pending_cache_keys.push(ResolveNextObjCacheKey {
                obj_id: current_obj_id.clone(),
                path: current_path.clone(),
            });

            let (next_obj_id, next_path, next_obj_str) = Self::resolve_next_obj_once(
                &current_obj_id,
                current_obj_str.as_str(),
                current_path.as_str(),
            )?;

            if let Some(rest_path) = next_path {
                let next_obj_str_for_next = match next_obj_str {
                    Some(next_obj_str) => next_obj_str,
                    None => self.get_object(&next_obj_id).await?,
                };
                current_obj_id = next_obj_id;
                current_obj_str = next_obj_str_for_next;
                current_path = rest_path;
                continue;
            }

            let resolved = (next_obj_id, None, next_obj_str);
            let mut cache = self.resolve_next_obj_cache.lock().await;
            for key in pending_cache_keys {
                cache.put(
                    &key.obj_id,
                    key.path.as_str(),
                    ResolveNextObjCacheValue {
                        next_obj_id: resolved.0.clone(),
                        next_path: resolved.1.clone(),
                        next_obj_str: resolved.2.clone(),
                    },
                );
            }
            return Ok(resolved);
        }
    }

    fn resolve_next_obj_once(
        obj_id: &ObjId,
        obj_str: &str,
        path: &str,
    ) -> NdnResult<(ObjId, Option<String>, Option<String>)> {
        if obj_id.is_dir_object() {
            let dir_obj: DirObject = load_named_obj(obj_str)?;
            let (segment, rest_path) = Self::split_first_segment(path)?;
            let item = dir_obj
                .get(&segment)
                .ok_or_else(|| NdnError::NotFound(format!("path not found: {}", segment)))?;
            match item {
                SimpleMapItem::ObjId(next_obj_id) => Ok((next_obj_id.clone(), rest_path, None)),
                SimpleMapItem::Object(_, _) | SimpleMapItem::ObjectJwt(_, _) => {
                    let (next_obj_id, next_obj_str) = item.get_obj_id()?;
                    Ok((next_obj_id, rest_path, Some(next_obj_str)))
                }
            }
        } else if obj_id.is_chunk_list() {
            //只消费1级
            unimplemented!()
        } else {
            let obj_json = load_named_object_from_obj_str(obj_str)?;
            let segments: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
            if segments.is_empty() {
                return Err(NdnError::InvalidParam("empty inner path".to_string()));
            }
            let mut last_err: Option<NdnError> = None;
            for i in (1..=segments.len()).rev() {
                let candidate = format!("/{}", segments[0..i].join("/"));
                match extract_objid_by_path(&obj_json, candidate.as_str()) {
                    Ok(next_obj_id) => {
                        let rest_path = if i < segments.len() {
                            Some(format!("/{}", segments[i..].join("/")))
                        } else {
                            None
                        };
                        return Ok((next_obj_id, rest_path, None));
                    }
                    Err(err) => last_err = Some(err),
                }
            }
            Err(last_err
                .unwrap_or_else(|| NdnError::NotFound(format!("objid path not found: {}", path))))
        }
    }
}

impl Default for NamedDataMgr {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "test_store_mgr.rs"]
mod test_store_mgr;

#[cfg(test)]
#[path = "test_store_init.rs"]
mod test_store_init;

#[cfg(test)]
#[path = "test_gc_host.rs"]
mod test_gc_host;
