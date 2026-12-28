#![allow(unused, dead_code)]

mod action_obj;
mod base_content;
mod chunk;
mod content_safety;
mod cyfs_http;
mod cyfs_dispatch;
pub use cyfs_dispatch::*;
mod dirobj;
mod eventobj;
mod footprintobj;
#[cfg(test)]
mod footprint_tests;
mod feedobj;
mod fileobj;
mod hash;
mod mailobj;
mod media_meta;
mod msgobj;
mod ndn_hint;
mod object;
mod prodobj;
mod record_common;
mod relation_obj;
#[cfg(test)]
mod record_tests;
mod simple_object_map;

//mod example;

pub use action_obj::*;
pub use base_content::*;
pub use chunk::*;
pub use content_safety::*;
pub use cyfs_http::*;
pub use dirobj::*;
pub use eventobj::*;
pub use footprintobj::*;
pub use feedobj::*;
pub use fileobj::*;
pub use hash::*;
pub use mailobj::*;
pub use media_meta::*;
pub use msgobj::*;
pub use ndn_hint::*;
pub use object::*;
pub use prodobj::*;
pub use record_common::{Money, Party, Place, Recipient, PARTY_RSVP, RECORD_MAX_IMAGES, RECORD_MAX_OBJECT_BYTES, RECORD_MAX_SAFE_INTEGER};
pub use relation_obj::*;
use reqwest::StatusCode;
pub use simple_object_map::*;
use std::future::Future;
use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;
use thiserror::Error;
use tokio::fs::OpenOptions;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use tokio::io::{BufReader, BufWriter, SeekFrom};

#[macro_use]
extern crate log;

#[derive(Error, Debug)]
pub enum NdnError {
    #[error("internal error: {0}")]
    Internal(String),
    #[error("invalid object id format: {0}")]
    InvalidId(String),
    #[error("invalid object link: {0}")]
    InvalidLink(String),
    #[error("object not found: {0}")]
    NotFound(String),
    #[error("object not ready: {0}")]
    NotReady(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("verify chunk error: {0}")]
    VerifyError(String),
    #[error("I/O error: {0}")]
    IoError(String),
    #[error("db error: {0}")]
    DbError(String),
    /// SQLite engine failure, retaining both the primary and extended result
    /// codes so callers can distinguish contention from I/O or corruption.
    #[error("db error: {message} (SQLite code {code}, extended code {extended_code})")]
    SqliteError {
        code: i32,
        extended_code: i32,
        message: String,
    },
    #[error("chunk not completed: {0}")]
    InComplete(String),
    #[error("remote error: {0}")]
    RemoteError(String),
    #[error("decode error: {0}")]
    DecodeError(String),
    #[error("offset too large: {0}")]
    OffsetTooLarge(String),
    /// The content is over the limit the caller set; none of it was fetched.
    #[error("content too large: {0}")]
    TooLarge(String),
    #[error("invalid obj type: {0}")]
    InvalidObjType(String),

    #[error("invalid data: {0}")]
    InvalidData(String),

    #[error("invalid param: {0}")]
    InvalidParam(String),

    #[error("invalid state: {0}")]
    InvalidState(String),

    #[error("Permission denied: {0}")]
    PermissionDenied(String),

    #[error("Unsupported operation: {0}")]
    Unsupported(String),
}

impl NdnError {
    pub fn from_http_status(code: StatusCode, info: String) -> Self {
        match code {
            StatusCode::NOT_FOUND => NdnError::NotFound(info),
            StatusCode::INTERNAL_SERVER_ERROR => NdnError::Internal(info),
            _ => NdnError::RemoteError(format!("HTTP error: {} for {}", code, info)),
        }
    }

    pub fn is_not_found(&self) -> bool {
        matches!(self, NdnError::NotFound(_))
    }
}

pub type NdnResult<T> = std::result::Result<T, NdnError>;

impl From<std::io::Error> for NdnError {
    fn from(err: std::io::Error) -> Self {
        NdnError::IoError(err.to_string())
    }
}

pub const OBJ_TYPE_PKG: &str = "pkg"; // package
pub const OBJ_TYPE_FILE: &str = "cyfile";
pub const OBJ_TYPE_DIR: &str = "cydir";
pub const OBJ_TYPE_PATH: &str = "cypath";

pub const OBJ_TYPE_INCLUSION_PROOF: &str = "cyinc"; // curator -> creator: content inclusion proof (recommend JWT signed by curator)
pub const OBJ_TYPE_RELATION: &str = "cyrel";
pub const OBJ_TYPE_ACTION: &str = "cyact";

//pub const OBJ_TYPE_TRIE: &str = "cytrie"; // trie object map
//pub const OBJ_TYPE_TRIE_SIMPLE: &str = "cytrie-s"; // simple trie object map
//pub const OBJ_TYPE_OBJMAP: &str = "cymap-mtp"; // object map
pub const OBJ_TYPE_OBJMAP: &str = "cymap"; // simple object map
                                           //pub const OBJ_TYPE_LIST: &str = "cylist-mtree"; // object list
pub const OBJ_TYPE_LIST: &str = "cylist"; // simple object list
                                          //pub const OBJ_TYPE_CHUNK_LIST: &str = "cl"; // normal chunk list with variable size
pub const OBJ_TYPE_CHUNK_LIST: &str = "clist"; // simple chunk list with mixhash chunk
                                               //pub const OBJ_TYPE_CHUNK_LIST_FIX_SIZE: &str = "clist-fix"; // simple chunk list with fixed size
                                               //pub const OBJ_TYPE_CHUNK_LIST_SIMPLE_FIX_SIZE: &str = "cl-sf"; // simple chunk list with fixed size
pub const OBJ_TYPE_PACK: &str = "cypack"; // object set

pub const RELATION_TYPE_SAME: &str = "same";
pub const RELATION_TYPE_PART_OF: &str = "part_of";

pub const OBJ_TYPE_MSG: &str = "cymsg";
//TODO: reception for any object?
pub const OBJ_TYPE_RECEIPT: &str = "cyrece";

#[derive(Debug, Clone)]
pub enum NdnAction {
    PreFile,
    FileOK(ObjId, u64),
    ChunkOK(ChunkId, u64),
    PreDir,
    DirOK(ObjId, u64),
    Skip(u64),
}

impl ToString for NdnAction {
    fn to_string(&self) -> String {
        match self {
            NdnAction::PreFile => "PreFile".to_string(),
            NdnAction::FileOK(obj_id, size) => format!("FileOK {} ({})", obj_id.to_string(), size),
            NdnAction::ChunkOK(chunk_id, size) => {
                format!("ChunkOK {} ({})", chunk_id.to_string(), size)
            }
            NdnAction::PreDir => "PreDir".to_string(),
            NdnAction::DirOK(obj_id, size) => format!("DirOK {} ({})", obj_id.to_string(), size),
            NdnAction::Skip(size) => format!("Skip:{}", size),
        }
    }
}

pub enum ProgressCallbackResult {
    Continue, //default, continue to the next item
    Skip,     //skip the current item
    Stop,     //stop the process
}

impl ProgressCallbackResult {
    pub fn is_continue(&self) -> bool {
        match self {
            ProgressCallbackResult::Continue => true,
            ProgressCallbackResult::Skip => true,
            _ => false,
        }
    }

    pub fn is_skip(&self) -> bool {
        match self {
            ProgressCallbackResult::Skip => true,
            _ => false,
        }
    }
}
// PullProgressCallback(inner_path, action), return true if continue, false if stop
pub type NdnProgressCallback = Box<
    dyn FnMut(
            String,
            NdnAction,
        )
            -> Pin<Box<dyn Future<Output = NdnResult<ProgressCallbackResult>> + Send + 'static>>
        + Send,
>;

#[derive(Clone, Debug, PartialEq)]
pub enum StoreMode {
    //local file path and range, store in local file or named mgr?
    LocalFile(PathBuf, Range<u64>, bool),
    StoreInNamedMgr,
    NoStore,
}

impl Default for StoreMode {
    fn default() -> Self {
        Self::StoreInNamedMgr
    }
}

impl StoreMode {
    pub fn new_local() -> Self {
        return Self::LocalFile(PathBuf::new(), 0..0, false);
    }

    pub fn is_store_to_local(&self) -> bool {
        match self {
            StoreMode::LocalFile(_, _, _) => true,
            StoreMode::StoreInNamedMgr => false,
            StoreMode::NoStore => false,
        }
    }

    pub fn gen_sub_store_mode(&self, sub_item_name: &String) -> Self {
        match self {
            StoreMode::LocalFile(local_path, range, need_pull_to_named_mgr) => {
                StoreMode::LocalFile(
                    local_path.clone().join(sub_item_name),
                    0..0,
                    *need_pull_to_named_mgr,
                )
            }
            _ => self.clone(),
        }
    }

    pub fn need_store_to_named_mgr(&self) -> bool {
        match self {
            StoreMode::LocalFile(_, _, need_pull_to_named_mgr) => *need_pull_to_named_mgr,
            StoreMode::StoreInNamedMgr => true,
            StoreMode::NoStore => false,
        }
    }

    pub async fn open_local_writer(&self) -> NdnResult<ChunkWriter> {
        match self {
            StoreMode::LocalFile(local_file_path, range, _) => {
                if let Some(parent) = local_file_path.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        NdnError::IoError(format!("Failed to create directory: {}", e))
                    })?;
                }

                let mut local_file = OpenOptions::new()
                    .write(true)
                    .open(&local_file_path)
                    .await
                    .map_err(|e| {
                        warn!("open_chunk_writer: open file failed! {}", e.to_string());
                        NdnError::IoError(e.to_string())
                    })?;
                if range.start != 0 {
                    local_file.seek(SeekFrom::Start(range.start)).await?;
                }
                return Ok(Box::pin(local_file));
            }
            StoreMode::StoreInNamedMgr => {
                return Err(NdnError::InvalidState("not a local file".to_string()));
            }
            StoreMode::NoStore => {
                return Err(NdnError::InvalidState("not a local file".to_string()));
            }
        }
    }
}

///Named File System path representation
#[derive(Debug, Clone)]
pub struct NfsPath(pub String);

impl NfsPath {
    pub fn new(path: impl Into<String>) -> Self {
        Self(path.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Return non-empty path components split by `/`.
    /// Example: `/a/b/` -> ["a", "b"], `/` -> []
    pub fn components(&self) -> Vec<&str> {
        self.0.split('/').filter(|s| !s.is_empty()).collect()
    }

    /// Split path into parent and name components
    pub fn split_parent_name(&self) -> Option<(NfsPath, String)> {
        let path = self.0.trim_end_matches('/');
        if path.is_empty() || path == "/" {
            return None;
        }
        let last_slash = path.rfind('/')?;
        let parent = if last_slash == 0 {
            "/".to_string()
        } else {
            path[..last_slash].to_string()
        };
        let name = path[last_slash + 1..].to_string();
        if name.is_empty() {
            None
        } else {
            Some((NfsPath(parent), name))
        }
    }

    pub fn is_root(&self) -> bool {
        let s = self.0.trim_end_matches('/');
        s.is_empty() || s == "/"
    }
}

fn is_descendant_path(potential_child: &String, potential_parent: &String) -> bool {
    let child = potential_child.as_str().trim_end_matches('/');
    let parent = potential_parent.as_str().trim_end_matches('/');

    if child.len() <= parent.len() {
        return false;
    }

    child.starts_with(parent)
        && (child.as_bytes().get(parent.len()) == Some(&b'/') || parent == "/")
}

pub enum KnownStandardObject {
    Dir(DirObject, String),
    File(FileObject, String),
    ChunkList(ChunkList, String),
    Msg(MsgObject, String),
    Feed(FeedObject, String),
    Product(ProductObject, String),
    Order(OrderObject, String),
    Event(EventObject, String),
    Footprint(FootprintObject, String),
    Mail(MailObject, String),
}

/// Claims of a named object stored as JSON or as a JWT.
fn obj_data_claims(obj_type: &str, obj_data: &str) -> NdnResult<serde_json::Value> {
    if obj_data.trim_start().starts_with('{') {
        serde_json::from_str(obj_data).map_err(|e| {
            NdnError::InvalidParam(format!("parse {obj_type} object from json failed: {e}"))
        })
    } else {
        name_lib::decode_jwt_claim_without_verify(obj_data).map_err(|e| {
            NdnError::InvalidParam(format!("parse {obj_type} object from jwt failed: {e}"))
        })
    }
}

fn parse_known<T: serde::de::DeserializeOwned>(obj_type: &str, obj_data: &str) -> NdnResult<T> {
    serde_json::from_value(obj_data_claims(obj_type, obj_data)?)
        .map_err(|e| NdnError::InvalidParam(format!("parse {obj_type} object failed: {e}")))
}

impl KnownStandardObject {
    pub fn from_obj_data(obj_id: &ObjId, obj_data: &str) -> NdnResult<Self> {
        let obj_type = obj_id.obj_type.as_str();

        match obj_type {
            OBJ_TYPE_DIR => Ok(KnownStandardObject::Dir(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_FILE => Ok(KnownStandardObject::File(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_CHUNK_LIST => {
                let chunk_list = ChunkList::from_json(obj_data)?;
                return Ok(KnownStandardObject::ChunkList(
                    chunk_list,
                    obj_data.to_string(),
                ));
            }
            OBJ_TYPE_MSG => {
                let value = if obj_data.trim_start().starts_with('{') {
                    serde_json::from_str(obj_data).map_err(|e| {
                        NdnError::InvalidParam(format!("parse msg object from json failed: {}", e))
                    })?
                } else {
                    name_lib::decode_jwt_claim_without_verify(obj_data).map_err(|e| {
                        NdnError::InvalidParam(format!("parse msg object from jwt failed: {}", e))
                    })?
                };
                let msg: MsgObject = serde_json::from_value(value).map_err(|e| {
                    NdnError::InvalidParam(format!("parse msg object failed: {}", e))
                })?;
                return Ok(KnownStandardObject::Msg(msg, obj_data.to_string()));
            }
            OBJ_TYPE_FEED => Ok(KnownStandardObject::Feed(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_PRODUCT => Ok(KnownStandardObject::Product(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_ORDER => Ok(KnownStandardObject::Order(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_EVENT => Ok(KnownStandardObject::Event(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_FOOTPRINT => Ok(Self::Footprint(FootprintObject::from_obj_data_checked(obj_id, obj_data)?, obj_data.to_string())),
            OBJ_TYPE_MAIL => Ok(KnownStandardObject::Mail(parse_known(obj_type, obj_data)?, obj_data.to_string())),
            _ => {
                return Err(NdnError::InvalidParam(format!(
                    "Unknown object type: {}",
                    obj_type
                )));
            }
        }
    }

    /// Everything the object keeps alive: its children, and through the
    /// children embedded in its text whatever those keep, since an embedded
    /// child need not be stored on its own.
    pub fn retained_objs(&self) -> NdnResult<Vec<ObjId>> {
        let mut retained = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut pending = std::collections::VecDeque::from(self.get_child_objs()?);
        while let Some((id, body)) = pending.pop_front() {
            if !seen.insert(id.to_string()) {
                continue;
            }
            if let Some(Ok(known)) = body.map(|body| Self::from_obj_data(&id, &body)) {
                pending.extend(known.get_child_objs().unwrap_or_default());
            }
            retained.push(id);
        }
        Ok(retained)
    }

    //应该返回一个迭代器?
    pub fn get_child_objs(&self) -> NdnResult<Vec<(ObjId, Option<String>)>> {
        match self {
            KnownStandardObject::Dir(dir_obj, dir_obj_str) => {
                let mut child_objs = Vec::new();
                for (_sub_name, sub_item) in dir_obj.iter() {
                    let (obj_id, obj_str) = sub_item.get_obj_id()?;
                    if obj_str.len() > 0 {
                        child_objs.push((obj_id, Some(obj_str)));
                    } else {
                        child_objs.push((obj_id, None));
                    }
                }
                return Ok(child_objs);
            }
            KnownStandardObject::File(file_obj, file_obj_str) => {
                let content_id = ObjId::new(file_obj.content.as_str())?;
                return Ok(vec![(content_id, None)]);
            }
            KnownStandardObject::ChunkList(chunk_list, chunk_list_str) => {
                let mut child_objs = Vec::new();
                for chunk_id in chunk_list.body.iter() {
                    child_objs.push((chunk_id.to_obj_id(), None));
                }
                return Ok(child_objs);
            }
            // A message's children are the data objects it carries (attachments);
            // replied-to / related messages are references, not content.
            KnownStandardObject::Msg(msg, _) => {
                return Ok(msg
                    .content
                    .refs
                    .iter()
                    .filter_map(|r| match &r.target {
                        RefTarget::DataObj { obj_id, .. } => Some((obj_id.clone(), None)),
                        RefTarget::ServiceDid { .. } => None,
                    })
                    .collect());
            }
            // An announcement keeps what it wraps, its cover and media; `base_on`
            // and `references` point at other announcements.
            KnownStandardObject::Feed(feed, _) => Ok(feed.child_objs().into_iter().map(|id| (id, None)).collect()),
            KnownStandardObject::Product(obj, _) => Ok(obj.child_objs().into_iter().map(|id| (id, None)).collect()),
            KnownStandardObject::Order(obj, _) => Ok(obj.child_objs().into_iter().map(|id| (id, None)).collect()),
            KnownStandardObject::Event(obj, _) => Ok(obj.child_objs().into_iter().map(|id| (id, None)).collect()),
            Self::Footprint(obj, _) => Ok(obj.child_objs().into_iter().map(|id| (id, None)).collect()),
            KnownStandardObject::Mail(obj, _) => Ok(obj.child_objs().into_iter().map(|id| (id, None)).collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn msg_object_children_are_its_data_refs() {
        let attachment = ObjId::new("cyfile:0123456789abcdef0123456789abcdef").unwrap();
        let mut msg = MsgObject::default();
        msg.content.refs = vec![
            RefItem {
                role: RefRole::Input,
                target: RefTarget::DataObj { obj_id: attachment.clone(), uri_hint: None },
                label: None,
            },
            RefItem {
                role: RefRole::Context,
                target: RefTarget::ServiceDid { did: name_lib::DID::from_str("did:web:svc.example.com").unwrap() },
                label: None,
            },
        ];
        msg.thread.reply_to = Some(ObjId::new("cymsg:00112233445566778899aabbccddeeff").unwrap());
        let value = serde_json::to_value(&msg).unwrap();
        let (msg_id, msg_str) = try_build_named_object_by_json(OBJ_TYPE_MSG, &value).unwrap();
        let known = KnownStandardObject::from_obj_data(&msg_id, &msg_str).unwrap();
        let children: Vec<ObjId> = known.get_child_objs().unwrap().into_iter().map(|(id, _)| id).collect();
        assert_eq!(children, vec![attachment]);
    }

    #[test]
    fn embedded_children_are_retained_and_named_by_the_directory_id() {
        let mut file = FileObject::default();
        file.content = "sha256:0123456789abcdef0123456789abcdef".to_string();
        let (file_id, file_str) = file.gen_obj_id();
        let mut dir = DirObject::new(Some("d".to_string()));
        dir.object_map.insert(
            "f".to_string(),
            SimpleMapItem::Object(OBJ_TYPE_FILE.to_string(), serde_json::from_str(&file_str).unwrap()),
        );
        let (dir_id, canonical) = dir.gen_obj_id().unwrap();
        let embedded = serde_json::to_string(&dir).unwrap();
        assert_ne!(embedded, canonical);
        for text in [&canonical, &embedded] {
            verify_object_content(&dir_id, text).unwrap();
        }
        let retained = KnownStandardObject::from_obj_data(&dir_id, &embedded).unwrap().retained_objs().unwrap();
        assert_eq!(retained, vec![file_id.clone(), ObjId::new(&file.content).unwrap()]);

        let other = DirObject::new(Some("other".to_string())).gen_obj_id().unwrap().0;
        assert!(matches!(verify_object_content(&other, &embedded), Err(NdnError::InvalidId(_))));
        let list = ChunkList::from_chunk_list(vec![ChunkId::from_mix_hash_result(5, &[1; 32], ChunkType::Mix256)]).unwrap();
        let (list_id, list_str) = list.gen_obj_id();
        verify_object_content(&list_id, &list_str).unwrap();
        assert!(verify_object_content(&list_id, "[]").is_err());
        assert!(verify_object_content(&file_id, &list_str).is_err());
    }

    #[test]
    fn test_nfs_path_split() {
        let path = NfsPath::new("/foo/bar/baz");
        let (parent, name) = path.split_parent_name().unwrap();
        assert_eq!(parent.as_str(), "/foo/bar");
        assert_eq!(name, "baz");

        let root_child = NfsPath::new("/foo");
        let (parent, name) = root_child.split_parent_name().unwrap();
        assert_eq!(parent.as_str(), "/");
        assert_eq!(name, "foo");

        let root = NfsPath::new("/");
        assert!(root.split_parent_name().is_none());
        assert!(root.is_root());

        assert_eq!(
            NfsPath::new("/foo/bar/baz").components(),
            vec!["foo", "bar", "baz"]
        );
        assert_eq!(NfsPath::new("/").components(), Vec::<&str>::new());
    }

    #[test]
    fn test_is_descendant_path() {
        assert!(is_descendant_path(
            &"/a/b/c".to_string(),
            &"/a/b".to_string()
        ));
        assert!(is_descendant_path(&"/a/b/c".to_string(), &"/a".to_string()));
        assert!(is_descendant_path(&"/a/b".to_string(), &"/".to_string()));
        assert!(!is_descendant_path(
            &"/a/b".to_string(),
            &"/a/b".to_string()
        ));
        assert!(!is_descendant_path(
            &"/a/bc".to_string(),
            &"/a/b".to_string()
        ));
    }
}
