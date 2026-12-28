use ndn_lib::ObjId;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::time::Duration;

/// Pin scope: how a pin protects the target and its children.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PinScope {
    /// Lock self + expand children recursively.
    Recursive,
    /// Lock self + block any cascade through self (hard barrier).
    Skeleton,
    /// Lock self only; no effect on children expansion.
    Lease,
}

impl PinScope {
    pub fn as_str(&self) -> &'static str {
        match self {
            PinScope::Recursive => "recursive",
            PinScope::Skeleton => "skeleton",
            PinScope::Lease => "lease",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "recursive" => Some(PinScope::Recursive),
            "skeleton" => Some(PinScope::Skeleton),
            "lease" => Some(PinScope::Lease),
            _ => None,
        }
    }
}

impl fmt::Display for PinScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One place of a file system that holds an object: `inode_id` and `field_tag`
/// name the place, their meaning is up to the file system.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FsAnchor {
    pub obj_id: ObjId,
    pub inode_id: u64,
    pub field_tag: u32,
}

/// Minimal per-anchor completeness for P0 (root-level only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CascadeStateP0 {
    /// Anchor registered but root object is still shadow / not arrived.
    Pending,
    /// Root object is present; subtree completeness is NOT guaranteed in P0.
    Materializing,
}

impl CascadeStateP0 {
    pub fn as_str(&self) -> &'static str {
        match self {
            CascadeStateP0::Pending => "Pending",
            CascadeStateP0::Materializing => "Materializing",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "Pending" => Some(CascadeStateP0::Pending),
            "Materializing" => Some(CascadeStateP0::Materializing),
            _ => None,
        }
    }
}

impl fmt::Display for CascadeStateP0 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Edge operation in outbox / apply_edge messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EdgeOp {
    Add,
    Remove,
}

impl EdgeOp {
    pub fn as_str(&self) -> &'static str {
        match self {
            EdgeOp::Add => "add",
            EdgeOp::Remove => "remove",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "add" => Some(EdgeOp::Add),
            "remove" => Some(EdgeOp::Remove),
            _ => None,
        }
    }
}

/// A cross-bucket edge message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeMsg {
    pub op: EdgeOp,
    /// The child being referenced.
    pub referee: ObjId,
    /// The parent doing the referencing.
    pub referrer: ObjId,
    /// Epoch of the declaring bucket.
    pub target_epoch: u64,
}

/// Outbox entry read from DB.
#[derive(Debug, Clone)]
pub struct OutboxEntry {
    pub seq: i64,
    pub msg: EdgeMsg,
    pub attempts: u32,
    pub next_try_at: u64,
    pub created_at: u64,
}

/// Object state in the GC model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ItemState {
    Present,
    Shadow,
}

impl ItemState {
    pub fn as_str(&self) -> &'static str {
        match self {
            ItemState::Present => "present",
            ItemState::Shadow => "shadow",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "present" => Some(ItemState::Present),
            "shadow" => Some(ItemState::Shadow),
            _ => None,
        }
    }

    pub fn is_present(&self) -> bool {
        matches!(self, ItemState::Present)
    }
}

impl fmt::Display for ItemState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Pin request parameters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PinRequest {
    pub obj_id: ObjId,
    pub owner: String,
    pub scope: PinScope,
    /// TTL in seconds. `None` means no expiration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_secs: Option<u64>,
}

impl PinRequest {
    pub fn ttl(&self) -> Option<Duration> {
        self.ttl_secs.map(Duration::from_secs)
    }
}

/// One pin row, as listed by owner (reconcile of external retention indexes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinInfo {
    pub obj_id: ObjId,
    pub owner: String,
    pub scope: PinScope,
    pub created_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

/// Debug info for expand state inspection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExpandDebug {
    pub obj_id: ObjId,
    pub state: ItemState,
    pub eviction_class: u32,
    pub children_expanded: bool,
    pub fs_anchor_count: u32,
    pub incoming_refs_count: u32,
    pub has_recursive_pin: bool,
    pub has_skeleton_pin: bool,
    pub has_lease_pin: bool,
    pub owned_bytes: u64,
    pub logical_size: u64,
    pub last_access_time: u64,
}

/// What an eviction removed.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GcReport {
    /// Eviction stopped before it was done, because new references had not
    /// reached the objects they protect. Whatever is left has to wait for a
    /// later round.
    #[serde(default)]
    pub deferred: bool,
    pub freed_bytes: u64,
    pub evicted_objects: u64,
    pub evicted_chunks: u64,
    pub skipped_protected: u64,
}

/// One maintenance round of the GC host (`NamedDataMgr::maintenance_round`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MaintenanceReport {
    pub edges_delivered: u64,
    pub edges_retried: u64,
    pub pins_expired: u64,
    pub gc: GcReport,
}
