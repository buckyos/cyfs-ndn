//! §11: key and quota events. Delivery is the host's business; events are best
//! effort, never part of a transaction.

use crate::types::{BucketId, PoolKind};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyChange {
    Written,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BucketEvent {
    /// What a reader of `key` sees changed. Only a reminder: read the key again.
    KeyChanged { bucket_id: BucketId, key: String, change: KeyChange },
    QuotaWarning {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bucket_id: Option<BucketId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pool_kind: Option<PoolKind>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pool_id: Option<String>,
        percent: u64,
        usage: u64,
        limit: u64,
    },
}

pub trait EventSink: Send + Sync {
    fn emit(&self, event: BucketEvent);
}
