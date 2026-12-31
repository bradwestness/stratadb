//! Pull-model change-feed engine backed directly by partition commit logs and archives (`I8`).
//!
//! Every partition's replicated commit log (plus its archived object-store segments) *is* its
//! ordered change feed. Consumers pull strictly committed mutations in `LogPosition` order with
//! exact delete before-images (`I14`), `1 s` heartbeats advancing past barriers/noops, transparent
//! `PositionExpired` detection when history ages out, and `LineageEvent` markers strictly after
//! all parent records `<= seal_position`.

mod balancer;
mod checkpoints;
mod cursor;
mod decode;
pub mod dispatcher;
mod handoff;
mod leases;
mod poison;
#[cfg(test)]
mod processor_tests;
mod reader;
#[cfg(test)]
mod tests;

use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition, StoreError};
use thiserror::Error;

use crate::coord::CoordError;
use crate::doc::{DeleteReason, DocumentExpiry, DocumentVersion};

pub use balancer::{
    MonotonicLivenessTracker, OnPositionExpired, RebalanceAction, apply_position_expired_policy,
    plan_rebalance_action,
};
pub use checkpoints::{
    consumer_checkpoints_path, load_consumer_checkpoints, save_consumer_checkpoints,
};
pub use cursor::{CursorSet, HandoffSegment};
pub use decode::{DecodedFeedEntry, decode_log_entry};
pub use dispatcher::{
    AckOutcome, AckTracker, CompetingDispatcher, ConsumerWindowState, DEFAULT_DISPATCH_WINDOW_SIZE,
    DEFAULT_VISIBILITY_TIMEOUT, DeliveryCountEntry, DispatchMetricsSnapshot, DispatchMode,
    DispatcherConfig, LeasedRecord, MAX_ACK_BITMAP_BITS, MAX_DISPATCH_WINDOW_SIZE, NackOutcome,
    PendingDeadLetter, RecordId, load_consumer_window_state, save_consumer_window_state,
};
pub use handoff::SnapshotHandoffBuilder;
pub use leases::{
    DeliveryAttempt, GapRecord, InstanceHeartbeatDoc, LEASE_EXPIRY_WINDOW, LEASE_RENEW_INTERVAL,
    LeaseDoc, MAX_LEASE_GAP_HISTORY, ObservedInstance, ObservedLease, apply_split_lineage_batch,
    heartbeat_instance, lease_control_key, lease_init_key, lease_instance_key, lease_partition_key,
    list_instances, list_leases, release_instance_gracefully, seed_initial_leases,
    update_lease_cas,
};
pub use poison::{
    DEFAULT_HANDLER_MAX_ATTEMPTS, DeadLetterReplayReport, PoisonChangeDoc, PoisonDisposition,
    PoisonPolicy, PoisonReason, build_poison_doc, deadletter_idempotency_key, deadletter_key,
    record_delivery_failure, replay_dead_letters, write_dead_letter,
};
pub use reader::{
    FeedReadRequest, load_archived_entries_after, read_feed_batch, resolve_start_position,
};

/// Default idle/filter heartbeat interval on `StrataFeed.Subscribe` (`specs/proto.md`).
pub const DEFAULT_FEED_HEARTBEAT: Duration = Duration::from_secs(1);

/// Default maximum log entries scanned per pull batch when caller omits `max_batch_size`.
pub const DEFAULT_FEED_BATCH_SIZE: usize = 256;

/// Hard maximum log entries scanned per pull batch.
pub const MAX_FEED_BATCH_SIZE: usize = 1_024;

/// Starting position selector for a partition change-feed subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedStart {
    /// Start from position 0 (the first retained record of the partition).
    Beginning,
    /// Start from the partition's current `commit_index` (tail new mutations only).
    Latest,
    /// Resume strictly after `position` (delivers `position + 1` onward).
    AfterPosition(LogPosition),
}

/// Partition-scoped position cursor carried on change events and heartbeats.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedCursor {
    pub partition_id: String,
    pub epoch: Epoch,
    pub position: LogPosition,
}

/// Mutation payload carried by one [`FeedChange`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedChangeKind {
    Upsert {
        old_json: Option<Bytes>,
        new_json: Bytes,
        version: DocumentVersion,
        expiry: DocumentExpiry,
    },
    Delete {
        old_json: Bytes,
        version: DocumentVersion,
        reason: DeleteReason,
    },
}

/// One ordered committed mutation emitted on a partition's change feed (`I8`, `I14`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChange {
    pub cursor: FeedCursor,
    pub op_index: u32,
    pub key: Bytes,
    pub committed_at_micros: i64,
    pub previous_expiry: DocumentExpiry,
    pub kind: FeedChangeKind,
}

/// Lineage marker emitted strictly after all parent records `<= seal_position` (`I8`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LineageEvent {
    pub partition_id: String,
    pub seal_position: LogPosition,
    pub split_key: Bytes,
    pub child_partition_ids: Vec<String>,
}

/// One item emitted by a partition change-feed pull batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedItem {
    Change(FeedChange),
    Lineage(LineageEvent),
    Heartbeat(FeedCursor),
}

/// Result of reading one bounded batch from a partition's change feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedReadBatch {
    pub items: Vec<FeedItem>,
    pub last_position: LogPosition,
    pub last_epoch: Epoch,
    /// `true` once `LogRecord::Seal` has been delivered; no further parent entries follow.
    pub sealed: bool,
}

/// Errors returned while reading or decoding a partition change feed.
#[derive(Debug, Error)]
pub enum FeedError {
    #[error(
        "requested feed position predates retained history (earliest available: {})",
        earliest_available.0
    )]
    PositionExpired { earliest_available: LogPosition },
    #[error("node does not serve partition {partition_id:?}")]
    NotServing { partition_id: String },
    #[error("invalid feed request: {0}")]
    InvalidRequest(String),
    #[error("feed codec error: {0}")]
    Codec(String),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("archive read error: {0}")]
    Archive(String),
    #[error("history scan exceeded maximum of {max_entries} log entries")]
    ScanLimitExceeded { max_entries: u64 },
}
