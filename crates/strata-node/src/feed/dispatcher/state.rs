//! Durable competing-consumer window state and CAS object-store persistence.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{LogPosition, ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use super::bitmap::AckTracker;
use crate::feed::{FeedError, LineageEvent};

const MAX_SAVE_RETRIES: usize = 8;

/// Hard upper bound on serialized `ConsumerWindowState` object size (1 MiB).
pub const MAX_DISPATCH_STATE_BYTES: usize = 1_024 * 1_024;

/// Hard upper bound on persisted `delivery_counts` entries.
pub const MAX_DELIVERY_COUNT_ENTRIES: usize = 65_536;

/// Competing-consumer dispatch ordering mode (`Consume` RPC).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DispatchMode {
    /// Strict FIFO order per `group_depth` prefix (or per document key when `group_depth == 0`),
    /// with unlimited concurrent workers across distinct keys even on a single partition.
    #[default]
    KeySticky,
    /// Maximum parallelism across every record with at-least-once delivery and no key ordering.
    Unordered,
}

/// Unique identifier of one document change within a partition's commit log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RecordId {
    pub position: u64,
    pub op_index: u32,
}

/// Durable delivery attempt counter for one unacknowledged record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryCountEntry {
    pub position: u64,
    pub op_index: u32,
    pub attempts: u32,
}

/// Compact durable checkpoint state persisted per `(consumer_group, partition_id)` in object
/// storage at `gen-{g}/consumers/{ns}/{ks}/dispatch/{consumer_group}/{partition_id}.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerWindowState {
    pub partition_id: String,
    pub acked_floor: u64,
    #[serde(default)]
    pub acked_bitmap: Vec<u64>,
    #[serde(default)]
    pub partial_acked_ops: BTreeMap<u64, BTreeSet<u32>>,
    #[serde(default)]
    pub delivery_counts: Vec<DeliveryCountEntry>,
    #[serde(default)]
    pub dlq_total: u64,
    #[serde(default)]
    pub sealed_at: Option<u64>,
    #[serde(default)]
    pub split_key: Vec<u8>,
    #[serde(default)]
    pub child_partition_ids: Vec<String>,
}

fn validate_path_segment(label: &str, seg: &str) -> Result<(), FeedError> {
    if seg.is_empty() || seg.contains('/') || seg == "." || seg == ".." {
        return Err(FeedError::InvalidRequest(format!(
            "invalid {label} path segment {seg:?}"
        )));
    }
    Ok(())
}

impl ConsumerWindowState {
    /// Returns the object-store path `gen-{g}/consumers/{ns}/{ks}/dispatch/{consumer}/{pid}.json`.
    pub fn object_path(
        generation: NonZeroU64,
        namespace: &str,
        keyspace: &str,
        consumer_group: &str,
        partition_id: &str,
    ) -> Result<ObjectPath, FeedError> {
        validate_path_segment("namespace", namespace)?;
        validate_path_segment("keyspace", keyspace)?;
        validate_path_segment("consumer_group", consumer_group)?;
        validate_path_segment("partition_id", partition_id)?;
        ObjectPath::parse(format!(
            "gen-{generation}/consumers/{namespace}/{keyspace}/dispatch/{consumer_group}/{partition_id}.json"
        ))
        .map_err(|e| FeedError::InvalidRequest(e.to_string()))
    }

    /// Reconstructs the [`LineageEvent`] if this persisted state recorded a partition seal.
    #[must_use]
    pub fn to_lineage(&self, partition_id: &str) -> Option<LineageEvent> {
        self.sealed_at.map(|seal_pos| LineageEvent {
            partition_id: partition_id.to_owned(),
            seal_position: LogPosition(seal_pos),
            split_key: Bytes::from(self.split_key.clone()),
            child_partition_ids: self.child_partition_ids.clone(),
        })
    }

    /// Builds a deduplicated map of unacknowledged delivery attempt counts (taking max on duplicates).
    #[must_use]
    pub fn unacked_delivery_counts(&self, tracker: &AckTracker) -> BTreeMap<RecordId, u32> {
        let mut counts = BTreeMap::new();
        for entry in &self.delivery_counts {
            let id = RecordId {
                position: entry.position,
                op_index: entry.op_index,
            };
            if !tracker.is_acked(id) {
                let slot = counts.entry(id).or_insert(0);
                *slot = (*slot).max(entry.attempts);
            }
        }
        counts
    }

    /// Builds a serializable snapshot from active dispatcher state parts.
    #[must_use]
    pub fn from_parts(
        partition_id: &str,
        tracker: &AckTracker,
        delivery_counts: &BTreeMap<RecordId, u32>,
        dlq_total: u64,
        lineage: Option<&LineageEvent>,
    ) -> Self {
        let floor = tracker.acked_floor();
        let entries = delivery_counts
            .iter()
            .filter(|(id, _)| id.position > floor && !tracker.is_acked(**id))
            .map(|(id, &attempts)| DeliveryCountEntry {
                position: id.position,
                op_index: id.op_index,
                attempts,
            })
            .collect();
        Self {
            partition_id: partition_id.to_owned(),
            acked_floor: floor,
            acked_bitmap: tracker.acked_bitmap().to_vec(),
            partial_acked_ops: tracker.partial_acked_ops().clone(),
            delivery_counts: entries,
            dlq_total,
            sealed_at: lineage.map(|l| l.seal_position.0),
            split_key: lineage.map_or_default(|l| l.split_key.to_vec()),
            child_partition_ids: lineage.map_or_default(|l| l.child_partition_ids.clone()),
        }
    }

    /// Validates bounded cardinality of persisted fields before use.
    pub fn validate(&self) -> Result<(), FeedError> {
        if self.delivery_counts.len() > MAX_DELIVERY_COUNT_ENTRIES {
            return Err(FeedError::Codec(format!(
                "persisted delivery_counts length {} exceeds limit {MAX_DELIVERY_COUNT_ENTRIES}",
                self.delivery_counts.len()
            )));
        }
        let _ = AckTracker::from_state(self)?;
        Ok(())
    }

    /// Monotonically merges `other` into `self` (union of acked bits, max `acked_floor`,
    /// max `delivery_counts`, max `dlq_total`, preserving seal metadata).
    pub fn merge_from(&mut self, other: &Self) -> Result<(), FeedError> {
        let mut tracker = AckTracker::from_state(self)?;
        let other_tracker = AckTracker::from_state(other)?;
        tracker.merge_from(&other_tracker)?;

        self.acked_floor = tracker.acked_floor();
        self.acked_bitmap = tracker.acked_bitmap().to_vec();
        self.partial_acked_ops = tracker.partial_acked_ops().clone();
        self.dlq_total = self.dlq_total.max(other.dlq_total);
        if self.sealed_at.is_none() && other.sealed_at.is_some() {
            self.sealed_at = other.sealed_at;
            self.split_key.clone_from(&other.split_key);
            self.child_partition_ids
                .clone_from(&other.child_partition_ids);
        } else if self.split_key.is_empty() && !other.split_key.is_empty() {
            self.split_key.clone_from(&other.split_key);
        }

        let mut merged_counts: BTreeMap<RecordId, u32> = BTreeMap::new();
        for entry in self.delivery_counts.iter().chain(&other.delivery_counts) {
            let id = RecordId {
                position: entry.position,
                op_index: entry.op_index,
            };
            if !tracker.is_acked(id) {
                let slot = merged_counts.entry(id).or_insert(0);
                *slot = (*slot).max(entry.attempts);
            }
        }
        self.delivery_counts = merged_counts
            .into_iter()
            .map(|(id, attempts)| DeliveryCountEntry {
                position: id.position,
                op_index: id.op_index,
                attempts,
            })
            .collect();
        Ok(())
    }
}

/// Loads persisted [`ConsumerWindowState`] for `(consumer_group, partition_id)`, returning `None`
/// when no state object has been written yet.
pub async fn load_consumer_window_state<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
    partition_id: &str,
) -> Result<Option<(ConsumerWindowState, VersionToken)>, FeedError> {
    load_consumer_window_state_inner(
        store,
        generation,
        namespace,
        keyspace,
        consumer_group,
        partition_id,
        false,
    )
    .await
}

async fn load_consumer_window_state_inner<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
    partition_id: &str,
    for_readback: bool,
) -> Result<Option<(ConsumerWindowState, VersionToken)>, FeedError> {
    let path = ConsumerWindowState::object_path(
        generation,
        namespace,
        keyspace,
        consumer_group,
        partition_id,
    )?;
    let range = Some(0..MAX_DISPATCH_STATE_BYTES as u64 + 1);
    let res = if for_readback {
        store.get_for_readback(&path, range).await
    } else {
        store.get(&path, range).await
    };
    match res {
        Ok(obj) => {
            if obj.bytes.len() > MAX_DISPATCH_STATE_BYTES {
                return Err(FeedError::Codec(format!(
                    "dispatch state object ({} bytes) exceeds limit {MAX_DISPATCH_STATE_BYTES}",
                    obj.bytes.len()
                )));
            }
            let state: ConsumerWindowState = serde_json::from_slice(&obj.bytes)
                .map_err(|e| FeedError::Codec(format!("decode dispatch state: {e}")))?;
            state.validate()?;
            Ok(Some((state, obj.token)))
        }
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// Atomically persists [`ConsumerWindowState`] using optimistic CAS with monotonic merge on
/// conflict, returning the new merged state and [`VersionToken`].
pub async fn save_consumer_window_state<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
    state: &ConsumerWindowState,
    mut expected_token: Option<VersionToken>,
) -> Result<(ConsumerWindowState, VersionToken), FeedError> {
    let path = ConsumerWindowState::object_path(
        generation,
        namespace,
        keyspace,
        consumer_group,
        &state.partition_id,
    )?;
    let mut candidate = state.clone();
    for _ in 0..MAX_SAVE_RETRIES {
        let mode = expected_token
            .clone()
            .map_or(PutMode::Create, PutMode::Update);
        let body = Bytes::from(
            serde_json::to_vec(&candidate)
                .map_err(|e| FeedError::Codec(format!("encode dispatch state: {e}")))?,
        );
        match store.put(&path, body, mode).await {
            Ok(stored) => return Ok((candidate, stored.token)),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                let Some((remote, remote_tok)) = load_consumer_window_state_inner(
                    store,
                    generation,
                    namespace,
                    keyspace,
                    consumer_group,
                    &state.partition_id,
                    true,
                )
                .await?
                else {
                    expected_token = None;
                    continue;
                };
                if remote == candidate {
                    return Ok((remote, remote_tok));
                }
                candidate.merge_from(&remote)?;
                expected_token = Some(remote_tok);
            }
            Err(err @ StoreError::Indeterminate(_)) => {
                let read = load_consumer_window_state_inner(
                    store,
                    generation,
                    namespace,
                    keyspace,
                    consumer_group,
                    &state.partition_id,
                    true,
                )
                .await
                .map_err(|_| FeedError::from(err.clone()))?;
                if let Some((remote, remote_tok)) = read
                    && remote == candidate
                {
                    return Ok((remote, remote_tok));
                }
                return Err(err.into());
            }
            Err(err) => return Err(err.into()),
        }
    }
    Err(FeedError::InvalidRequest(
        "concurrent competing-consumer state CAS conflict after retries".to_owned(),
    ))
}
