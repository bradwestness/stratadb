//! Partition state tracking, split-child enqueueing, and batch recording helpers for
//! [`super::StrataClient::snapshot_with_handoff`].

use std::collections::{BTreeSet, VecDeque};

use bytes::Bytes;
use strata_node::feed::SnapshotHandoffBuilder;
use strata_proto::v1;
use strata_substrate::LogPosition;

use crate::error::ClientError;
use crate::routing::{CachedRoutingTable, PartitionRouteEntry};
use crate::types::Document;
use crate::wire::doc_from_proto;

use super::super::retry::PendingToken;

pub(super) struct SnapshotPartitionState {
    pub(super) partition_id: String,
    pub(super) endpoint: String,
    pub(super) batch_size: u32,
    pub(super) resume_after: Option<Bytes>,
    pub(super) prev_resume: Option<Bytes>,
    pub(super) consecutive_unauth: u32,
    pub(super) consecutive_errors: u32,
    pub(super) truncated_retries: u32,
    pub(super) immediate_redirects: u32,
    pub(super) last_token: Option<String>,
    pub(super) pending_fresh_token: PendingToken,
}

impl SnapshotPartitionState {
    pub(super) fn new(
        part: &PartitionRouteEntry,
        endpoint: String,
        batch_size: u32,
        initial_resume_after: Option<Bytes>,
    ) -> Self {
        Self {
            partition_id: part.partition_id.clone(),
            endpoint,
            batch_size,
            resume_after: initial_resume_after.clone(),
            prev_resume: initial_resume_after,
            consecutive_unauth: 0,
            consecutive_errors: 0,
            truncated_retries: 0,
            immediate_redirects: 0,
            last_token: None,
            pending_fresh_token: PendingToken::Fetch,
        }
    }

    pub(super) fn reset_progress_counters(&mut self) {
        self.consecutive_unauth = 0;
        self.consecutive_errors = 0;
        self.immediate_redirects = 0;
    }
}

pub(super) fn enqueue_split_children(
    fresh: &CachedRoutingTable,
    parent: &PartitionRouteEntry,
    completed: &BTreeSet<String>,
    queue: &mut VecDeque<PartitionRouteEntry>,
) -> Result<(), ClientError> {
    let start = parent.min_key.as_ref();
    let end = (!parent.max_key.is_empty()).then_some(parent.max_key.as_ref());
    let mut children: Vec<PartitionRouteEntry> = fresh
        .overlapping_partitions_range(start, end)
        .into_iter()
        .filter(|c| {
            !completed.contains(&c.partition_id)
                && !queue.iter().any(|q| q.partition_id == c.partition_id)
        })
        .cloned()
        .collect();
    if children.is_empty() {
        return Err(ClientError::Internal {
            message: format!(
                "snapshot split recovery found no covering child partitions for {:?}",
                parent.partition_id
            ),
        });
    }
    children.reverse();
    for child in children {
        queue.push_front(child);
    }
    Ok(())
}

pub(super) fn record_snapshot_batch(
    state: &mut SnapshotPartitionState,
    batch: v1::SnapshotBatch,
    builder: &mut SnapshotHandoffBuilder,
    documents: &mut Vec<Document>,
) -> Result<bool, ClientError> {
    let snap_pos = LogPosition(batch.snapshot_position.map_or(0, |v| v.position));
    let last_key = batch
        .documents
        .last()
        .map(|d| d.encoded_key.clone())
        .or_else(|| (!batch.resume_after.is_empty()).then(|| batch.resume_after.clone()));
    builder.record_batch(
        &state.partition_id,
        state.prev_resume.as_deref(),
        last_key.as_deref(),
        snap_pos,
        batch.done,
    );
    for d in batch.documents {
        documents.push(doc_from_proto(d)?);
    }
    if last_key.is_some() {
        state.prev_resume.clone_from(&last_key);
        state.resume_after = last_key;
    }
    Ok(batch.done)
}
