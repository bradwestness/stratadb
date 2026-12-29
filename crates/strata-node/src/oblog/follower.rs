//! Warm non-quorum `memory-object` follower state machine and failover prioritization (`O2`).
//!
//! Warm followers (`0..=2`, default `1`, listed in `head.followers`) tail strictly committed
//! `STLE` frames from the partition owner via `Follow` streams to maintain a hot in-memory
//! read cache for sub-millisecond `EVENTUAL` reads and near-instant failover without joining
//! write quorums or serving uncommitted entries.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::archive::ArchivePartition;
use crate::coord::{LivenessRecord, PartitionHead};
use crate::doc::{DocLogRecord, DocumentExpiry};
use crate::repl::{StleKind, decode_stle};

use super::{CommittedOblogFrame, OblogError, OblogOwner};

/// Default warm follower count for `memory-object` partitions (`specs/protocol.md` §6).
pub const DEFAULT_MEMORY_OBJECT_FOLLOWERS: usize = 1;

/// Maximum warm followers permitted for `memory-object` partitions (`0..=2`).
pub const MAX_MEMORY_OBJECT_FOLLOWERS: usize = 2;

/// One hot document cached by a `memory-object` warm follower for sub-ms `EVENTUAL` reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarmDocument {
    pub json: Bytes,
    pub epoch: Epoch,
    pub position: LogPosition,
    pub updated_at_micros: i64,
    pub expiry: DocumentExpiry,
}

/// Non-quorum `memory-object` warm follower tailing committed `STLE` frames (`O2`).
///
/// Guarantees:
/// - Applies strictly committed frames (`position <= commit_index`) in contiguous order.
/// - Rejects uncommitted frames, gaps, epoch regressions, wrong-partition frames, and bad CRCs.
/// - Never participates in write quorums or acknowledges writes.
#[derive(Clone, Debug)]
pub struct OblogFollower {
    partition_id: String,
    partition_frame_id: u64,
    applied_epoch: Epoch,
    applied_position: LogPosition,
    commit_index: LogPosition,
    hot_docs: BTreeMap<Bytes, WarmDocument>,
    committed: Vec<CommittedOblogFrame>,
}

impl OblogFollower {
    /// Creates an empty warm follower for `partition_id`.
    pub fn new(partition_id: impl Into<String>) -> Result<Self, OblogError> {
        let partition_id = partition_id.into();
        let partition = ArchivePartition::parse(&partition_id)
            .ok_or_else(|| OblogError::InvalidPartition(partition_id.clone()))?;
        Ok(Self {
            partition_id,
            partition_frame_id: partition.frame_id(),
            applied_epoch: Epoch(0),
            applied_position: LogPosition(0),
            commit_index: LogPosition(0),
            hot_docs: BTreeMap::new(),
            committed: Vec::new(),
        })
    }

    /// Returns the partition ID tailed by this warm follower.
    #[must_use]
    pub fn partition_id(&self) -> &str {
        &self.partition_id
    }

    /// Returns the highest contiguous committed position applied to this follower's hot view.
    #[must_use]
    pub const fn applied_position(&self) -> LogPosition {
        self.applied_position
    }

    /// Returns the epoch of the latest applied frame.
    #[must_use]
    pub const fn applied_epoch(&self) -> Epoch {
        self.applied_epoch
    }

    /// Returns the highest owner commit index observed by this follower.
    #[must_use]
    pub const fn commit_index(&self) -> LogPosition {
        self.commit_index
    }

    /// Returns the next contiguous log position this follower expects on `Follow`.
    #[must_use]
    pub const fn next_follow_position(&self) -> LogPosition {
        LogPosition(self.applied_position.0.saturating_add(1))
    }

    /// Serves a sub-millisecond in-memory `EVENTUAL` read directly from the warm cache (`O2`).
    #[must_use]
    pub fn get_eventual(&self, key: &[u8]) -> Option<&WarmDocument> {
        self.hot_docs.get(key)
    }

    /// Returns all warm cached documents in key order.
    #[must_use]
    pub const fn documents(&self) -> &BTreeMap<Bytes, WarmDocument> {
        &self.hot_docs
    }

    /// Returns all applied committed frames in ascending position order.
    #[must_use]
    pub fn committed_frames(&self) -> &[CommittedOblogFrame] {
        &self.committed
    }

    /// Validates and applies one committed `STLE` frame received over a `Follow` stream (`O2`).
    ///
    /// Returns `Ok(true)` if the frame advanced `applied_position`, `Ok(false)` if it was an
    /// already-applied duplicate (`position <= applied_position`), or `Err` on any safety
    /// violation (uncommitted frame, gap, epoch regression, wrong partition, or corrupt CRC).
    pub fn apply_committed_stle(
        &mut self,
        raw_stle: Bytes,
        owner_commit_index: LogPosition,
    ) -> Result<bool, OblogError> {
        let frame = decode_stle(&raw_stle)?;
        if frame.header.partition_id != self.partition_frame_id {
            return Err(OblogError::InvalidPartition(format!(
                "frame partition {} does not match follower partition {:?}",
                frame.header.partition_id, self.partition_id
            )));
        }
        if frame.header.position > owner_commit_index {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower refused uncommitted frame at pos {} > commit_index {}",
                    frame.header.position.0, owner_commit_index.0
                ),
            )));
        }
        if frame.header.position <= self.applied_position {
            self.commit_index = self.commit_index.max(owner_commit_index);
            return Ok(false);
        }
        let expected_pos = self.next_follow_position();
        if frame.header.position != expected_pos {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower gap: expected pos {}, got {}",
                    expected_pos.0, frame.header.position.0
                ),
            )));
        }
        if frame.header.epoch < self.applied_epoch {
            return Err(OblogError::Repl(crate::repl::ReplError::InvalidRequest(
                format!(
                    "warm follower epoch regression: applied {:?}, got {:?}",
                    self.applied_epoch, frame.header.epoch
                ),
            )));
        }

        if frame.header.kind == StleKind::Write
            && let Ok(doc_rec) = DocLogRecord::decode(&frame.payload)
        {
            self.apply_doc_record(frame.header.epoch, frame.header.position, &doc_rec);
        }

        self.applied_epoch = frame.header.epoch;
        self.applied_position = frame.header.position;
        self.commit_index = self.commit_index.max(owner_commit_index);
        self.committed.push(CommittedOblogFrame {
            epoch: frame.header.epoch,
            position: frame.header.position,
            kind: frame.header.kind,
            hlc_us: frame.header.hlc_us,
            payload: frame.payload,
            raw_stle,
        });
        Ok(true)
    }

    /// Catches up synchronously from an in-process [`OblogOwner`]'s committed history.
    pub fn catch_up_from_owner(&mut self, owner: &OblogOwner) -> Result<usize, OblogError> {
        let commit_index = owner.commit_index();
        let mut applied = 0usize;
        for frame in owner.committed_frames_from(self.next_follow_position()) {
            if self.apply_committed_stle(frame.raw_stle, commit_index)? {
                applied += 1;
            }
        }
        Ok(applied)
    }

    fn apply_doc_record(&mut self, epoch: Epoch, position: LogPosition, record: &DocLogRecord) {
        for (key, value) in record
            .mutations
            .iter()
            .filter_map(crate::doc::CommittedMutation::effect_with_expiry)
        {
            if let Some((json, expiry)) = value {
                self.hot_docs.insert(
                    key.clone(),
                    WarmDocument {
                        json: json.clone(),
                        epoch,
                        position,
                        updated_at_micros: record.updated_at_micros,
                        expiry,
                    },
                );
            } else {
                self.hot_docs.remove(key);
            }
        }
    }
}

/// Computes deterministic takeover priority for a stateless `object`/`memory-object` partition
/// (`specs/protocol.md` §6):
/// 1. Live warm `head.followers` strictly in head order (for fast failover with warm cache).
/// 2. Remaining live capable nodes in deterministic lexicographical order (excluding `head.owner`).
#[must_use]
pub fn select_oblog_takeover_order(
    head: &PartitionHead,
    live_peers: &BTreeMap<String, LivenessRecord>,
) -> Vec<String> {
    let mut ordered = Vec::new();
    let mut seen = BTreeSet::new();
    for follower in &head.followers {
        if follower != &head.owner
            && live_peers.contains_key(follower)
            && seen.insert(follower.clone())
        {
            ordered.push(follower.clone());
        }
    }
    for node_id in live_peers.keys() {
        if node_id != &head.owner && seen.insert(node_id.clone()) {
            ordered.push(node_id.clone());
        }
    }
    ordered
}
