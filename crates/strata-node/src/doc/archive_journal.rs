//! Document journal frame production for the shared segment uploader.

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition};

use super::{ArchivePrefix, DocError};
use crate::TierProfile;
use crate::archive::{ArchivePartition, JournalUploadHandle};
use crate::coord::{OwnerHistoryEntry, PartitionHead, PartitionState, RetentionClass};
use crate::repl::{
    ArchiveReadLimit, ReplicaState, STLE_FLAG_STAGED_A5, StleKind, encode_stle,
    journal_frame_header,
};

/// A frame and the journal points it connects. Queue it under the range's upload epoch.
pub struct ArchiveJournalFrame {
    pub after: LogPoint,
    pub point: LogPoint,
    pub bytes: Bytes,
}

/// A bounded source of `STLE` journal frames for a single owner's epoch and partition.
/// Reading frames does not commit them or prove that they have landed in object storage.
pub struct ArchiveJournal<'a> {
    partition_id: &'a str,
    node_id: &'a str,
    generation: u64,
    retention_class: RetentionClass,
    node_epoch: u64,
    epoch: Epoch,
    barrier: LogPosition,
    limit: ArchiveReadLimit,
    owner_history: &'a BTreeMap<u64, OwnerHistoryEntry>,
}

impl<'a> ArchiveJournal<'a> {
    /// Caps background archiving at both the document snapshot and the local commit index.
    #[must_use]
    pub fn committed(prefix: &'a ArchivePrefix) -> Self {
        Self {
            partition_id: &prefix.partition_id,
            node_id: &prefix.node_id,
            generation: prefix.generation,
            retention_class: prefix.retention_class,
            node_epoch: prefix.node_epoch,
            epoch: prefix.epoch,
            barrier: prefix.barrier,
            limit: ArchiveReadLimit::Applied(prefix.applied),
            owner_history: &prefix.owner_history,
        }
    }

    /// Includes the durably appended entries through the exact A5 target before commit.
    /// Frames require a published A5 watermark for their upload epoch before replay can expose them.
    /// The caller must hold owner authority and separately confirm it after upload.
    pub fn staged(
        head: &'a PartitionHead,
        barrier: LogPosition,
        target: LogPoint,
    ) -> Result<Self, DocError> {
        validate_staged_head(head, barrier, target)?;
        Ok(Self {
            partition_id: &head.partition_id,
            node_id: &head.owner,
            generation: head.generation,
            retention_class: head.retention_class,
            node_epoch: head.owner_node_epoch,
            epoch: head.epoch,
            barrier,
            limit: ArchiveReadLimit::Staged(target),
            owner_history: &head.owner_history,
        })
    }

    /// Returns the owner epoch to attach to each run in the segment.
    #[must_use]
    pub fn upload_epoch(&self) -> Epoch {
        self.epoch
    }

    pub(super) fn matches_uploader(&self, handle: &JournalUploadHandle) -> bool {
        let config = handle.config();
        self.generation == config.generation
            && self.retention_class == config.retention_class
            && self.node_epoch == config.node_epoch
            && self.node_id == config.node_id
            && ArchivePartition::parse(self.partition_id).as_ref() == Some(handle.partition())
    }

    // A retained history entry with no visible staged frames has a zero watermark.
    pub(super) fn staged_publication(&self, epoch: Epoch) -> Option<LogPosition> {
        self.owner_history.get(&epoch.0).map(|history| {
            history
                .last_position
                .filter(|_| history.authorizes_upload(self.node_id, self.node_epoch))
                .unwrap_or_default()
        })
    }

    pub(super) fn staged_target(&self) -> Option<LogPoint> {
        match self.limit {
            ArchiveReadLimit::Staged(target) => Some(target),
            ArchiveReadLimit::Applied(_) => None,
        }
    }

    /// Reads a bounded contiguous batch after an exact predecessor in the durable journal.
    /// The replica promise, staged target, and staged barrier are checked for each batch.
    pub async fn read<L: LogDevice>(
        &self,
        log: &L,
        replica: &ReplicaState,
        mut after: LogPoint,
    ) -> Result<Vec<ArchiveJournalFrame>, DocError> {
        if replica.partition_id() != self.partition_id {
            return Err(DocError::InvalidRequest(
                "archive replica partition mismatch".into(),
            ));
        }
        let partition = ArchivePartition::parse(self.partition_id)
            .ok_or_else(|| DocError::InvalidRequest("invalid archive partition".into()))?;
        let entries = replica
            .archive_entries(log, self.epoch, self.barrier, after, self.limit)
            .await?;
        let mut frames = Vec::with_capacity(entries.len());
        for entry in entries {
            let frame = self.encode(partition.frame_id(), after, &entry)?;
            after = frame.point;
            frames.push(frame);
        }
        Ok(frames)
    }

    fn encode(
        &self,
        partition_id: u64,
        after: LogPoint,
        entry: &LogEntry,
    ) -> Result<ArchiveJournalFrame, DocError> {
        let point = LogPoint {
            epoch: entry.epoch,
            position: entry.position,
        };
        let before_barrier = entry.position < self.barrier;
        if (entry.epoch < self.epoch && !before_barrier)
            || (entry.epoch == self.epoch && before_barrier)
            || entry.epoch > self.epoch
        {
            return Err(DocError::Codec(format!(
                "archive entry {point:?} disagrees with its owner epoch"
            )));
        }
        let mut header = journal_frame_header(entry, partition_id, after.epoch)?;
        let valid_transition = match header.kind {
            StleKind::Barrier => point.epoch > after.epoch,
            StleKind::Write => point.epoch == after.epoch,
            _ => false,
        };
        if !valid_transition {
            return Err(DocError::Codec(format!(
                "archive entry {point:?} has an invalid epoch transition from {after:?}"
            )));
        }
        if entry.epoch == self.epoch
            && (entry.position == self.barrier) != (header.kind == StleKind::Barrier)
        {
            return Err(DocError::Codec(format!(
                "archive entry {point:?} disagrees with its owner barrier"
            )));
        }
        if matches!(self.limit, ArchiveReadLimit::Staged(_)) {
            header.flags = STLE_FLAG_STAGED_A5;
        }
        let bytes = encode_stle(&header, &entry.payload)?;
        Ok(ArchiveJournalFrame {
            after,
            point,
            bytes,
        })
    }
}

fn validate_staged_head(
    head: &PartitionHead,
    barrier: LogPosition,
    target: LogPoint,
) -> Result<(), DocError> {
    if head.tier_profile != TierProfile::Full
        || head.state != PartitionState::Active
        || !head.degraded
        || head.owner_node_epoch == 0
        || target.epoch != head.epoch
        || head.epoch == Epoch(0)
        || barrier == LogPosition(0)
        || target.position < barrier
    {
        return Err(DocError::InvalidRequest(
            "invalid staged A5 archive range".into(),
        ));
    }
    if head.activated {
        let activation = head
            .owner_history
            .get(&head.epoch.0)
            .filter(|history| history.authorizes_upload(&head.owner, head.owner_node_epoch));
        if activation.and_then(|history| history.first_position) != Some(barrier) {
            return Err(DocError::InvalidRequest(
                "staged archive barrier does not match the head".into(),
            ));
        }
    }
    Ok(())
}
