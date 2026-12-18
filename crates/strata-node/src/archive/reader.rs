use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore, StoreError};
use thiserror::Error;

use super::{
    ArchiveError, ArchivePartition, MAX_SEGMENT_BYTES, Segment, SegmentFence, SegmentHeader,
    SegmentRun, segment_path_in,
};
use crate::coord::{
    CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead, RetentionClass, load_head,
};

/// Errors while reading the trusted prefix of an archive stream.
#[derive(Debug, Error)]
pub enum ArchiveReadError {
    #[error(transparent)]
    Format(#[from] ArchiveError),
    #[error(transparent)]
    Coordination(#[from] CoordError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("archive partition ID is not a portable path component")]
    PartitionId,
}

/// A single stored segment in the contiguous prefix, filtered to trusted runs of the requested partition.
#[derive(Debug)]
pub struct ArchivedSegment {
    pub header: SegmentHeader,
    pub(super) generation: u64,
    pub(super) partition: ArchivePartition,
    pub(super) partition_head_id: String,
    pub(super) retention_class: RetentionClass,
    pub(super) path: ObjectPath,
    runs: Vec<SegmentRun>,
}

impl ArchivedSegment {
    /// Returns contiguous trusted spans in physical order. A stored run may be split
    /// if it contains frames from its upload epoch before that epoch's activation barrier.
    #[must_use]
    pub fn runs(&self) -> &[SegmentRun] {
        &self.runs
    }
}

/// The next result of reading one archive stream in sequence order.
#[derive(Debug)]
pub enum ArchiveStep {
    Segment(ArchivedSegment),
    /// The next sequence has no object. Retrying reads the same slot.
    Gap {
        sequence: u64,
    },
    /// The stream ended at an immutable fence.
    Fenced(SegmentFence),
    /// Every representable sequence has been consumed.
    Exhausted,
}

/// Reads one node incarnation's retention-class stream using a snapshot of a partition head.
///
/// Each call checks one sequence and returns only runs authorized by the snapshot.
/// The reader starts at the first slot and stays at a gap until it is filled. Once a
/// fence is seen the reader stays fenced. A caller following a live stream may refresh
/// the head before reading the first segment uploaded under a newer epoch.
pub struct ArchiveReader<'a, S> {
    store: &'a S,
    head: PartitionHead,
    partition: ArchivePartition,
    retention_class: RetentionClass,
    node_id: &'a str,
    node_epoch: u64,
    sequence: Option<u64>,
    fence: Option<SegmentFence>,
    history: OwnerHistoryCursor,
    // Retain only the validated activation positions for this uploader incarnation.
    historical_barriers: BTreeMap<Epoch, LogPosition>,
}

impl<'a, S: ObjectStore> ArchiveReader<'a, S> {
    /// Opens a stream against the current authoritative partition head.
    pub async fn open(
        store: &'a S,
        partition_id: &str,
        retention_class: RetentionClass,
        node_id: &'a str,
        node_epoch: u64,
    ) -> Result<Self, ArchiveReadError> {
        let partition =
            ArchivePartition::parse(partition_id).ok_or(ArchiveReadError::PartitionId)?;
        let (head, _) = load_head(store, partition_id).await?;
        segment_path_in(
            Some(&partition),
            head.generation,
            retention_class,
            node_id,
            node_epoch,
            1,
        )?;
        let history = OwnerHistoryCursor::new(&head)?;
        Ok(Self {
            store,
            head,
            partition,
            retention_class,
            node_id,
            node_epoch,
            sequence: Some(1),
            fence: None,
            history,
            historical_barriers: BTreeMap::new(),
        })
    }

    /// Returns the archive generation pinned at open.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.head.generation
    }

    /// Refreshes the activation evidence for uploads through `epoch` without moving the cursor.
    /// Returns `false` while the latest head predates the epoch or its activation is pending.
    pub async fn confirm_epoch(&mut self, epoch: Epoch) -> Result<bool, ArchiveReadError> {
        if Self::includes_epoch(&self.head, epoch) {
            return Ok(true);
        }
        let (head, _) = load_head(self.store, &self.head.partition_id).await?;
        if head.generation != self.head.generation || head.revision < self.head.revision {
            return Err(ArchiveError::Format(
                "archive head generation or revision changed unexpectedly",
            )
            .into());
        }
        if !Self::includes_epoch(&head, epoch) {
            return Ok(false);
        }
        self.history = OwnerHistoryCursor::new(&head)?;
        self.historical_barriers.clear();
        self.head = head;
        Ok(true)
    }

    fn includes_epoch(head: &PartitionHead, epoch: Epoch) -> bool {
        head.epoch > epoch || (head.epoch == epoch && head.activated)
    }

    /// Reads the next slot. Invalid objects and store failures leave the sequence unchanged.
    pub async fn next(&mut self) -> Result<ArchiveStep, ArchiveReadError> {
        if let Some(fence) = self.fence {
            return Ok(ArchiveStep::Fenced(fence));
        }
        let Some(sequence) = self.sequence else {
            return Ok(ArchiveStep::Exhausted);
        };
        let path = segment_path_in(
            Some(&self.partition),
            self.head.generation,
            self.retention_class,
            self.node_id,
            self.node_epoch,
            sequence,
        )?;
        let bytes = match self
            .store
            .get(&path, Some(0..MAX_SEGMENT_BYTES as u64 + 1))
            .await
        {
            Ok(object) => object.bytes,
            Err(StoreError::NotFound(_)) => return Ok(ArchiveStep::Gap { sequence }),
            Err(err) => return Err(err.into()),
        };

        if bytes.starts_with(b"STFN") {
            let fence = SegmentFence::decode(&bytes)?;
            self.check_slot(fence.fenced_node_epoch, fence.sequence, sequence)?;
            self.fence = Some(fence);
            return Ok(ArchiveStep::Fenced(fence));
        }

        let segment = Segment::decode(&bytes)?;
        self.check_slot(segment.header.node_epoch, segment.header.sequence, sequence)?;
        let archived = self.trusted_segment(path, segment).await?;
        self.sequence = sequence.checked_add(1);
        Ok(ArchiveStep::Segment(archived))
    }

    async fn trusted_segment(
        &mut self,
        path: ObjectPath,
        segment: Segment,
    ) -> Result<ArchivedSegment, ArchiveReadError> {
        let header = segment.header;
        let frame_id = self.partition.frame_id();
        // Checkpoints strictly descend in epoch order. Reaching the oldest
        // matching upload epoch resolves every epoch needed for this slot.
        if let Some(oldest) = segment
            .runs()
            .iter()
            .filter(|run| run.index().partition_id == frame_id)
            .map(|run| run.index().upload_epoch)
            .min()
        {
            self.load_history_through(oldest).await?;
        }

        let mut runs = Vec::new();
        for run in segment.into_runs() {
            if run.index().partition_id == frame_id
                && let Some(barrier) = self.barrier(run.index().upload_epoch)
            {
                run.append_trusted(barrier, &mut runs)?;
            }
        }
        Ok(ArchivedSegment {
            header,
            generation: self.head.generation,
            partition: self.partition.clone(),
            partition_head_id: self.head.partition_id.clone(),
            retention_class: self.retention_class,
            path,
            runs,
        })
    }

    fn check_slot(
        &self,
        stored_node_epoch: u64,
        stored_sequence: u64,
        expected_sequence: u64,
    ) -> Result<(), ArchiveError> {
        if stored_node_epoch != self.node_epoch || stored_sequence != expected_sequence {
            return Err(ArchiveError::Format(
                "archive object identity does not match its slot",
            ));
        }
        Ok(())
    }

    async fn load_history_through(&mut self, epoch: Epoch) -> Result<(), CoordError> {
        while let Some(entries) = self
            .history
            .read_through(self.store, &self.head, epoch)
            .await?
        {
            for entry in entries {
                if let Some(barrier) = self.uploader_barrier(&entry) {
                    self.historical_barriers
                        .insert(entry.partition_epoch, barrier);
                }
            }
        }
        Ok(())
    }

    fn barrier(&self, epoch: Epoch) -> Option<LogPosition> {
        match self.head.owner_history.get(&epoch.0) {
            Some(entry) => self.uploader_barrier(entry),
            None => self.historical_barriers.get(&epoch).copied(),
        }
    }

    fn uploader_barrier(&self, entry: &OwnerHistoryEntry) -> Option<LogPosition> {
        entry
            .first_position
            .filter(|_| entry.authorizes_upload(self.node_id, self.node_epoch))
    }
}
