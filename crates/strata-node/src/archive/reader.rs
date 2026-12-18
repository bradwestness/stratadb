use std::collections::BTreeMap;
use std::task::Poll;

use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore, StoreError, VersionToken};
use thiserror::Error;

use super::history::{ActivationBounds, ActivationLookup, CheckpointHistory, HistoryBudget};
use super::slot::{PhysicalSlot, read_slot};
use super::{
    ArchiveError, ArchivePartition, CatalogError, NodeCatalog, Segment, SegmentFence,
    SegmentHeader, SegmentRun, segment_path_in,
};
use crate::coord::storm_guard::{is_coord_outage, is_store_outage};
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
    /// A frame contradicts the recorded activation of its upload epoch.
    #[error("archive frame at position {} conflicts with the upload epoch's activation barrier", .0.0)]
    ActivationConflict(LogPosition),
}

impl ArchiveReadError {
    pub(crate) const fn is_store_outage(&self) -> bool {
        match self {
            Self::Store(err) => is_store_outage(err),
            Self::Coordination(err) => is_coord_outage(err),
            _ => false,
        }
    }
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

    pub(super) fn into_runs(self) -> Vec<SegmentRun> {
        self.runs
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
    node_id: String,
    node_epoch: u64,
    sequence: Option<u64>,
    fence: Option<SegmentFence>,
    history: CheckpointHistory,
    pending: Option<PendingSegment>,
    activation_lookup: Option<ActivationLookup>,
}

struct PendingSegment {
    path: ObjectPath,
    segment: Segment,
    cursor: OwnerHistoryCursor,
    barriers: BTreeMap<Epoch, Option<LogPosition>>,
}

impl PendingSegment {
    fn record_uploads<'b>(
        &mut self,
        entries: impl IntoIterator<Item = &'b OwnerHistoryEntry>,
        node_id: &str,
        node_epoch: u64,
    ) {
        for entry in entries {
            if entry.authorizes_upload(node_id, node_epoch)
                && let Some(barrier) = self.barriers.get_mut(&entry.partition_epoch)
            {
                *barrier = entry.first_position;
            }
        }
    }
}

impl<'a, S: ObjectStore> ArchiveReader<'a, S> {
    /// Opens a stream against the current authoritative partition head.
    pub async fn open(
        store: &'a S,
        partition_id: &str,
        retention_class: RetentionClass,
        node_id: &str,
        node_epoch: u64,
    ) -> Result<Self, ArchiveReadError> {
        let (reader, _) =
            Self::open_with_head_token(store, partition_id, retention_class, node_id, node_epoch)
                .await?;
        Ok(reader)
    }

    pub(super) async fn open_with_head_token(
        store: &'a S,
        partition_id: &str,
        retention_class: RetentionClass,
        node_id: &str,
        node_epoch: u64,
    ) -> Result<(Self, VersionToken), ArchiveReadError> {
        let partition =
            ArchivePartition::parse(partition_id).ok_or(ArchiveReadError::PartitionId)?;
        let (head, head_token) = load_head(store, partition_id).await?;
        segment_path_in(
            Some(&partition),
            head.generation,
            retention_class,
            node_id,
            node_epoch,
            1,
        )?;
        let history = CheckpointHistory::new(&head)?;
        let reader = Self {
            store,
            head,
            partition,
            retention_class,
            node_id: node_id.to_owned(),
            node_epoch,
            sequence: Some(1),
            fence: None,
            history,
            pending: None,
            activation_lookup: None,
        };
        Ok((reader, head_token))
    }

    pub(super) const fn partition_epoch(&self) -> Epoch {
        self.head.epoch
    }

    pub(super) fn set_starting_slot(&mut self, sequence: std::num::NonZeroU64) {
        self.sequence = Some(sequence.get());
    }

    /// Returns the archive generation pinned at open.
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.head.generation
    }

    pub(super) fn catalog_limit(
        &self,
        catalog: &NodeCatalog,
        after: LogPosition,
    ) -> Result<u64, CatalogError> {
        if catalog.node_id != self.node_id || catalog.node_epoch != self.node_epoch {
            return Err(CatalogError::Format(
                "catalog belongs to another archive stream",
            ));
        }
        catalog.validate(self.head.generation)?;
        Ok(catalog
            .segments
            .iter()
            .filter(|segment| {
                segment.retention_class == self.retention_class
                    && segment.partitions.iter().any(|span| {
                        span.partition_id == self.head.partition_id && span.last_pos > after
                    })
            })
            .map(|segment| segment.seq)
            .max()
            .unwrap_or_default())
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
        self.history = CheckpointHistory::new(&head)?;
        self.head = head;
        self.pending = None;
        self.activation_lookup = None;
        Ok(true)
    }

    fn includes_epoch(head: &PartitionHead, epoch: Epoch) -> bool {
        head.epoch > epoch || (head.epoch == epoch && head.activated)
    }

    /// Reads the next slot. Invalid objects and store failures leave the sequence unchanged.
    pub async fn next(&mut self) -> Result<ArchiveStep, ArchiveReadError> {
        loop {
            if let Some(step) = self.next_bounded(&mut HistoryBudget::default()).await? {
                return Ok(step);
            }
        }
    }

    pub(super) async fn next_bounded(
        &mut self,
        budget: &mut HistoryBudget,
    ) -> Result<Option<ArchiveStep>, ArchiveReadError> {
        if self.pending.is_none()
            && let Some(step) = self.open_slot().await?
        {
            return Ok(Some(step));
        }
        if self.resolve_uploads(budget).await?.is_pending() {
            return Ok(None);
        }
        let Some(pending) = self.pending.take() else {
            return Ok(Some(ArchiveStep::Exhausted));
        };
        let archived = self.trusted_segment(pending)?;
        self.sequence = archived.header.sequence.checked_add(1);
        Ok(Some(ArchiveStep::Segment(archived)))
    }

    async fn open_slot(&mut self) -> Result<Option<ArchiveStep>, ArchiveReadError> {
        if let Some(fence) = self.fence {
            return Ok(Some(ArchiveStep::Fenced(fence)));
        }
        let Some(sequence) = self.sequence else {
            return Ok(Some(ArchiveStep::Exhausted));
        };
        let path = segment_path_in(
            Some(&self.partition),
            self.head.generation,
            self.retention_class,
            &self.node_id,
            self.node_epoch,
            sequence,
        )?;
        let segment = match read_slot(self.store, &path, self.node_epoch, sequence).await? {
            PhysicalSlot::Missing => return Ok(Some(ArchiveStep::Gap { sequence })),
            PhysicalSlot::Fence(fence) => {
                self.fence = Some(fence);
                return Ok(Some(ArchiveStep::Fenced(fence)));
            }
            PhysicalSlot::Segment(segment) => segment,
        };
        let frame_id = self.partition.frame_id();
        let barriers = segment
            .runs()
            .iter()
            .filter(|run| run.index().partition_id == frame_id)
            .map(|run| (run.index().upload_epoch, None))
            .collect();
        let mut pending = PendingSegment {
            path,
            segment,
            cursor: self.history.start(),
            barriers,
        };
        pending.record_uploads(
            self.head.owner_history.values(),
            &self.node_id,
            self.node_epoch,
        );
        self.pending = Some(pending);
        Ok(None)
    }

    async fn resolve_uploads(
        &mut self,
        budget: &mut HistoryBudget,
    ) -> Result<Poll<()>, CoordError> {
        let Some(pending) = &mut self.pending else {
            return Ok(Poll::Ready(()));
        };
        let Some((&oldest, _)) = pending.barriers.first_key_value() else {
            return Ok(Poll::Ready(()));
        };
        // Reaching the oldest requested epoch resolves every upload in this slot.
        loop {
            match self
                .history
                .read(self.store, &self.head, &mut pending.cursor, oldest, budget)
                .await?
            {
                Poll::Ready(Some(entries)) => {
                    pending.record_uploads(entries.iter(), &self.node_id, self.node_epoch);
                }
                Poll::Ready(None) => return Ok(Poll::Ready(())),
                Poll::Pending => return Ok(Poll::Pending),
            }
        }
    }

    fn trusted_segment(
        &self,
        pending: PendingSegment,
    ) -> Result<ArchivedSegment, ArchiveReadError> {
        let header = pending.segment.header;
        let frame_id = self.partition.frame_id();
        let mut runs = Vec::new();
        for run in pending.segment.into_runs() {
            if run.index().partition_id == frame_id
                && let Some(&Some(barrier)) = pending.barriers.get(&run.index().upload_epoch)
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
            path: pending.path,
            runs,
        })
    }

    pub(super) async fn activation_bounds(
        &mut self,
        position: LogPosition,
        budget: &mut HistoryBudget,
    ) -> Result<Poll<ActivationBounds>, CoordError> {
        if self
            .activation_lookup
            .as_ref()
            .is_some_and(|lookup| !lookup.covers(position))
        {
            self.activation_lookup = None;
        }
        self.activation_lookup
            .get_or_insert_with(|| ActivationLookup::new(position, &self.head, &self.history))
            .resolve(self.store, &self.head, &mut self.history, budget)
            .await
    }
}
