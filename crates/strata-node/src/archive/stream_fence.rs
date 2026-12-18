//! Create-only fencing at the first physical gap in an uploader stream.

use strata_substrate::{Epoch, ObjectPath, ObjectStore, PutMode, StoreError};
use thiserror::Error;

use super::slot::{PhysicalSlot, read_slot};
use super::{
    ArchiveError, ArchiveIncarnation, ArchivePartition, ArchiveReadError, SegmentFence,
    segment_path_in,
};
use crate::coord::RetentionClass;

/// Outcome of processing one slot while sealing a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FenceStep {
    /// A valid data segment occupies this slot. The cursor moves to the next slot.
    Occupied { sequence: u64 },
    /// The conditional create outcome is unresolved. Retry this same slot.
    Retry { sequence: u64 },
    /// A durable fence closes the contiguous stream at the returned slot.
    Sealed {
        path: ObjectPath,
        fence: SegmentFence,
    },
}

/// Failure to verify or seal a physical archive slot.
#[derive(Debug, Error)]
pub enum FenceError {
    #[error("archive stream retention protection is unverified")]
    RetentionUnverified,
    #[error(transparent)]
    Read(#[from] ArchiveReadError),
    #[error(transparent)]
    Format(#[from] ArchiveError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("archive sequence exhausted before a fence could be placed")]
    Exhausted,
}

/// Retention evidence supplied by the takeover caller for the exact physical stream.
pub enum FenceRetention<'a, S> {
    /// The caller cannot establish continuous protection for the stream.
    Unverified,
    /// The caller has verified that slots in this store have been protected from
    /// deletion and replacement since stream creation. Protection must continue
    /// while the old incarnation can publish or require fencing, and while readers
    /// rely on the fence.
    Protected(&'a S),
}

/// Seals the physical archive stream of a deposed uploader incarnation.
/// The caller establishes takeover authority and retention protection for the
/// entire physical stream, including when several partitions share it.
pub struct ArchiveFenceCursor<'a, S> {
    store: &'a S,
    partition: ArchivePartition,
    generation: u64,
    class: RetentionClass,
    incarnation: ArchiveIncarnation,
    target_epoch: Epoch,
    created_at_ms: u64,
    position: FencePosition,
}

enum FencePosition {
    Inspect(u64),
    Sealed(ObjectPath, SegmentFence),
    Exhausted,
}

pub(super) struct SealedStream<'a, S> {
    pub(super) store: &'a S,
    pub(super) path: ObjectPath,
    pub(super) fence: SegmentFence,
}

impl<'a, S: ObjectStore> ArchiveFenceCursor<'a, S> {
    /// Starts at slot one. The caller supplies a timestamp from its environment.
    /// A policy enabled after the stream was created cannot rule out earlier expiry.
    ///
    /// # Errors
    /// Returns an error for unverified retention protection or invalid stream or fence identifiers.
    pub fn new(
        partition_id: &str,
        generation: u64,
        class: RetentionClass,
        incarnation: ArchiveIncarnation,
        target_epoch: Epoch,
        created_at_ms: u64,
        retention: &FenceRetention<'a, S>,
    ) -> Result<Self, FenceError> {
        let &FenceRetention::Protected(store) = retention else {
            return Err(FenceError::RetentionUnverified);
        };
        let partition =
            ArchivePartition::parse(partition_id).ok_or(ArchiveReadError::PartitionId)?;
        segment_path_in(
            Some(&partition),
            generation,
            class,
            &incarnation.node_id,
            incarnation.node_epoch,
            1,
        )?;
        if target_epoch == Epoch(0) {
            return Err(ArchiveError::Format("zero fence target epoch").into());
        }
        Ok(Self {
            store,
            partition,
            generation,
            class,
            incarnation,
            target_epoch,
            created_at_ms,
            position: FencePosition::Inspect(1),
        })
    }

    /// Reads one physical slot, optionally creating a fence and resolving an
    /// ambiguous create. Cancellation and storage failures leave the slot retryable.
    pub async fn next(&mut self) -> Result<FenceStep, FenceError> {
        let sequence = match &self.position {
            FencePosition::Inspect(sequence) => *sequence,
            FencePosition::Sealed(path, fence) => {
                return Ok(FenceStep::Sealed {
                    path: path.clone(),
                    fence: *fence,
                });
            }
            FencePosition::Exhausted => return Err(FenceError::Exhausted),
        };
        let path = segment_path_in(
            Some(&self.partition),
            self.generation,
            self.class,
            &self.incarnation.node_id,
            self.incarnation.node_epoch,
            sequence,
        )?;
        let mut slot = read_slot(self.store, &path, self.incarnation.node_epoch, sequence).await?;
        if matches!(slot, PhysicalSlot::Missing) {
            slot = self.create_or_resolve(&path, sequence).await?;
        }
        match slot {
            PhysicalSlot::Segment(_) => {
                self.position = sequence
                    .checked_add(1)
                    .map_or(FencePosition::Exhausted, FencePosition::Inspect);
                Ok(FenceStep::Occupied { sequence })
            }
            PhysicalSlot::Fence(fence) => {
                self.position = FencePosition::Sealed(path.clone(), fence);
                Ok(FenceStep::Sealed { path, fence })
            }
            PhysicalSlot::Missing => Ok(FenceStep::Retry { sequence }),
        }
    }

    pub(super) fn sealed_stream(&self) -> Option<SealedStream<'a, S>> {
        let FencePosition::Sealed(path, fence) = &self.position else {
            return None;
        };
        Some(SealedStream {
            store: self.store,
            path: path.clone(),
            fence: *fence,
        })
    }

    pub(super) const fn incarnation(&self) -> &ArchiveIncarnation {
        &self.incarnation
    }

    pub(super) const fn retention_class(&self) -> RetentionClass {
        self.class
    }

    async fn create_or_resolve(
        &self,
        path: &ObjectPath,
        sequence: u64,
    ) -> Result<PhysicalSlot, FenceError> {
        let fence = SegmentFence {
            fenced_node_epoch: self.incarnation.node_epoch,
            sequence,
            fenced_by_epoch: self.target_epoch.0,
            created_at_ms: self.created_at_ms,
        };
        match self.store.put(path, fence.encode()?, PutMode::Create).await {
            Ok(_) => Ok(PhysicalSlot::Fence(fence)),
            Err(
                StoreError::AlreadyExists(_)
                | StoreError::Precondition(_)
                | StoreError::Indeterminate(_),
            ) => Ok(read_slot(self.store, path, self.incarnation.node_epoch, sequence).await?),
            Err(err) => Err(err.into()),
        }
    }
}
