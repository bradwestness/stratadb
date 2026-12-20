//! Create-only fencing at the first physical gap in an uploader stream.

use strata_substrate::{Clock, Epoch, ObjectPath, ObjectStore, StoreError};
use thiserror::Error;

use super::fence_slot::{StreamFenceIntent, create_or_resolve};
use super::slot::{PhysicalSlot, read_slot};
use super::{
    ArchiveError, ArchiveIncarnation, ArchivePartition, ArchiveReadError, FencedReplayError,
    SealedRecoveryPlanner, SegmentFence, TakeoverSnapshot, segment_path_in,
};
use crate::TierProfile;
use crate::coord::storm_guard::{is_coord_outage, is_store_outage};
use crate::coord::{
    BootRetirement, CoordError, LivenessTracker, PartitionState, RetentionClass, StormGuard,
    load_owner_history_entry, reserve_stream_fence,
};
use crate::repl::ReplError;

/// Outcome of processing one slot while sealing a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FenceStep {
    /// A valid data segment occupies this slot. The cursor moves to the next slot.
    Occupied { sequence: u64 },
    /// Retirement or the conditional create is unconfirmed. Retry this same slot.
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
    #[error("stream identity disagrees with the pinned degraded takeover head")]
    HeadMismatch,
    #[error("activation epoch {0:?} does not authorize this archive uploader")]
    ActivationMismatch(Epoch),
    #[error("node {node_id:?} still has live incarnation {incarnation}")]
    UploaderStillLive { node_id: String, incarnation: u64 },
    #[error(transparent)]
    Snapshot(#[from] FencedReplayError),
    #[error(transparent)]
    Coordination(#[from] CoordError),
    #[error(transparent)]
    StagedAdmission(ReplError),
    #[error("protected recovery checkpoint admission: {0}")]
    CheckpointAdmission(ReplError),
    #[error(transparent)]
    Read(#[from] ArchiveReadError),
    #[error(transparent)]
    Format(#[from] ArchiveError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("archive sequence exhausted before a fence could be placed")]
    Exhausted,
}

impl FenceError {
    const fn is_store_outage(&self) -> bool {
        match self {
            Self::Store(err) => is_store_outage(err),
            Self::Coordination(err) => is_coord_outage(err),
            Self::Read(err) | Self::Snapshot(FencedReplayError::Read(err)) => err.is_store_outage(),
            _ => false,
        }
    }
}

struct CheckedFence<'a, 's, S, C, A> {
    snapshot: &'a TakeoverSnapshot<'s, S>,
    upload_epoch: Epoch,
    activation: ActivationCheck,
    tracker: &'a mut LivenessTracker,
    guard: &'a mut StormGuard,
    clock: &'a C,
    check_authority: &'a A,
}

enum ActivationCheck {
    ReadHistory,
    VerifiedPlan,
}

impl<S, C: Clock, A> CheckedFence<'_, '_, S, C, A> {
    fn admit(&mut self) -> Result<(), CoordError> {
        let now = self.clock.now();
        self.guard.check_allowed(now)?;
        self.guard.record_takeover_attempt(now);
        Ok(())
    }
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
    require_confirmed_retirement: bool,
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
            require_confirmed_retirement: false,
        })
    }

    /// Revisit a budgeted gap whose uploader must already be durably retired.
    pub(super) fn prepare_budgeted_gap(&mut self, sequence: u64) {
        self.position = FencePosition::Inspect(sequence);
        self.require_confirmed_retirement = true;
    }

    pub(super) fn bind_confirmed_seal(&mut self, fence: SegmentFence) -> Result<(), FenceError> {
        let path = segment_path_in(
            Some(&self.partition),
            self.generation,
            self.class,
            &self.incarnation.node_id,
            self.incarnation.node_epoch,
            fence.sequence,
        )?;
        self.position = FencePosition::Sealed(path, fence);
        Ok(())
    }

    /// Reads one physical slot and seals a gap using the caller's established
    /// takeover authority. Cancellation and storage failures leave the slot retryable.
    pub async fn next(&mut self) -> Result<FenceStep, FenceError> {
        self.next_at_gap(async |cursor, path, sequence| {
            Ok(
                create_or_resolve(cursor.store, path, cursor.fence(sequence))
                    .await?
                    .0,
            )
        })
        .await
    }

    /// Reads one physical slot and checks the uploader's activation and liveness
    /// before creating a fence at a gap. Pass the tracker for the snapshot's store
    /// and the storm guard used by the ensuing takeover.
    /// An expired uploader is durably retired before sealing. A live uploader,
    /// a changed head, or contested retirement leaves the gap retryable.
    pub async fn next_if_expired<C: Clock>(
        &mut self,
        snapshot: &TakeoverSnapshot<'_, S>,
        upload_epoch: Epoch,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
        clock: &C,
    ) -> Result<FenceStep, FenceError> {
        self.next_checked(CheckedFence {
            snapshot,
            upload_epoch,
            activation: ActivationCheck::ReadHistory,
            tracker,
            guard: storm_guard,
            clock,
            check_authority: &async || Ok(()),
        })
        .await
    }

    pub(super) async fn next_for_plan<C: Clock>(
        &mut self,
        planner: &SealedRecoveryPlanner<'_, S>,
        upload_epoch: Epoch,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
        clock: &C,
        check_authority: &impl AsyncFn() -> Result<(), FenceError>,
    ) -> Result<FenceStep, FenceError> {
        let snapshot = planner
            .authorized_upload(upload_epoch, &self.incarnation)
            .ok_or(FenceError::ActivationMismatch(upload_epoch))?;
        self.next_checked(CheckedFence {
            snapshot,
            upload_epoch,
            activation: ActivationCheck::VerifiedPlan,
            tracker,
            guard: storm_guard,
            clock,
            check_authority,
        })
        .await
    }

    async fn next_checked<C: Clock>(
        &mut self,
        mut checked: CheckedFence<'_, '_, S, C, impl AsyncFn() -> Result<(), FenceError>>,
    ) -> Result<FenceStep, FenceError> {
        self.check_snapshot(checked.snapshot, checked.upload_epoch)?;
        let inspecting = matches!(self.position, FencePosition::Inspect(_));
        let result = self
            .next_at_gap(async |cursor, path, sequence| {
                cursor.seal_checked(path, sequence, &mut checked).await
            })
            .await;
        let clock = checked.clock;
        let storm_guard = checked.guard;
        match &result {
            Err(err) if err.is_store_outage() => storm_guard.record_store_failure(clock.now()),
            Ok(FenceStep::Occupied { .. } | FenceStep::Sealed { .. }) if inspecting => {
                storm_guard.record_store_success(clock.now());
            }
            Err(FenceError::UploaderStillLive { .. }) => {
                storm_guard.record_store_success(clock.now());
            }
            _ => {}
        }
        result
    }

    async fn seal_checked<C: Clock>(
        &self,
        path: &ObjectPath,
        sequence: u64,
        checked: &mut CheckedFence<'_, '_, S, C, impl AsyncFn() -> Result<(), FenceError>>,
    ) -> Result<PhysicalSlot, FenceError> {
        let reservation = match self.reserve_checked_slot(sequence, checked).await {
            Ok(Some(reservation)) => reservation,
            Ok(None) => return Ok(PhysicalSlot::Missing),
            Err(FenceError::Coordination(CoordError::AmbiguousWrite(_))) => {
                checked.guard.record_store_failure(checked.clock.now());
                return Ok(PhysicalSlot::Missing);
            }
            Err(err) => return Err(err),
        };
        let (slot, unconfirmed_write) =
            create_or_resolve(self.store, path, reservation.fence).await?;
        if unconfirmed_write {
            checked.guard.record_store_failure(checked.clock.now());
        }
        Ok(slot)
    }

    async fn reserve_checked_slot<C: Clock>(
        &self,
        sequence: u64,
        checked: &mut CheckedFence<'_, '_, S, C, impl AsyncFn() -> Result<(), FenceError>>,
    ) -> Result<Option<StreamFenceIntent>, FenceError> {
        if !self.retire_uploader(checked).await? {
            return Ok(None);
        }
        let snapshot = checked.snapshot;
        let reservation = reserve_stream_fence(
            self.store,
            &snapshot.head().partition_id,
            snapshot.token(),
            StreamFenceIntent {
                node_id: self.incarnation.node_id.clone(),
                class: self.class,
                fence: self.fence(sequence),
            },
            checked.check_authority,
        )
        .await?;
        if reservation.is_none() {
            snapshot.verify_current().await?;
        }
        Ok(reservation)
    }

    fn check_snapshot(
        &self,
        snapshot: &TakeoverSnapshot<'_, S>,
        upload_epoch: Epoch,
    ) -> Result<(), FenceError> {
        let head = snapshot.head();
        let same_partition =
            ArchivePartition::parse(&head.partition_id).as_ref() == Some(&self.partition);
        if !std::ptr::eq(self.store, snapshot.store())
            || !same_partition
            || head.generation != self.generation
            || head.state != PartitionState::Active
            || head.tier_profile != TierProfile::Full
            || !(head.degraded || head.requires_protected_a5_recovery())
            || head.prev_quorum.is_some()
            || (head.activated && head.epoch == upload_epoch && self.class != head.retention_class)
        {
            return Err(FenceError::HeadMismatch);
        }
        Ok(())
    }

    async fn retire_uploader<C: Clock>(
        &self,
        checked: &mut CheckedFence<'_, '_, S, C, impl AsyncFn() -> Result<(), FenceError>>,
    ) -> Result<bool, FenceError> {
        let snapshot = checked.snapshot;
        let upload_epoch = checked.upload_epoch;
        if matches!(checked.activation, ActivationCheck::ReadHistory) {
            let activation =
                load_owner_history_entry(self.store, snapshot.head(), upload_epoch).await?;
            if !activation.is_some_and(|entry| {
                entry.authorizes_upload(&self.incarnation.node_id, self.incarnation.node_epoch)
            }) {
                return Err(FenceError::ActivationMismatch(upload_epoch));
            }
        }
        let node_id = &self.incarnation.node_id;
        let incarnation = self.incarnation.node_epoch;
        let retirement = checked
            .tracker
            .prepare_retirement(self.store, node_id, incarnation, checked.clock)
            .await?;
        if matches!(retirement, BootRetirement::Live) {
            return Err(FenceError::UploaderStillLive {
                node_id: node_id.clone(),
                incarnation,
            });
        }
        if let BootRetirement::Pending(cas) = retirement {
            if self.require_confirmed_retirement {
                // A racing segment can exhaust the reclaimed plan's replay budget.
                // Keep boot retirement out of this conditional sealing attempt.
                return Ok(false);
            }
            let check_authority = checked.check_authority;
            let reserved = cas
                .reserve(
                    self.store,
                    &snapshot.head().partition_id,
                    snapshot.token(),
                    || checked.admit(),
                    check_authority,
                )
                .await?;
            let retired = reserved && cas.confirm(self.store).await?;
            snapshot.verify_current().await?;
            return Ok(retired);
        }
        snapshot.verify_current().await?;
        checked.admit()?;
        Ok(true)
    }

    async fn next_at_gap(
        &mut self,
        seal: impl AsyncFnOnce(&Self, &ObjectPath, u64) -> Result<PhysicalSlot, FenceError>,
    ) -> Result<FenceStep, FenceError> {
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
            slot = seal(self, &path, sequence).await?;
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

    pub(crate) const fn sealed_slot_count(&self) -> Option<u64> {
        match &self.position {
            FencePosition::Sealed(_, fence) => Some(fence.sequence),
            _ => None,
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

    const fn fence(&self, sequence: u64) -> SegmentFence {
        SegmentFence {
            fenced_node_epoch: self.incarnation.node_epoch,
            sequence,
            fenced_by_epoch: self.target_epoch.0,
            created_at_ms: self.created_at_ms,
        }
    }
}
