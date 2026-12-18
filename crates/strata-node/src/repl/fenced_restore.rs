//! Bounded journal reconstruction for an unactivated full-profile takeover.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};
use thiserror::Error;

use crate::TierProfile;
use crate::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, CatalogError, FencedReplay, FencedReplayError,
    FencedReplayStep, ReplayError, TakeoverSnapshot,
};
use crate::coord::storm_guard::{is_coord_outage, is_store_outage};
use crate::coord::{CoordError, OwnerHistoryEntry, PartitionHead, PartitionState, RetentionClass};

use super::quorum_recovery::{append_epoch_barrier, epoch_barrier_entry};
use super::{ReplError, ReplicaState, estimated_entry_wire_bytes};

mod degraded_coverage;
mod planned;
mod replay_budget;
mod writer;

pub(super) use degraded_coverage::verify_activation_uploads;
pub(crate) use replay_budget::{
    MAX_FENCED_RESTORE_ENTRIES, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES,
};

use degraded_coverage::{UploadCheck, verify_replay_uploads};
use replay_budget::ReplayBudget;
use writer::RestoreWriter;

/// A journal range from a sealed stream selected by the caller's takeover plan.
pub struct FencedRecoverySource<'a, S> {
    pub cursor: &'a ArchiveFenceCursor<'a, S>,
    pub retention_class: RetentionClass,
    pub incarnation: ArchiveIncarnation,
    /// Inclusive end of the range beginning after the current verified point.
    /// Use `None` to consume all later entries. The last source must be unbounded.
    /// Every range still verifies the complete physical stream through its seal.
    pub through: Option<LogPosition>,
    pub(crate) upload_epoch: Option<Epoch>,
}

impl<'a, S> FencedRecoverySource<'a, S> {
    /// Selects a caller-specified journal range from a protected stream.
    #[must_use]
    pub const fn new(
        cursor: &'a ArchiveFenceCursor<'a, S>,
        retention_class: RetentionClass,
        incarnation: ArchiveIncarnation,
        through: Option<LogPosition>,
    ) -> Self {
        Self {
            cursor,
            retention_class,
            incarnation,
            through,
            upload_epoch: None,
        }
    }
}

/// The reconstructed prefix and its locally durable successor barrier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FencedRestoreOutcome {
    pub archived_through: LogPoint,
    pub barrier: LogPosition,
}

/// Failure to reconstruct a verified archive prefix in the replica journal.
#[derive(Debug, Error)]
pub enum FencedRestoreError {
    #[error("the unactivated claim belongs to another boot incarnation or has no boot stamp")]
    BootIncarnation,
    #[error(
        "fenced journal restore requires an unactivated full-profile takeover with sealed streams"
    )]
    InvalidTakeover,
    #[error("the prior quorum must be reconciled before restoring a fenced journal")]
    PendingPriorQuorum,
    #[error(
        "the last activated owner is missing a sealed stream in the partition's retention class"
    )]
    MissingPreviousStream,
    #[error("archive restore did not reach the last recorded activation {0:?}")]
    MissingPreviousActivation(LogPoint),
    #[error("the last activated stream must be replayed without a journal position limit")]
    BoundedPreviousStream,
    #[error("sealed replay ended at {actual:?} before the requested range end {required:?}")]
    IncompleteRange {
        required: LogPosition,
        actual: LogPosition,
    },
    #[error("sealed replay does not cover the degraded upload through {0:?}")]
    DegradedCoverage(LogPoint),
    #[error("sealed replay does not reach the takeover's recorded A5 watermark {0:?}")]
    ArchiveFenceCoverage(LogPosition),
    #[error("the previous activation has no durable A5 acknowledgement watermark")]
    MissingA5Watermark,
    #[error("degraded uploads for epoch {0:?} require ordinary owner recovery")]
    LaterDegradedUpload(strata_substrate::Epoch),
    #[error("activation upload disagrees with the restored journal at position {0:?}")]
    ActivationUploadMismatch(LogPosition),
    #[error("local staged activation disagrees with the sealed journal at position {0:?}")]
    StagedActivationMismatch(LogPosition),
    #[error("sealed replay does not cover the local minimum witness point {0:?}")]
    Witness(LogPoint),
    #[error("journal anchor {0:?} disagrees with the local committed prefix")]
    Anchor(LogPoint),
    #[error("archive replay changed during journal restore")]
    ReplayChanged,
    #[error(
        "archive restore suffix exceeds the in-memory budget of {max_entries} entries or \
         {max_estimated_bytes} estimated bytes"
    )]
    ReplayBudgetExceeded {
        max_entries: usize,
        max_estimated_bytes: usize,
    },
    #[error("local journal tip changed after staging the activation barrier")]
    TipChanged,
    #[error(transparent)]
    Replay(#[from] FencedReplayError),
    #[error(transparent)]
    Replica(#[from] ReplError),
}

impl FencedRestoreError {
    pub(super) const fn is_store_outage(&self) -> bool {
        match self {
            Self::Replay(
                FencedReplayError::Read(err) | FencedReplayError::Replay(ReplayError::Archive(err)),
            ) => err.is_store_outage(),
            Self::Replica(ReplError::Store(err))
            | Self::Replay(FencedReplayError::Replay(
                ReplayError::Frame(ReplError::Store(err))
                | ReplayError::Catalog(CatalogError::Store(err)),
            )) => is_store_outage(err),
            Self::Replica(ReplError::Coord(err))
            | Self::Replay(FencedReplayError::Replay(ReplayError::Frame(ReplError::Coord(err)))) => {
                is_coord_outage(err)
            }
            _ => false,
        }
    }
}

impl From<CoordError> for FencedRestoreError {
    fn from(error: CoordError) -> Self {
        match error {
            CoordError::SealedPlanHeadChanged => FencedReplayError::HeadChanged.into(),
            other => ReplError::from(other).into(),
        }
    }
}

/// Reconstructs a journal from the selected, sealed streams in activation order.
/// The caller must own the claimed unactivated head and supply all required
/// streams and a verified local anchor. The caller serializes this operation with
/// other owner recovery and activation steps on the replica. A read-only pass
/// verifies the sealed prefix and its coverage of degraded writes before a
/// second pass checks and writes the same entries in bounded chunks. The suffix
/// beyond the anchor is limited to 65,536 entries and 64 MiB of estimated wire bytes. This stages an
/// activation barrier locally, leaving quorum acknowledgement and activation to
/// the caller.
pub async fn restore_fenced_journal<'a, S: ObjectStore, L: LogDevice>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    log: &L,
    anchor: LogPoint,
) -> Result<FencedRestoreOutcome, FencedRestoreError> {
    let prefix = preflight_restore(snapshot, sources, local, anchor, false, None).await?;
    write_restore(snapshot, sources, local, log, prefix).await
}

pub(super) struct VerifiedPrefix {
    anchor: LogPoint,
    through: LogPoint,
    entries: Vec<LogEntry>,
}

/// Check the pinned recovery boundary before publishing a sealed-only claim.
pub(super) async fn verify_claim_coverage<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    anchor: LogPoint,
    previous: &OwnerHistoryEntry,
) -> Result<VerifiedPrefix, FencedRestoreError> {
    let head = snapshot.head();
    let activation = final_activation(head, sources.last(), previous)?;
    verify_local_anchor(local, anchor).await?;
    let prefix = verify_prefix(snapshot, sources, local, anchor).await?;
    verify_restore_boundary(head, previous, activation, prefix.through)?;
    verify_replay_uploads(
        snapshot,
        activation.epoch,
        &prefix,
        local,
        UploadCheck::BeforeClaim,
    )
    .await?;
    snapshot.verify_current().await?;
    Ok(prefix)
}

impl VerifiedPrefix {
    async fn matches_entry(&self, entry: &LogEntry, local: &ReplicaState) -> bool {
        if entry.position <= self.anchor.position {
            return local.matches_entry(entry).await;
        }
        let index = entry.position.0 - self.anchor.position.0 - 1;
        usize::try_from(index)
            .ok()
            .and_then(|index| self.entries.get(index))
            == Some(entry)
    }
}

pub(super) async fn preflight_restore<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    anchor: LogPoint,
    activating: bool,
    verified_prefix: Option<VerifiedPrefix>,
) -> Result<VerifiedPrefix, FencedRestoreError> {
    let head = snapshot.head();
    validate_takeover(head, local, sources.is_empty())?;
    snapshot.verify_current().await?;
    let previous = snapshot
        .previous_activation()
        .await
        .map_err(ReplError::from)?
        .ok_or(FencedRestoreError::MissingPreviousStream)?;
    let activation = final_activation(head, sources.last(), &previous)?;
    let prefix = match verified_prefix {
        Some(prefix) => prefix,
        None => verify_prefix(snapshot, sources, local, anchor).await?,
    };
    verify_restore_boundary(head, &previous, activation, prefix.through)?;
    let barrier = epoch_barrier_entry(head, prefix.through)?;
    let check = if activating {
        verify_staged_activation(local, &prefix, &barrier).await?;
        UploadCheck::Activate(&barrier)
    } else {
        UploadCheck::Restore
    };
    verify_replay_uploads(snapshot, activation.epoch, &prefix, local, check).await?;
    snapshot.verify_current().await?;
    Ok(prefix)
}

async fn verify_staged_activation(
    local: &ReplicaState,
    prefix: &VerifiedPrefix,
    barrier: &LogEntry,
) -> Result<(), FencedRestoreError> {
    let Some(staged) = local.barrier_position_for_epoch(barrier.epoch).await else {
        return Ok(());
    };
    if staged != barrier.position || !local.matches_entry(barrier).await {
        return Err(FencedRestoreError::StagedActivationMismatch(staged));
    }
    if local.last_point().await.position != staged {
        return Err(FencedRestoreError::TipChanged);
    }
    for entry in &prefix.entries {
        if !local.matches_entry(entry).await {
            return Err(FencedRestoreError::StagedActivationMismatch(entry.position));
        }
    }
    Ok(())
}

pub(super) async fn write_restore<'a, S: ObjectStore, L: LogDevice>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    log: &L,
    prefix: VerifiedPrefix,
) -> Result<FencedRestoreOutcome, FencedRestoreError> {
    let head = snapshot.head();
    let VerifiedPrefix {
        anchor,
        through,
        entries,
    } = prefix;
    snapshot.verify_current().await?;
    let promised_epoch = local.fence_epoch(log, head.epoch).await?;
    if promised_epoch != head.epoch {
        return Err(ReplError::Fenced { promised_epoch }.into());
    }
    // Check again after fencing appends from older epochs.
    verify_restore_replica(log, local, head, anchor, through).await?;

    let mut writer = RestoreWriter::new(log, local, head, anchor, through);
    if planned::uses_planned_sources(sources) {
        planned::verify_second_pass(snapshot, sources, local, anchor, &entries).await?;
        writer.append_verified(entries).await?;
    } else {
        writer
            .replay(snapshot, sources, entries.into_iter())
            .await?;
    }
    snapshot.verify_current().await?;
    let barrier = append_epoch_barrier(log, head, local, through).await?;
    let tip = LogPoint {
        position: barrier,
        epoch: head.epoch,
    };
    if local.last_point().await != tip {
        return Err(FencedRestoreError::TipChanged);
    }
    snapshot.verify_current().await?;
    Ok(FencedRestoreOutcome {
        archived_through: through,
        barrier,
    })
}

fn validate_takeover(
    head: &PartitionHead,
    local: &ReplicaState,
    no_sources: bool,
) -> Result<(), FencedRestoreError> {
    if head.activated
        || head.state != PartitionState::Active
        || head.tier_profile != TierProfile::Full
        || !head.degraded
        || no_sources
        || local.partition_id() != head.partition_id
    {
        return Err(FencedRestoreError::InvalidTakeover);
    }
    if head.prev_quorum.is_some() {
        // Ordinary recovery treats a later durable barrier as quorum reconciliation evidence.
        return Err(FencedRestoreError::PendingPriorQuorum);
    }
    Ok(())
}

pub(super) async fn preflight_conversion(
    log: &impl LogDevice,
    local: &ReplicaState,
    head: &PartitionHead,
    prefix: &VerifiedPrefix,
) -> Result<(), FencedRestoreError> {
    verify_restore_replica(log, local, head, prefix.anchor, prefix.through).await
}

async fn verify_restore_replica(
    log: &impl LogDevice,
    local: &ReplicaState,
    head: &PartitionHead,
    anchor: LogPoint,
    through: LogPoint,
) -> Result<(), FencedRestoreError> {
    if let Some(meta) = log.load_meta().await.map_err(ReplError::from)? {
        if meta.promised_epoch > head.epoch {
            return Err(ReplError::Fenced {
                promised_epoch: meta.promised_epoch,
            }
            .into());
        }
        let required = meta.min_witness_point;
        // Replay ends in the last activated epoch. The pinned history proves
        // every intervening epoch abandoned, so a position-1 floor from any
        // of those epochs or this unactivated claim can only guard catch-up.
        let retry_floor = required.position == LogPosition(1)
            && through.epoch < required.epoch
            && required.epoch <= head.epoch;
        if !retry_floor && (through.position < required.position || through.epoch < required.epoch)
        {
            return Err(FencedRestoreError::Witness(required));
        }
    }
    verify_local_anchor(local, anchor).await
}

async fn verify_local_anchor(
    local: &ReplicaState,
    anchor: LogPoint,
) -> Result<(), FencedRestoreError> {
    if anchor.position < local.commit_index().await
        || local.point_at(anchor.position).await != Some(anchor)
    {
        return Err(FencedRestoreError::Anchor(anchor));
    }
    Ok(())
}

impl<'a, S: ObjectStore> FencedRecoverySource<'a, S> {
    async fn open(
        &self,
        snapshot: &'a TakeoverSnapshot<'a, S>,
        after: LogPoint,
    ) -> Result<FencedReplay<'a, S>, FencedReplayError> {
        FencedReplay::open_through(
            self.cursor,
            snapshot,
            self.retention_class,
            &self.incarnation,
            after,
            self.through,
        )
        .await
    }

    fn verify_range_end(&self, point: LogPoint) -> Result<(), FencedRestoreError> {
        if let Some(required) = self.through
            && point.position < required
        {
            return Err(FencedRestoreError::IncompleteRange {
                required,
                actual: point.position,
            });
        }
        Ok(())
    }
}

async fn verify_prefix<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    anchor: LogPoint,
) -> Result<VerifiedPrefix, FencedRestoreError> {
    if planned::uses_planned_sources(sources) {
        return planned::verify_prefix(snapshot, sources, local, anchor).await;
    }
    let mut prefix = VerifiedPrefix {
        anchor,
        through: anchor,
        entries: Vec::new(),
    };
    let mut budget = ReplayBudget::default();
    for source in sources {
        let mut replay = source.open(snapshot, prefix.through).await?;
        loop {
            match replay
                .next_checking_overlap(None, async |entry| prefix.matches_entry(entry, local).await)
                .await?
            {
                FencedReplayStep::Entry(entry) => {
                    budget.add(estimated_entry_wire_bytes(&entry))?;
                    prefix.entries.push(entry);
                }
                FencedReplayStep::Continue => tokio::task::yield_now().await,
                FencedReplayStep::Complete { through } => {
                    source.verify_range_end(through)?;
                    prefix.through = through;
                    break;
                }
            }
        }
    }
    Ok(prefix)
}

fn final_activation<S>(
    head: &PartitionHead,
    last: Option<&FencedRecoverySource<'_, S>>,
    previous: &OwnerHistoryEntry,
) -> Result<LogPoint, FencedRestoreError> {
    let last = last.ok_or(FencedRestoreError::MissingPreviousStream)?;
    if last.incarnation.node_id != previous.node_id
        || last.incarnation.node_epoch != previous.node_epoch
        || last.retention_class != head.retention_class
    {
        return Err(FencedRestoreError::MissingPreviousStream);
    }
    if last.through.is_some() {
        return Err(FencedRestoreError::BoundedPreviousStream);
    }
    Ok(LogPoint {
        position: previous
            .first_position
            .ok_or(FencedRestoreError::MissingPreviousStream)?,
        epoch: previous.partition_epoch,
    })
}

fn verify_restore_boundary(
    head: &PartitionHead,
    previous: &OwnerHistoryEntry,
    activation: LogPoint,
    point: LogPoint,
) -> Result<(), FencedRestoreError> {
    if point.epoch != activation.epoch || point.position < activation.position {
        return Err(FencedRestoreError::MissingPreviousActivation(activation));
    }
    let watermark = head
        .archive_recovery_watermark(previous)
        .ok_or(FencedRestoreError::MissingA5Watermark)?;
    if point.position < watermark {
        return Err(FencedRestoreError::ArchiveFenceCoverage(watermark));
    }
    Ok(())
}
