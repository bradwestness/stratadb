//! Bounded journal reconstruction for an unactivated full-profile takeover.

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};
use thiserror::Error;

use crate::TierProfile;
use crate::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FencedReplay, FencedReplayError, FencedReplayStep,
    TakeoverSnapshot,
};
use crate::coord::{OwnerHistoryEntry, PartitionHead, PartitionState, RetentionClass};

use super::quorum_recovery::append_epoch_barrier;
use super::{
    MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState,
    estimated_entry_wire_bytes,
};

mod degraded_coverage;
mod replay_budget;

use replay_budget::ReplayBudget;

/// A journal range from a sealed stream selected by the caller's takeover plan.
pub struct FencedRecoverySource<'a, S> {
    pub cursor: &'a ArchiveFenceCursor<'a, S>,
    pub retention_class: RetentionClass,
    pub incarnation: ArchiveIncarnation,
    /// Inclusive end of the range beginning after the current verified point.
    /// Use `None` to consume all later entries. The last source must be unbounded.
    /// Every range still verifies the complete physical stream through its seal.
    pub through: Option<LogPosition>,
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

/// Reconstructs a journal from the selected, sealed streams in activation order.
/// The caller must own the claimed unactivated head and supply all required
/// streams and a verified local anchor. The caller serializes this operation with
/// other owner recovery and activation steps on the replica. A read-only pass
/// verifies the sealed prefix and its coverage of degraded writes before a
/// second pass writes bounded chunks. The replayed suffix beyond the anchor is
/// limited to 65,536 entries and 64 MiB of estimated wire bytes. This stages an
/// activation barrier locally, leaving quorum acknowledgement and activation to
/// the caller.
pub async fn restore_fenced_journal<'a, S: ObjectStore, L: LogDevice>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    sources: &[FencedRecoverySource<'a, S>],
    local: &ReplicaState,
    log: &L,
    anchor: LogPoint,
) -> Result<FencedRestoreOutcome, FencedRestoreError> {
    let head = snapshot.head();
    validate_takeover(head, local, sources.is_empty())?;
    let previous = snapshot
        .previous_activation()
        .await
        .map_err(ReplError::from)?
        .ok_or(FencedRestoreError::MissingPreviousStream)?;
    let through = verify_prefix(snapshot, sources, anchor, &previous).await?;
    fence_restore_replica(log, local, head, anchor, through).await?;

    let mut writer = RestoreWriter::new(log, local, head, anchor, through);
    writer.replay(snapshot, sources).await?;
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

async fn fence_restore_replica(
    log: &impl LogDevice,
    local: &ReplicaState,
    head: &PartitionHead,
    anchor: LogPoint,
    through: LogPoint,
) -> Result<(), FencedRestoreError> {
    let promised_epoch = local.fence_epoch(log, head.epoch).await?;
    if promised_epoch != head.epoch {
        return Err(ReplError::Fenced { promised_epoch }.into());
    }
    // Read the witness after fencing incoming appends from older epochs.
    if let Some(meta) = log.load_meta().await.map_err(ReplError::from)? {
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
    mut point: LogPoint,
    previous: &OwnerHistoryEntry,
) -> Result<LogPoint, FencedRestoreError> {
    let activation = final_activation(snapshot.head(), sources.last(), previous)?;
    let mut degraded = degraded_coverage::Coverage::load(snapshot, activation, point).await?;
    let mut budget = ReplayBudget::default();
    for source in sources {
        let mut replay = source.open(snapshot, point).await?;
        loop {
            match replay.next().await? {
                FencedReplayStep::Entry(entry) => {
                    budget.add(estimated_entry_wire_bytes(&entry))?;
                    degraded.check_entry(&entry);
                }
                FencedReplayStep::Continue => tokio::task::yield_now().await,
                FencedReplayStep::Complete { through } => {
                    source.verify_range_end(through)?;
                    point = through;
                    break;
                }
            }
        }
    }
    degraded.finish()?;
    verify_restore_boundary(snapshot.head(), previous, activation, point)?;
    Ok(point)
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
    let claimed = LogPosition(head.pending_archive_next_seq().saturating_sub(1));
    let acknowledged = previous
        .last_position
        .ok_or(FencedRestoreError::MissingA5Watermark)?;
    let watermark = claimed.max(acknowledged);
    if point.position < watermark {
        return Err(FencedRestoreError::ArchiveFenceCoverage(watermark));
    }
    Ok(())
}

struct RestoreWriter<'a, L> {
    log: &'a L,
    local: &'a ReplicaState,
    head: &'a PartitionHead,
    appended: LogPoint,
    target: LogPoint,
    pending: Vec<LogEntry>,
    pending_bytes: usize,
    budget: ReplayBudget,
}

impl<'a, L: LogDevice> RestoreWriter<'a, L> {
    fn new(
        log: &'a L,
        local: &'a ReplicaState,
        head: &'a PartitionHead,
        anchor: LogPoint,
        target: LogPoint,
    ) -> Self {
        Self {
            log,
            local,
            head,
            appended: anchor,
            target,
            pending: Vec::new(),
            pending_bytes: 0,
            budget: ReplayBudget::default(),
        }
    }

    async fn replay<'s, S: ObjectStore>(
        &mut self,
        snapshot: &'s TakeoverSnapshot<'s, S>,
        sources: &[FencedRecoverySource<'s, S>],
    ) -> Result<(), FencedRestoreError> {
        for source in sources {
            let mut replay = source.open(snapshot, self.appended).await?;
            loop {
                match replay.next().await? {
                    FencedReplayStep::Entry(entry) => self.queue(entry).await?,
                    FencedReplayStep::Continue => tokio::task::yield_now().await,
                    FencedReplayStep::Complete { through } => {
                        source.verify_range_end(through)?;
                        self.flush().await?;
                        if self.appended != through {
                            return Err(FencedRestoreError::ReplayChanged);
                        }
                        break;
                    }
                }
            }
        }
        if self.appended != self.target {
            return Err(FencedRestoreError::ReplayChanged);
        }
        Ok(())
    }

    async fn queue(&mut self, entry: LogEntry) -> Result<(), FencedRestoreError> {
        if entry.position > self.target.position {
            return Err(FencedRestoreError::ReplayChanged);
        }
        let bytes = estimated_entry_wire_bytes(&entry);
        self.budget.add(bytes)?;
        if self.pending.len() == MAX_ENTRIES_PER_RPC
            || self.pending_bytes.saturating_add(bytes) > MAX_RPC_ENTRIES_WIRE_BYTES
        {
            self.flush().await?;
        }
        self.pending_bytes += bytes;
        self.pending.push(entry);
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), ReplError> {
        let Some(last) = self.pending.last() else {
            return Ok(());
        };
        let remaining = (last.position < self.target.position).then_some(self.target);
        self.appended = self
            .local
            .append_as_owner_with_target(
                self.log,
                &self.head.partition_id,
                self.head.epoch,
                self.appended,
                &self.pending,
                remaining,
            )
            .await?;
        self.pending.clear();
        self.pending_bytes = 0;
        Ok(())
    }
}
