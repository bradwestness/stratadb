//! Pins a prepared journal cut to the same partition head observed at capture.

use std::num::NonZeroU64;

use strata_substrate::{
    Epoch, LogPoint, LogPosition, ObjectStore, PutMode, StoreError, VersionToken,
};

use crate::doc::{
    ArchivedJournalCut, ArchivedJournalCutError, ArchivedJournalCutRef, DocumentReplayContext,
};
use crate::sst::manifest::ManifestScope;
use crate::sst::manifest::boot_fence;

use super::head::head_path;
use super::head_retirement::HeadRecord;
use super::head_store::{load_head_record, prepare_head_body};
use super::liveness::require_current_boot;
use super::{
    A5ArchiveMode, CoordError, HeadCasOutcome, PartitionHead, PartitionState, TierProfile,
};

/// The local journal prefix that an A5 owner can authorize for reclamation.
#[derive(Clone, Copy)]
pub enum ArchivedJournalCutBoundary {
    Legacy,
    BeforeBarrier(LogPosition),
}

impl ArchivedJournalCutBoundary {
    /// Tests whether the proposed cut retains any required activation barrier.
    #[must_use]
    pub fn permits(self, cut: LogPosition) -> bool {
        match self {
            Self::Legacy => true,
            Self::BeforeBarrier(barrier) => cut < barrier,
        }
    }
}

impl PartitionHead {
    /// Identifies an active staged A5 barrier removed by a journal replay base.
    #[must_use]
    pub fn covered_staged_activation_barrier(&self, base: LogPoint) -> Option<LogPoint> {
        if !self.activated || !self.degraded || self.a5_archive_mode() != A5ArchiveMode::Staged {
            return None;
        }
        let position = self
            .owner_history
            .get(&self.epoch.0)?
            .first_position
            .filter(|position| *position <= base.position)?;
        Some(LogPoint {
            position,
            epoch: self.epoch,
        })
    }

    /// Returns the boundary for local reclamation with owner authority held through publication.
    #[must_use]
    pub fn local_journal_cut_boundary(&self) -> Option<ArchivedJournalCutBoundary> {
        self.archived_journal_cut_boundary().or_else(|| {
            self.quorum_journal_cut_barrier()
                .map(ArchivedJournalCutBoundary::BeforeBarrier)
        })
    }

    /// Returns the barrier retained by a local cut in a legacy quorum epoch.
    #[must_use]
    pub fn quorum_journal_cut_barrier(&self) -> Option<LogPosition> {
        if self.state != PartitionState::Active
            || self.tier_profile != TierProfile::Full
            || !self.activated
            || self.degraded
            || self.sealed_recovery_required
            || self.shared_a5_since_epoch.is_some()
        {
            return None;
        }
        self.owner_history.get(&self.epoch.0)?.first_position
    }

    /// Returns the archive mode's cut boundary. A pin also requires active owner authority.
    #[must_use]
    pub fn archived_journal_cut_boundary(&self) -> Option<ArchivedJournalCutBoundary> {
        if !self.degraded || self.sealed_recovery_required {
            return None;
        }
        match (self.a5_archive_mode(), self.uses_shared_a5()) {
            (A5ArchiveMode::Legacy, false) => Some(ArchivedJournalCutBoundary::Legacy),
            (A5ArchiveMode::Staged, false) | (A5ArchiveMode::Shared, true) if self.activated => {
                self.owner_history
                    .get(&self.epoch.0)
                    .and_then(|activation| activation.first_position)
                    .map(ArchivedJournalCutBoundary::BeforeBarrier)
            }
            _ => None,
        }
    }
}

/// Pins immutable replay evidence under the exact token of an eligible A5 head.
/// The pin preserves the partition's logical head revision and changes its physical token.
/// The writer must verify the archive proof and journal attachment separately
/// before reclaiming local records. Later head transitions preserve the reference.
///
/// # Errors
/// Returns an error if the record is unavailable or inconsistent with the head,
/// boot, prior cut, or A5 watermark, or if the head update cannot be resolved.
pub async fn pin_archived_journal_cut(
    store: &impl ObjectStore,
    partition_id: &str,
    expected: &VersionToken,
    reference: ArchivedJournalCutRef,
) -> Result<HeadCasOutcome, CoordError> {
    pin_journal_cut(store, partition_id, expected, reference, CutPinProof::A5).await
}

pub(crate) async fn pin_verified_staged_journal_cut(
    store: &impl ObjectStore,
    partition_id: &str,
    expected: &VersionToken,
    reference: ArchivedJournalCutRef,
    verified: LogPoint,
) -> Result<HeadCasOutcome, CoordError> {
    pin_journal_cut(
        store,
        partition_id,
        expected,
        reference,
        CutPinProof::Staged(verified),
    )
    .await
}

pub(crate) async fn pin_verified_quorum_journal_cut(
    store: &impl ObjectStore,
    partition_id: &str,
    expected: &VersionToken,
    reference: ArchivedJournalCutRef,
    verified: &DocumentReplayContext,
) -> Result<HeadCasOutcome, CoordError> {
    pin_journal_cut(
        store,
        partition_id,
        expected,
        reference,
        CutPinProof::Quorum(verified),
    )
    .await
}

#[derive(Clone, Copy)]
enum CutPinProof<'a> {
    A5,
    Staged(LogPoint),
    Quorum(&'a DocumentReplayContext),
}

async fn pin_journal_cut(
    store: &impl ObjectStore,
    partition_id: &str,
    expected: &VersionToken,
    reference: ArchivedJournalCutRef,
    proof: CutPinProof<'_>,
) -> Result<HeadCasOutcome, CoordError> {
    let record = load_head_record(store, partition_id).await?;
    let token = record.token().clone();
    if token != *expected {
        return Ok(HeadCasOutcome::Conflict {
            current: record.head,
            token,
        });
    }
    if record.retirement.is_some() {
        return Err(StoreError::Unavailable(
            "head has a boot retirement or stream fence reservation".into(),
        )
        .into());
    }

    let (next, boot) = prepare_cut(&record.head, store, reference, proof).await?;
    let update = prepare_head_body(store, record, &next).await?;
    update
        .commit(store, async || {
            // Register after observing the head token. Supersession first closes
            // admission, then spends any head token an admitted pin could use.
            boot_fence::register_cut_pin(store, &next).await?;
            require_current_boot(store, &next.owner, boot).await
        })
        .await
}

pub(crate) async fn load_unreserved_cut_head(
    store: &impl ObjectStore,
    partition_id: &str,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    let record = load_head_record(store, partition_id).await?;
    if record.retirement.is_some() {
        return Err(StoreError::Unavailable(
            "head has a boot retirement or stream fence reservation".into(),
        )
        .into());
    }
    Ok((record.head, record.physical_token))
}

pub(crate) async fn fence_cut_pin(
    store: &impl ObjectStore,
    node: &str,
    boot: u64,
    scope: &ManifestScope,
    epoch: Epoch,
    can_fence: impl AsyncFnOnce() -> Result<bool, CoordError>,
) -> Result<bool, CoordError> {
    let record = match load_head_record(store, scope.partition_id()).await {
        Ok(record) => record,
        Err(CoordError::HeadNotFound(_)) => return Ok(true),
        Err(error) => return Err(error),
    };
    // Pins cannot start from a reservation. Its CAS already spent the prior token.
    let head = &record.head;
    if record.retirement.is_some()
        || head.generation != scope.generation().get()
        || head.owner != node
        || head.owner_node_epoch != boot
        || head.epoch != epoch
    {
        return Ok(true);
    }
    invalidate_cut_token(store, record, can_fence).await
}

async fn invalidate_cut_token(
    store: &impl ObjectStore,
    record: HeadRecord,
    can_fence: impl AsyncFnOnce() -> Result<bool, CoordError>,
) -> Result<bool, CoordError> {
    let path = head_path(&record.head.partition_id)?;
    // A same-revision rewrite must use distinct bytes even for content-based tokens.
    // A new logical revision or cut reference can drop the serial because it cannot repeat these bytes.
    let serial = record
        .journal_cut_fence_serial
        .map_or(Some(NonZeroU64::MIN), |serial| serial.checked_add(1))
        .ok_or_else(|| CoordError::Codec("journal cut fence serial overflow".into()))?;
    let body = record.head.encode_with_fence_serial(Some(serial))?;
    if !can_fence().await? {
        return Ok(false);
    }
    let expected = record.physical_token;
    let message = match store
        .put(&path, body, PutMode::Update(expected.clone()))
        .await
    {
        Ok(_) => return Ok(true),
        Err(StoreError::Precondition(_)) => format!("journal cut fence conflict at {path}"),
        Err(StoreError::Indeterminate(message)) => message,
        Err(err) => return Err(err.into()),
    };
    // A conflicting version visible to the write may still need durable readback.
    match load_head_record(store, &record.head.partition_id).await {
        Ok(current) if current.physical_token != expected => Ok(true),
        Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
        _ => Err(CoordError::AmbiguousWrite(message)),
    }
}

async fn prepare_cut(
    head: &PartitionHead,
    store: &impl ObjectStore,
    reference: ArchivedJournalCutRef,
    proof: CutPinProof<'_>,
) -> Result<(PartitionHead, NonZeroU64), CoordError> {
    let (boundary, watermark) = require_cut_head(head, reference, proof)?;
    let scope = cut_scope(head)?;
    let cut = ArchivedJournalCut::load(store, &scope, reference)
        .await
        .map_err(CoordError::from)?;
    let (owner, boot, epoch) = cut.owner();
    let replay = cut.replay_context(&scope).map_err(CoordError::from)?;
    if owner != head.owner
        || boot.get() != head.owner_node_epoch
        || epoch != head.epoch
        || cut.previous() != head.archived_journal_cut()
    {
        return Err(CoordError::InvalidTransition(
            "journal cut does not match the observed owner or preceding cut".into(),
        ));
    }
    verify_cut_replay(head, &replay, boundary, watermark, proof)?;
    cut.verify_previous(store, &scope, &replay)
        .await
        .map_err(CoordError::from)?;
    let mut next = head.clone();
    next.archived_journal_cut = Some(Box::new(reference));
    Ok((next, boot))
}

fn require_cut_head(
    head: &PartitionHead,
    reference: ArchivedJournalCutRef,
    proof: CutPinProof<'_>,
) -> Result<(ArchivedJournalCutBoundary, Option<LogPosition>), CoordError> {
    head.require_active_state()?;
    if reference.head_revision().get() != head.revision {
        return Err(CoordError::InvalidTransition(
            "journal cut must use the exact head revision".into(),
        ));
    }
    if matches!(proof, CutPinProof::Quorum(_)) {
        return head
            .quorum_journal_cut_barrier()
            .map(|barrier| (ArchivedJournalCutBoundary::BeforeBarrier(barrier), None))
            .ok_or_else(|| {
                CoordError::InvalidTransition(
                    "journal cut requires an eligible quorum owner".into(),
                )
            });
    }
    head.archived_journal_cut_boundary()
        .zip(head.acknowledged_a5_position())
        .map(|(boundary, watermark)| (boundary, Some(watermark)))
        .ok_or_else(|| {
            CoordError::InvalidTransition(
                "journal cut requires an eligible activated A5 owner".into(),
            )
        })
}

fn verify_cut_replay(
    head: &PartitionHead,
    replay: &DocumentReplayContext,
    boundary: ArchivedJournalCutBoundary,
    watermark: Option<LogPosition>,
    proof: CutPinProof<'_>,
) -> Result<(), CoordError> {
    if matches!(proof, CutPinProof::Quorum(expected) if expected != replay)
        || watermark.is_some_and(|position| replay.expiration_point().position > position)
    {
        return Err(CoordError::InvalidTransition(
            "journal cut does not match the verified replay context or A5 watermark".into(),
        ));
    }
    let cut = replay.cut_point();
    let verified_staged = matches!(proof, CutPinProof::Staged(verified) if verified == cut)
        && cut.epoch == head.epoch
        && head.covered_staged_activation_barrier(cut).is_some();
    if boundary.permits(cut.position) || verified_staged {
        return Ok(());
    }
    Err(CoordError::InvalidTransition(
        "journal cut must retain the current activation barrier".into(),
    ))
}

pub(crate) fn cut_scope(head: &PartitionHead) -> Result<ManifestScope, CoordError> {
    let generation = NonZeroU64::new(head.generation)
        .ok_or_else(|| CoordError::Codec("head generation must be positive".into()))?;
    ManifestScope::new(generation, &head.partition_id)
        .map_err(|error| CoordError::Codec(error.to_string()))
}

impl From<ArchivedJournalCutError> for CoordError {
    fn from(error: ArchivedJournalCutError) -> Self {
        match error {
            ArchivedJournalCutError::Store(error) => Self::Store(error),
            ArchivedJournalCutError::Coord(error) => error,
            other => Self::Codec(other.to_string()),
        }
    }
}
