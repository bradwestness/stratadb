//! Runs protected archive preparation after takeover admission and preference staggering.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, LogPosition, ObjectStore};
use thiserror::Error;

use crate::archive::{
    ArchiveIncarnation, ArchiveTakeoverPreparation, ArchiveTakeoverStep, FenceRetention, FenceStep,
    TakeoverPreparationError, TakeoverSnapshot,
};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::takeover::{ComputedArchiveFence, PrecheckFence, attempt_takeover_inner};
use crate::coord::{
    CoordError, LivenessTracker, PartitionHead, RetentionClass, StormGuard, TierProfile,
};

use super::failover::{
    ClaimReadiness, finish_failover, preflight_sealed_claim, validate_fenced_takeover,
};
use super::fenced_restore::VerifiedPrefix;
use super::recovery_anchor;
use super::{FailoverOutcome, FencedRestoreError, PartitionOwner, ReplError, ReplicaState};

/// The pinned head, local replica, and class assignments for protected recovery.
pub struct ProtectedArchiveTakeover<'a, S> {
    pub snapshot: &'a TakeoverSnapshot<'a, S>,
    pub local_replica: Arc<ReplicaState>,
    /// Nonempty class assignments for historical epochs, when known independently.
    pub historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
    pub base_stagger: Duration,
}

/// Admission, preparation, or activation of a protected archive takeover failed.
#[derive(Debug, Error)]
pub enum ProtectedTakeoverError {
    #[error("archive fence at slot {sequence} for upload epoch {upload_epoch:?} is unconfirmed")]
    RetryFence { upload_epoch: Epoch, sequence: u64 },
    #[error(transparent)]
    Preparation(#[from] TakeoverPreparationError),
    #[error(transparent)]
    Restore(#[from] FencedRestoreError),
}

impl From<CoordError> for ProtectedTakeoverError {
    fn from(error: CoordError) -> Self {
        FencedRestoreError::from(error).into()
    }
}

impl From<ReplError> for ProtectedTakeoverError {
    fn from(error: ReplError) -> Self {
        FencedRestoreError::from(error).into()
    }
}

/// Attempts a takeover from continuously protected archive streams. The same
/// storm guard governs admission, preparation, and the claim. The caller
/// serializes recovery on the replica and provides protection evidence for each
/// selected stream. Use only after all eligible writers support checked fencing
/// and sealed claims. Ordinary owner restarts can reuse their local state.
pub async fn takeover_and_activate_protected<'a, E: Env>(
    env: &E,
    self_node_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    request: ProtectedArchiveTakeover<'a, E::PrimaryStore>,
    protection: impl Fn(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, E::PrimaryStore>,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    let snapshot = request.snapshot;
    let partition_id = &snapshot.head().partition_id;
    validate_fenced_takeover(
        env,
        self_node_id,
        partition_id,
        snapshot,
        &request.local_replica,
    )?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let recovery = ProtectedRecovery {
        env,
        request,
        protection,
    };
    let local = &recovery.request.local_replica;
    let mut verified = None;
    let outcome = attempt_takeover_inner(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        recovery.request.base_stagger,
        PrecheckFence::Sealed(snapshot.token()),
        async |epoch| local.has_intact_barrier_for_epoch(epoch).await,
        async |head, tracker, guard| {
            let (fence, prepared) = recovery.preflight(head, tracker, guard).await?;
            verified = Some(prepared);
            Ok::<_, ProtectedTakeoverError>(fence)
        },
        async |epoch, readiness: ClaimReadiness| {
            Ok(readiness.fence(log, local, snapshot.head(), epoch).await?)
        },
    )
    .await?;
    finish_failover(outcome, self_node_id, Arc::clone(local), async |owner| {
        recovery
            .activate(owner, verified, tracker, storm_guard)
            .await
    })
    .await
}

struct PreparedArchiveClaim<'a, S> {
    preparation: ArchiveTakeoverPreparation<'a, S>,
    prefix: Arc<VerifiedPrefix>,
    checkpoint: Option<SealedRecoveryAnchor>,
}

struct ProtectedRecovery<'a, 'e, E: Env, P> {
    env: &'e E,
    request: ProtectedArchiveTakeover<'a, E::PrimaryStore>,
    protection: P,
}

impl<'a, E, P> ProtectedRecovery<'a, '_, E, P>
where
    E: Env,
    P: Fn(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, E::PrimaryStore>,
{
    async fn preflight(
        &self,
        head: &PartitionHead,
        tracker: &mut LivenessTracker,
        guard: &mut StormGuard,
    ) -> Result<
        (
            ComputedArchiveFence<ClaimReadiness>,
            PreparedArchiveClaim<'a, E::PrimaryStore>,
        ),
        ProtectedTakeoverError,
    > {
        let target = Epoch(head.epoch.0.saturating_add(1));
        let (preparation, anchor) = self.prepare(target, tracker, guard).await?;
        guard.check_allowed(self.env.clock().now())?;
        let plan = preparation.bind_completed_seals()?;
        let recovery = plan.for_takeover(Arc::clone(&self.request.local_replica));
        let (fence, prefix) = preflight_sealed_claim(self.env, head, &recovery, guard).await?;
        Ok((
            ClaimReadiness::new(Arc::clone(&prefix), anchor.clone()).with_fence(fence),
            PreparedArchiveClaim {
                preparation,
                prefix,
                checkpoint: anchor,
            },
        ))
    }

    async fn activate(
        &self,
        owner: &mut PartitionOwner,
        verified: Option<PreparedArchiveClaim<'a, E::PrimaryStore>>,
        tracker: &mut LivenessTracker,
        guard: &mut StormGuard,
    ) -> Result<LogPosition, ProtectedTakeoverError> {
        let head = owner.head();
        let eligible_claim = head.degraded
            && head.tier_profile == TierProfile::Full
            && head.prev_quorum.is_none()
            && head.archive_fence.is_some();
        if head.activated || !eligible_claim {
            return Ok(owner.recover_and_activate(self.env).await?);
        }
        let (preparation, prefix, checkpoint) = if let Some(prepared) = verified {
            (
                prepared.preparation,
                Some(prepared.prefix),
                prepared.checkpoint,
            )
        } else {
            let (preparation, anchor) = self.prepare(head.epoch, tracker, guard).await?;
            (preparation, None, anchor)
        };
        let plan = preparation.bind_completed_seals()?;
        let recovery = plan.for_takeover(Arc::clone(&self.request.local_replica));
        Ok(owner
            .activate_from_sealed_archive(self.env, &recovery, prefix, checkpoint)
            .await?)
    }

    async fn prepare(
        &self,
        target: Epoch,
        tracker: &mut LivenessTracker,
        guard: &mut StormGuard,
    ) -> Result<
        (
            ArchiveTakeoverPreparation<'a, E::PrimaryStore>,
            Option<SealedRecoveryAnchor>,
        ),
        ProtectedTakeoverError,
    > {
        let log = self.env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let local = &self.request.local_replica;
        let promised_epoch = local.sync_promised_epoch(log).await?;
        if promised_epoch > target {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        let checkpoint = self.checkpoint(log, guard).await?;
        let clock = self.env.clock();
        let mut preparation = ArchiveTakeoverPreparation::new(
            self.request.snapshot,
            checkpoint
                .as_ref()
                .map_or_else(Default::default, |saved| saved.point),
            self.request.historical_classes.clone(),
            clock.wall().0 / 1_000,
        )?;
        prepare_streams(&mut preparation, tracker, guard, clock, &self.protection).await?;
        Ok((preparation, checkpoint))
    }

    async fn checkpoint(
        &self,
        log: &E::Log,
        guard: &mut StormGuard,
    ) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
        let snapshot = self.request.snapshot;
        let result = async {
            let checkpoint =
                recovery_anchor::select(log, &self.request.local_replica, snapshot).await?;
            if let Some(selected) = checkpoint.as_ref() {
                recovery_anchor::verify_durable(log, snapshot.head(), Some(selected)).await?;
                if let Some(pinned) = snapshot.head().sealed_recovery_anchor.as_deref()
                    && pinned.point.position <= selected.point.position
                    && pinned != selected
                {
                    recovery_anchor::verify_durable(log, snapshot.head(), Some(pinned)).await?;
                }
            }
            snapshot.verify_current().await?;
            // Stream retirement can succeed even if the successor head CAS never runs.
            recovery_anchor::persist(log, checkpoint.as_ref()).await?;
            Ok(checkpoint)
        }
        .await;
        result.inspect_err(|err: &FencedRestoreError| {
            if err.is_store_outage() {
                guard.record_store_failure(self.env.clock().now());
            }
        })
    }
}

async fn prepare_streams<'a, S: ObjectStore, C: Clock>(
    preparation: &mut ArchiveTakeoverPreparation<'a, S>,
    tracker: &mut LivenessTracker,
    guard: &mut StormGuard,
    clock: &C,
    protect: &impl Fn(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, S>,
) -> Result<(), ProtectedTakeoverError> {
    loop {
        match preparation.next(tracker, guard, clock, protect).await? {
            ArchiveTakeoverStep::Complete => return Ok(()),
            ArchiveTakeoverStep::Fence {
                upload_epoch,
                step: FenceStep::Retry { sequence },
            } => {
                return Err(ProtectedTakeoverError::RetryFence {
                    upload_epoch,
                    sequence,
                });
            }
            ArchiveTakeoverStep::Continue | ArchiveTakeoverStep::Fence { .. } => {}
        }
        tokio::task::yield_now().await;
    }
}
