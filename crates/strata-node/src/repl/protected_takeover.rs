//! Runs protected archive preparation after takeover admission and preference staggering.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, LogPosition, ObjectStore};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::archive::{
    ArchiveIncarnation, ArchiveTakeoverPreparation, ArchiveTakeoverStep, FenceError,
    FenceRetention, FenceStep, TakeoverPreparationError, TakeoverSnapshot,
};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::takeover::{
    ComputedArchiveFence, PrecheckFence, attempt_takeover_inner, record_if_store_outage,
};
use crate::coord::{
    CoordError, LivenessTracker, PartitionHead, RetentionClass, StormGuard, TierProfile,
};

use crate::doc::{JournalUploadError, JournalUploadQueue};

use super::failover::{
    ClaimReadiness, finish_failover, preflight_sealed_claim, validate_fenced_takeover,
};
use super::fenced_restore::VerifiedPrefix;
use super::{FailoverOutcome, FencedRestoreError, PartitionOwner, ReplError, ReplicaState};
use super::{recovery_anchor, staged_authority};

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
    Preparation(TakeoverPreparationError),
    #[error(transparent)]
    Restore(FencedRestoreError),
    #[error("protected takeover staged archive: {0}")]
    StagedArchive(#[from] JournalUploadError),
    #[error("staged successor {node_id:?} boot {boot} is retired or superseded")]
    SupersededBoot { node_id: String, boot: u64 },
}

impl From<TakeoverPreparationError> for ProtectedTakeoverError {
    fn from(error: TakeoverPreparationError) -> Self {
        match error {
            TakeoverPreparationError::Fence(FenceError::Coordination(
                error @ CoordError::SupersededBoot { .. },
            )) => error.into(),
            TakeoverPreparationError::Fence(FenceError::StagedAdmission(error)) => error.into(),
            other => Self::Preparation(other),
        }
    }
}

impl From<CoordError> for ProtectedTakeoverError {
    fn from(error: CoordError) -> Self {
        match error {
            CoordError::SupersededBoot { node_id, boot } => Self::SupersededBoot { node_id, boot },
            other => Self::Restore(FencedRestoreError::from(other)),
        }
    }
}

impl From<ReplError> for ProtectedTakeoverError {
    fn from(error: ReplError) -> Self {
        match error {
            ReplError::Coord(error) => error.into(),
            ReplError::StagedArchiveAdmission(error) => (*error).into(),
            other => Self::Restore(FencedRestoreError::from(other)),
        }
    }
}

impl From<FencedRestoreError> for ProtectedTakeoverError {
    fn from(error: FencedRestoreError) -> Self {
        match error {
            FencedRestoreError::Replica(error) => error.into(),
            other => Self::Restore(other),
        }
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
    ProtectedRecovery {
        env,
        request,
        protection,
        staged_archive: None,
    }
    .run(self_node_id, tracker, storm_guard)
    .await
}

/// Performs protected takeover with a shared durable archive receipt before A5 activation.
/// The caller runs the uploader and receipt collector independently, using the same
/// environment type, primary store instance, and boot as the takeover. A resumed uploader
/// also needs the same log device. Retain both the queue
/// and the same `request.local_replica` `Arc` across same-boot retries so an in-flight
/// resumed receipt scan stays tied to the replica it verified.
/// The activated owner keeps the queue for subsequent degraded writes.
pub async fn takeover_and_activate_protected_staged<'a, E: Env>(
    env: &E,
    self_node_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    request: ProtectedArchiveTakeover<'a, E::PrimaryStore>,
    protection: impl Fn(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, E::PrimaryStore>,
    staged_archive: Arc<Mutex<JournalUploadQueue>>,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    ProtectedRecovery {
        env,
        request,
        protection,
        staged_archive: Some(staged_archive),
    }
    .run(self_node_id, tracker, storm_guard)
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
    staged_archive: Option<Arc<Mutex<JournalUploadQueue>>>,
}

impl<'a, E, P> ProtectedRecovery<'a, '_, E, P>
where
    E: Env,
    P: Fn(&ArchiveIncarnation, RetentionClass) -> FenceRetention<'a, E::PrimaryStore>,
{
    async fn run(
        self,
        self_node_id: &str,
        tracker: &mut LivenessTracker,
        storm_guard: &mut StormGuard,
    ) -> Result<FailoverOutcome, ProtectedTakeoverError> {
        let snapshot = self.request.snapshot;
        if snapshot.head().requires_protected_a5_recovery() && self.staged_archive.is_none() {
            return Err(ReplError::StagedArchiveRequired {
                epoch: snapshot.head().epoch,
            }
            .into());
        }
        let env = self.env;
        let partition_id = &snapshot.head().partition_id;
        validate_fenced_takeover(
            env,
            self_node_id,
            partition_id,
            snapshot,
            &self.request.local_replica,
        )?;
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.verify_staged_candidate(self_node_id, None, storm_guard)
            .await?;
        let local = &self.request.local_replica;
        let mut verified = None;
        let outcome = attempt_takeover_inner(
            env,
            self_node_id,
            partition_id,
            tracker,
            storm_guard,
            self.request.base_stagger,
            PrecheckFence::Sealed(snapshot.token()),
            async |epoch| local.has_intact_barrier_for_epoch(epoch).await,
            async |head, tracker, guard| {
                let (fence, prepared) = self.preflight(self_node_id, head, tracker, guard).await?;
                verified = Some(prepared);
                Ok::<_, ProtectedTakeoverError>(fence)
            },
            async |proposed, readiness: &ClaimReadiness, guard| {
                self.verify_staged_claim(proposed, guard).await?;
                readiness
                    .fence(log, local, snapshot, proposed.epoch)
                    .await?;
                Ok(())
            },
            async |proposed, readiness, guard| {
                self.verify_staged_claim(proposed, guard).await?;
                if let Some(readiness) = readiness {
                    readiness.verify_attachment(log)?;
                }
                Ok(())
            },
        )
        .await?;
        finish_failover(outcome, self_node_id, Arc::clone(local), async |owner| {
            self.activate(owner, verified, tracker, storm_guard).await
        })
        .await
    }

    async fn verify_staged_candidate(
        &self,
        node_id: &str,
        target: Option<Epoch>,
        guard: &mut StormGuard,
    ) -> Result<(), ProtectedTakeoverError> {
        self.verify_staged_boot(
            self.request.snapshot.head(),
            node_id,
            self.env.local_node_epoch(node_id),
            target,
            guard,
        )
        .await
    }

    async fn verify_staged_claim(
        &self,
        proposed: &PartitionHead,
        guard: &mut StormGuard,
    ) -> Result<(), ProtectedTakeoverError> {
        self.verify_staged_boot(
            proposed,
            &proposed.owner,
            NonZeroU64::new(proposed.owner_node_epoch),
            Some(proposed.epoch),
            guard,
        )
        .await
    }

    async fn verify_staged_boot(
        &self,
        head: &PartitionHead,
        node_id: &str,
        boot: Option<NonZeroU64>,
        target: Option<Epoch>,
        guard: &mut StormGuard,
    ) -> Result<(), ProtectedTakeoverError> {
        if let Some(queue) = &self.staged_archive {
            let boot = boot.ok_or(FencedRestoreError::BootIncarnation)?;
            staged_authority::verify_admission(self.env, queue, head, node_id, boot, target)
                .await
                .inspect_err(|err| {
                    if let ReplError::Coord(err) = err {
                        record_if_store_outage(err, guard, self.env.clock());
                    }
                })?;
        }
        Ok(())
    }

    async fn preflight(
        &self,
        node_id: &str,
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
        let (preparation, anchor) = self.prepare(node_id, target, tracker, guard).await?;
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
        owner.staged_archive =
            self.staged_archive
                .as_ref()
                .map(|queue| staged_authority::StagedArchive::Protected {
                    queue: Arc::clone(queue),
                    enable_shared_a5: false,
                });
        let head = owner.head();
        let eligible_claim = head.degraded
            && head.tier_profile == TierProfile::Full
            && head.prev_quorum.is_none()
            && head.archive_fence.is_some();
        let local_fallback = head.is_pending_shared_regrow_fallback()
            && self.env.local_node_epoch(&head.owner).map(NonZeroU64::get)
                == Some(head.owner_node_epoch);
        if head.activated || !eligible_claim || local_fallback {
            self.verify_staged_candidate(&head.owner, None, guard)
                .await?;
            return Ok(owner.recover_and_activate(self.env).await?);
        }
        let (preparation, prefix, checkpoint) = if let Some(prepared) = verified {
            (
                prepared.preparation,
                Some(prepared.prefix),
                prepared.checkpoint,
            )
        } else {
            let (preparation, anchor) = self
                .prepare(&head.owner, head.epoch, tracker, guard)
                .await?;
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
        node_id: &str,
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
        let boot = self.env.local_node_epoch(node_id);
        self.verify_staged_boot(
            self.request.snapshot.head(),
            node_id,
            boot,
            Some(target),
            guard,
        )
        .await?;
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
        let staged_successor = if let Some(queue) = &self.staged_archive {
            let boot = boot.ok_or(FencedRestoreError::BootIncarnation)?;
            preparation.preserve_staged_successor(ArchiveIncarnation {
                node_id: node_id.to_owned(),
                node_epoch: boot.get(),
            });
            Some((queue, boot))
        } else {
            None
        };
        prepare_streams(
            &mut preparation,
            tracker,
            guard,
            clock,
            &self.protection,
            &async || {
                if let Some((queue, boot)) = staged_successor {
                    staged_authority::verify_admission(
                        self.env,
                        queue,
                        self.request.snapshot.head(),
                        node_id,
                        boot,
                        Some(target),
                    )
                    .await
                    .map_err(|err| match err {
                        ReplError::Coord(err) => FenceError::Coordination(err),
                        err => FenceError::StagedAdmission(err),
                    })?;
                }
                Ok(())
            },
        )
        .await?;
        Ok((preparation, checkpoint))
    }

    async fn checkpoint(
        &self,
        log: &E::Log,
        guard: &mut StormGuard,
    ) -> Result<Option<SealedRecoveryAnchor>, FencedRestoreError> {
        let snapshot = self.request.snapshot;
        let local = &self.request.local_replica;
        let result = async {
            let checkpoint = recovery_anchor::select(log, local, snapshot).await?;
            if let Some(selected) = checkpoint.as_ref() {
                recovery_anchor::verify_durable(log, local, snapshot, Some(selected)).await?;
                if let Some(pinned) = snapshot.head().sealed_recovery_anchor.as_deref()
                    && pinned.point.position <= selected.point.position
                    && pinned != selected
                {
                    recovery_anchor::verify_durable(log, local, snapshot, Some(pinned)).await?;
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
    check_authority: &impl AsyncFn() -> Result<(), FenceError>,
) -> Result<(), ProtectedTakeoverError> {
    loop {
        match preparation
            .next_with_admission(tracker, guard, clock, protect, check_authority)
            .await?
        {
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
