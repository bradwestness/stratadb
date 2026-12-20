//! End-to-end partition failover and degraded RF-1 archive takeover orchestration (`A1`, `A4`, `A6`, `L1`).

use std::ops::AsyncFnOnce;
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Clock, Env, LogPoint, LogPosition, ObjectPath, ObjectStore, VersionToken};

use crate::archive::{FencedReplayError, TakeoverSnapshot, previous_activation};
use crate::coord::head::SealedRecoveryAnchor;
use crate::coord::takeover::{
    ComputedArchiveFence, PrecheckFence, attempt_takeover_inner, record_if_store_outage,
};
use crate::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, OwnerHistoryEntry, PartitionHead, StormGuard,
    TakeoverOutcome, TierProfile,
};

use super::degraded::{DegradedHistory, parse_degraded_segment_path};
use super::error::ReplError;
use super::fenced_restore::{
    FencedRecoverySource, FencedRestoreError, VerifiedPrefix, uses_planned_sources,
    verify_claim_coverage,
};
use super::owner::PartitionOwner;
use super::recovery_anchor;
use super::replica::ReplicaState;

/// Outcome of attempting end-to-end partition failover and epoch activation.
pub enum FailoverOutcome {
    /// This node won takeover, recovered the log (including archived degraded segments on `A6`
    /// survivor loss), committed the new epoch-start `Barrier`, and activated ownership.
    BecameOwner {
        owner: PartitionOwner,
        barrier_pos: LogPosition,
        archive_fence: Option<ArchiveFenceRef>,
    },
    /// This node already owns the partition; returns the recovered/rehydrated [`PartitionOwner`].
    AlreadyOwner {
        owner: PartitionOwner,
        commit_index: LogPosition,
    },
    /// Another node took over the partition while this node was staggering.
    AlreadyTakenOver {
        current: PartitionHead,
        token: VersionToken,
    },
    /// Another node won the concurrent head CAS race.
    LostRace {
        current: PartitionHead,
        token: VersionToken,
    },
}

/// Computes the create-only `A6` [`ArchiveFenceRef`] needed to take over a degraded RF-1
/// [`TierProfile::Full`] partition by scanning `partitions/{pid}/degraded/` for the dead
/// survivor's highest uploaded position. A later recorded activation bounds the
/// contribution of uploads from older epochs.
///
/// Returns `Ok(None)` for multi-replica [`TierProfile::Full`] heads (`!head.degraded`), and
/// fails closed on non-`Full` (`Object` / `MemoryObject`) profiles until `oblog` `STFN` fencing
/// is implemented.
pub async fn compute_archive_fence<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<Option<ArchiveFenceRef>, ReplError> {
    head.validate()?;
    if head.tier_profile != TierProfile::Full {
        return Err(ReplError::Coord(CoordError::InvalidTransition(format!(
            "archive takeover fencing for {:?} tier profile is not yet supported (requires oblog STFN fencing)",
            head.tier_profile
        ))));
    }
    if head.requires_protected_a5_recovery() {
        return Err(CoordError::SealedRecoveryRequired { epoch: head.epoch }.into());
    }
    if !head.degraded {
        return Ok(None);
    }
    let degraded_prefix = ObjectPath::parse(format!("partitions/{}/degraded", head.partition_id))
        .map_err(|e| ReplError::Codec(format!("invalid degraded prefix: {e}")))?;
    let listed = store.list(Some(&degraded_prefix), None).await?;
    let prefix_slash = format!("{}/", degraded_prefix.as_str());
    let mut max_end_pos = 0_u64;
    let mut history = DegradedHistory::default();
    for meta in listed {
        let (seg_epoch, start_pos, end_pos) =
            parse_degraded_segment_path(&prefix_slash, &meta.path)?;
        if seg_epoch > head.epoch {
            return Err(ReplError::Fenced {
                promised_epoch: seg_epoch,
            });
        }
        let retained_end = history
            .retained_end(store, head, seg_epoch, end_pos)
            .await?;
        if let Some(end) = retained_end.filter(|&end| end >= start_pos) {
            max_end_pos = max_end_pos.max(end.0);
        }
    }
    let next_seq = max_end_pos
        .checked_add(1)
        .ok_or_else(|| ReplError::Codec("archive fence next_seq overflow".to_owned()))?;
    Ok(Some(ArchiveFenceRef {
        survivor_node: head.owner.clone(),
        next_seq,
    }))
}

/// Executes full preference-staggered failover or degraded RF-1 archive takeover (`A6`, `RPO 0`),
/// recovers the partition log (from `prev_quorum` peers and/or archived degraded segments),
/// commits the activation `Barrier` (`A4`), and returns an active [`PartitionOwner`].
pub async fn takeover_and_activate<E: Env>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    base_stagger: Duration,
    local_replica: Arc<ReplicaState>,
) -> Result<FailoverOutcome, ReplError> {
    validate_partition(partition_id, &local_replica)?;
    let outcome = attempt_takeover_inner(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        PrecheckFence::Deferred,
        async |_| true,
        async |head, _, guard| {
            compute_takeover_fence(env.primary_store(), head)
                .await
                .inspect_err(|err| record_if_store_outage(err, guard, env.clock()))
        },
        async |_, &(), _| Ok(()),
        async |_, _, _| Ok(()),
    )
    .await?;
    finish_failover(outcome, self_node_id, local_replica, async |owner| {
        owner.recover_and_activate(env).await
    })
    .await
}

/// A caller-selected sealed recovery plan for a degraded full-profile takeover.
pub struct FencedTakeoverPlan<'a, S> {
    pub(super) local_replica: Arc<ReplicaState>,
    pub(super) sources: &'a [FencedRecoverySource<'a, S>],
    pub(super) anchor: LogPoint,
    pub(super) snapshot: &'a TakeoverSnapshot<'a, S>,
    pub(super) checkpoint_plan: Option<Arc<crate::archive::CheckpointReadPlan>>,
}

impl<'a, S> FencedTakeoverPlan<'a, S> {
    /// Binds caller-selected sources and a verified local anchor to the exact
    /// snapshot used to select them. Sources must be in activation order.
    #[must_use]
    pub const fn new(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        local_replica: Arc<ReplicaState>,
        sources: &'a [FencedRecoverySource<'a, S>],
        anchor: LogPoint,
    ) -> Self {
        Self {
            local_replica,
            sources,
            anchor,
            snapshot,
            checkpoint_plan: None,
        }
    }
}

async fn sealed_claim_fence(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<(ArchiveFenceRef, OwnerHistoryEntry), CoordError> {
    if !(head.degraded || head.requires_protected_a5_recovery())
        || head.tier_profile != TierProfile::Full
        || head.prev_quorum.is_some()
    {
        return Err(CoordError::InvalidTransition(
            "sealed recovery requires a degraded full-profile claim with no pending prior quorum"
                .into(),
        ));
    }
    let previous = sealed_predecessor(store, head).await?;
    // An acknowledgement updates the exact head token used for the claim.
    // A standalone legacy PUT cannot raise the acknowledged floor.
    let next_seq = previous
        .last_position
        .and_then(|position| position.0.checked_add(1))
        .ok_or_else(|| {
            CoordError::InvalidTransition("missing or overflowing A5 watermark".into())
        })?;
    Ok((
        ArchiveFenceRef {
            survivor_node: head.owner.clone(),
            next_seq,
        },
        previous,
    ))
}

async fn sealed_predecessor(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<OwnerHistoryEntry, CoordError> {
    let previous = if head.activated {
        head.acknowledged_a5_position()
            .and_then(|_| head.owner_history.get(&head.epoch.0).cloned())
    } else {
        previous_activation(store, head).await?
    };
    previous.ok_or_else(|| {
        CoordError::InvalidTransition("sealed recovery requires a prior A5 activation".into())
    })
}

/// Claims and activates a partition using authoritative journal reconstruction from sealed archives.
/// The caller supplies the required ranges from continuously protected streams and serializes
/// recovery on this node. This path requires a boot-stamped environment and a proven
/// degraded activation. The legacy A5 archive remains the successor's synchronous write path.
///
/// The sealed prefix must cover the pinned A5 watermark before claiming ownership.
/// A failed restore after claiming leaves the claim unactivated. The same incarnation can retry with a
/// corrected plan. An eligible replacement can supersede the unactivated claim once its
/// incarnation is no longer live. Use this entry point only when all eligible nodes support
/// sealed claims and abandonment in checkpointed owner history. An activated owner with
/// an intact local barrier uses ordinary restart.
pub async fn takeover_and_activate_from_archive<E: Env>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    base_stagger: Duration,
    recovery: FencedTakeoverPlan<'_, E::PrimaryStore>,
) -> Result<FailoverOutcome, FencedRestoreError> {
    if recovery.snapshot.head().requires_protected_a5_recovery() {
        return Err(ReplError::StagedArchiveRequired {
            epoch: recovery.snapshot.head().epoch,
        }
        .into());
    }
    validate_fenced_takeover(
        env,
        self_node_id,
        partition_id,
        recovery.snapshot,
        &recovery.local_replica,
    )?;
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let mut verified_prefix = None;
    let mut checkpoint = None;
    let outcome = attempt_takeover_inner(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        PrecheckFence::Sealed(recovery.snapshot.token()),
        async |epoch| {
            recovery
                .local_replica
                .has_intact_barrier_for_epoch(epoch)
                .await
        },
        async |head, _, guard| {
            recovery.local_replica.sync_promised_epoch(log).await?;
            let base = recovery.local_replica.replay_base().await;
            let reclaimed = base.position.0 != 0 && uses_planned_sources(recovery.sources);
            let anchor = if reclaimed {
                None
            } else {
                recovery_anchor::capture(
                    log,
                    &recovery.local_replica,
                    recovery.snapshot,
                    recovery.anchor,
                )
                .await
                .inspect_err(|err| record_restore_outage(err, guard, env.clock()))?
            };
            let (fence, prefix) = preflight_sealed_claim(env, head, &recovery, guard).await?;
            let anchor = if reclaimed {
                Some(
                    prefix
                        .capture_reclaimed_checkpoint(
                            log,
                            &recovery.local_replica,
                            recovery.snapshot,
                            base,
                        )
                        .await
                        .inspect_err(|err| record_restore_outage(err, guard, env.clock()))?,
                )
            } else {
                anchor
            };
            let readiness = ClaimReadiness::new(Arc::clone(&prefix), anchor.clone());
            verified_prefix = Some(prefix);
            checkpoint = anchor;
            Ok::<_, FencedRestoreError>(readiness.with_fence(fence))
        },
        async |head, readiness: &ClaimReadiness, _| {
            readiness
                .fence(log, &recovery.local_replica, recovery.snapshot, head.epoch)
                .await
        },
        async |_, readiness, _| {
            readiness
                .map_or(Ok(()), |readiness| readiness.verify_attachment(log))
                .map_err(Into::into)
        },
    )
    .await?;
    let local_replica = Arc::clone(&recovery.local_replica);
    finish_failover(outcome, self_node_id, local_replica, async |owner| {
        if owner.head().activated {
            return Ok(owner.recover_and_activate(env).await?);
        }
        owner
            .activate_from_sealed_archive(env, &recovery, verified_prefix, checkpoint)
            .await
    })
    .await
}

pub(super) struct ClaimReadiness {
    prefix: Arc<VerifiedPrefix>,
    checkpoint: Option<SealedRecoveryAnchor>,
}

impl ClaimReadiness {
    pub(super) const fn new(
        prefix: Arc<VerifiedPrefix>,
        checkpoint: Option<SealedRecoveryAnchor>,
    ) -> Self {
        Self { prefix, checkpoint }
    }

    pub(super) fn with_fence(self, fence: ArchiveFenceRef) -> ComputedArchiveFence<Self> {
        ComputedArchiveFence::sealed(fence, self.checkpoint.clone(), self)
    }

    pub(super) async fn fence(
        &self,
        log: &impl strata_substrate::LogDevice,
        local: &ReplicaState,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        target: strata_substrate::Epoch,
    ) -> Result<(), FencedRestoreError> {
        let planned = self
            .prefix
            .checkpoint_plan
            .as_ref()
            .map(|plan| snapshot.with_checkpoint_plan(Arc::clone(plan)));
        self.prefix
            .fence_claim_checkpoint(
                log,
                local,
                planned.as_ref().unwrap_or(snapshot),
                target,
                self.checkpoint.as_ref(),
            )
            .await
    }

    pub(super) fn verify_attachment(
        &self,
        log: &impl strata_substrate::LogDevice,
    ) -> Result<(), ReplError> {
        self.prefix.verify_attachment(log)
    }
}

pub(super) fn validate_fenced_takeover<E: Env>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    snapshot: &TakeoverSnapshot<'_, E::PrimaryStore>,
    local_replica: &ReplicaState,
) -> Result<(), FencedRestoreError> {
    if env.local_node_epoch(self_node_id).is_none() {
        return Err(FencedRestoreError::BootIncarnation);
    }
    env.log_device().ok_or(ReplError::MissingLogDevice)?;
    validate_partition(partition_id, local_replica)?;
    if !std::ptr::eq(env.primary_store(), snapshot.store()) {
        return Err(FencedReplayError::StoreMismatch.into());
    }
    if snapshot.head().partition_id != partition_id {
        return Err(FencedReplayError::HeadChanged.into());
    }
    Ok(())
}

pub(super) async fn preflight_sealed_claim<E: Env>(
    env: &E,
    head: &PartitionHead,
    recovery: &FencedTakeoverPlan<'_, E::PrimaryStore>,
    guard: &mut StormGuard,
) -> Result<(ArchiveFenceRef, Arc<VerifiedPrefix>), FencedRestoreError> {
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let (fence, previous) = sealed_claim_fence(env.primary_store(), head)
        .await
        .inspect_err(|err| record_if_store_outage(err, guard, env.clock()))?;
    let planned = recovery
        .checkpoint_plan
        .as_ref()
        .map(|plan| recovery.snapshot.with_checkpoint_plan(Arc::clone(plan)));
    let (prefix, uploaded) = verify_claim_coverage(
        planned.as_ref().unwrap_or(recovery.snapshot),
        recovery.sources,
        &recovery.local_replica,
        log,
        recovery.anchor,
        &previous,
    )
    .await
    .inspect_err(|err| record_restore_outage(err, guard, env.clock()))?;
    if head.shared_a5_since_epoch.is_none() {
        prefix.require_legacy_coverage(uploaded)?;
    }
    Ok((fence, Arc::new(prefix)))
}

fn record_restore_outage(err: &FencedRestoreError, guard: &mut StormGuard, clock: &impl Clock) {
    if err.is_store_outage() {
        guard.record_store_failure(clock.now());
    }
}

fn validate_partition(partition_id: &str, local_replica: &ReplicaState) -> Result<(), ReplError> {
    if local_replica.partition_id() != partition_id {
        return Err(ReplError::InvalidRequest(format!(
            "partition mismatch: requested {partition_id:?}, local replica {:?}",
            local_replica.partition_id()
        )));
    }
    Ok(())
}

async fn compute_takeover_fence(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<ComputedArchiveFence, CoordError> {
    match compute_archive_fence(store, head).await {
        Ok(fence) => Ok(ComputedArchiveFence::ordinary(fence)),
        Err(ReplError::Fenced { .. }) => Ok(ComputedArchiveFence::Superseded),
        Err(ReplError::Store(err)) => Err(CoordError::Store(err)),
        Err(ReplError::Coord(err)) => Err(err),
        Err(err) => Err(CoordError::Codec(err.to_string())),
    }
}

pub(super) async fn finish_failover<R: From<ReplError>>(
    outcome: TakeoverOutcome,
    self_node_id: &str,
    local_replica: Arc<ReplicaState>,
    activate: impl AsyncFnOnce(&mut PartitionOwner) -> Result<LogPosition, R>,
) -> Result<FailoverOutcome, R> {
    match outcome {
        TakeoverOutcome::Won { head, token } => {
            let archive_fence = head.archive_fence.clone();
            let mut owner = PartitionOwner::new(self_node_id, head, token, local_replica)?;
            let barrier_pos = activate(&mut owner).await?;
            Ok(FailoverOutcome::BecameOwner {
                owner,
                barrier_pos,
                archive_fence,
            })
        }
        TakeoverOutcome::AlreadyOwner { head, token } => {
            let mut owner = PartitionOwner::new(self_node_id, head, token, local_replica)?;
            let commit_index = activate(&mut owner).await?;
            Ok(FailoverOutcome::AlreadyOwner {
                owner,
                commit_index,
            })
        }
        TakeoverOutcome::AlreadyTakenOver { current, token } => {
            Ok(FailoverOutcome::AlreadyTakenOver { current, token })
        }
        TakeoverOutcome::LostRace { current, token } => {
            Ok(FailoverOutcome::LostRace { current, token })
        }
    }
}
