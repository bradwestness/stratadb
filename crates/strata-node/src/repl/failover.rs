//! End-to-end partition failover and degraded RF-1 archive takeover orchestration (`A1`, `A4`, `A6`, `L1`).

use std::ops::AsyncFnOnce;
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Env, LogPoint, LogPosition, ObjectPath, ObjectStore, VersionToken};

use crate::archive::{FencedReplayError, TakeoverSnapshot, previous_activation};
use crate::coord::takeover::{ComputedArchiveFence, PrecheckFence, attempt_takeover_inner};
use crate::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, OwnerHistoryEntry, PartitionHead, StormGuard,
    TakeoverOutcome, TierProfile,
};

use super::degraded::{DegradedHistory, parse_degraded_segment_path};
use super::error::ReplError;
use super::fenced_restore::{FencedRecoverySource, FencedRestoreError};
use super::owner::PartitionOwner;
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
    let outcome = claim_for_activation(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        None,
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
    snapshot: &'a TakeoverSnapshot<'a, S>,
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
        }
    }
}

impl<S> FencedTakeoverPlan<'_, S> {
    pub(super) async fn archive_fence(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
    ) -> Result<ArchiveFenceRef, CoordError> {
        if !head.degraded || head.tier_profile != TierProfile::Full || head.prev_quorum.is_some() {
            return Err(CoordError::InvalidTransition(
                "sealed recovery requires a degraded full-profile claim with no pending prior quorum".into(),
            ));
        }
        let previous = sealed_predecessor(store, head).await?;
        let Some(last) = self.sources.last() else {
            return Err(CoordError::InvalidTransition(
                "missing sealed recovery streams".into(),
            ));
        };
        if previous.node_id != last.incarnation.node_id
            || previous.node_epoch != last.incarnation.node_epoch
            || head.retention_class != last.retention_class
            || last.through.is_some()
        {
            return Err(CoordError::InvalidTransition(
                "sealed recovery plan requires the last stream of the activated A5 owner".into(),
            ));
        }
        // An acknowledgement updates the exact head token used for the claim.
        // A standalone legacy PUT cannot raise the acknowledged floor.
        let next_seq = previous
            .last_position
            .and_then(|position| position.0.checked_add(1))
            .ok_or_else(|| {
                CoordError::InvalidTransition("missing or overflowing A5 watermark".into())
            })?;
        Ok(ArchiveFenceRef {
            survivor_node: head.owner.clone(),
            next_seq,
        })
    }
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
/// A failed restore leaves the claim unactivated. The same incarnation can retry with a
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
    if env.local_node_epoch(self_node_id).is_none() {
        return Err(FencedRestoreError::BootIncarnation);
    }
    env.log_device().ok_or(ReplError::MissingLogDevice)?;
    validate_partition(partition_id, &recovery.local_replica)?;
    if !std::ptr::eq(env.primary_store(), recovery.snapshot.store()) {
        return Err(FencedReplayError::StoreMismatch.into());
    }
    if recovery.snapshot.head().partition_id != partition_id {
        return Err(FencedReplayError::HeadChanged.into());
    }
    let outcome = claim_for_activation(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        Some(&recovery),
    )
    .await
    .map_err(|err| match err {
        ReplError::Coord(CoordError::SealedPlanHeadChanged) => {
            FencedReplayError::HeadChanged.into()
        }
        other => FencedRestoreError::from(other),
    })?;
    let local_replica = Arc::clone(&recovery.local_replica);
    finish_failover(outcome, self_node_id, local_replica, async |owner| {
        if owner.head().activated {
            return Ok(owner.recover_and_activate(env).await?);
        }
        owner.activate_from_sealed_archive(env, &recovery).await
    })
    .await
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

async fn claim_for_activation<E: Env>(
    env: &E,
    self_node_id: &str,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    storm_guard: &mut StormGuard,
    base_stagger: Duration,
    sealed: Option<&FencedTakeoverPlan<'_, E::PrimaryStore>>,
) -> Result<TakeoverOutcome, ReplError> {
    let store = env.primary_store();
    Ok(attempt_takeover_inner(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        sealed.map_or(PrecheckFence::Deferred, |plan| {
            PrecheckFence::Sealed(plan.snapshot.token())
        }),
        async |epoch| {
            if let Some(plan) = sealed {
                return plan.local_replica.has_intact_barrier_for_epoch(epoch).await;
            }
            true
        },
        |head| async move {
            if let Some(plan) = sealed {
                let fence = plan.archive_fence(store, &head).await?;
                return Ok(ComputedArchiveFence::Fence(Some(fence)));
            }
            match compute_archive_fence(store, &head).await {
                Ok(fence) => Ok(ComputedArchiveFence::Fence(fence)),
                Err(ReplError::Fenced { .. }) => Ok(ComputedArchiveFence::Superseded),
                Err(ReplError::Store(err)) => Err(CoordError::Store(err)),
                Err(ReplError::Coord(err)) => Err(err),
                Err(err) => Err(CoordError::Codec(err.to_string())),
            }
        },
    )
    .await?)
}

async fn finish_failover<R: From<ReplError>>(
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
