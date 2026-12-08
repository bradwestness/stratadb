//! End-to-end partition failover and degraded RF-1 archive takeover orchestration (`A1`, `A4`, `A6`, `L1`).

use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{Env, LogPosition, ObjectPath, ObjectStore, VersionToken};

use crate::coord::takeover::{ComputedArchiveFence, attempt_takeover_with_fence};
use crate::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, PartitionHead, StormGuard, TakeoverOutcome,
    TierProfile,
};

use super::degraded::parse_degraded_segment_path;
use super::error::ReplError;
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
/// survivor's highest uploaded position.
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
    for meta in listed {
        let (seg_epoch, _start_pos, end_pos) =
            parse_degraded_segment_path(&prefix_slash, &meta.path)?;
        if seg_epoch > head.epoch {
            return Err(ReplError::Fenced {
                promised_epoch: seg_epoch,
            });
        }
        max_end_pos = max_end_pos.max(end_pos.0);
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
    if local_replica.partition_id() != partition_id {
        return Err(ReplError::InvalidRequest(format!(
            "partition mismatch: requested {partition_id:?}, local replica {:?}",
            local_replica.partition_id()
        )));
    }

    let store = env.primary_store();
    let outcome = attempt_takeover_with_fence(
        env,
        self_node_id,
        partition_id,
        tracker,
        storm_guard,
        base_stagger,
        |head| async move {
            match compute_archive_fence(store, &head).await {
                Ok(fence) => Ok(ComputedArchiveFence::Fence(fence)),
                Err(ReplError::Fenced { .. }) => Ok(ComputedArchiveFence::Superseded),
                Err(ReplError::Store(err)) => Err(CoordError::Store(err)),
                Err(ReplError::Coord(err)) => Err(err),
                Err(err) => Err(CoordError::Codec(err.to_string())),
            }
        },
    )
    .await?;

    match outcome {
        TakeoverOutcome::Won { head, token } => {
            let archive_fence = head.archive_fence.clone();
            let mut owner = PartitionOwner::new(self_node_id, head, token, local_replica)?;
            let barrier_pos = owner.recover_and_activate(env).await?;
            Ok(FailoverOutcome::BecameOwner {
                owner,
                barrier_pos,
                archive_fence,
            })
        }
        TakeoverOutcome::AlreadyOwner { head, token } => {
            let mut owner = PartitionOwner::new(self_node_id, head, token, local_replica)?;
            let commit_index = owner.recover_and_activate(env).await?;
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
