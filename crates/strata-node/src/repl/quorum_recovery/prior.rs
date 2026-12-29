//! Prior-quorum witness verification, including barriers covered by a replay base.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Env, Epoch, LogPoint, LogPosition};

use crate::coord::{
    PartitionHead, PrevQuorumRef, load_owner_history_entry, load_owner_history_entry_with_mode,
};
use crate::object_io::MetadataIo;
use crate::repl::ReplError;
use crate::repl::probe::{
    ProbeContext, ProbeSummary, probe_peer_and_reconcile, probe_witness_barrier,
};
use crate::repl::replica::ReplicaState;
use crate::repl::transport::ReplicationContext;

use super::PeerProbeOutcome;

/// A reclaimed member may witness the prior quorum through its verified startup
/// anchor and the published barrier covered by the cut or retained in the suffix.
pub(crate) async fn local_reclaimed_quorum_witness<E: Env>(
    env: &E,
    log: &E::Log,
    head: &PartitionHead,
    local: &ReplicaState,
    epoch: Epoch,
) -> Result<bool, ReplError> {
    if !local.has_reclaimed_owner_startup().await {
        return Ok(false);
    }
    let Some(position) = load_owner_history_entry_with_mode(
        env.primary_store(),
        head,
        epoch,
        MetadataIo::Background,
    )
    .await?
    .and_then(|history| history.first_position) else {
        return Ok(false);
    };
    local
        .recover_reclaimed_owner_witness(log, env.clock(), head, LogPoint { position, epoch })
        .await
}

async fn peer_satisfies_prev_quorum<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    peer: &str,
    summary: ProbeSummary,
    prev_epoch: Epoch,
) -> Result<bool, ReplError> {
    let peer_last = summary.last_point;
    if peer_last.position.0 == 0 || peer_last.epoch < prev_epoch {
        return Ok(false);
    }
    if peer_last.epoch > prev_epoch {
        return Ok(match prev_epoch.0.checked_add(1).map(Epoch) {
            Some(after_prev) => local_replica.contains_barrier_at_or_after(after_prev).await,
            None => false,
        });
    }
    if !summary.witness_complete {
        return Ok(false);
    }

    let base = local_replica.replay_base().await;
    if base.position.0 != 0
        && let Some(barrier_pos) = load_owner_history_entry(env.primary_store(), head, prev_epoch)
            .await?
            .and_then(|history| history.first_position)
        && barrier_pos <= base.position
    {
        // This replica cannot supply the barrier from its suffix. Require the
        // exact published record from the same fenced, complete witness.
        let barrier = LogPoint {
            position: barrier_pos,
            epoch: prev_epoch,
        };
        return match probe_witness_barrier(env, ctx, peer, summary, barrier).await {
            Err(ReplError::QuorumFailed { .. }) => Ok(false),
            result => result,
        };
    }
    Ok(local_replica
        .barrier_position_for_epoch(prev_epoch)
        .await
        .is_some_and(|barrier_pos| peer_last.position >= barrier_pos))
}

/// Number of distinct fenced witnesses from `prev_quorum.replicas` needed to guarantee quorum
/// intersection with any committed write (`W = N / 2 + 1`) and prevent split-brain (`N - W + 1`).
const fn required_prior_witnesses(prev_quorum: &PrevQuorumRef) -> usize {
    prev_quorum.replicas.len().div_ceil(2)
}

async fn has_superseding_barrier(local_replica: &ReplicaState, prev_epoch: Epoch) -> bool {
    match prev_epoch.0.checked_add(1).map(Epoch) {
        Some(after_prev) => local_replica.contains_barrier_at_or_after(after_prev).await,
        None => false,
    }
}

/// Ensures that any activated prior non-degraded quorum (`head.prev_quorum`) has been fenced at
/// `head.epoch` and its committed prefix reconciled into `local_replica` before activating
/// `head.epoch` (`A1`, `I1`, `I3`).
pub(crate) async fn reconcile_prev_quorum_if_needed<E: Env>(
    env: &E,
    log: &E::Log,
    node_id: &str,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    probed: &PeerProbeOutcome,
) -> Result<LogPosition, ReplError> {
    let Some(prev_quorum) = &head.prev_quorum else {
        return Ok(LogPosition(0));
    };

    // If a barrier from strictly after `prev_quorum.epoch` is already durable locally
    // (either from a prior attempt of `head.epoch`, a peer, or an intermediate degraded epoch
    // that already fenced `prev_quorum` and uploaded its barrier), `prev_quorum` is already
    // superseded.
    if has_superseding_barrier(local_replica, prev_quorum.epoch).await {
        return Ok(LogPosition(0));
    }

    let required = required_prior_witnesses(prev_quorum);
    let witnessed =
        collect_existing_witnesses(env, log, node_id, head, local_replica, probed, prev_quorum)
            .await?;
    if witnessed.len() >= required
        || has_superseding_barrier(local_replica, prev_quorum.epoch).await
    {
        return Ok(LogPosition(0));
    }

    recover_from_remaining_prior_peers(
        env,
        log,
        node_id,
        head,
        local_replica,
        probed.commit_index,
        prev_quorum,
        witnessed,
        required,
    )
    .await
}

async fn collect_existing_witnesses<E: Env>(
    env: &E,
    log: &E::Log,
    node_id: &str,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    probed: &PeerProbeOutcome,
    prev_quorum: &PrevQuorumRef,
) -> Result<BTreeSet<String>, ReplError> {
    let mut witnessed = BTreeSet::new();
    if prev_quorum.replicas.contains(node_id) {
        let full_witness = probed.local_had_prev_barrier
            && local_replica
                .has_intact_barrier_for_epoch(prev_quorum.epoch)
                .await;
        if full_witness
            || local_reclaimed_quorum_witness(env, log, head, local_replica, prev_quorum.epoch)
                .await?
        {
            witnessed.insert(node_id.to_owned());
        }
    }

    let ctx = ReplicationContext {
        partition_id: &head.partition_id,
        epoch: head.epoch,
        commit_index: probed.commit_index,
    };
    for (peer, &summary) in &probed.peer_summaries {
        if prev_quorum.replicas.contains(peer)
            && peer_satisfies_prev_quorum(
                env,
                ctx,
                head,
                local_replica,
                peer,
                summary,
                prev_quorum.epoch,
            )
            .await?
        {
            witnessed.insert(peer.clone());
        }
    }
    Ok(witnessed)
}

#[allow(clippy::too_many_arguments)]
async fn recover_from_remaining_prior_peers<E: Env>(
    env: &E,
    log: &E::Log,
    node_id: &str,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    commit_index: LogPosition,
    prev_quorum: &PrevQuorumRef,
    mut witnessed: BTreeSet<String>,
    required: usize,
) -> Result<LogPosition, ReplError> {
    let ctx = ReplicationContext {
        partition_id: &head.partition_id,
        epoch: head.epoch,
        commit_index,
    };
    let mut scratch_next_pos = BTreeMap::new();
    let mut recovered_commit = LogPosition(0);
    let mut last_reason = String::from("no reachable prior-epoch replica");

    for candidate in &prev_quorum.replicas {
        // Skip self and any peer already probed as part of `head.replicas`.
        if candidate == node_id
            || head.replicas.contains(candidate)
            || witnessed.contains(candidate)
        {
            continue;
        }
        match probe_peer_and_reconcile(
            env,
            log,
            ProbeContext::new(head, commit_index),
            local_replica,
            candidate,
            None,
            &mut scratch_next_pos,
        )
        .await
        {
            Ok(Some(summary)) => {
                recovered_commit = recovered_commit.max(summary.commit_index);
                if has_superseding_barrier(local_replica, prev_quorum.epoch).await {
                    return Ok(recovered_commit);
                }
                if peer_satisfies_prev_quorum(
                    env,
                    ctx,
                    head,
                    local_replica,
                    candidate,
                    summary,
                    prev_quorum.epoch,
                )
                .await?
                {
                    witnessed.insert(candidate.clone());
                    if witnessed.len() >= required {
                        return Ok(recovered_commit);
                    }
                    last_reason = format!(
                        "collected {}/{required} prior quorum witnesses",
                        witnessed.len()
                    );
                } else {
                    last_reason = format!(
                        "prior replica {candidate} at ({}, {}, witness_complete={}) missing intact barrier for epoch {}",
                        summary.last_point.position.0,
                        summary.last_point.epoch.0,
                        summary.witness_complete,
                        prev_quorum.epoch.0
                    );
                }
            }
            Ok(None) => {
                last_reason = format!("prior replica {candidate} lacks a matching replay boundary");
            }
            Err(ReplError::QuorumFailed { reason, .. }) => {
                last_reason = reason;
            }
            Err(err) => return Err(err),
        }
    }

    Err(ReplError::QuorumFailed {
        position: commit_index,
        reason: format!(
            "failed to fence and recover prior quorum epoch {} (collected {}/{required} witnesses; {last_reason})",
            prev_quorum.epoch.0,
            witnessed.len()
        ),
    })
}
