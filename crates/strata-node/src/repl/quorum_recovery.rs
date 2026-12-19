//! Prior-epoch quorum fencing and peer recovery helpers (`A1`, `A4`, `I1`, `I3`).

mod prior;

pub(crate) use prior::{local_reclaimed_quorum_witness, reconcile_prev_quorum_if_needed};

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use rand::RngCore;
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore, VersionToken,
};

use crate::coord::head_store::cas_update_head_checked;
use crate::coord::liveness::require_current_boot;
use crate::coord::{CoordError, HeadCasOutcome, PartitionHead, PartitionState, TierProfile};

use super::archive_commit::StagedArchiveScope;
use super::error::ReplError;
use super::probe::{ProbeContext, ProbeSummary, probe_peer_and_reconcile};
use super::replica::ReplicaState;
use super::rpc::LogRecord;

/// Maximum same-epoch head CAS retries during epoch activation (e.g. racing `next_add_learner`).
const MAX_ACTIVATE_CAS_ATTEMPTS: usize = 4;

/// Returns `true` when `current` still represents the same active [`TierProfile::Full`] epoch
/// owned by `node_id` (safe to adopt on a same-epoch head CAS conflict or authority check).
pub(crate) fn is_active_full_same_epoch_owner(
    current: &PartitionHead,
    expected_epoch: Epoch,
    node_id: &str,
) -> bool {
    current.epoch == expected_epoch
        && current.owner == node_id
        && current.state == PartitionState::Active
        && current.tier_profile == TierProfile::Full
}

pub(super) fn require_activation_incarnation<E: Env>(
    env: &E,
    node_id: &str,
    head: &PartitionHead,
) -> Result<(), ReplError> {
    if head.sealed_recovery_required {
        return Err(CoordError::SealedRecoveryRequired { epoch: head.epoch }.into());
    }
    let boot = env
        .local_node_epoch(node_id)
        .map_or(0, std::num::NonZeroU64::get);
    if head.owner_node_epoch != 0 && head.owner_node_epoch != boot {
        return Err(ReplError::ActivationIncarnation { epoch: head.epoch });
    }
    Ok(())
}

/// Validates that `head` is eligible to be owned by `node_id` on `local_replica`
/// (valid schema, [`PartitionState::Active`], supported [`TierProfile::Full`], matching owner
/// and partition ID).
pub(crate) fn validate_owner_head(
    node_id: &str,
    head: &PartitionHead,
    replica_partition_id: &str,
) -> Result<(), ReplError> {
    head.validate()?;
    if head.state != PartitionState::Active {
        return Err(ReplError::Coord(CoordError::InvalidTransition(format!(
            "cannot instantiate PartitionOwner for partition {:?} in terminal state {:?}",
            head.partition_id, head.state
        ))));
    }
    if head.tier_profile != TierProfile::Full {
        return Err(ReplError::InvalidRequest(format!(
            "PartitionOwner does not yet support {:?} tier profile (requires oblog upload-before-ack)",
            head.tier_profile
        )));
    }
    if head.owner != node_id {
        return Err(ReplError::NotOwner {
            node_id: node_id.to_owned(),
            owner: head.owner.clone(),
        });
    }
    if head.partition_id != replica_partition_id {
        return Err(ReplError::InvalidRequest(format!(
            "partition mismatch: head {:?}, local replica {:?}",
            head.partition_id, replica_partition_id
        )));
    }
    Ok(())
}

/// Outcome of probing all active peers in the current epoch's replica set.
pub(crate) struct PeerProbeOutcome {
    pub commit_index: LogPosition,
    pub peer_summaries: BTreeMap<String, ProbeSummary>,
    pub local_had_prev_barrier: bool,
    pub skipped_peers: Vec<String>,
}

/// Probes every active peer in `peers`, fencing each at `head.epoch` and adopting any newer log
/// suffix into `local_replica` (deferring non-`prev_quorum` peers with `epoch <= prev_quorum.epoch`
/// so a lagging learner cannot poison a wiped `prev_quorum` replica's disk before `prev_quorum`
/// recovery completes).
pub(crate) async fn probe_current_peers<E: Env>(
    env: &E,
    log: &E::Log,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    peers: &[String],
    owner_commit: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<PeerProbeOutcome, ReplError> {
    let ctx = ProbeContext::new(head, owner_commit);
    let prev_quorum = head.prev_quorum.as_ref();
    let local_had_prev_barrier = match prev_quorum {
        // A reset-backed log can contain the old barrier after catching up only
        // part of the prior quorum's history.
        Some(prev) if local_replica.replay_base().await.position.0 == 0 => {
            local_replica.has_intact_barrier_for_epoch(prev.epoch).await
        }
        _ => false,
    };
    let mut commit_index = local_replica.commit_index().await;
    let mut peer_summaries = BTreeMap::new();
    let mut pending: Vec<_> = peers.iter().collect();
    while !pending.is_empty() {
        let starting_tip = local_replica.last_point().await;
        let mut skipped = Vec::new();
        for peer in pending {
            let min_adopt_epoch = prev_quorum.and_then(|prev| {
                if prev.replicas.contains(peer) {
                    None
                } else {
                    prev.epoch.0.checked_add(1).map(Epoch)
                }
            });
            if let Some(summary) = probe_peer_and_reconcile(
                env,
                log,
                ctx,
                local_replica,
                peer,
                min_adopt_epoch,
                peer_next_pos,
            )
            .await?
            {
                commit_index = commit_index.max(summary.commit_index);
                peer_summaries.insert(peer.clone(), summary);
            } else {
                skipped.push(peer);
            }
        }
        // Catch-up may have supplied a boundary that was missing earlier in this pass.
        pending = skipped;
        if local_replica.last_point().await == starting_tip {
            break;
        }
    }
    Ok(PeerProbeOutcome {
        commit_index,
        peer_summaries,
        local_had_prev_barrier,
        skipped_peers: pending.into_iter().cloned().collect(),
    })
}

/// Appends (or reuses on idempotent retry) the epoch-start activation `Barrier` entry (`A4`).
pub(crate) async fn ensure_epoch_barrier<L: LogDevice>(
    store: &impl ObjectStore,
    log: &L,
    head: &PartitionHead,
    local_replica: &ReplicaState,
) -> Result<LogPosition, ReplError> {
    let abandoned = head.abandoned_since_activation(store).await?;
    local_replica
        .ensure_activation_barrier(log, head, &abandoned)
        .await
}

/// Appends the activation barrier immediately after a verified journal point.
pub(super) async fn append_epoch_barrier<L: LogDevice>(
    log: &L,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    prev: LogPoint,
) -> Result<LogPosition, ReplError> {
    let barrier_entry = epoch_barrier_entry(head, prev)?;
    local_replica
        .append_as_owner(
            log,
            &head.partition_id,
            head.epoch,
            prev,
            std::slice::from_ref(&barrier_entry),
        )
        .await?;
    Ok(barrier_entry.position)
}

pub(super) fn epoch_barrier_entry(
    head: &PartitionHead,
    prev: LogPoint,
) -> Result<LogEntry, ReplError> {
    let barrier_pos = LogPosition(
        prev.position
            .0
            .checked_add(1)
            .ok_or_else(|| ReplError::InvalidRequest("log position overflow".to_owned()))?,
    );
    head.require_archive_barrier(barrier_pos)?;
    Ok(LogEntry {
        position: barrier_pos,
        epoch: head.epoch,
        payload: LogRecord::Barrier { epoch: head.epoch }.encode()?,
    })
}

pub(super) struct ActivationProposal {
    base: VersionToken,
    pub(super) head: PartitionHead,
}

/// CAS-activates `head` (`head.activated = true`) with bounded retries for concurrent same-epoch
/// updates (e.g. `next_add_learner` or retrying after an `Indeterminate` CAS) (`A4`).
pub(super) async fn activate_head_record<E: Env>(
    env: &E,
    node_id: &str,
    head: &mut PartitionHead,
    head_token: &mut VersionToken,
    barrier_pos: LogPosition,
    stage_scope: Option<StagedArchiveScope>,
    ambiguous_activation: &mut Option<Box<ActivationProposal>>,
) -> Result<(), ReplError> {
    for _ in 0..MAX_ACTIVATE_CAS_ATTEMPTS {
        require_activation_incarnation(env, node_id, head)?;
        // A delayed CAS can still commit against this token while a retry is in
        // flight. Publish the same proposal so either write confirms our receipts.
        let pending = ambiguous_activation
            .as_ref()
            .filter(|proposal| proposal.base == *head_token);
        let nonce = pending.map_or_else(
            || env.with_rng(RngCore::next_u64),
            |proposal| proposal.head.write_nonce,
        );
        let activated_head = head.next_activate_with_node_epoch(
            nonce,
            Some(barrier_pos),
            env.local_node_epoch(node_id),
            StagedArchiveScope::publication_mode(stage_scope),
        )?;
        if pending.is_some_and(|proposal| proposal.head != activated_head) {
            return Err(ReplError::QuorumFailed {
                position: barrier_pos,
                reason: "staged activation proposal changed for the same head token".into(),
            });
        }
        verify_staged_activation_scope(stage_scope, &activated_head, barrier_pos)?;
        let outcome = cas_update_head_checked(
            env.primary_store(),
            head_token,
            &activated_head,
            async || {
                if activated_head.degraded
                    && let Some(boot) = NonZeroU64::new(activated_head.owner_node_epoch)
                {
                    return require_current_boot(env.primary_store(), node_id, boot).await;
                }
                Ok(())
            },
        )
        .await;
        if matches!(outcome, Err(CoordError::AmbiguousWrite(_))) && stage_scope.is_some() {
            *ambiguous_activation = Some(Box::new(ActivationProposal {
                base: head_token.clone(),
                head: activated_head,
            }));
        }
        match outcome? {
            HeadCasOutcome::Committed {
                head: next_head,
                token,
            } => {
                *head = next_head;
                *head_token = token;
                return Ok(());
            }
            HeadCasOutcome::Conflict { current, token } => {
                if !is_active_full_same_epoch_owner(&current, head.epoch, node_id) {
                    return Err(ReplError::Fenced {
                        promised_epoch: current.epoch.max(head.epoch),
                    });
                }
                *head = current;
                *head_token = token;
                verify_staged_activation_scope(stage_scope, head, barrier_pos)?;
                if head.activated {
                    return verify_activation_conflict(
                        env,
                        node_id,
                        head,
                        barrier_pos,
                        stage_scope,
                    );
                }
            }
        }
    }
    Err(ReplError::QuorumFailed {
        position: barrier_pos,
        reason: "exceeded activation head CAS retry limit".to_owned(),
    })
}

fn verify_staged_activation_scope(
    stage_scope: Option<StagedArchiveScope>,
    head: &PartitionHead,
    barrier_pos: LogPosition,
) -> Result<(), ReplError> {
    if stage_scope.is_some_and(|scope| !scope.matches(head)) {
        return Err(ReplError::QuorumFailed {
            position: barrier_pos,
            reason: "staged archive scope changed before activation".into(),
        });
    }
    Ok(())
}

fn verify_activation_conflict<E: Env>(
    env: &E,
    node_id: &str,
    head: &PartitionHead,
    barrier_pos: LogPosition,
    stage_scope: Option<StagedArchiveScope>,
) -> Result<(), ReplError> {
    if env
        .local_node_epoch(node_id)
        .is_some_and(|epoch| epoch.get() != head.owner_node_epoch)
    {
        return Err(ReplError::QuorumFailed {
            position: barrier_pos,
            reason: "activation committed under another boot incarnation".into(),
        });
    }
    if stage_scope.is_some()
        && (head.a5_archive_mode() != StagedArchiveScope::publication_mode(stage_scope)
            || head
                .owner_history
                .get(&head.epoch.0)
                .and_then(|entry| entry.first_position)
                != Some(barrier_pos)
            || head
                .acknowledged_a5_position()
                .is_none_or(|position| position < barrier_pos))
    {
        return Err(ReplError::QuorumFailed {
            position: barrier_pos,
            reason: "activation head does not publish the staged barrier".into(),
        });
    }
    Ok(())
}
