//! Graceful partition ownership handoff: bounded catch-up -> head CAS (`epoch + 1`) -> step-down.

use std::time::Duration;

use strata_substrate::{Clock, Env, Epoch, LogPosition, VersionToken};

use crate::coord::{HeadCasOutcome, PartitionHead, cas_update_head};

use super::error::ReplError;
use super::owner::PartitionOwner;
use super::transport::{ReplicationContext, replicate_to_peer};

/// Maximum catch-up wait budget for graceful partition handoff (`specs/protocol.md`).
pub const DEFAULT_HANDOFF_CATCHUP_BUDGET: Duration = Duration::from_secs(1);

/// Result of a completed graceful ownership handoff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HandoffOutcome {
    pub partition_id: String,
    pub previous_owner: String,
    pub target_owner: String,
    pub new_epoch: Epoch,
    pub handoff_position: LogPosition,
    pub head: PartitionHead,
    pub token: VersionToken,
}

/// Executes a graceful partition handoff from `owner` to an active replica `target_owner`:
/// 1. Replicates any remaining committed log suffix to `target_owner` within `catchup_budget`.
/// 2. Atomically advances `partitions/{pid}/head` to `(epoch + 1, owner = target_owner)`.
/// 3. Steps `owner` down cleanly so `target_owner` can activate `epoch + 1` with zero data loss.
pub async fn execute_graceful_handoff<E: Env>(
    env: &E,
    owner: &mut PartitionOwner,
    target_owner: &str,
    catchup_budget: Duration,
) -> Result<HandoffOutcome, ReplError> {
    if owner.is_stepped_down() {
        return Err(ReplError::SteppedDown);
    }
    let current_head = owner.head().clone();
    if !current_head.activated || !owner.is_ready() {
        return Err(ReplError::EpochNotActivated {
            epoch: current_head.epoch,
        });
    }
    if target_owner == current_head.owner || !current_head.replicas.contains(target_owner) {
        return Err(ReplError::InvalidRequest(format!(
            "handoff target {target_owner:?} must be a distinct active replica"
        )));
    }

    let target_pos = owner.commit_index();
    let deadline_ns = env
        .clock()
        .now()
        .0
        .saturating_add(u64::try_from(catchup_budget.as_nanos()).unwrap_or(u64::MAX));
    let ctx = ReplicationContext {
        partition_id: &current_head.partition_id,
        epoch: current_head.epoch,
        commit_index: target_pos,
    };
    let mut peer_next = std::collections::BTreeMap::new();
    peer_next.insert(target_owner.to_owned(), LogPosition(1));
    let catchup = replicate_to_peer(
        env,
        ctx,
        owner.local_replica(),
        target_owner,
        target_pos,
        &mut peer_next,
    );
    let catchup_res = tokio::select! {
        biased;
        () = env.clock().sleep(catchup_budget) => {
            return Err(ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("handoff catch-up to {target_owner} timed out"),
            });
        }
        res = catchup => res,
    };
    if env.clock().now().0 > deadline_ns {
        return Err(ReplError::QuorumFailed {
            position: target_pos,
            reason: format!("handoff catch-up to {target_owner} exceeded budget"),
        });
    }
    owner.map_fenced(catchup_res)?;

    let next_head =
        current_head.next_handoff(target_owner, current_head.write_nonce.saturating_add(1))?;
    let expected_token = owner.head_token().clone();
    let cas_outcome = match cas_update_head(env.primary_store(), &expected_token, &next_head).await
    {
        Ok(outcome) => outcome,
        Err(err) => {
            // Fail closed: an ambiguous CAS error may have committed the handoff on primary storage.
            owner.step_down();
            return Err(err.into());
        }
    };
    match cas_outcome {
        HeadCasOutcome::Committed { head, token } => {
            owner.step_down();
            Ok(HandoffOutcome {
                partition_id: head.partition_id.clone(),
                previous_owner: current_head.owner,
                target_owner: target_owner.to_owned(),
                new_epoch: head.epoch,
                handoff_position: target_pos,
                head,
                token,
            })
        }
        HeadCasOutcome::Conflict { current, .. } => {
            owner.step_down();
            Err(ReplError::Fenced {
                promised_epoch: current.epoch,
            })
        }
    }
}
