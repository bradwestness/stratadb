//! Peer replication RPC helpers: bounded log-matching replication (`replicate_to_peer`)
//! and linearizable read-index quorum confirmation (`confirm_read_index_peers`).

use std::collections::BTreeMap;

use strata_substrate::{Env, Epoch, LogPosition, Transport};

use super::error::ReplError;
use super::replica::ReplicaState;
use super::rpc::{
    AppendRequest, AppendResponse, MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, METHOD_APPEND,
    METHOD_READ_INDEX, ReadIndexRequest, ReadIndexResponse, decode_rpc, encode_rpc,
};

/// Upper bound on append/backtrack RPCs during a single `replicate_to_peer` call.
const MAX_REPLICATE_RPCS_PER_CALL: usize = 1024;

#[derive(Clone, Copy)]
pub(crate) struct ReplicationContext<'a> {
    pub partition_id: &'a str,
    pub epoch: Epoch,
    pub commit_index: LogPosition,
}

/// Validates that a positive peer RPC response reports `promised_epoch == expected`.
pub(crate) fn validate_response_epoch(expected: Epoch, got: Epoch) -> Result<(), ReplError> {
    if got > expected {
        return Err(ReplError::Fenced {
            promised_epoch: got,
        });
    }
    if got < expected {
        return Err(ReplError::Codec(format!(
            "peer response promised_epoch {} is below request epoch {}",
            got.0, expected.0
        )));
    }
    Ok(())
}

/// Validates a `Fenced` peer response, rejecting nonsensical `promised_epoch <= expected`.
pub(crate) fn fenced_response_error(expected: Epoch, got: Epoch) -> ReplError {
    if got > expected {
        ReplError::Fenced {
            promised_epoch: got,
        }
    } else {
        ReplError::Codec(format!(
            "invalid fenced response with promised_epoch {} <= request epoch {}",
            got.0, expected.0
        ))
    }
}

/// Replicates entries from `local_replica` to `peer` through `target_pos` with atomic local
/// snapshots, byte-budgeted chunking, response validation, and bounded backtracking (`A2`, `A3`).
pub(crate) async fn replicate_to_peer<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_pos: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<(), ReplError> {
    if target_pos.0 == 0 {
        return Ok(());
    }
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let mut next_pos = peer_next_pos
        .get(peer)
        .copied()
        .unwrap_or(LogPosition(1))
        .min(target_pos);
    if next_pos.0 == 0 {
        next_pos = LogPosition(1);
    }

    for _ in 0..MAX_REPLICATE_RPCS_PER_CALL {
        let (prev, entries, target_point) = local_replica
            .read_append_slice(
                log,
                ctx.epoch,
                next_pos,
                target_pos,
                MAX_ENTRIES_PER_RPC,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await?;
        let sent_empty = entries.is_empty();
        let sent_last = entries.last().map_or(prev.position, |entry| entry.position);
        let catchup_target = (!sent_empty && sent_last < target_pos).then_some(target_point);
        let req = AppendRequest {
            partition_id: ctx.partition_id.to_owned(),
            epoch: ctx.epoch,
            prev,
            entries,
            leader_commit: ctx.commit_index,
            catchup_target,
        };
        let encoded = encode_rpc(&req)?;
        let raw = env
            .transport()
            .call(peer, METHOD_APPEND, encoded)
            .await
            .map_err(|e| ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("append to {peer} failed: {e}"),
            })?;

        let attempt = AppendAttempt {
            next_pos,
            sent_last,
            sent_empty,
            target_pos,
        };
        let resp = decode_rpc::<AppendResponse>(&raw)?;
        match step_replicate_response(&resp, ctx.epoch, peer, attempt, peer_next_pos)? {
            ReplicateStep::Done => return Ok(()),
            ReplicateStep::Continue(pos) => next_pos = pos,
        }
    }

    Err(ReplError::QuorumFailed {
        position: target_pos,
        reason: format!(
            "exceeded backtrack/chunk limit ({MAX_REPLICATE_RPCS_PER_CALL}) replicating to {peer}"
        ),
    })
}

#[derive(Clone, Copy)]
struct AppendAttempt {
    next_pos: LogPosition,
    sent_last: LogPosition,
    sent_empty: bool,
    target_pos: LogPosition,
}

enum ReplicateStep {
    Done,
    Continue(LogPosition),
}

fn step_replicate_response(
    resp: &AppendResponse,
    epoch: Epoch,
    peer: &str,
    attempt: AppendAttempt,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<ReplicateStep, ReplError> {
    match *resp {
        AppendResponse::Accepted {
            promised_epoch,
            durable_position,
        } => {
            validate_response_epoch(epoch, promised_epoch)?;
            if durable_position > attempt.sent_last {
                return Err(ReplError::Codec(format!(
                    "peer {peer} reported durable_position {} > sent_last {}",
                    durable_position.0, attempt.sent_last.0
                )));
            }
            if !attempt.sent_empty && durable_position < attempt.next_pos {
                return Err(ReplError::Codec(format!(
                    "peer {peer} accepted without advancing past next_pos {} (got {})",
                    attempt.next_pos.0, durable_position.0
                )));
            }
            peer_next_pos.insert(
                peer.to_owned(),
                LogPosition(durable_position.0.saturating_add(1)),
            );
            if durable_position >= attempt.target_pos {
                return Ok(ReplicateStep::Done);
            }
            if attempt.sent_empty {
                return Err(ReplError::QuorumFailed {
                    position: attempt.target_pos,
                    reason: format!(
                        "local replica had no entries at pos {} to reach target {}",
                        attempt.next_pos.0, attempt.target_pos.0
                    ),
                });
            }
            Ok(ReplicateStep::Continue(LogPosition(
                durable_position.0.saturating_add(1),
            )))
        }
        AppendResponse::Fenced { promised_epoch } => {
            Err(fenced_response_error(epoch, promised_epoch))
        }
        AppendResponse::LogMismatch {
            promised_epoch,
            conflict_position,
            ..
        } => {
            validate_response_epoch(epoch, promised_epoch)?;
            if attempt.next_pos == LogPosition(1) {
                return Err(ReplError::QuorumFailed {
                    position: attempt.target_pos,
                    reason: format!("peer {peer} reported LogMismatch at base position 0"),
                });
            }
            let backtracked = conflict_position
                .0
                .saturating_add(1)
                .min(attempt.next_pos.0.saturating_sub(1).max(1));
            Ok(ReplicateStep::Continue(LogPosition(backtracked)))
        }
    }
}

/// Confirms linearizable read-index authority across `peers` (`I5`), validating every response epoch.
pub(crate) async fn confirm_read_index_peers<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peers: &[String],
) -> Result<(), ReplError> {
    let req = ReadIndexRequest {
        partition_id: partition_id.to_owned(),
        epoch,
        read_index: target,
    };
    let encoded = encode_rpc(&req)?;
    for peer in peers {
        let raw = env
            .transport()
            .call(peer, METHOD_READ_INDEX, encoded.clone())
            .await
            .map_err(|e| ReplError::QuorumFailed {
                position: target,
                reason: format!("read_index to {peer} failed: {e}"),
            })?;
        match decode_rpc::<ReadIndexResponse>(&raw)? {
            ReadIndexResponse::Confirmed { promised_epoch } => {
                validate_response_epoch(epoch, promised_epoch)?;
            }
            ReadIndexResponse::Fenced { promised_epoch } => {
                return Err(fenced_response_error(epoch, promised_epoch));
            }
        }
    }
    Ok(())
}
