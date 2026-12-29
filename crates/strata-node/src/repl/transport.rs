//! Peer replication RPC helpers: bounded log-matching replication (`replicate_to_peer`)
//! and linearizable read-index quorum confirmation (`confirm_read_index_peers`).

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Clock, Env, Epoch, LogDevice, LogPosition, Transport, TransportError};

use super::error::ReplError;
use super::quorum::PeerCursor;
use super::replica::ReplicaState;
use super::rpc::{
    AppendRequest, AppendResponse, MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, METHOD_APPEND,
    METHOD_PROBE, METHOD_READ_INDEX, ProbeRequest, ReadIndexRequest, ReadIndexResponse, decode_rpc,
    encode_rpc,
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
    replicate_to_peer_bounded(
        env,
        ctx,
        local_replica,
        peer,
        target_pos,
        peer_next_pos,
        MAX_REPLICATE_RPCS_PER_CALL,
        true,
    )
    .await
    .map(|_| ())
}

/// Runs up to `max_rpcs` bounded `Append` / backtrack RPCs to `peer`, returning the highest
/// `Accepted` durable position observed in this call (if any).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replicate_to_peer_bounded<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_pos: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
    max_rpcs: usize,
    require_reach_target: bool,
) -> Result<Option<LogPosition>, ReplError> {
    let initial = peer_next_pos.get(peer).copied().unwrap_or(LogPosition(1));
    let cursor = PeerCursor::new(initial);
    let res = replicate_to_peer_cursor(
        env,
        ctx,
        local_replica,
        peer,
        target_pos,
        &cursor,
        max_rpcs,
        require_reach_target,
    )
    .await;
    peer_next_pos.insert(peer.to_owned(), cursor.finish(false));
    res
}

/// Runs up to `max_rpcs` bounded `Append` / backtrack RPCs to `peer` while persisting incremental
/// cursor updates into `cursor` so cancellation/timeouts preserve progress.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replicate_to_peer_cursor<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_pos: LogPosition,
    cursor: &PeerCursor,
    max_rpcs: usize,
    require_reach_target: bool,
) -> Result<Option<LogPosition>, ReplError> {
    if target_pos.0 == 0 {
        return Ok(Some(LogPosition(0)));
    }
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    let replay_base = local_replica.replay_base().await;
    // Confirm an already-reached target with an empty append. A reset-backed
    // peer may have the target as its base and no point immediately before it.
    let min_initial = LogPosition(replay_base.position.0.saturating_add(1));
    let mut next_pos = cursor
        .load()
        .max(min_initial)
        .min(LogPosition(target_pos.0.saturating_add(1)));
    if next_pos.0 == 0 {
        next_pos = LogPosition(1);
    }

    let mut confirmed_durable = None;
    for _ in 0..max_rpcs {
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
        if !sent_empty {
            cursor.set_in_flight(LogPosition(sent_last.0.saturating_add(1)));
        }
        let raw = match env.transport().call(peer, METHOD_APPEND, encoded).await {
            Ok(raw) => raw,
            Err(e) => {
                cursor.clear_in_flight();
                return Err(ReplError::QuorumFailed {
                    position: target_pos,
                    reason: format!("append to {peer} failed: {e}"),
                });
            }
        };

        let attempt = AppendAttempt {
            next_pos,
            sent_last,
            sent_empty,
            target_pos,
        };
        let resp = match decode_rpc::<AppendResponse>(&raw) {
            Ok(resp) => resp,
            Err(err) => {
                cursor.clear_in_flight();
                return Err(err);
            }
        };
        match step_replicate_response(&resp, ctx.epoch, peer, attempt, cursor) {
            Ok(ReplicateStep::Done(durable)) => return Ok(Some(durable)),
            Ok(ReplicateStep::Continue {
                next_pos: next,
                durable,
            }) => {
                confirmed_durable = durable;
                next_pos = next;
            }
            Err(err) => {
                cursor.clear_in_flight();
                return Err(err);
            }
        }
    }

    if require_reach_target {
        return Err(ReplError::QuorumFailed {
            position: target_pos,
            reason: format!("exceeded backtrack/chunk limit ({max_rpcs}) replicating to {peer}"),
        });
    }
    Ok(confirmed_durable)
}

/// Runs [`replicate_to_peer_bounded`] bounded by a deterministic [`Clock::sleep`] timeout.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replicate_to_peer_with_timeout<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_pos: LogPosition,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
    max_rpcs: usize,
    require_reach_target: bool,
    timeout: Duration,
) -> Result<Option<LogPosition>, ReplError> {
    let initial = peer_next_pos.get(peer).copied().unwrap_or(LogPosition(1));
    let cursor = PeerCursor::new(initial);
    let res = replicate_to_peer_with_timeout_cursor(
        env,
        ctx,
        local_replica,
        peer,
        target_pos,
        &cursor,
        max_rpcs,
        require_reach_target,
        timeout,
    )
    .await;
    peer_next_pos.insert(peer.to_owned(), cursor.finish(false));
    res
}

/// Runs [`replicate_to_peer_cursor`] bounded by a deterministic [`Clock::sleep`] timeout.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn replicate_to_peer_with_timeout_cursor<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_pos: LogPosition,
    cursor: &PeerCursor,
    max_rpcs: usize,
    require_reach_target: bool,
    timeout: Duration,
) -> Result<Option<LogPosition>, ReplError> {
    let clock = env.clock();
    tokio::select! {
        biased;
        res = replicate_to_peer_cursor(
            env,
            ctx,
            local_replica,
            peer,
            target_pos,
            cursor,
            max_rpcs,
            require_reach_target,
        ) => res,
        () = clock.sleep(timeout) => {
            cursor.clear_in_flight();
            Err(ReplError::QuorumFailed {
                position: target_pos,
                reason: format!(
                    "timed out replicating to peer {peer} after {}ms",
                    timeout.as_millis()
                ),
            })
        }
    }
}

#[derive(Clone, Copy)]
struct AppendAttempt {
    next_pos: LogPosition,
    sent_last: LogPosition,
    sent_empty: bool,
    target_pos: LogPosition,
}

enum ReplicateStep {
    Done(LogPosition),
    Continue {
        next_pos: LogPosition,
        durable: Option<LogPosition>,
    },
}

fn step_replicate_response(
    resp: &AppendResponse,
    epoch: Epoch,
    peer: &str,
    attempt: AppendAttempt,
    cursor: &PeerCursor,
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
            let next_pos = LogPosition(durable_position.0.saturating_add(1));
            cursor.store(next_pos);
            if durable_position >= attempt.target_pos {
                return Ok(ReplicateStep::Done(durable_position));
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
            Ok(ReplicateStep::Continue {
                next_pos,
                durable: Some(durable_position),
            })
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
            let backtracked = LogPosition(
                conflict_position
                    .0
                    .saturating_add(1)
                    .min(attempt.next_pos.0.saturating_sub(1).max(1)),
            );
            cursor.store(backtracked);
            Ok(ReplicateStep::Continue {
                next_pos: backtracked,
                durable: None,
            })
        }
    }
}

/// Confirms linearizable read-index authority across a majority of `peers` (`I5`).
pub(crate) async fn confirm_read_index_peers<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peers: &[String],
) -> Result<(), ReplError> {
    super::quorum::confirm_read_index_quorum(env, partition_id, epoch, target, peers).await
}

/// Confirms linearizable read-index authority with a single `peer` (`I5`).
pub(crate) async fn confirm_read_index_peer<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peer: &str,
) -> Result<(), ReplError> {
    let req = ReadIndexRequest {
        partition_id: partition_id.to_owned(),
        epoch,
        read_index: target,
    };
    let encoded = encode_rpc(&req)?;
    let raw = env
        .transport()
        .call(peer, METHOD_READ_INDEX, encoded)
        .await
        .map_err(|e| ReplError::QuorumFailed {
            position: target,
            reason: format!("read_index to {peer} failed: {e}"),
        })?;
    match decode_rpc::<ReadIndexResponse>(&raw)? {
        ReadIndexResponse::Confirmed { promised_epoch } => {
            validate_response_epoch(epoch, promised_epoch)?;
            Ok(())
        }
        ReadIndexResponse::Fenced { promised_epoch } => {
            Err(fenced_response_error(epoch, promised_epoch))
        }
    }
}

/// Confirms linearizable read-index authority with `peer`, bounded by a deterministic timeout.
pub(crate) async fn confirm_read_index_peer_with_timeout<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    target: LogPosition,
    peer: &str,
    timeout: Duration,
) -> Result<(), ReplError> {
    let clock = env.clock();
    tokio::select! {
        biased;
        res = confirm_read_index_peer(env, partition_id, epoch, target, peer) => res,
        () = clock.sleep(timeout) => Err(ReplError::QuorumFailed {
            position: target,
            reason: format!(
                "timed out confirming read_index with peer {peer} after {}ms",
                timeout.as_millis()
            ),
        }),
    }
}

/// Dispatches a framed peer replication RPC (`METHOD_APPEND`, `METHOD_PROBE`, `METHOD_READ_INDEX`).
pub(crate) async fn dispatch_replica_rpc<L: LogDevice>(
    replica: &ReplicaState,
    log: &L,
    method: &str,
    payload: &[u8],
) -> Result<Bytes, TransportError> {
    match method {
        METHOD_APPEND => {
            let req: AppendRequest =
                decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
            let resp = replica
                .handle_append(log, &req)
                .await
                .map_err(|e| TransportError::Protocol(e.to_string()))?;
            encode_rpc(&resp).map_err(|e| TransportError::Protocol(e.to_string()))
        }
        METHOD_PROBE => {
            let req: ProbeRequest =
                decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
            let resp = replica
                .handle_probe(log, &req)
                .await
                .map_err(|e| TransportError::Protocol(e.to_string()))?;
            encode_rpc(&resp).map_err(|e| TransportError::Protocol(e.to_string()))
        }
        METHOD_READ_INDEX => {
            let req: ReadIndexRequest =
                decode_rpc(payload).map_err(|e| TransportError::Protocol(e.to_string()))?;
            let resp = replica
                .handle_read_index(log, &req)
                .await
                .map_err(|e| TransportError::Protocol(e.to_string()))?;
            encode_rpc(&resp).map_err(|e| TransportError::Protocol(e.to_string()))
        }
        other => Err(TransportError::Protocol(format!(
            "unknown peer replication method {other:?}"
        ))),
    }
}
