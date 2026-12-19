//! Paginated epoch-recovery peer probing and local log reconciliation (`A1`, `A2`, `A4`).

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ReplicaMeta, Transport,
};

use crate::coord::PartitionHead;

use super::error::ReplError;
use super::replica::ReplicaState;
use super::rpc::{
    AppendRequest, LogRecord, MAX_ENTRIES_PER_RPC, METHOD_PROBE, ProbeLog, ProbeRequest,
    ProbeResponse, decode_rpc, encode_rpc, validate_log_entry_record,
};
use super::transport::{ReplicationContext, fenced_response_error, validate_response_epoch};

/// Upper bound on probe pagination RPCs during a single epoch recovery.
const MAX_PROBE_PAGES: usize = 1024;

#[derive(Clone, Copy)]
pub(super) struct ProbeContext<'a> {
    rpc: ReplicationContext<'a>,
    generation: u64,
}

impl<'a> ProbeContext<'a> {
    pub(super) fn new(head: &'a PartitionHead, commit_index: LogPosition) -> Self {
        Self {
            rpc: ReplicationContext {
                partition_id: &head.partition_id,
                epoch: head.epoch,
                commit_index,
            },
            generation: head.generation,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ProbeSummary {
    pub commit_index: LogPosition,
    pub last_point: LogPoint,
    pub witness_complete: bool,
}

struct ProbeReply {
    log: ProbeLog,
    replay_base: LogPoint,
}

impl ProbeReply {
    fn witness_complete(&self) -> bool {
        // A reset can remove entries above the old barrier. The remaining tip and
        // witness floor alone cannot prove that the prior quorum's history survived.
        self.replay_base.position.0 == 0
            && ReplicaMeta::point_ge(self.log.last_point, self.log.min_witness_point)
    }
}

/// Probes `peer` during epoch recovery, fencing it at `ctx.epoch` (`A1`), and paginates through
/// its available suffix whenever `peer` holds a newer `(epoch, position)` than `local_replica` (`A2`, `A4`)
/// and satisfies `min_adopt_epoch` (when set). A peer without a matching replay boundary
/// is fenced and skipped.
pub(super) async fn probe_peer_and_reconcile<E: Env>(
    env: &E,
    log: &E::Log,
    ctx: ProbeContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    min_adopt_epoch: Option<Epoch>,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<Option<ProbeSummary>, ReplError> {
    let reply = send_probe_rpc(env, ctx.rpc, peer, LogPosition(0), 0).await?;
    validate_probe_metadata(peer, ctx.rpc.epoch, &reply, 0)?;
    local_replica.resync(log).await?;
    let Some(start) = matching_replay_boundary(env, ctx.rpc, local_replica, peer, &reply).await?
    else {
        return Ok(None);
    };

    let peer_last = reply.log.last_point;
    let local_last = local_replica.last_point().await;
    let peer_is_newer =
        (peer_last.epoch, peer_last.position) > (local_last.epoch, local_last.position);
    let allowed_to_adopt = min_adopt_epoch.is_none_or(|min_ep| peer_last.epoch >= min_ep);
    if peer_is_newer && allowed_to_adopt && peer_last.position.0 > 0 {
        paginate_and_reconcile(env, log, ctx, local_replica, peer, &reply, start).await?;
    }

    peer_next_pos.insert(
        peer.to_owned(),
        LogPosition(peer_last.position.0.saturating_add(1)),
    );
    Ok(Some(ProbeSummary {
        commit_index: reply.log.commit_index,
        last_point: peer_last,
        witness_complete: reply.witness_complete(),
    }))
}

/// Confirms the published prior barrier on the same complete, fenced peer
/// whose log was verified against the local replay boundary.
pub(super) async fn probe_witness_barrier<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    peer: &str,
    summary: ProbeSummary,
    barrier: LogPoint,
) -> Result<bool, ReplError> {
    let Some(before) = barrier.position.0.checked_sub(1) else {
        return Ok(false);
    };
    if barrier.position > summary.last_point.position {
        return Ok(false);
    }
    let cursor = LogPosition(before);
    let reply = send_probe_rpc(env, ctx, peer, cursor, 1).await?;
    validate_probe_metadata(peer, ctx.epoch, &reply, 1)?;
    if reply.log.last_point != summary.last_point || !reply.witness_complete() {
        return Ok(false);
    }
    let [entry] = reply.log.entries.as_slice() else {
        return Ok(false);
    };
    validate_probe_page(
        &reply.log.entries,
        cursor,
        Epoch(0),
        ctx.epoch,
        summary.last_point,
    )?;
    Ok(entry.epoch == barrier.epoch
        && LogRecord::decode(&entry.payload)?
            == LogRecord::Barrier {
                epoch: barrier.epoch,
            })
}

fn validate_probe_metadata(
    peer: &str,
    epoch: Epoch,
    reply: &ProbeReply,
    max_entries: usize,
) -> Result<(), ReplError> {
    let ProbeLog {
        last_point: last,
        commit_index,
        min_witness_point: witness,
        ref entries,
        ..
    } = reply.log;
    if entries.len() > max_entries {
        return Err(ReplError::Codec(format!(
            "peer {peer} returned {} entries for max_entries={max_entries} probe",
            entries.len()
        )));
    }
    if commit_index > last.position {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported commit_index {} > last_point {}",
            commit_index.0, last.position.0
        )));
    }
    validate_probe_point(peer, "last_point", last, epoch)?;
    validate_probe_point(peer, "min_witness_point", witness, epoch)?;
    let base = reply.replay_base;
    validate_probe_point(peer, "replay_base", base, epoch)?;
    if base.position > last.position
        || base.epoch > last.epoch
        || (base.position == last.position && base != last)
    {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported replay base {base:?} inconsistent with tip {last:?}"
        )));
    }
    Ok(())
}

fn validate_probe_point(
    peer: &str,
    field: &str,
    point: LogPoint,
    epoch: Epoch,
) -> Result<(), ReplError> {
    if (point.position.0 == 0) != (point.epoch.0 == 0) || point.epoch > epoch {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported invalid {field} ({}, {}) for recovery epoch {}",
            point.position.0, point.epoch.0, epoch.0
        )));
    }
    Ok(())
}

async fn matching_replay_boundary<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    reply: &ProbeReply,
) -> Result<Option<LogPoint>, ReplError> {
    let local_base = local_replica.replay_base().await;
    let peer_base = reply.replay_base;
    if peer_base.position >= local_base.position {
        return Ok(
            (local_replica.point_at(peer_base.position).await == Some(peer_base))
                .then_some(peer_base),
        );
    }
    if reply.log.last_point.position < local_base.position {
        return Ok(None);
    }

    // The peer starts earlier. Fetch the entry at our base to verify its epoch
    // before attempting any reconciliation above that boundary.
    let cursor = LogPosition(local_base.position.0 - 1);
    let entries = probe_page(env, ctx, peer, reply, cursor, 1).await?;
    match entries.as_slice() {
        [entry] if entry.position == local_base.position => {
            validate_probe_page(
                &entries,
                cursor,
                peer_base.epoch,
                ctx.epoch,
                reply.log.last_point,
            )?;
            Ok((entry.epoch == local_base.epoch).then_some(local_base))
        }
        _ => Ok(None),
    }
}

async fn paginate_and_reconcile<E: Env>(
    env: &E,
    log: &E::Log,
    ctx: ProbeContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    reply: &ProbeReply,
    start: LogPoint,
) -> Result<(), ReplError> {
    let target_last = reply.log.last_point;
    let mut cursor = start.position;
    let mut min_epoch = start.epoch;
    for _ in 0..MAX_PROBE_PAGES {
        if cursor >= target_last.position {
            break;
        }
        let page_entries =
            probe_page(env, ctx.rpc, peer, reply, cursor, MAX_ENTRIES_PER_RPC).await?;
        if page_entries.is_empty() {
            return Err(ReplError::Codec(format!(
                "peer {peer} returned empty probe page at cursor {} before target {}",
                cursor.0, target_last.position.0
            )));
        }
        let (page_end, page_epoch) =
            validate_probe_page(&page_entries, cursor, min_epoch, ctx.rpc.epoch, target_last)?;
        let catchup_target = (page_end < target_last.position).then_some(target_last);
        reconcile_page(log, local_replica, ctx, &page_entries, catchup_target).await?;
        cursor = page_end;
        min_epoch = page_epoch;
    }

    if cursor != target_last.position {
        return Err(ReplError::QuorumFailed {
            position: target_last.position,
            reason: format!(
                "probe pagination to {peer} did not reach target {} within {MAX_PROBE_PAGES} pages",
                target_last.position.0
            ),
        });
    }
    let final_local = local_replica.last_point().await;
    if final_local != target_last {
        return Err(ReplError::Codec(format!(
            "reconciled local tip ({}, {}) does not match peer {peer} last_point ({}, {})",
            final_local.position.0,
            final_local.epoch.0,
            target_last.position.0,
            target_last.epoch.0
        )));
    }
    Ok(())
}

async fn probe_page<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    peer: &str,
    initial: &ProbeReply,
    cursor: LogPosition,
    max_entries: usize,
) -> Result<Vec<LogEntry>, ReplError> {
    let reply = send_probe_rpc(env, ctx, peer, cursor, max_entries).await?;
    if reply.replay_base != initial.replay_base {
        return Err(ReplError::Codec(format!(
            "peer {peer} changed replay base during probe pagination"
        )));
    }
    let entries = reply.log.entries;
    if entries.len() > max_entries {
        return Err(ReplError::Codec(format!(
            "peer {peer} returned {} probe entries exceeding max {max_entries}",
            entries.len()
        )));
    }
    Ok(entries)
}

async fn send_probe_rpc<E: Env>(
    env: &E,
    ctx: ReplicationContext<'_>,
    peer: &str,
    entries_after: LogPosition,
    max_entries: usize,
) -> Result<ProbeReply, ReplError> {
    let req = ProbeRequest {
        partition_id: ctx.partition_id.to_owned(),
        epoch: ctx.epoch,
        entries_after,
        max_entries,
    };
    let encoded = encode_rpc(&req)?;
    let raw = env
        .transport()
        .call(peer, METHOD_PROBE, encoded)
        .await
        .map_err(|e| ReplError::QuorumFailed {
            position: ctx.commit_index,
            reason: format!("probe to {peer} failed: {e}"),
        })?;
    let (log, replay_base) = match decode_rpc::<ProbeResponse>(&raw)? {
        ProbeResponse::Ok(log) => (log, LogPoint::default()),
        ProbeResponse::WithReplayBase { replay_base, log } => {
            if replay_base.position.0 == 0 {
                return Err(ReplError::Codec(format!(
                    "peer {peer} reported an empty replay base"
                )));
            }
            (log, replay_base)
        }
        ProbeResponse::Fenced { promised_epoch } => {
            return Err(fenced_response_error(ctx.epoch, promised_epoch));
        }
    };
    validate_response_epoch(ctx.epoch, log.promised_epoch)?;
    Ok(ProbeReply { log, replay_base })
}

fn validate_probe_page(
    entries: &[LogEntry],
    cursor: LogPosition,
    mut min_epoch: Epoch,
    recovery_epoch: Epoch,
    target_last: LogPoint,
) -> Result<(LogPosition, Epoch), ReplError> {
    let mut previous = cursor;
    for entry in entries {
        let expected_pos = previous
            .0
            .checked_add(1)
            .ok_or_else(|| ReplError::Codec("probe cursor overflow".to_owned()))?;
        if entry.position.0 != expected_pos {
            return Err(ReplError::Codec(format!(
                "non-contiguous probe entry: expected pos {expected_pos}, got {}",
                entry.position.0
            )));
        }
        if entry.epoch.0 == 0 || entry.epoch < min_epoch || entry.epoch > recovery_epoch {
            return Err(ReplError::Codec(format!(
                "invalid probe entry epoch {} at pos {} (min {}, max {})",
                entry.epoch.0, entry.position.0, min_epoch.0, recovery_epoch.0
            )));
        }
        if entry.position > target_last.position {
            return Err(ReplError::Codec(format!(
                "probe entry pos {} exceeds advertised last_point {}",
                entry.position.0, target_last.position.0
            )));
        }
        validate_log_entry_record(entry)?;
        min_epoch = entry.epoch;
        previous = entry.position;
    }
    let last = entries.last().expect("validated non-empty page");
    if last.position == target_last.position && last.epoch != target_last.epoch {
        return Err(ReplError::Codec(format!(
            "probe tail epoch {} at pos {} mismatches advertised epoch {}",
            last.epoch.0, last.position.0, target_last.epoch.0
        )));
    }
    Ok((last.position, last.epoch))
}

async fn reconcile_page<L: LogDevice>(
    log: &L,
    local_replica: &ReplicaState,
    ctx: ProbeContext<'_>,
    page_entries: &[LogEntry],
    catchup_target: Option<LogPoint>,
) -> Result<(), ReplError> {
    let mut first_diff = None;
    for (idx, entry) in page_entries.iter().enumerate() {
        if !local_replica.matches_entry(entry).await {
            first_diff = Some(idx);
            break;
        }
    }
    if let Some(idx) = first_diff {
        let diff_pos = page_entries[idx].position;
        let prev_pos = LogPosition(diff_pos.0.saturating_sub(1));
        let prev = local_replica.point_at(prev_pos).await.ok_or_else(|| {
            ReplError::Codec(format!(
                "missing local prev point at pos {} while reconciling pos {}",
                prev_pos.0, diff_pos.0
            ))
        })?;
        let req = AppendRequest {
            partition_id: ctx.rpc.partition_id.to_owned(),
            epoch: ctx.rpc.epoch,
            prev,
            entries: page_entries[idx..].to_vec(),
            leader_commit: local_replica.commit_index().await,
            catchup_target,
        };
        local_replica
            .append_locally(log, &req, Some(ctx.generation))
            .await?;
    }
    Ok(())
}
