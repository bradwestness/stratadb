//! Paginated epoch-recovery peer probing and local log reconciliation (`A1`, `A2`, `A4`).

use std::collections::BTreeMap;

use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ReplicaMeta, Transport,
};

use super::error::ReplError;
use super::replica::ReplicaState;
use super::rpc::{
    MAX_ENTRIES_PER_RPC, METHOD_PROBE, ProbeRequest, ProbeResponse, decode_rpc, encode_rpc,
    validate_log_entry_record,
};
use super::transport::{ReplicationContext, fenced_response_error, validate_response_epoch};

/// Upper bound on probe pagination RPCs during a single epoch recovery.
const MAX_PROBE_PAGES: usize = 1024;

#[derive(Clone, Copy)]
pub(crate) struct ProbeSummary {
    pub commit_index: LogPosition,
    pub last_point: LogPoint,
    pub witness_complete: bool,
}

struct ProbeReply {
    last_point: LogPoint,
    commit_index: LogPosition,
    min_witness_point: LogPoint,
    entries: Vec<LogEntry>,
}

/// Probes `peer` during epoch recovery, fencing it at `ctx.epoch` (`A1`), and paginates through
/// its full log whenever `peer` holds a newer `(epoch, position)` than `local_replica` (`A2`, `A4`)
/// and satisfies `min_adopt_epoch` (when set).
pub(crate) async fn probe_peer_and_reconcile<E: Env>(
    env: &E,
    log: &E::Log,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    min_adopt_epoch: Option<Epoch>,
    peer_next_pos: &mut BTreeMap<String, LogPosition>,
) -> Result<ProbeSummary, ReplError> {
    let reply = send_probe_rpc(env, ctx, peer, LogPosition(0), 0).await?;
    let (peer_last, peer_commit) = (reply.last_point, reply.commit_index);
    if !reply.entries.is_empty() {
        return Err(ReplError::Codec(format!(
            "peer {peer} returned {} entries for max_entries=0 probe",
            reply.entries.len()
        )));
    }
    if peer_commit > peer_last.position {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported commit_index {} > last_point {}",
            peer_commit.0, peer_last.position.0
        )));
    }
    if peer_last.position.0 > 0 && (peer_last.epoch.0 == 0 || peer_last.epoch > ctx.epoch) {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported invalid last_point epoch {} for recovery epoch {}",
            peer_last.epoch.0, ctx.epoch.0
        )));
    }
    if (reply.min_witness_point.position.0 == 0) != (reply.min_witness_point.epoch.0 == 0)
        || reply.min_witness_point.epoch > ctx.epoch
    {
        return Err(ReplError::Codec(format!(
            "peer {peer} reported invalid min_witness_point ({}, {}) for recovery epoch {}",
            reply.min_witness_point.position.0, reply.min_witness_point.epoch.0, ctx.epoch.0
        )));
    }

    let local_last = local_replica.last_point().await;
    let peer_is_newer =
        (peer_last.epoch, peer_last.position) > (local_last.epoch, local_last.position);
    let allowed_to_adopt = min_adopt_epoch.is_none_or(|min_ep| peer_last.epoch >= min_ep);
    if peer_is_newer && allowed_to_adopt && peer_last.position.0 > 0 {
        paginate_and_reconcile(env, log, ctx, local_replica, peer, peer_last).await?;
    }

    peer_next_pos.insert(
        peer.to_owned(),
        LogPosition(peer_last.position.0.saturating_add(1)),
    );
    Ok(ProbeSummary {
        commit_index: peer_commit,
        last_point: peer_last,
        witness_complete: ReplicaMeta::point_ge(peer_last, reply.min_witness_point),
    })
}

async fn paginate_and_reconcile<E: Env>(
    env: &E,
    log: &E::Log,
    ctx: ReplicationContext<'_>,
    local_replica: &ReplicaState,
    peer: &str,
    target_last: LogPoint,
) -> Result<(), ReplError> {
    let mut cursor = LogPosition(0);
    let mut min_epoch = Epoch(0);
    for _ in 0..MAX_PROBE_PAGES {
        if cursor >= target_last.position {
            break;
        }
        let page_entries = send_probe_rpc(env, ctx, peer, cursor, MAX_ENTRIES_PER_RPC)
            .await?
            .entries;
        if page_entries.is_empty() {
            return Err(ReplError::Codec(format!(
                "peer {peer} returned empty probe page at cursor {} before target {}",
                cursor.0, target_last.position.0
            )));
        }
        if page_entries.len() > MAX_ENTRIES_PER_RPC {
            return Err(ReplError::Codec(format!(
                "peer {peer} returned {} probe entries exceeding max {MAX_ENTRIES_PER_RPC}",
                page_entries.len()
            )));
        }
        let (page_end, page_epoch) =
            validate_probe_page(&page_entries, cursor, min_epoch, ctx.epoch, target_last)?;
        let catchup_target = (page_end < target_last.position).then_some(target_last);
        reconcile_page(
            log,
            local_replica,
            ctx.partition_id,
            ctx.epoch,
            &page_entries,
            catchup_target,
        )
        .await?;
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
    match decode_rpc::<ProbeResponse>(&raw)? {
        ProbeResponse::Ok {
            promised_epoch,
            last_point,
            commit_index,
            min_witness_point,
            entries,
        } => {
            validate_response_epoch(ctx.epoch, promised_epoch)?;
            Ok(ProbeReply {
                last_point,
                commit_index,
                min_witness_point,
                entries,
            })
        }
        ProbeResponse::Fenced { promised_epoch } => {
            Err(fenced_response_error(ctx.epoch, promised_epoch))
        }
    }
}

fn validate_probe_page(
    entries: &[LogEntry],
    cursor: LogPosition,
    mut min_epoch: Epoch,
    recovery_epoch: Epoch,
    target_last: LogPoint,
) -> Result<(LogPosition, Epoch), ReplError> {
    let mut expected_pos = cursor
        .0
        .checked_add(1)
        .ok_or_else(|| ReplError::Codec("probe cursor overflow".to_owned()))?;
    for entry in entries {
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
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::Codec("probe entry position overflow".to_owned()))?;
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
    partition_id: &str,
    recovery_epoch: Epoch,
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
        local_replica
            .append_as_owner_with_target(
                log,
                partition_id,
                recovery_epoch,
                prev,
                &page_entries[idx..],
                catchup_target,
            )
            .await?;
    }
    Ok(())
}
