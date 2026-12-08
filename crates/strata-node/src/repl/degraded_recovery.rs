//! Degraded RF-1 segment recovery (`A5`, `A6`, `I1`): scans prior-epoch segments under
//! `partitions/{pid}/degraded/`, validates their contiguity and `LogRecord` framing,
//! merges epochs deterministically, and reconciles into the local replica.

use std::collections::BTreeMap;

use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore,
};

use crate::coord::PartitionHead;

use super::degraded::{parse_degraded_segment_path, validate_degraded_segment};
use super::error::ReplError;
use super::replica::ReplicaState;
use super::rpc::{
    DegradedSegment, LogRecord, MAX_ENTRIES_PER_RPC, MAX_REPL_RPC_BYTES,
    MAX_RPC_ENTRIES_WIRE_BYTES, decode_rpc, estimated_entry_wire_bytes,
};

/// Result of recovering degraded RF-1 segments from object storage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DegradedRecoveryResult {
    /// Highest recovered position from object storage.
    pub recovered_pos: LogPosition,
    /// Longest contiguous prefix `1..=verified_uploaded_pos` proven to exist in object storage
    /// and match `local_replica` byte-for-byte when `head.prev_quorum` is `None`.
    pub verified_uploaded_pos: LogPosition,
}

/// Recovers prior- and current-epoch degraded RF-1 segments (`partitions/{pid}/degraded/*`) from
/// object storage and reconciles any authoritative contiguous log chain into `local_replica`
/// (`A5`, `A6`, `I1`, `I4`).
pub(crate) async fn recover_degraded_segments<E: Env>(
    env: &E,
    log: &E::Log,
    head: &PartitionHead,
    local_replica: &ReplicaState,
) -> Result<DegradedRecoveryResult, ReplError> {
    let partition_id = head.partition_id.as_str();
    let target_epoch = head.epoch;
    let store = env.primary_store();
    let degraded_prefix = ObjectPath::parse(format!("partitions/{partition_id}/degraded"))
        .map_err(|e| ReplError::Codec(format!("invalid degraded prefix: {e}")))?;
    let listed = store
        .list(Some(&degraded_prefix), None)
        .await
        .map_err(|err| ReplError::QuorumFailed {
            position: LogPosition(0),
            reason: format!("degraded segment list failed: {err}"),
        })?;

    let prefix_slash = format!("{}/", degraded_prefix.as_str());
    let mut segments = Vec::new();
    let mut has_same_epoch = false;
    for meta in listed {
        let (seg_epoch, start_pos, end_pos) =
            parse_degraded_segment_path(&prefix_slash, &meta.path)?;
        if seg_epoch > target_epoch {
            return Err(ReplError::Fenced {
                promised_epoch: seg_epoch,
            });
        }
        has_same_epoch |= seg_epoch == target_epoch;
        segments.push((seg_epoch, start_pos, end_pos, meta.path));
    }
    if has_same_epoch && !head.degraded {
        return Err(ReplError::Codec(format!(
            "unexpected degraded segment for non-degraded epoch {}",
            target_epoch.0
        )));
    }
    segments.sort_by_key(|a| (a.0, a.1, a.2));

    let read_limit = (MAX_REPL_RPC_BYTES as u64).saturating_add(1);
    let mut recovered: BTreeMap<LogPosition, (Epoch, LogEntry)> = BTreeMap::new();
    for (seg_epoch, start_pos, end_pos, path) in segments {
        let obj =
            store
                .get(&path, Some(0..read_limit))
                .await
                .map_err(|err| ReplError::QuorumFailed {
                    position: end_pos,
                    reason: format!("degraded segment read failed for {path}: {err}"),
                })?;
        if obj.bytes.len() > MAX_REPL_RPC_BYTES {
            return Err(ReplError::Codec(format!(
                "degraded segment {path} exceeds {MAX_REPL_RPC_BYTES} bytes"
            )));
        }
        let seg: DegradedSegment = decode_rpc(&obj.bytes)?;
        validate_degraded_segment(&seg, partition_id, seg_epoch, start_pos, end_pos)?;
        merge_degraded_entries(&mut recovered, seg_epoch, seg.entries)?;
    }

    let Some(recovered_last) = validate_recovered_prefix(&recovered)? else {
        return Ok(DegradedRecoveryResult::default());
    };

    reconcile_recovered_state(
        log,
        head,
        local_replica,
        &recovered,
        recovered_last,
        has_same_epoch,
    )
    .await
}

fn merge_degraded_entries(
    recovered: &mut BTreeMap<LogPosition, (Epoch, LogEntry)>,
    seg_epoch: Epoch,
    entries: Vec<LogEntry>,
) -> Result<(), ReplError> {
    let mut iter = entries.into_iter();
    while let Some(entry) = iter.next() {
        if let Some((existing_seg_epoch, existing)) = recovered.get_mut(&entry.position) {
            if existing.epoch == entry.epoch && existing.payload == entry.payload {
                if seg_epoch > *existing_seg_epoch {
                    *existing_seg_epoch = seg_epoch;
                }
                continue;
            }
            let diff_pos = entry.position;
            let mut tail = Vec::with_capacity(iter.len().saturating_add(1));
            tail.push(entry);
            tail.extend(iter);
            validate_degraded_conflict(recovered, seg_epoch, diff_pos, &tail)?;
            recovered.retain(|pos, _| *pos < diff_pos);
            for tail_entry in tail {
                recovered.insert(tail_entry.position, (seg_epoch, tail_entry));
            }
            return Ok(());
        }
        recovered.insert(entry.position, (seg_epoch, entry));
    }
    Ok(())
}

fn validate_degraded_conflict(
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
    seg_epoch: Epoch,
    diff_pos: LogPosition,
    tail: &[LogEntry],
) -> Result<(), ReplError> {
    for (&pos, (existing_seg_epoch, existing_entry)) in recovered.range(diff_pos..) {
        if *existing_seg_epoch >= seg_epoch {
            return Err(ReplError::Codec(format!(
                "I4 violation in degraded segments: conflicting segments at pos {} in epoch {} (existing seg epoch {})",
                pos.0, seg_epoch.0, existing_seg_epoch.0
            )));
        }
        if existing_entry.epoch >= seg_epoch {
            return Err(ReplError::Codec(format!(
                "degraded segment epoch {} cannot truncate entry at pos {} from epoch {}",
                seg_epoch.0, pos.0, existing_entry.epoch.0
            )));
        }
        if tail
            .binary_search_by_key(&existing_entry.epoch, |e| e.epoch)
            .is_ok()
        {
            return Err(ReplError::Codec(format!(
                "I4 violation in degraded segments: conflicting history for epoch {} at pos {}",
                existing_entry.epoch.0, pos.0
            )));
        }
    }
    Ok(())
}

fn validate_recovered_prefix(
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
) -> Result<Option<LogPoint>, ReplError> {
    let mut expected_pos = 1_u64;
    let mut prev_epoch = Epoch(0);
    let mut last_point = None;
    for (&pos, (_, entry)) in recovered {
        if pos.0 != expected_pos {
            return Err(ReplError::Codec(format!(
                "gap in degraded segments: expected pos {expected_pos}, found {}",
                pos.0
            )));
        }
        if entry.epoch < prev_epoch {
            return Err(ReplError::Codec(format!(
                "non-monotonic epoch in degraded segments at pos {}: {} < {}",
                pos.0, entry.epoch.0, prev_epoch.0
            )));
        }
        prev_epoch = entry.epoch;
        last_point = Some(LogPoint {
            position: pos,
            epoch: entry.epoch,
        });
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::Codec("degraded prefix position overflow".to_owned()))?;
    }
    Ok(last_point)
}

fn recovered_contains_barrier_at_or_after(
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
    min_epoch: Epoch,
) -> bool {
    recovered.values().any(|(_, entry)| {
        entry.epoch >= min_epoch
            && LogRecord::decode(&entry.payload)
                .is_ok_and(|rec| rec == LogRecord::Barrier { epoch: entry.epoch })
    })
}

async fn reconcile_recovered_state<L: LogDevice>(
    log: &L,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
    recovered_last: LogPoint,
    has_same_epoch: bool,
) -> Result<DegradedRecoveryResult, ReplError> {
    let partition_id = head.partition_id.as_str();
    let target_epoch = head.epoch;
    let local_last = local_replica.last_point().await;
    if !has_same_epoch {
        // When an activated prior non-degraded quorum (`prev_quorum`) is still pending recovery,
        // only reconcile prior-epoch degraded segments if they contain an activation barrier
        // strictly after `prev_quorum.epoch` (proving an intermediate degraded epoch already
        // fenced `prev_quorum`); avoid writing older or partial pre-barrier prefixes locally.
        if let Some(prev_quorum) = &head.prev_quorum
            && let Some(after_prev) = prev_quorum.epoch.0.checked_add(1).map(Epoch)
            && !recovered_contains_barrier_at_or_after(recovered, after_prev)
        {
            return Ok(DegradedRecoveryResult::default());
        }
        if (recovered_last.epoch, recovered_last.position) > (local_last.epoch, local_last.position)
        {
            reconcile_recovered_entries(
                log,
                partition_id,
                target_epoch,
                local_replica,
                recovered,
                recovered_last,
            )
            .await?;
        }
        let verified_uploaded_pos = if head.prev_quorum.is_none() {
            verified_uploaded_prefix(local_replica, recovered).await
        } else {
            LogPosition(0)
        };
        return Ok(DegradedRecoveryResult {
            recovered_pos: recovered_last.position,
            verified_uploaded_pos,
        });
    }

    let recovered_has_target_barrier = recovered.values().next_back().is_some_and(|(_, entry)| {
        entry.epoch == target_epoch
            && LogRecord::decode(&entry.payload).is_ok_and(|rec| {
                rec == LogRecord::Barrier {
                    epoch: target_epoch,
                }
            })
    });
    if recovered_has_target_barrier {
        if local_last.epoch == target_epoch {
            verify_local_matches_recovered(local_replica, recovered, recovered_last, target_epoch)
                .await?;
        } else {
            reconcile_recovered_entries(
                log,
                partition_id,
                target_epoch,
                local_replica,
                recovered,
                recovered_last,
            )
            .await?;
        }
        let verified_uploaded_pos = if head.prev_quorum.is_none() {
            recovered_last.position
        } else {
            LogPosition(0)
        };
        return Ok(DegradedRecoveryResult {
            recovered_pos: recovered_last.position,
            verified_uploaded_pos,
        });
    }

    // Partial multi-chunk upload for `target_epoch` (no `Barrier(target_epoch)` uploaded yet):
    // only safe to continue on an intact local disk that already holds `Barrier(target_epoch)`
    // and matches every entry uploaded for `target_epoch`.
    if !local_replica
        .has_intact_barrier_for_epoch(target_epoch)
        .await
    {
        return Err(ReplError::InvalidRequest(format!(
            "cannot resume partial target_epoch {} degraded upload without local activation barrier",
            target_epoch.0
        )));
    }
    for (seg_epoch, entry) in recovered.values() {
        if *seg_epoch == target_epoch && !local_replica.matches_entry(entry).await {
            return Err(ReplError::InvalidRequest(format!(
                "local log diverges from uploaded target_epoch {} degraded entry at pos {}",
                target_epoch.0, entry.position.0
            )));
        }
    }
    let verified_uploaded_pos = if head.prev_quorum.is_none() {
        verified_uploaded_prefix(local_replica, recovered).await
    } else {
        LogPosition(0)
    };
    Ok(DegradedRecoveryResult {
        recovered_pos: recovered_last.position,
        verified_uploaded_pos,
    })
}

async fn verified_uploaded_prefix(
    local_replica: &ReplicaState,
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
) -> LogPosition {
    let mut matched = LogPosition(0);
    for (&pos, (_, entry)) in recovered {
        if !local_replica.matches_entry(entry).await {
            break;
        }
        matched = pos;
    }
    matched
}

async fn verify_local_matches_recovered(
    local_replica: &ReplicaState,
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
    recovered_last: LogPoint,
    target_epoch: Epoch,
) -> Result<(), ReplError> {
    let local_last = local_replica.last_point().await;
    if local_last != recovered_last {
        return Err(ReplError::InvalidRequest(format!(
            "local log tip ({}, {}) diverges from uploaded target_epoch {} degraded tip ({}, {})",
            local_last.position.0,
            local_last.epoch.0,
            target_epoch.0,
            recovered_last.position.0,
            recovered_last.epoch.0
        )));
    }
    for (_, entry) in recovered.values() {
        if !local_replica.matches_entry(entry).await {
            return Err(ReplError::InvalidRequest(format!(
                "local log diverges from uploaded target_epoch {} degraded entry at pos {}",
                target_epoch.0, entry.position.0
            )));
        }
    }
    Ok(())
}

async fn reconcile_recovered_entries<L: LogDevice>(
    log: &L,
    partition_id: &str,
    target_epoch: Epoch,
    local_replica: &ReplicaState,
    recovered: &BTreeMap<LogPosition, (Epoch, LogEntry)>,
    recovered_last: LogPoint,
) -> Result<(), ReplError> {
    let mut first_diff_pos = None;
    for (&pos, (_, entry)) in recovered {
        if !local_replica.matches_entry(entry).await {
            first_diff_pos = Some(pos);
            break;
        }
    }
    if let Some(start_pos) = first_diff_pos {
        let mut chunk = Vec::new();
        let mut chunk_bytes = 0_usize;
        for (_, (_, entry)) in recovered.range(start_pos..) {
            let entry_bytes = estimated_entry_wire_bytes(entry);
            if !chunk.is_empty()
                && (chunk.len() >= MAX_ENTRIES_PER_RPC
                    || chunk_bytes.saturating_add(entry_bytes) > MAX_RPC_ENTRIES_WIRE_BYTES)
            {
                append_recovered_chunk(
                    log,
                    partition_id,
                    target_epoch,
                    local_replica,
                    &chunk,
                    recovered_last,
                )
                .await?;
                chunk.clear();
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(entry_bytes);
            chunk.push(entry.clone());
        }
        if !chunk.is_empty() {
            append_recovered_chunk(
                log,
                partition_id,
                target_epoch,
                local_replica,
                &chunk,
                recovered_last,
            )
            .await?;
        }
    }
    let final_local = local_replica.last_point().await;
    if final_local != recovered_last {
        return Err(ReplError::Codec(format!(
            "reconciled degraded local tip ({}, {}) mismatches recovered ({}, {})",
            final_local.position.0,
            final_local.epoch.0,
            recovered_last.position.0,
            recovered_last.epoch.0
        )));
    }
    Ok(())
}

async fn append_recovered_chunk<L: LogDevice>(
    log: &L,
    partition_id: &str,
    target_epoch: Epoch,
    local_replica: &ReplicaState,
    chunk: &[LogEntry],
    recovered_last: LogPoint,
) -> Result<(), ReplError> {
    let prev_pos = LogPosition(chunk[0].position.0.saturating_sub(1));
    let prev = local_replica.point_at(prev_pos).await.ok_or_else(|| {
        ReplError::Codec(format!(
            "missing local prev point at pos {} during degraded recovery",
            prev_pos.0
        ))
    })?;
    let chunk_end = chunk.last().expect("non-empty chunk").position;
    let catchup_target = (chunk_end < recovered_last.position).then_some(recovered_last);
    local_replica
        .append_as_owner_with_target(log, partition_id, target_epoch, prev, chunk, catchup_target)
        .await?;
    Ok(())
}
