//! Degraded RF-1 upload-before-acknowledge (`A5`) and object-store archive fence
//! verification (`A6`).

use bytes::Bytes;
use serde::Deserialize;
use strata_substrate::{
    Env, Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError,
};

use crate::coord::error::MAX_COORD_JSON_BYTES;
use crate::coord::{CoordError, PartitionHead, load_head};

use super::error::ReplError;
use super::replica::ReplicaState;
use super::rpc::{
    DegradedSegment, MAX_ENTRIES_PER_RPC, MAX_REPL_RPC_BYTES, MAX_RPC_ENTRIES_WIRE_BYTES,
    degraded_segment_path, encode_rpc,
};

#[derive(Deserialize)]
struct FenceEpochProbe {
    epoch: u64,
}

/// Verifies that this degraded RF-1 owner still holds authoritative ownership in
/// `partitions/{pid}/head` and has not been fenced by an `A6` archive takeover object
/// under `partitions/{pid}/fences/{node_id}-*`.
pub(crate) async fn verify_degraded_authority<E: Env>(
    env: &E,
    head: &PartitionHead,
    node_id: &str,
    target_pos: LogPosition,
) -> Result<(), ReplError> {
    let store = env.primary_store();
    let (current, _) = match load_head(store, &head.partition_id).await {
        Ok(loaded) => loaded,
        Err(CoordError::Store(err)) => {
            return Err(ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("degraded head verification failed: {err}"),
            });
        }
        Err(err) => return Err(ReplError::Coord(err)),
    };
    if current.epoch != head.epoch || current.owner != node_id {
        return Err(ReplError::Fenced {
            promised_epoch: current.epoch.max(head.epoch),
        });
    }

    let fences_prefix = ObjectPath::parse(format!("partitions/{}/fences", head.partition_id))
        .map_err(|e| ReplError::Codec(format!("invalid fences prefix: {e}")))?;
    let fence_entries = store
        .list(Some(&fences_prefix), None)
        .await
        .map_err(|err| ReplError::QuorumFailed {
            position: target_pos,
            reason: format!("degraded fence list failed: {err}"),
        })?;

    let node_prefix = format!("{}/{node_id}-", fences_prefix.as_str());
    let read_limit = (MAX_COORD_JSON_BYTES as u64).saturating_add(1);
    for meta in fence_entries {
        if !meta.path.as_str().starts_with(&node_prefix) {
            continue;
        }
        let obj = store
            .get(&meta.path, Some(0..read_limit))
            .await
            .map_err(|err| ReplError::QuorumFailed {
                position: target_pos,
                reason: format!("degraded fence read failed for {}: {err}", meta.path),
            })?;
        if obj.bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(ReplError::Codec(format!(
                "archive fence object {} exceeds {MAX_COORD_JSON_BYTES} bytes",
                meta.path
            )));
        }
        let probe: FenceEpochProbe = serde_json::from_slice(&obj.bytes).map_err(|err| {
            ReplError::Codec(format!(
                "malformed archive fence object {}: {err}",
                meta.path
            ))
        })?;
        if probe.epoch > head.epoch.0 {
            return Err(ReplError::Fenced {
                promised_epoch: Epoch(probe.epoch),
            });
        }
    }
    Ok(())
}

/// Uploads all contiguous local entries in `(uploaded_pos + 1)..=target_pos` to object
/// storage in bounded chunks before advancing `*uploaded_pos` (`A5`).
pub(crate) async fn upload_degraded_range<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    local_replica: &ReplicaState,
    uploaded_pos: &mut LogPosition,
    target_pos: LogPosition,
) -> Result<(), ReplError> {
    let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
    while *uploaded_pos < target_pos {
        let next_pos = LogPosition(
            uploaded_pos
                .0
                .checked_add(1)
                .ok_or_else(|| ReplError::InvalidRequest("log position overflow".to_owned()))?,
        );
        let chunk = local_replica
            .read_degraded_slice(
                log,
                epoch,
                next_pos,
                target_pos,
                MAX_ENTRIES_PER_RPC,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await?;
        let Some(last_entry) = chunk.last() else {
            return Err(ReplError::InvalidRequest(format!(
                "missing local entries starting at pos {} through {}",
                next_pos.0, target_pos.0
            )));
        };
        let chunk_end = last_entry.position;
        upload_degraded_chunk(env, partition_id, epoch, &chunk).await?;
        *uploaded_pos = chunk_end;
    }
    Ok(())
}

async fn upload_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    entries: &[LogEntry],
) -> Result<(), ReplError> {
    let Some(first) = entries.first() else {
        return Ok(());
    };
    let last = entries.last().expect("non-empty entries");
    let path = degraded_segment_path(partition_id, epoch, first.position, last.position)?;
    let segment = DegradedSegment {
        partition_id: partition_id.to_owned(),
        epoch,
        entries: entries.to_vec(),
    };
    let body = encode_rpc(&segment)?;
    match env
        .primary_store()
        .put(&path, body.clone(), PutMode::Create)
        .await
    {
        Ok(_) => Ok(()),
        Err(StoreError::AlreadyExists(_) | StoreError::Indeterminate(_)) => {
            verify_existing_degraded_chunk(env, partition_id, epoch, &path, &body, last.position)
                .await
        }
        Err(err) => Err(ReplError::QuorumFailed {
            position: last.position,
            reason: format!("degraded upload failed: {err}"),
        }),
    }
}

async fn verify_existing_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    path: &ObjectPath,
    expected_body: &Bytes,
    last_pos: LogPosition,
) -> Result<(), ReplError> {
    let read_limit = (MAX_REPL_RPC_BYTES as u64).saturating_add(1);
    let obj = env
        .primary_store()
        .get(path, Some(0..read_limit))
        .await
        .map_err(|e| ReplError::QuorumFailed {
            position: last_pos,
            reason: format!("degraded upload verification failed: {e}"),
        })?;
    if obj.bytes == *expected_body {
        return Ok(());
    }
    let observed_epoch = load_head(env.primary_store(), partition_id)
        .await
        .map_or(epoch, |(head, _)| head.epoch.max(epoch));
    Err(ReplError::Fenced {
        promised_epoch: observed_epoch,
    })
}
