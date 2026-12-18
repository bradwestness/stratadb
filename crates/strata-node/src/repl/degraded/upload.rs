//! Legacy A5 segment creation, exact readback, and upload progress.

use bytes::Bytes;
use strata_substrate::{
    Env, Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError,
};

use crate::coord::load_head;
use crate::repl::ReplicaState;
use crate::repl::rpc::{
    DegradedSegment, MAX_ENTRIES_PER_RPC, MAX_REPL_RPC_BYTES, MAX_RPC_ENTRIES_WIRE_BYTES,
    degraded_segment_path, encode_rpc,
};

use super::{ReplError, StoreCheck};

/// Uploads all contiguous local entries in `(uploaded_pos + 1)..=target_pos` to object
/// storage in bounded chunks before advancing `*uploaded_pos` (`A5`).
pub(in crate::repl) async fn upload_degraded_range<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    local_replica: &ReplicaState,
    uploaded_pos: &mut LogPosition,
    target_pos: LogPosition,
    check: StoreCheck,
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
        upload_degraded_chunk(env, partition_id, epoch, &chunk, check).await?;
        *uploaded_pos = chunk_end;
    }
    Ok(())
}

async fn upload_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    entries: &[LogEntry],
    check: StoreCheck,
) -> Result<(), ReplError> {
    let Some(first) = entries.first() else {
        return Ok(());
    };
    let last_pos = entries.last().expect("non-empty entries").position;
    let path = degraded_segment_path(partition_id, epoch, first.position, last_pos)?;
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
        Err(create_error @ (StoreError::AlreadyExists(_) | StoreError::Indeterminate(_))) => {
            match verify_existing_degraded_chunk(env, partition_id, epoch, &path, &body).await {
                Err(ReplError::Store(StoreError::NotFound(_)))
                    if matches!(
                        (check, &create_error),
                        (StoreCheck::StagedRecovery, StoreError::Indeterminate(_))
                    ) =>
                {
                    // The create may still complete. Retry against the same immutable key.
                    Err(create_error.into())
                }
                Err(ReplError::Store(err)) => {
                    Err(check.store_error(err, last_pos, "degraded upload verification failed"))
                }
                result => result,
            }
        }
        Err(err) => Err(check.store_error(err, last_pos, "degraded upload failed")),
    }
}

async fn verify_existing_degraded_chunk<E: Env>(
    env: &E,
    partition_id: &str,
    epoch: Epoch,
    path: &ObjectPath,
    expected_body: &Bytes,
) -> Result<(), ReplError> {
    let read_limit = (MAX_REPL_RPC_BYTES as u64).saturating_add(1);
    let obj = env.primary_store().get(path, Some(0..read_limit)).await?;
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
