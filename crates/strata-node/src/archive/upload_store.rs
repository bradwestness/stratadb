use bytes::Bytes;
use strata_substrate::{Clock, Env, MonoTime, ObjectPath, ObjectStore, PutMode, StoreError};

use super::MAX_SEGMENT_BYTES;
use super::upload::UploadError;

const RETRY_DELAY_NS: u64 = 100_000_000;

pub(super) async fn create_segment<E: Env>(
    env: &E,
    path: &ObjectPath,
    bytes: &Bytes,
) -> Result<(), UploadError> {
    loop {
        match env
            .primary_store()
            .put(path, bytes.clone(), PutMode::Create)
            .await
        {
            Ok(_) => return Ok(()),
            Err(StoreError::Unavailable(_)) => {}
            Err(StoreError::Indeterminate(_)) => {
                if matching_object(env, path, bytes).await? {
                    return Ok(());
                }
            }
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                return if matching_object(env, path, bytes).await? {
                    Ok(())
                } else {
                    Err(UploadError::SlotOccupied(path.clone()))
                };
            }
            Err(err) => return Err(err.into()),
        }
        retry_delay(env.clock()).await?;
    }
}

/// Resolves an uncertain create by comparing a durable read of the full immutable object.
pub(super) async fn matching_object<E: Env>(
    env: &E,
    path: &ObjectPath,
    intended: &Bytes,
) -> Result<bool, UploadError> {
    loop {
        let result = env
            .primary_store()
            .get_for_readback(path, Some(0..MAX_SEGMENT_BYTES as u64 + 1))
            .await;
        match result {
            Ok(object) if object.bytes == *intended => return Ok(true),
            Ok(_) => return Err(UploadError::SlotOccupied(path.clone())),
            Err(StoreError::NotFound(_)) => return Ok(false),
            Err(StoreError::Unavailable(_) | StoreError::Indeterminate(_)) => {
                retry_delay(env.clock()).await?;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

pub(super) async fn retry_delay(clock: &impl Clock) -> Result<(), UploadError> {
    let deadline = clock
        .now()
        .0
        .checked_add(RETRY_DELAY_NS)
        .ok_or(UploadError::RetryDeadlineExhausted)?;
    clock.sleep_until(MonoTime(deadline)).await;
    Ok(())
}
