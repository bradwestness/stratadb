//! Encoding and conditional writes for boot fence registry records.

use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::coord::{CoordError, error::MAX_COORD_JSON_BYTES};

use super::{MAX_TARGET_BYTES, Target};

pub(super) async fn create_target(
    store: &impl ObjectStore,
    slot: &ObjectPath,
    target: &Target,
) -> Result<Target, CoordError> {
    put_record(store, slot, target, PutMode::Create).await?;
    read_record(store, slot, MAX_TARGET_BYTES)
        .await?
        .map(|(entry, _)| entry)
        .ok_or_else(|| StoreError::NotFound(slot.clone()).into())
}

pub(super) async fn read_record<T: DeserializeOwned>(
    store: &impl ObjectStore,
    path: &ObjectPath,
    max_bytes: usize,
) -> Result<Option<(T, VersionToken)>, CoordError> {
    let object = match store.get(path, Some(0..(max_bytes as u64 + 1))).await {
        Ok(object) => object,
        Err(StoreError::NotFound(_)) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if object.bytes.len() > max_bytes {
        return Err(CoordError::Codec(format!(
            "oversized manifest boot record at {path}"
        )));
    }
    let record = serde_json::from_slice(&object.bytes).map_err(|err| {
        CoordError::Codec(format!("invalid manifest boot record at {path}: {err}"))
    })?;
    Ok(Some((record, object.token)))
}

pub(super) async fn put_record(
    store: &impl ObjectStore,
    path: &ObjectPath,
    value: &impl Serialize,
    mode: PutMode,
) -> Result<bool, CoordError> {
    let bytes = serde_json::to_vec(value).map(Bytes::from).map_err(|err| {
        CoordError::Codec(format!("encode manifest boot record at {path}: {err}"))
    })?;
    if bytes.len() > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(format!(
            "oversized manifest boot record at {path}"
        )));
    }
    match store.put(path, bytes.clone(), mode).await {
        Ok(_) => Ok(true),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => Ok(false),
        Err(StoreError::Indeterminate(message)) => {
            match store.get(path, Some(0..(bytes.len() as u64 + 1))).await {
                Ok(object) if object.bytes == bytes => Ok(true),
                _ => Err(CoordError::AmbiguousWrite(message)),
            }
        }
        Err(err) => Err(err.into()),
    }
}
