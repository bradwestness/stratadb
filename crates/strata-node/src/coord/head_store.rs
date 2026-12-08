//! Conditional object-store CAS operations for partition head records (`OS1`/`OS2`/`OS3`/`OS10`).

use strata_substrate::{ObjectStore, PutMode, StoreError, VersionToken};

use super::error::{CoordError, coord_read_range};
use super::head::{PartitionHead, head_path};

/// Result of a conditional CAS update on a partition head record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeadCasOutcome {
    /// Our proposed head record was durably committed with the returned token.
    Committed {
        head: PartitionHead,
        token: VersionToken,
    },
    /// Another writer updated the head record concurrently; returns the latest authoritative state.
    Conflict {
        current: PartitionHead,
        token: VersionToken,
    },
}

/// Creates a brand-new partition head record via create-only put (`OS1`), resolving
/// `StoreError::Indeterminate` by verifying whether our exact `write_nonce` landed.
pub async fn create_head<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<VersionToken, CoordError> {
    let path = head_path(&head.partition_id)?;
    let body = head.to_json_bytes()?;
    match store.put(&path, body, PutMode::Create).await {
        Ok(stored) => Ok(stored.token),
        Err(StoreError::AlreadyExists(_)) => {
            Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
        }
        Err(StoreError::Indeterminate(msg)) => match load_head(store, &head.partition_id).await {
            Ok((current, token)) => {
                if current == *head {
                    return Ok(token);
                }
                Err(CoordError::HeadAlreadyExists(head.partition_id.clone()))
            }
            Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
            Err(_) => Err(CoordError::AmbiguousWrite(msg)),
        },
        Err(err) => Err(CoordError::Store(err)),
    }
}

/// Loads and validates the current partition head record and its [`VersionToken`].
pub async fn load_head<S: ObjectStore>(
    store: &S,
    partition_id: &str,
) -> Result<(PartitionHead, VersionToken), CoordError> {
    let path = head_path(partition_id)?;
    let obj = store
        .get(&path, Some(coord_read_range()))
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => CoordError::HeadNotFound(partition_id.to_owned()),
            other => CoordError::Store(other),
        })?;
    let head = PartitionHead::from_json_bytes(&obj.bytes)?;
    if head.partition_id != partition_id {
        return Err(CoordError::Codec(format!(
            "head partition_id {:?} does not match path {partition_id:?}",
            head.partition_id
        )));
    }
    Ok((head, obj.token))
}

/// Conditionally updates a partition head record (`OS2`/`OS3`), resolving `Precondition`
/// conflicts and `Indeterminate` writes deterministically via `write_nonce`.
pub async fn cas_update_head<S: ObjectStore>(
    store: &S,
    expected_token: &VersionToken,
    next: &PartitionHead,
) -> Result<HeadCasOutcome, CoordError> {
    let path = head_path(&next.partition_id)?;
    let body = next.to_json_bytes()?;
    match store
        .put(&path, body, PutMode::Update(expected_token.clone()))
        .await
    {
        Ok(stored) => Ok(HeadCasOutcome::Committed {
            head: next.clone(),
            token: stored.token,
        }),
        Err(StoreError::Precondition(conflict_path)) => {
            match load_head(store, &next.partition_id).await {
                Ok((current, token)) => Ok(HeadCasOutcome::Conflict { current, token }),
                Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
                Err(err) => Err(CoordError::AmbiguousWrite(format!(
                    "precondition conflict on {conflict_path} could not be resolved: {err}"
                ))),
            }
        }
        Err(StoreError::Indeterminate(msg)) => match load_head(store, &next.partition_id).await {
            Ok((current, token)) => {
                if current == *next {
                    return Ok(HeadCasOutcome::Committed {
                        head: current,
                        token,
                    });
                }
                if token != *expected_token {
                    return Ok(HeadCasOutcome::Conflict { current, token });
                }
                Err(CoordError::AmbiguousWrite(msg))
            }
            Err(err @ (CoordError::Codec(_) | CoordError::InvalidId { .. })) => Err(err),
            Err(_) => Err(CoordError::AmbiguousWrite(msg)),
        },
        Err(err) => Err(CoordError::Store(err)),
    }
}
