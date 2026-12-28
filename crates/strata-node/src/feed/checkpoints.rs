//! Durable consumer-group partition checkpoint persistence backing `StrataFeed::{Checkpoint, GetCheckpoints}`.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError};

use super::{FeedCursor, FeedError};

const MAX_CHECKPOINT_RETRIES: usize = 8;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct CheckpointDocument {
    cursors: BTreeMap<String, StoredCursor>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct StoredCursor {
    epoch: u64,
    position: u64,
}

/// Returns `gen-{g}/consumers/{ns}/{ks}/checkpoints/{consumer}.json`.
pub fn consumer_checkpoints_path(
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
) -> Result<ObjectPath, FeedError> {
    ObjectPath::parse(format!(
        "gen-{generation}/consumers/{namespace}/{keyspace}/checkpoints/{consumer_group}.json"
    ))
    .map_err(|e| FeedError::InvalidRequest(e.to_string()))
}

/// Atomically persists (via CAS merge) one or more partition [`FeedCursor`] checkpoints for
/// `consumer_group`, advancing each partition monotonically and returning updated count.
pub async fn save_consumer_checkpoints<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
    cursors: &[FeedCursor],
) -> Result<u64, FeedError> {
    let path = consumer_checkpoints_path(generation, namespace, keyspace, consumer_group)?;
    for _ in 0..MAX_CHECKPOINT_RETRIES {
        let (mut doc, mode) = match store.get(&path, None).await {
            Ok(obj) => {
                let parsed: CheckpointDocument = serde_json::from_slice(&obj.bytes)
                    .map_err(|e| FeedError::Codec(format!("decode checkpoints: {e}")))?;
                (parsed, PutMode::Update(obj.token))
            }
            Err(StoreError::NotFound(_)) => (CheckpointDocument::default(), PutMode::Create),
            Err(err) => return Err(err.into()),
        };

        let mut updated = 0_u64;
        for cur in cursors {
            let next = StoredCursor {
                epoch: cur.epoch.0,
                position: cur.position.0,
            };
            let advance = doc
                .cursors
                .get(&cur.partition_id)
                .is_none_or(|prev| (next.epoch, next.position) >= (prev.epoch, prev.position));
            if advance {
                doc.cursors.insert(cur.partition_id.clone(), next);
                updated += 1;
            }
        }
        let body = Bytes::from(
            serde_json::to_vec(&doc)
                .map_err(|e| FeedError::Codec(format!("encode checkpoints: {e}")))?,
        );
        match store.put(&path, body, mode).await {
            Ok(_) => return Ok(updated),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(FeedError::InvalidRequest(
        "concurrent checkpoint update conflict after retries".to_owned(),
    ))
}

/// Loads all persisted partition checkpoints for `consumer_group` in partition ID order.
pub async fn load_consumer_checkpoints<S: ObjectStore>(
    store: &S,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    consumer_group: &str,
) -> Result<Vec<FeedCursor>, FeedError> {
    let path = consumer_checkpoints_path(generation, namespace, keyspace, consumer_group)?;
    let obj = match store.get(&path, None).await {
        Ok(o) => o,
        Err(StoreError::NotFound(_)) => return Ok(Vec::new()),
        Err(err) => return Err(err.into()),
    };
    let doc: CheckpointDocument = serde_json::from_slice(&obj.bytes)
        .map_err(|e| FeedError::Codec(format!("decode checkpoints: {e}")))?;
    Ok(doc
        .cursors
        .into_iter()
        .map(|(partition_id, cur)| FeedCursor {
            partition_id,
            epoch: Epoch(cur.epoch),
            position: LogPosition(cur.position),
        })
        .collect())
}
