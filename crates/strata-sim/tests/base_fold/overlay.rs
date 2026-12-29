use std::time::Duration;

use strata_node::doc::{
    BatchMutation, BatchOpOutcome, BatchRequest, DocError, IncrementDelta, PatchOp, PatchRequest,
};
use strata_node::sst::SstStoreError;
use strata_substrate::{Clock, StoreError};

use super::*;

const ORIGINAL: &[u8] = br#"{"value":42}"#;
const UPDATED: &[u8] = br#"{"value":43}"#;

async fn folded() -> (Arc<PausedEnv>, PartitionDocumentStore, ObjectPath) {
    let (env, mut documents, _) = open().await;
    for name in ["kept", "updated", "removed", "delete-from-base"] {
        documents
            .put(&env, put(&key(name), ORIGINAL))
            .await
            .unwrap();
    }
    let published = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let path = published.manifest.unwrap().levels[0][0].path.clone();
    (Arc::new(env), documents, path)
}

fn delete(key: Bytes) -> DeleteRequest {
    DeleteRequest {
        key,
        if_version: None,
        idempotency_key: None,
    }
}

async fn recover(
    env: &Arc<PausedEnv>,
    documents: PartitionDocumentStore,
) -> PartitionDocumentStore {
    PartitionDocumentStore::open_recovered_with_overlay(
        documents.into_owner(),
        env.as_ref(),
        DocStoreConfig::default(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn stalled_startup_table_verification_returns_retryable_error() {
    let (env, documents, path) = folded().await;
    env.store.pause(Pause::BeforeTableRead);
    let startup = PartitionDocumentStore::open_recovered_with_overlay(
        documents.into_owner(),
        &*env,
        DocStoreConfig::default(),
    );
    let expire = async {
        env.store.reached.notified().await;
        env.clock().world().advance(Duration::from_secs(10));
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(startup, expire)
    })
    .await
    .expect("startup returned while the SST read remained paused");
    assert!(matches!(
        result,
        Err(DocError::BaseStore(SstStoreError::Store(StoreError::Unavailable(message))))
            if message.contains(path.as_str())
    ));
}

#[tokio::test]
async fn overlay_preserves_tombstones_and_matches_full_journal_replay() {
    let (env, mut documents, _) = folded().await;
    let updated_key = key("updated");
    let removed_key = key("removed");
    let kept_key = key("kept");
    documents
        .delete(&*env, delete(removed_key.clone()))
        .await
        .unwrap();
    documents
        .put(&*env, put(&updated_key, UPDATED))
        .await
        .unwrap();

    let mut overlay = recover(&env, documents).await;
    assert_eq!(overlay.doc_count(), 1);
    assert!(overlay.get(&*env, &removed_key).await.unwrap().is_none());
    let original = overlay.get(&*env, &kept_key).await.unwrap().unwrap();
    let mut duplicate = put(&kept_key, UPDATED);
    duplicate.if_not_exists = true;
    assert!(matches!(
        overlay.put(&*env, duplicate).await,
        Err(DocError::VersionMismatch { expected: None, actual: Some(actual) }) if actual == original.version
    ));
    let deleted = overlay
        .delete(&*env, delete(key("delete-from-base")))
        .await
        .unwrap();
    assert_eq!(deleted.previous.unwrap().json.as_ref(), ORIGINAL);
    let request = PatchRequest {
        precondition_cel: None,
        key: kept_key.clone(),
        ops: vec![PatchOp::Replace {
            path: "/value".into(),
            value: Bytes::from_static(b"43"),
        }],
        if_version: Some(original.version),
        idempotency_key: None,
        return_document: true,
        expiry: None,
    };
    let patched = overlay
        .patch(&*env, request)
        .await
        .unwrap()
        .document
        .unwrap();
    assert_eq!(patched.json.as_ref(), UPDATED);

    let mut recreate = put(&kept_key, ORIGINAL);
    recreate.if_not_exists = true;
    let batch = BatchRequest {
        ops: vec![
            BatchMutation::Delete(delete(kept_key.clone())),
            BatchMutation::Put(recreate),
        ],
        idempotency_key: None,
    };
    let result = overlay.batch(&*env, batch).await.unwrap();
    let values = read_keys(&env, &mut overlay).await;
    assert_eq!(values[0].as_ref().unwrap().version, result.version);
    let mut replayed =
        PartitionDocumentStore::open_recovered(overlay.into_owner(), DocStoreConfig::default())
            .await
            .unwrap();
    assert_eq!(values, read_keys(&env, &mut replayed).await);
}

async fn read_keys(
    env: &PausedEnv,
    store: &mut PartitionDocumentStore,
) -> Vec<Option<strata_node::doc::StoredDocument>> {
    let mut values = Vec::new();
    for name in ["kept", "removed", "updated", "unknown", "delete-from-base"] {
        values.push(store.get(env, &key(name)).await.unwrap());
    }
    values
}

#[tokio::test]
async fn slow_base_batch_retains_durable_idempotency_after_cache_eviction() {
    let (env, mut documents, _) = folded().await;
    let counter = key("kept");
    let replaced = key("updated");
    let original = documents.get(&*env, &replaced).await.unwrap().unwrap();
    let mut overlay = PartitionDocumentStore::open_recovered_with_overlay(
        documents.into_owner(),
        &*env,
        DocStoreConfig {
            max_idempotency_entries: 1,
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();
    let request = BatchRequest {
        ops: vec![
            BatchMutation::Patch(PatchRequest {
                key: counter.clone(),
                ops: vec![PatchOp::Increment {
                    path: "/value".into(),
                    delta: IncrementDelta::Int(1),
                }],
                return_document: true,
                ..PatchRequest::default()
            }),
            BatchMutation::Put(put(&replaced, UPDATED)),
            BatchMutation::Delete(delete(replaced)),
        ],
        idempotency_key: Some("slow-batch".into()),
    };
    env.store.pause(Pause::BeforeTableRead);
    let advance_clock = async {
        env.store.reached.notified().await;
        // Cross the idempotency window in HLC time without expiring the monotonic I/O deadline.
        env.clock().set_wall_offset_us(301_000_000);
        env.store.release.notify_one();
    };
    let (committed, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(overlay.batch(&*env, request.clone()), advance_clock)
    })
    .await
    .expect("batch completed after releasing the SST read");
    let committed = committed.unwrap();
    let commit_wall = i64::try_from(env.clock().wall().0).unwrap();
    assert_eq!(overlay.idempotency_count(), 1);

    env.clock().world().advance(Duration::from_secs(1));
    let mut evictor = put(&key("z-cache-evictor"), ORIGINAL);
    evictor.idempotency_key = Some("evictor".into());
    overlay.put(&*env, evictor).await.unwrap();
    assert_eq!(overlay.idempotency_count(), 1);
    let replay = overlay.batch(&*env, request).await.unwrap();
    assert!(replay.deduplicated);
    assert_eq!(replay.version, committed.version);

    for result in [&committed, &replay] {
        let [
            BatchOpOutcome::Patch(patch),
            BatchOpOutcome::Put(put),
            BatchOpOutcome::Delete(delete),
        ] = result.results.as_slice()
        else {
            panic!("unexpected batch results");
        };
        let patched = patch.document.as_ref().unwrap();
        assert_eq!(patched.json.as_ref(), UPDATED);
        assert_eq!(patched.updated_at_micros, commit_wall);
        assert_eq!(put.previous.as_ref(), Some(&original));
        let staged = delete.previous.as_ref().unwrap();
        assert_eq!(staged.version, committed.version);
        assert_eq!(staged.updated_at_micros, patched.updated_at_micros);
    }
    let counter = overlay.get(&*env, &counter).await.unwrap().unwrap();
    assert_eq!(counter.json.as_ref(), UPDATED);
}

#[tokio::test]
async fn untouched_base_key_still_requires_a_verified_table_on_a_cold_read() {
    let (env, mut documents, path) = folded().await;
    let removed = key("removed");
    let updated = key("updated");
    documents
        .delete(&*env, delete(removed.clone()))
        .await
        .unwrap();
    let result = documents.put(&*env, put(&updated, UPDATED)).await.unwrap();
    let mut overlay = recover(&env, documents).await;
    env.store.delete(&path).await.unwrap();

    assert!(overlay.get(&*env, &removed).await.unwrap().is_none());
    assert_eq!(
        overlay.get(&*env, &updated).await.unwrap().unwrap().version,
        result.version
    );
    assert!(matches!(
        overlay.get(&*env, &key("kept")).await,
        Err(DocError::BaseStore(SstStoreError::Store(StoreError::NotFound(missing)))) if missing == path
    ));
}

#[tokio::test]
async fn captured_base_read_can_wait_for_storage_while_the_store_commits() {
    let (env, documents, _) = folded().await;
    let mut overlay = recover(&env, documents).await;
    let pending = overlay.capture_get(&*env, &key("kept")).await.unwrap();
    env.store.pause(Pause::BeforeTableRead);
    let lookup = tokio::spawn(pending.resolve());
    env.store.reached.notified().await;
    let version = overlay
        .put(&*env, put(&key("z-new"), UPDATED))
        .await
        .unwrap()
        .version;
    assert_eq!(overlay.applied_position(), version.position);
    assert!(!lookup.is_finished());
    env.store.release.notify_one();
    let original = lookup.await.unwrap().unwrap().unwrap();
    assert!(original.version < version);
    assert_eq!(original.json.as_ref(), ORIGINAL);
}

async fn disjoint_base_tables() -> (PausedEnv, PartitionDocumentStore) {
    let (env, mut documents, _) = open().await;
    for name in ["a", "b"] {
        documents
            .put(&env, put(&key(name), ORIGINAL))
            .await
            .unwrap();
        let published = documents
            .capture_fold()
            .unwrap()
            .publish(&env)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(published.manifest.unwrap().levels[0][0].min_key, key(name));
    }
    documents
        .put(&env, put(&key("overlay"), UPDATED))
        .await
        .unwrap();
    let documents = PartitionDocumentStore::open_recovered_with_overlay(
        documents.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    (env, documents)
}

#[tokio::test]
async fn cold_batch_shares_one_staging_deadline_across_tables() {
    let (env, mut documents) = disjoint_base_tables().await;
    let before = documents.applied_position();
    let second = documents.capture_get(&env, &key("b")).await.unwrap();
    let request = BatchRequest {
        ops: ["a", "b"]
            .map(|name| BatchMutation::Put(put(&key(name), UPDATED)))
            .into(),
        idempotency_key: Some("cold-batch".into()),
    };
    env.store.pause(Pause::BeforeTableRead);
    let advance_reads = async {
        let delay = Duration::from_millis(1_500);
        env.store.reached.notified().await;
        env.clock().world().advance(delay);
        env.store.pause(Pause::BeforeTableRead);
        env.store.release.notify_one();
        env.store.reached.notified().await;
        env.clock().world().advance(delay);
    };
    let limit = Duration::from_secs(5);
    let (result, ()) = tokio::time::timeout(limit, async {
        tokio::join!(documents.batch(&env, request.clone()), advance_reads)
    })
    .await
    .expect("batch returned while its second fill remained paused");
    assert!(matches!(result, Err(DocError::MutationStagingTimeout)));
    assert_eq!(documents.applied_position(), before);
    assert_eq!(documents.owner().commit_index(), before);
    assert_eq!(
        documents
            .owner()
            .local_replica()
            .last_point()
            .await
            .position,
        before
    );
    assert_eq!(documents.idempotency_count(), 0);

    let applied = documents.get(&env, &key("overlay")).await.unwrap().unwrap();
    assert_eq!(applied.json.as_ref(), UPDATED);
    env.store.release.notify_one();
    let original = tokio::time::timeout(limit, second.resolve())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(original.json.as_ref(), ORIGINAL);
    let retry = documents.batch(&env, request).await.unwrap();
    assert!(!retry.deduplicated);
}

#[tokio::test]
async fn cold_mutations_retry_without_blocking_an_overlay_read() {
    let (env, mut documents) = disjoint_base_tables().await;
    let read = documents.capture_get(&env, &key("a")).await.unwrap();
    let documents = tokio::sync::Mutex::new(documents);
    env.store.pause(Pause::BeforeTableRead);
    let read = tokio::spawn(read.resolve());
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, env.store.reached.notified())
        .await
        .expect("cold read reached storage");

    let mutate = async {
        let mut owner = documents.lock().await;
        let before = owner.applied_position();
        for name in ["b", "a"] {
            assert!(matches!(
                owner.put(&env, put(&key(name), UPDATED)).await,
                Err(DocError::BaseStore(SstStoreError::ReaderFillBusy))
            ));
        }
        let batch = BatchRequest {
            ops: vec![
                BatchMutation::Put(put(&key("overlay"), ORIGINAL)),
                BatchMutation::Delete(delete(key("b"))),
            ],
            idempotency_key: None,
        };
        assert!(matches!(
            owner.batch(&env, batch).await,
            Err(DocError::BaseStore(SstStoreError::ReaderFillBusy))
        ));
        assert_eq!(owner.applied_position(), before);
    };
    tokio::time::timeout(limit, mutate)
        .await
        .expect("mutations returned while the SST read remained paused");
    let overlay = tokio::time::timeout(limit, async {
        documents.lock().await.get(&env, &key("overlay")).await
    })
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(overlay.json.as_ref(), UPDATED);
    assert!(!read.is_finished());

    env.store.release.notify_one();
    assert!(read.await.unwrap().unwrap().is_some());
    let result = documents
        .lock()
        .await
        .put(&env, put(&key("b"), UPDATED))
        .await
        .unwrap();
    assert_eq!(result.previous.unwrap().json.as_ref(), ORIGINAL);
}

#[tokio::test]
async fn cancelled_cold_mutation_holds_fill_admission_until_read_finishes() {
    let (env, mut documents) = disjoint_base_tables().await;
    let read = documents.capture_get(&env, &key("a")).await.unwrap();
    let before = documents.applied_position();
    env.store.pause(Pause::BeforeTableRead);
    let mut mutation = Box::pin(documents.put(&env, put(&key("a"), UPDATED)));
    let limit = Duration::from_secs(5);
    tokio::select! {
        biased;
        result = &mut mutation => panic!("mutation returned before the storage pause: {result:?}"),
        reached = tokio::time::timeout(limit, env.store.reached.notified()) => {
            reached.expect("mutation reached storage");
        }
    }
    drop(mutation);

    for name in ["a", "b"] {
        let retry = documents.put(&env, put(&key(name), UPDATED));
        assert!(matches!(
            tokio::time::timeout(limit, retry).await.unwrap(),
            Err(DocError::BaseStore(SstStoreError::ReaderFillBusy))
        ));
    }
    assert_eq!(documents.applied_position(), before);

    env.store.release.notify_one();
    let base = tokio::time::timeout(limit, read.resolve())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(base.json.as_ref(), ORIGINAL);
    let result = documents.put(&env, put(&key("b"), UPDATED)).await.unwrap();
    assert_eq!(result.previous.unwrap().json.as_ref(), ORIGINAL);
}
