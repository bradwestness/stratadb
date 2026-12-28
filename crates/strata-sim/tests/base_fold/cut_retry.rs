use strata_node::doc::DocumentVersion;
use strata_node::sst::manifest::MAX_MANIFEST_BYTES;
use strata_node::sst::{SstBuilder, SstRecord, SstStore};
use strata_substrate::StoreError;

use super::*;

#[tokio::test]
async fn a_cut_retry_rechecks_the_successor_after_upload_admission_fails() {
    let (env, mut documents, scope) = open().await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    fill_manifest(&env, &scope, &documents).await;
    let updated_key = key(&"m".repeat(1020));
    documents.put(&env, put(&updated_key, b"{}")).await.unwrap();
    let capture = documents.capture_fold().unwrap();
    let cut = capture.applied_point(&env).await.unwrap();
    // The original successor advances the replay prefix without adding a table.
    documents
        .delete(
            &env,
            DeleteRequest {
                key: key("absent"),
                if_version: None,
                idempotency_key: Some("noop".into()),
            },
        )
        .await
        .unwrap();
    let mut fold = documents.capture_fold().unwrap().limit_to_cut(cut).unwrap();
    let tables = stored_tables(&env).await;

    fail_first_upload_admission(&env, &fold).await;
    let reserved = metadata.load_current().await.unwrap().unwrap();
    assert_eq!(reserved.applied_position, LogPosition(1));
    assert_eq!(reserved.reserved_through, reserved.manifest_version + 1);
    assert_eq!(stored_tables(&env).await, tables);

    let updated = documents
        .put(&env, put(&updated_key, br#"{"new":true}"#))
        .await
        .unwrap();
    let bound = fold.refresh_bound(&documents);
    assert_eq!(fold.through(), cut.position);
    assert!(matches!(
        fold.publish(&env).await,
        Err(FoldError::ManifestPreflightTooLarge { base_version, .. })
            if base_version == reserved.manifest_version
    ));
    assert_eq!(bound, Some(updated.version.position));
    assert_eq!(metadata.load_current().await.unwrap().unwrap(), reserved);
    assert_eq!(stored_tables(&env).await, tables);
    let manifest_path = scope
        .manifest_path(NonZeroU64::new(reserved.reserved_through).unwrap())
        .unwrap();
    assert!(matches!(
        env.store.head(&manifest_path).await,
        Err(StoreError::NotFound(_))
    ));

    let fallback = documents
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fallback.current.applied_position, updated.version.position);
    assert_eq!(
        fallback.current.manifest_version,
        reserved.reserved_through + 1
    );
}

#[tokio::test]
async fn a_cut_retry_preserves_the_checked_bound_after_an_interrupted_sst_upload() {
    let (env, mut documents, scope) = open().await;
    let key = key("updated");
    documents.put(&env, put(&key, b"{}")).await.unwrap();
    let capture = documents.capture_fold().unwrap();
    let cut = capture.applied_point(&env).await.unwrap();
    let mut fold = capture.limit_to_cut(cut).unwrap();

    env.store.pause(Pause::TableCreated);
    {
        let mut publish = std::pin::pin!(fold.publish(&env));
        tokio::select! {
            biased;
            () = env.store.reached.notified() => {}
            result = &mut publish => panic!("expected a table upload, got {result:?}"),
        }
    }
    let tables = stored_tables(&env).await;
    assert_eq!(tables.len(), 1);
    let metadata = ManifestStore::new(&env, scope).unwrap();
    let reserved = metadata.load_current().await.unwrap().unwrap();
    documents
        .put(&env, put(&key, br#"{"new":true}"#))
        .await
        .unwrap();
    assert_eq!(fold.refresh_bound(&documents), Some(cut.position));

    let published = fold.publish(&env).await.unwrap().unwrap();
    assert_eq!(
        published.current.manifest_version,
        reserved.reserved_through
    );
    assert_eq!(published.current.applied_position, cut.position);
    assert_eq!(stored_tables(&env).await, tables);
}

async fn fail_first_upload_admission(env: &PausedEnv, fold: &CommittedFold) {
    env.store.pause(Pause::BeforeReservationDispatch);
    let mut publish = std::pin::pin!(fold.publish(env));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        result = &mut publish => panic!("expected a fold reservation, got {result:?}"),
    }
    // The reservation acknowledges its write directly. The next CURRENT read
    // is the upload admission check, after the cut preflight succeeds.
    env.store.fail_next_current_read();
    env.store.release.notify_one();
    assert!(matches!(
        publish.await,
        Err(FoldError::Manifest(ManifestError::Store(
            StoreError::Unavailable(_)
        )))
    ));
}

async fn stored_tables(env: &PausedEnv) -> Vec<ObjectPath> {
    env.store
        .list(None, None)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|object| is_sst(&object.path).then_some(object.path))
        .collect()
}

async fn fill_manifest(env: &PausedEnv, scope: &ManifestScope, documents: &PartitionDocumentStore) {
    let store = SstStore::new(env, scope.clone());
    let mut builder = SstBuilder::new();
    builder
        .add(&SstRecord {
            key: key(&"f".repeat(400)),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(1),
            },
            updated_at_micros: 0,
            value: None,
            expiry: strata_node::doc::DocumentExpiry::default(),
        })
        .unwrap();
    let bytes = builder.finish().unwrap();
    let first = store
        .upload(&store.prepare(bytes.clone()).unwrap())
        .await
        .unwrap();
    let ref_bytes = serde_json::to_vec(&first).unwrap().len() + 1;
    // One reference with 1020-character bounds fits in the remaining space.
    // Two such references exceed the limit even with the extra space from rounding down.
    let count = (MAX_MANIFEST_BYTES - 5_000) / ref_bytes;
    let mut level = vec![first];
    for _ in 1..count {
        level.push(
            store
                .upload(&store.prepare(bytes.clone()).unwrap())
                .await
                .unwrap(),
        );
    }
    ManifestStore::new(env, scope.clone())
        .unwrap()
        .fence(documents.owner().head())
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(1), 0, vec![level])
        .await
        .unwrap();
}
