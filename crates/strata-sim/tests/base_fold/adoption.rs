use super::*;

use strata_node::doc::{
    CommittedMutation, DocError, DocLogRecord, DocRecordKind, DocumentVersion, FoldAdoption,
    PublishedFold,
};
use strata_node::repl::{MAX_ENTRIES_PER_RPC, crc32c};
use strata_node::sst::{SstBuilder, SstRecord, SstStore};
use strata_sim::LogFaults;
use strata_substrate::PutMode;

#[path = "adoption/mutation_reads.rs"]
mod mutation_reads;

const OLD: &[u8] = br#"{"value":42}"#;
const NEW: &[u8] = br#"{"value":43}"#;

async fn overlay() -> (PausedEnv, PartitionDocumentStore) {
    let (env, documents, _) = open().await;
    let store = PartitionDocumentStore::open_recovered_with_overlay(
        documents.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    (env, store)
}

#[tokio::test]
async fn live_adoption_keeps_overwrites_and_deletes_after_the_captured_prefix() {
    let (env, mut store) = overlay().await;
    let unchanged = key("unchanged");
    let overwritten = key("overwritten");
    let removed = key("removed");
    for key in [&unchanged, &overwritten, &removed] {
        store.put(&env, put(key, OLD)).await.unwrap();
    }
    let old_read = store.capture_get(&env, &overwritten).await.unwrap();
    let fold = store.capture_fold().unwrap();
    let newer = store.put(&env, put(&overwritten, NEW)).await.unwrap();
    store
        .delete(
            &env,
            DeleteRequest {
                key: removed.clone(),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();

    let published = fold.publish_for_adoption(&env).await.unwrap().unwrap();
    assert!(published.applied() < newer.version.position);
    assert!(adopt(&published, &env, &mut store));
    assert_eq!(store.doc_count(), 1);
    let base_read = store.capture_get(&env, &unchanged).await.unwrap();
    assert!(store.get(&env, &removed).await.unwrap().is_none());
    assert_eq!(
        old_read.resolve().await.unwrap().unwrap().json.as_ref(),
        OLD
    );
    assert_eq!(
        store
            .get(&env, &unchanged)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        OLD
    );
    assert_eq!(
        store
            .get(&env, &overwritten)
            .await
            .unwrap()
            .unwrap()
            .version,
        newer.version
    );

    let next = store
        .capture_fold()
        .unwrap()
        .publish_for_adoption(&env)
        .await
        .unwrap()
        .unwrap();
    assert!(adopt(&next, &env, &mut store));
    assert_eq!(store.doc_count(), 0);
    assert_eq!(
        base_read.resolve().await.unwrap().unwrap().json.as_ref(),
        OLD
    );
    assert_eq!(
        store
            .get(&env, &overwritten)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        NEW
    );
    assert!(store.get(&env, &removed).await.unwrap().is_none());
}

#[tokio::test]
async fn older_receipt_preserves_the_suffix_when_a_newer_fold_is_visible() {
    let (env, mut store) = overlay().await;
    let early = key("early");
    let later = key("later");
    store.put(&env, put(&early, OLD)).await.unwrap();
    let older = publish(&env, &store).await;
    store.put(&env, put(&later, NEW)).await.unwrap();
    let newer = publish(&env, &store).await;
    assert!(newer.version() > older.version());

    assert_eq!(
        older.try_adopt(&env, &mut store).unwrap(),
        FoldAdoption::Installed
    );
    assert_eq!(store.doc_count(), 1);
    assert_eq!(
        store
            .get(&env, &early)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        OLD
    );
    assert_eq!(
        store
            .get(&env, &later)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        NEW
    );
    assert!(adopt(&newer, &env, &mut store));
    assert_eq!(
        older.try_adopt(&env, &mut store).unwrap(),
        FoldAdoption::Rejected
    );
    assert_eq!(store.doc_count(), 0);
}

async fn publish(
    env: &PausedEnv,
    store: &PartitionDocumentStore,
) -> PublishedFold<paused_store::PausedStore> {
    store
        .capture_fold()
        .unwrap()
        .publish_for_adoption(env)
        .await
        .unwrap()
        .unwrap()
}

fn adopt(
    published: &PublishedFold<paused_store::PausedStore>,
    env: &PausedEnv,
    store: &mut PartitionDocumentStore,
) -> bool {
    published.try_adopt(env, store).unwrap() == FoldAdoption::Installed
}

#[tokio::test]
async fn published_receipt_survives_a_rolled_back_append_at_the_same_commit_tip() {
    let (env, mut store) = overlay().await;
    let doc = key("covered");
    let committed = store.put(&env, put(&doc, OLD)).await.unwrap();
    let receipt = publish(&env, &store).await;
    let log = env.log_device().unwrap();
    log.set_faults(LogFaults {
        io_error_prob: 1.0,
        ..LogFaults::default()
    });
    assert!(matches!(
        store.put(&env, put(&doc, NEW)).await,
        Err(DocError::Repl(ReplError::Log(_)))
    ));
    log.set_faults(LogFaults::default());

    assert_eq!(store.applied_position(), committed.version.position);
    assert_eq!(
        receipt.try_adopt(&env, &mut store).unwrap(),
        FoldAdoption::NeedsResync
    );
    assert_eq!(store.doc_count(), 1);
    receipt.resync_replica(&env).await.unwrap();
    assert!(adopt(&receipt, &env, &mut store));
    assert_eq!(store.doc_count(), 0);
    assert_eq!(
        store.get(&env, &doc).await.unwrap().unwrap().version,
        committed.version
    );
}

#[tokio::test]
async fn delayed_visibility_reply_cannot_prune_after_the_durable_replica_fence() {
    let (env, mut store) = overlay().await;
    store.put(&env, put(&key("fenced"), OLD)).await.unwrap();
    let fold = store.capture_fold().unwrap();
    env.store.pause(Pause::AfterVisibility);
    let mut publish = Box::pin(fold.publish_for_adoption(&env));
    tokio::select! {
        biased;
        () = env.store.reached.notified() => {}
        _ = &mut publish => panic!("publication returned before the pause"),
    }
    fence_local_promised_epoch(&env, Epoch(2)).await.unwrap();
    env.store.release.notify_one();
    let published = publish.await.unwrap().unwrap();
    assert!(store.owner().is_ready());
    assert!(!adopt(&published, &env, &mut store));
    assert_eq!(store.doc_count(), 1);
}

#[tokio::test]
async fn adopting_a_committed_prefix_cannot_bypass_new_owner_authority() {
    let (env, mut store) = overlay().await;
    let doc = key("former-owner");
    store.put(&env, put(&doc, OLD)).await.unwrap();
    let published = publish(&env, &store).await;
    let owner = store.owner();
    let claim = owner.head().next_shrink_degraded(OWNER, 3).unwrap();
    assert!(matches!(
        cas_update_head(env.primary_store(), owner.head_token(), &claim)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));

    assert!(adopt(&published, &env, &mut store));
    assert_eq!(store.doc_count(), 0);
    assert!(store.get(&env, &doc).await.is_err());
    assert!(store.put(&env, put(&doc, NEW)).await.is_err());
}

#[tokio::test]
async fn fold_rebuilds_unbound_legacy_values_before_pruning_replayed_rows() {
    let (env, mut store, scope) = open().await;
    let covered = key("covered");
    let original = store.put(&env, put(&covered, NEW)).await.unwrap();
    let mut owner = store.into_owner();
    append_legacy_prefix(&env, &mut owner).await;
    let store = PartitionDocumentStore::open_recovered(owner, DocStoreConfig::default())
        .await
        .unwrap();
    let legacy_path = publish_unbound_value(&env, &scope, &store, &covered, original.version).await;
    let mut store = PartitionDocumentStore::open_recovered_with_overlay(
        store.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(store.doc_count(), 1);
    assert_eq!(
        store
            .get(&env, &covered)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        NEW
    );
    store.put(&env, put(&key("unrelated"), OLD)).await.unwrap();
    let fold = store.capture_fold().unwrap();
    let paused = pause_fold(&env, &fold, Pause::TableCreated).await;
    let metadata = ManifestStore::new(&env, scope).unwrap();
    let prior = metadata.load().await.unwrap().unwrap();
    assert_eq!(prior.manifest.unwrap().levels[0][0].path, legacy_path);
    let staged = sst_paths(&env).await;
    drop(paused);
    env.store.release.notify_one();

    let published = fold.publish_for_adoption(&env).await.unwrap().unwrap();
    assert_eq!(published.version(), prior.current.reserved_through);
    assert!(adopt(&published, &env, &mut store));
    assert_eq!(store.doc_count(), 0);
    assert_eq!(
        store
            .get(&env, &covered)
            .await
            .unwrap()
            .unwrap()
            .json
            .as_ref(),
        NEW
    );
    let visible = metadata.load().await.unwrap().unwrap().manifest.unwrap();
    assert!(
        visible
            .levels
            .iter()
            .flatten()
            .all(|table| table.path != legacy_path)
    );
    assert!(
        visible
            .levels
            .iter()
            .flatten()
            .any(|table| staged.contains(&table.path))
    );

    let mut reopened = PartitionDocumentStore::open_recovered_with_overlay(
        store.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let previous = reopened
        .put(&env, put(&covered, OLD))
        .await
        .unwrap()
        .previous
        .unwrap();
    assert_eq!(previous.json.as_ref(), NEW);
    assert_eq!(previous.version, original.version);
}

async fn append_legacy_prefix(env: &PausedEnv, owner: &mut PartitionOwner) {
    let noop = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 0,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete { key: key("absent") }],
    }
    .encode()
    .unwrap();
    // Force the legacy watermark past the first 65,536-entry memtable batch.
    for _ in 0..(65_536 / MAX_ENTRIES_PER_RPC) {
        owner
            .commit_batch(env, vec![noop.clone(); MAX_ENTRIES_PER_RPC])
            .await
            .unwrap();
    }
}

async fn publish_unbound_value(
    env: &PausedEnv,
    scope: &ManifestScope,
    store: &PartitionDocumentStore,
    key: &Bytes,
    version: DocumentVersion,
) -> ObjectPath {
    let mut builder = SstBuilder::new();
    builder
        .add(&SstRecord {
            key: key.clone(),
            version,
            updated_at_micros: 0,
            value: Some(Bytes::from_static(OLD)),
        })
        .unwrap();
    let tables = SstStore::new(env, scope.clone());
    let table = tables
        .upload(&tables.prepare(builder.finish().unwrap()).unwrap())
        .await
        .unwrap();
    let path = table.path.clone();
    let metadata = ManifestStore::new(env, scope.clone()).unwrap();
    let published = metadata
        .fence(store.owner().head())
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(store.applied_position(), 0, vec![vec![table]])
        .await
        .unwrap();
    let mut manifest = published.manifest.unwrap();
    manifest.levels[0][0].content_sha256 = None;
    let encoded = serde_json::to_vec(&manifest).unwrap();
    let mut pointer = published.current;
    pointer.manifest_crc32c = Some(crc32c(&encoded));
    let manifest_path = scope.manifest_path(manifest.manifest_version).unwrap();
    replace_object(env, &manifest_path, encoded.into()).await;
    let pointer_path = scope.current_path().unwrap();
    replace_object(
        env,
        &pointer_path,
        serde_json::to_vec(&pointer).unwrap().into(),
    )
    .await;
    path
}

async fn replace_object(env: &PausedEnv, path: &ObjectPath, bytes: Bytes) {
    let token = env.store.head(path).await.unwrap().token;
    env.store
        .put(path, bytes, PutMode::Update(token))
        .await
        .unwrap();
}
