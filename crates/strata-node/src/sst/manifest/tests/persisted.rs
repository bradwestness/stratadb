use std::{collections::BTreeMap, sync::Arc};

use serde::Serialize;
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};

use crate::coord::error::MAX_COORD_JSON_BYTES;
use crate::repl::crc32c;
use crate::sst::{BaseSnapshot, SstStore, SstStoreError};

use super::table_lifecycle::{record, write_table};
use super::*;

#[test]
fn fold_preflight_accounts_for_digests_added_by_publication() {
    let scope = ManifestScope::new(NonZeroU64::MIN, PARTITION).unwrap();
    let key = Bytes::from(vec![b'a'; strata_keys::MAX_ENCODED_KEY_BYTES]);
    let table = |id| SstRef {
        min_key: key.clone(),
        max_key: key.clone(),
        ..reference(&scope, id, b"a")
    };
    let mut manifest = SstManifest {
        generation: scope.generation(),
        partition_id: scope.partition_id().to_owned(),
        manifest_version: NonZeroU64::MIN,
        writer_epoch: Epoch(1),
        applied_position: LogPosition(1),
        applied_hlc_us: 1,
        folded_replay: Some(FoldedReplay {
            applied_epoch: Epoch(1),
            last_mutation_position: LogPosition(1),
        }),
        table_refs_verified: true,
        inherited_partitions: std::collections::BTreeSet::new(),
        key_range: None,
        levels: vec![vec![]],
    };
    let header_size = serde_json::to_vec(&manifest).unwrap().len();
    let reference_size = serde_json::to_vec(&table(1)).unwrap().len() + 1;
    let count = (MAX_MANIFEST_BYTES - header_size) / reference_size;
    manifest.levels[0] = (1..=count as u64).map(table).collect();
    assert!(serde_json::to_vec(&manifest).unwrap().len() <= MAX_MANIFEST_BYTES);
    assert!(matches!(
        manifest.check_verified_size(&scope),
        Err(ManifestError::TooLarge(MAX_MANIFEST_BYTES))
    ));
}

async fn replace(env: &TestEnv, path: &ObjectPath, value: &impl Serialize) -> u32 {
    let bytes = Bytes::from(serde_json::to_vec(value).unwrap());
    let crc = crc32c(&bytes);
    let old = env.primary_store().head(path).await.unwrap();
    env.primary_store()
        .put(path, bytes, PutMode::Update(old.token))
        .await
        .unwrap();
    crc
}

pub(super) async fn publish_base(
    env: &TestEnv,
    base: &TestManifestStore<'_>,
    scope: &ManifestScope,
    head: &PartitionHead,
) -> ManifestSnapshot {
    let tables = SstStore::new(env, scope.clone());
    let table = write_table(&tables, &[record(b"a", 3, Some(b"42"))]).await;
    base.fence(head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 900, vec![vec![table]])
        .await
        .unwrap()
}

#[tokio::test]
async fn folded_metadata_bounds_the_documents_in_published_tables() {
    let (env, scope, head) = fixture().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let mut manifest = published.manifest.unwrap();
    manifest.folded_replay = Some(FoldedReplay {
        applied_epoch: Epoch(1),
        last_mutation_position: LogPosition(2),
    });
    let mut current = published.current;
    let path = scope.manifest_path(manifest.manifest_version).unwrap();
    current.manifest_crc32c = Some(replace(&env, &path, &manifest).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;
    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();
    assert!(matches!(
        snapshot.get(b"a").await,
        Err(SstStoreError::BeyondAppliedPrefix(_))
    ));
}

#[tokio::test]
async fn a_legacy_manifest_cannot_prune_an_unverified_table() {
    let (env, scope, head) = fixture().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let mut manifest = serde_json::to_value(published.manifest.unwrap()).unwrap();
    manifest
        .as_object_mut()
        .unwrap()
        .remove("table_refs_verified");
    manifest["levels"][0][0]
        .as_object_mut()
        .unwrap()
        .remove("content_sha256");
    manifest["levels"][0][0]["min_key"] = json!("7a");
    manifest["levels"][0][0]["max_key"] = json!("7a");
    let path = scope.manifest_path(NonZeroU64::MIN).unwrap();
    let mut current = published.current;
    current.manifest_crc32c = Some(replace(&env, &path, &manifest).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();
    assert!(matches!(
        snapshot.get(b"a").await,
        Err(SstStoreError::ReferenceMismatch(_))
    ));
}

#[tokio::test]
async fn pointer_and_visible_manifest_use_bounded_readback() {
    let (env, scope, head) = fixture().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    publish_base(&env, &store, &scope, &head).await;
    let reads = &env.primary_store().metadata_readbacks;
    let before = reads.load(Ordering::Acquire);
    let store = store.with_background_readback();
    let current = store.load_current().await.unwrap().unwrap();
    assert_eq!(reads.load(Ordering::Acquire), before + 1);
    let manifest = store.read_visible(&current).await.unwrap().unwrap();
    assert_eq!(manifest.applied_position, LogPosition(10));
    assert_eq!(reads.load(Ordering::Acquire), before + 2);
}

#[tokio::test]
async fn a_historical_digestless_manifest_loads_and_is_bound_on_republication() {
    let (env, scope, head) = fixture().await;
    let env = Arc::new(env);
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let mut legacy = published.manifest.unwrap();
    let digest = legacy.levels[0][0].content_sha256.take().unwrap();
    let mut current = published.current;
    let path = scope.manifest_path(legacy.manifest_version).unwrap();
    current.manifest_crc32c = Some(replace(&env, &path, &legacy).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    let loaded = store.load().await.unwrap().unwrap().manifest.unwrap();
    assert_eq!(loaded, legacy);
    let pinned = BaseSnapshot::load_cached(Arc::clone(&env.objects), scope, Arc::clone(&env.clock))
        .await
        .unwrap();
    assert_eq!(
        pinned.get(b"a").await.unwrap(),
        Some(record(b"a", 3, Some(b"42")))
    );
    let next = store
        .fence(&head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(11), 901, loaded.levels)
        .await
        .unwrap();
    assert_eq!(
        next.manifest.unwrap().levels[0][0].content_sha256,
        Some(digest)
    );
    let path = &legacy.levels[0][0].path;
    env.objects.delete(path).await.unwrap();
    assert!(matches!(
        pinned.get(b"a").await,
        Err(SstStoreError::Store(StoreError::NotFound(missing))) if missing == *path
    ));
}

#[tokio::test]
async fn snapshot_rejects_a_record_beyond_an_existing_manifest_prefix() {
    let (env, scope, head) = fixture().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let mut manifest = published.manifest.unwrap();
    // Simulate a manifest from a writer that verified references without checking versions.
    manifest.applied_position = LogPosition(2);
    let path = scope.manifest_path(manifest.manifest_version).unwrap();
    let mut current = published.current;
    current.applied_position = manifest.applied_position;
    current.manifest_crc32c = Some(replace(&env, &path, &manifest).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();
    assert!(matches!(
        snapshot.get(b"a").await,
        Err(SstStoreError::BeyondAppliedPrefix(path)) if path == manifest.levels[0][0].path
    ));
}

#[tokio::test]
async fn publication_rechecks_corrupt_and_missing_carried_tables() {
    let (env, scope, head) = fixture().await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &store, &scope, &head).await;
    let manifest = published.manifest.unwrap();
    assert!(manifest.table_refs_verified);
    let table_path = &manifest.levels[0][0].path;
    let object = env.objects.get(table_path, None).await.unwrap();

    let writer = store.fence(&head).await.unwrap();
    let reservation = writer.reserve().await.unwrap();
    let before = store.load().await.unwrap().unwrap();
    let next_path = scope.manifest_path(reservation.version()).unwrap();

    env.objects
        .put(
            table_path,
            Bytes::from(vec![0; object.bytes.len()]),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
    assert!(matches!(
        reservation.publish(LogPosition(11), 901, manifest.levels.clone()).await,
        Err(ManifestError::TableVerification { path, source })
            if path == *table_path && matches!(source.as_ref(), SstStoreError::ContentMismatch(_))
    ));

    env.objects.delete(table_path).await.unwrap();
    assert!(matches!(
        reservation.publish(LogPosition(11), 901, manifest.levels.clone()).await,
        Err(ManifestError::Store(StoreError::NotFound(path))) if path == *table_path
    ));
    let after = store.load().await.unwrap().unwrap();
    assert_eq!(after.current, before.current);
    assert_eq!(after.manifest, before.manifest);
    assert!(matches!(
        env.objects.head(&next_path).await,
        Err(StoreError::NotFound(_))
    ));

    env.objects
        .put(table_path, object.bytes, PutMode::Create)
        .await
        .unwrap();
    let published = reservation
        .publish(LogPosition(11), 901, manifest.levels)
        .await
        .unwrap();
    assert_eq!(published.current.applied_position, LogPosition(11));
}

#[tokio::test]
async fn load_and_fence_accept_additive_fields_and_keep_pointer_extensions() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &base, &scope, &head).await;
    let mut manifest = serde_json::to_value(published.manifest.as_ref().unwrap()).unwrap();
    manifest["future_manifest_field"] = json!(true);
    manifest["levels"][0][0]["future_table_field"] = json!("codec");
    let manifest_path = scope.manifest_path(NonZeroU64::MIN).unwrap();
    let current = serde_json::to_vec(&published.current).unwrap();
    let mut fields: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(&current).unwrap();
    let crc = replace(&env, &manifest_path, &manifest).await;
    fields.insert("manifest_crc32c".into(), to_raw_value(&crc).unwrap());
    // This number would be rounded if the older writer decoded it as a float.
    let extension = r#"{"counter":18446744073709551616001,"options":["alpha",null]}"#;
    fields.insert(
        "future_pointer_field".into(),
        RawValue::from_string(extension.into()).unwrap(),
    );
    let current_path = scope.current_path().unwrap();
    replace(&env, &current_path, &fields).await;

    assert_eq!(
        base.load().await.unwrap().unwrap().manifest,
        published.manifest
    );
    let writer = base.fence(&successor(&env).await).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    reserved
        .publish(LogPosition(12), 901, vec![])
        .await
        .unwrap();
    let object = env.primary_store().get(&current_path, None).await.unwrap();
    let fields: BTreeMap<String, &RawValue> = serde_json::from_slice(&object.bytes).unwrap();
    assert_eq!(fields["future_pointer_field"].get(), extension);
}

#[tokio::test]
async fn load_and_fence_reject_a_checksummed_manifest_with_a_foreign_table() {
    const OUTSIDE_PARTITION: &str = "SST reference source is outside the manifest partition";

    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &base, &scope, &head).await;
    let mut manifest = published.manifest.unwrap();
    let mut current = published.current;
    let foreign_scope = ManifestScope::new(scope.generation(), "unrelated").unwrap();
    manifest.levels[0][0] = reference(&foreign_scope, 1, b"a");
    let manifest_path = scope.manifest_path(manifest.manifest_version).unwrap();
    current.manifest_crc32c = Some(replace(&env, &manifest_path, &manifest).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    assert!(matches!(
        base.load().await,
        Err(ManifestError::Invalid(OUTSIDE_PARTITION))
    ));
    assert!(matches!(
        base.fence(&successor(&env).await).await,
        Err(ManifestError::Invalid(OUTSIDE_PARTITION))
    ));
}

#[tokio::test]
async fn full_legacy_pointer_survives_epoch_handoff_and_publication() {
    let (env, scope, head) = fixture_at_epoch(Epoch(9)).await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    base.fence(&head).await.unwrap();
    let mut current = base.load().await.unwrap().unwrap().current;
    current.reserved_through = 9;
    current.write_nonce = 1;
    current.updated_at_ms = 9;
    let mut pointer = serde_json::to_value(&current).unwrap();
    pointer["future_pointer_field"] = json!("");
    let extension = "a".repeat(MAX_COORD_JSON_BYTES - serde_json::to_vec(&pointer).unwrap().len());
    pointer["future_pointer_field"] = json!(extension);
    assert_eq!(
        serde_json::to_vec(&pointer).unwrap().len(),
        MAX_COORD_JSON_BYTES
    );
    let current_path = scope.current_path().unwrap();
    replace(&env, &current_path, &pointer).await;
    assert_eq!(base.load().await.unwrap().unwrap().current, current);

    let next_head = successor(&env).await;
    assert_eq!(next_head.epoch, Epoch(10));
    let writer = base.fence(&next_head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    assert_eq!(reserved.version().get(), 10);
    let published = reserved
        .publish(LogPosition(12), 901, vec![])
        .await
        .unwrap();
    assert_eq!(
        base.load().await.unwrap().unwrap().current,
        published.current
    );
    let object = env.primary_store().get(&current_path, None).await.unwrap();
    assert!(object.bytes.len() > MAX_COORD_JSON_BYTES);
    let fields: Value = serde_json::from_slice(&object.bytes).unwrap();
    assert_eq!(
        fields["future_pointer_field"],
        pointer["future_pointer_field"]
    );
}

#[tokio::test]
async fn pointer_extensions_are_subject_to_the_metadata_limit() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&env, &base, &scope, &head).await;
    let mut pointer: Value = serde_json::to_value(published.current).unwrap();
    let extension_len = MAX_COORD_JSON_BYTES
        - serde_json::to_vec(&json!({"future_pointer_field": ""}))
            .unwrap()
            .len();
    pointer["future_pointer_field"] = json!("a".repeat(extension_len));
    let current_path = scope.current_path().unwrap();
    replace(&env, &current_path, &pointer).await;
    assert!(base.load().await.unwrap().is_some());
    pointer["future_pointer_field"] = json!("a".repeat(extension_len + 1));
    replace(&env, &current_path, &pointer).await;
    assert!(matches!(
        base.load().await,
        Err(ManifestError::TooLarge(MAX_COORD_JSON_BYTES))
    ));
}

#[tokio::test]
async fn replay_requires_exact_immutable_bytes_even_when_known_fields_match() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let published = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    let mut alternate = serde_json::to_value(published.manifest.as_ref().unwrap()).unwrap();
    alternate["future_manifest_field"] = json!(true);
    let manifest_path = scope.manifest_path(reserved.version()).unwrap();
    let mut current = published.current;
    current.manifest_crc32c = Some(replace(&env, &manifest_path, &alternate).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    assert_eq!(
        base.load().await.unwrap().unwrap().manifest,
        published.manifest
    );
    assert!(matches!(
        reserved.publish(LogPosition(10), 900, vec![]).await,
        Err(ManifestError::ImmutableConflict(path)) if path == manifest_path
    ));
}

#[tokio::test]
async fn mismatched_payload_does_not_hide_an_inconsistent_current_pointer() {
    let (env, scope, head) = fixture().await;
    let current_path = scope.current_path().unwrap();
    let base = TestManifestStore::new(&env, scope).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let published = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    let mut current = published.current;
    current.applied_position = LogPosition(11);
    replace(&env, &current_path, &current).await;

    for result in [
        base.load().await.map(|_| ()),
        reserved
            .publish(LogPosition(10), 901, vec![])
            .await
            .map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(ManifestError::Invalid(
                "current pointer does not match its manifest"
            ))
        ));
    }
}

#[tokio::test]
async fn checksummed_replacement_cannot_confirm_a_second_payload() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let writer = base.fence(&head).await.unwrap();
    let reserved = writer.reserve().await.unwrap();
    let published = reserved
        .publish(LogPosition(10), 900, vec![])
        .await
        .unwrap();
    let manifest_path = scope.manifest_path(reserved.version()).unwrap();
    let mut alternate = published.manifest.unwrap();
    alternate.applied_hlc_us = 901;
    let mut current = published.current.clone();
    current.manifest_crc32c = Some(replace(&env, &manifest_path, &alternate).await);
    replace(&env, &scope.current_path().unwrap(), &current).await;

    assert_eq!(
        base.load().await.unwrap().unwrap().manifest,
        Some(alternate)
    );
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(path)) if path == manifest_path
    ));
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(11), 902, vec![])
        .await
        .unwrap();
    assert!(matches!(
        reserved.publish(LogPosition(10), 901, vec![]).await,
        Err(ManifestError::ImmutableConflict(path)) if path == manifest_path
    ));
    assert_eq!(
        reserved
            .publish(LogPosition(10), 900, vec![])
            .await
            .unwrap()
            .current,
        published.current
    );
}
