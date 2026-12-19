use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};

use crate::coord::error::MAX_COORD_JSON_BYTES;
use crate::repl::crc32c;

use super::*;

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

async fn publish_base(
    base: &TestManifestStore<'_>,
    scope: &ManifestScope,
    head: &PartitionHead,
) -> ManifestSnapshot {
    base.fence(head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 900, vec![vec![reference(scope, 1, b"a")]])
        .await
        .unwrap()
}

#[tokio::test]
async fn load_and_fence_accept_additive_fields_and_keep_pointer_extensions() {
    let (env, scope, head) = fixture().await;
    let base = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = publish_base(&base, &scope, &head).await;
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
    let published = publish_base(&base, &scope, &head).await;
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
    let published = publish_base(&base, &scope, &head).await;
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
