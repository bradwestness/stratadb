use crate::doc::DocumentVersion;
use crate::sst::{BaseSnapshot, SST_BLOCK_TARGET, SstBuilder, SstRecord, SstStore, SstStoreError};

use super::*;

pub(super) fn record(key: &'static [u8], position: u64, value: Option<&'static [u8]>) -> SstRecord {
    SstRecord {
        key: Bytes::from_static(key),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(position),
        },
        updated_at_micros: 100,
        value: value.map(Bytes::from_static),
        expiry: crate::doc::DocumentExpiry::default(),
    }
}

fn encode(records: &[SstRecord]) -> Bytes {
    let mut builder = SstBuilder::new();
    for record in records {
        builder.add(record).unwrap();
    }
    builder.finish().unwrap()
}

pub(super) async fn write_table(tables: &SstStore<'_, TestEnv>, records: &[SstRecord]) -> SstRef {
    let prepared = tables.prepare(encode(records)).unwrap();
    tables.upload(&prepared).await.unwrap()
}

#[tokio::test]
async fn ambiguous_create_can_retry_the_same_object_without_overwriting_it() {
    let (env, scope, _) = fixture().await;
    let tables = SstStore::new(&env, scope);
    let entry = record(b"key", 7, Some(b"42"));
    let prepared = tables
        .prepare(encode(std::slice::from_ref(&entry)))
        .unwrap();
    env.objects.lose_table_reply.store(true, Ordering::Release);
    env.objects
        .fail_table_readback
        .store(true, Ordering::Release);
    assert!(matches!(
        tables.upload(&prepared).await,
        Err(SstStoreError::Ambiguous(path)) if &path == prepared.path()
    ));

    let reference = tables.upload(&prepared).await.unwrap();
    assert_eq!(&reference.path, prepared.path());
    assert_eq!(reference.key_count, NonZeroU64::MIN);
    assert_eq!(reference.min_key, entry.key);
    assert_eq!(reference.max_key, entry.key);
    assert_eq!(
        tables.open(&reference).await.unwrap().get(b"key").unwrap(),
        Some(entry)
    );

    let object = env.objects.get(prepared.path(), None).await.unwrap();
    let changed = Bytes::from_static(b"conflicting object");
    env.objects
        .put(
            prepared.path(),
            changed.clone(),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();
    assert!(matches!(
        tables.upload(&prepared).await,
        Err(SstStoreError::ImmutableConflict(path)) if &path == prepared.path()
    ));
    assert_eq!(
        env.objects.get(prepared.path(), None).await.unwrap().bytes,
        changed
    );
}

#[tokio::test]
async fn object_load_checks_scope_size_content_and_reference_bounds() {
    let (env, scope, _) = fixture().await;
    let tables = SstStore::new(&env, scope);
    let reference = write_table(&tables, &[record(b"key", 7, Some(b"42"))]).await;

    let foreign = SstStore::new(
        &env,
        ManifestScope::new(NonZeroU64::MIN, "neighbor").unwrap(),
    );
    assert!(matches!(
        foreign.open(&reference).await,
        Err(SstStoreError::Metadata(_))
    ));
    let mut wrong_size = reference.clone();
    wrong_size.size_bytes -= 1;
    assert!(matches!(
        tables.open(&wrong_size).await,
        Err(SstStoreError::ReferenceMismatch(_))
    ));
    let mut wrong_bounds = reference.clone();
    wrong_bounds.min_key = Bytes::from_static(b"other");
    wrong_bounds.max_key = wrong_bounds.min_key.clone();
    assert!(matches!(
        tables.open(&wrong_bounds).await,
        Err(SstStoreError::ReferenceMismatch(_))
    ));

    let replacement = encode(&[record(b"key", 7, Some(b"43"))]);
    assert_eq!(replacement.len() as u64, reference.size_bytes);
    let object = env.objects.head(&reference.path).await.unwrap();
    env.objects
        .put(&reference.path, replacement, PutMode::Update(object.token))
        .await
        .unwrap();
    assert!(matches!(
        tables.open(&reference).await,
        Err(SstStoreError::ContentMismatch(_))
    ));
}

#[tokio::test]
async fn digestless_publication_pins_content_and_replays_without_the_table() {
    let (env, scope, head) = fixture().await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope.clone());
    let original = record(b"k", 3, Some(b"42"));
    let mut table = write_table(&tables, std::slice::from_ref(&original)).await;
    let digest = table.content_sha256.take().unwrap();
    let levels = vec![vec![table.clone()]];
    let writer = metadata.fence(&head).await.unwrap();
    let reservation = writer.reserve().await.unwrap();
    env.objects
        .lose_manifest_reply
        .store(true, Ordering::Release);
    env.objects
        .lose_current_reply
        .store(true, Ordering::Release);
    let published = reservation
        .publish(LogPosition(10), 900, levels.clone())
        .await
        .unwrap();
    let loaded = metadata.load().await.unwrap().unwrap();
    assert_eq!(loaded.manifest, published.manifest);
    assert_eq!(
        loaded.manifest.unwrap().levels[0][0]
            .content_sha256
            .as_deref(),
        Some(digest.as_str())
    );
    let pinned = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(pinned.get(b"k").await.unwrap(), Some(original));

    let replacement = encode(&[record(b"k", 3, Some(b"43"))]);
    assert_eq!(replacement.len() as u64, table.size_bytes);
    let object = env.objects.head(&table.path).await.unwrap();
    env.objects
        .put(&table.path, replacement, PutMode::Update(object.token))
        .await
        .unwrap();
    assert!(matches!(
        pinned.get(b"k").await,
        Err(SstStoreError::ContentMismatch(path)) if path == table.path
    ));

    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(11), 901, vec![])
        .await
        .unwrap();
    env.objects.delete(&table.path).await.unwrap();
    env.objects.fail_current_read.store(true, Ordering::Release);
    let replay = reservation
        .publish(LogPosition(10), 900, levels)
        .await
        .unwrap();
    assert_eq!(replay.current, published.current);
    assert_eq!(replay.manifest, published.manifest);
}

#[tokio::test]
async fn carried_paths_keep_the_previous_manifest_digest() {
    let (env, scope, head) = fixture().await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope);
    let original = write_table(&tables, &[record(b"k", 3, Some(b"42"))]).await;
    let writer = metadata.fence(&head).await.unwrap();
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 900, vec![vec![original.clone()]])
        .await
        .unwrap();
    let next = writer.reserve().await.unwrap();
    let before = metadata.load().await.unwrap().unwrap();
    let replacement = record(b"k", 3, Some(b"43"));
    let alternate = write_table(&tables, std::slice::from_ref(&replacement)).await;
    assert_eq!(alternate.size_bytes, original.size_bytes);
    let object = env.objects.head(&original.path).await.unwrap();
    env.objects
        .put(
            &original.path,
            encode(&[replacement]),
            PutMode::Update(object.token),
        )
        .await
        .unwrap();

    for digest in [None, alternate.content_sha256] {
        let mut carried = original.clone();
        carried.content_sha256 = digest;
        assert!(matches!(
            next.publish(LogPosition(11), 901, vec![vec![], vec![carried]]).await,
            Err(ManifestError::TableVerification { path, source })
                if path == original.path
                    && matches!(source.as_ref(), SstStoreError::ContentMismatch(path) if *path == original.path)
        ));
    }
    let after = metadata.load().await.unwrap().unwrap();
    assert_eq!(after.current, before.current);
    assert_eq!(after.manifest, before.manifest);
}

#[tokio::test]
async fn snapshot_pins_one_fold_and_honors_tombstones_and_sorted_levels() {
    let (env, scope, head) = fixture().await;
    let store = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope.clone());
    let empty = BaseSnapshot::load(&env, scope.clone()).await.unwrap();
    assert_eq!(empty.applied_position(), LogPosition(0));
    assert_eq!(empty.get(b"k").await.unwrap(), None);

    let old_record = record(b"k", 3, Some(b"42"));
    let outside = write_table(&tables, &[record(b"a", 2, Some(b"8"))]).await;
    let sorted = vec![
        outside.clone(),
        write_table(&tables, std::slice::from_ref(&old_record)).await,
        write_table(&tables, &[record(b"z", 4, Some(b"17"))]).await,
    ];
    let writer = store.fence(&head).await.unwrap();
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 1000, vec![vec![], sorted.clone()])
        .await
        .unwrap();
    let earlier = BaseSnapshot::load(&env, scope.clone()).await.unwrap();

    let deleted = record(b"k", 11, None);
    let tombstone = write_table(&tables, std::slice::from_ref(&deleted)).await;
    let gap = write_table(&tables, &[record(b"j", 12, None), record(b"m", 13, None)]).await;
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(20), 2000, vec![vec![gap, tombstone], sorted])
        .await
        .unwrap();
    let latest = BaseSnapshot::load(&env, scope).await.unwrap();
    // A lookup outside this table's bounds needs no object read.
    env.objects.delete(&outside.path).await.unwrap();

    assert_eq!(earlier.applied_position(), LogPosition(10));
    assert_eq!(earlier.get(b"k").await.unwrap(), Some(old_record));
    assert_eq!(latest.applied_position(), LogPosition(20));
    assert_eq!(latest.get(b"k").await.unwrap(), Some(deleted));
    assert_eq!(
        latest.get(b"z").await.unwrap(),
        Some(record(b"z", 4, Some(b"17")))
    );
    assert_eq!(latest.get(b"t").await.unwrap(), None);
}

#[tokio::test]
async fn snapshot_selects_the_newest_version_across_higher_levels() {
    let (env, scope, head) = fixture().await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope.clone());
    let deleted = record(b"k", 11, None);
    let live = record(b"z", 13, Some(b"42"));
    let level_one = write_table(&tables, &[record(b"k", 3, Some(b"17")), live.clone()]).await;
    let level_two = write_table(&tables, &[deleted.clone(), record(b"z", 8, None)]).await;
    metadata
        .fence(&head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(
            LogPosition(20),
            1000,
            vec![vec![], vec![level_one], vec![level_two]],
        )
        .await
        .unwrap();
    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();

    assert_eq!(snapshot.get(b"k").await.unwrap(), Some(deleted));
    assert_eq!(snapshot.get(b"z").await.unwrap(), Some(live));
}

#[tokio::test]
async fn publication_rejects_bounds_that_hide_a_newer_tombstone() {
    let (env, scope, head) = fixture().await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope.clone());
    let live = record(b"k", 3, Some(b"42"));
    let deleted = record(b"k", 11, None);
    let level_one = write_table(&tables, std::slice::from_ref(&live)).await;
    let level_two = write_table(&tables, &[deleted.clone(), record(b"z", 12, None)]).await;
    let writer = metadata.fence(&head).await.unwrap();
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 1000, vec![vec![], vec![level_one.clone()]])
        .await
        .unwrap();
    let reserved = writer.reserve().await.unwrap();
    let before = metadata.load().await.unwrap().unwrap();
    let narrowed = SstRef {
        min_key: Bytes::from_static(b"m"),
        ..level_two.clone()
    };
    let rejected = reserved
        .publish(
            LogPosition(20),
            2000,
            vec![vec![], vec![level_one.clone()], vec![narrowed]],
        )
        .await;
    assert!(matches!(
        rejected,
        Err(ManifestError::TableVerification { path, source })
            if path == level_two.path
                && matches!(source.as_ref(), SstStoreError::ReferenceMismatch(path) if *path == level_two.path)
    ));
    let after = metadata.load().await.unwrap().unwrap();
    assert_eq!(after.current, before.current);
    assert_eq!(after.manifest, before.manifest);
    let path = scope.manifest_path(reserved.version()).unwrap();
    assert!(matches!(
        env.objects.head(&path).await,
        Err(StoreError::NotFound(_))
    ));
    let snapshot = BaseSnapshot::load(&env, scope.clone()).await.unwrap();
    assert_eq!(snapshot.get(b"k").await.unwrap(), Some(live));

    reserved
        .publish(
            LogPosition(20),
            2000,
            vec![vec![], vec![level_one], vec![level_two]],
        )
        .await
        .unwrap();
    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(snapshot.get(b"k").await.unwrap(), Some(deleted));
}

#[tokio::test]
async fn publication_rejects_records_beyond_either_applied_prefix_bound() {
    let (env, scope, head) = fixture_at_epoch(Epoch(2)).await;
    let metadata = ManifestStore::new(&env, scope.clone()).unwrap();
    let tables = SstStore::new(&env, scope.clone());
    let live = record(b"k", 3, Some(b"42"));
    let visible = write_table(&tables, std::slice::from_ref(&live)).await;
    let writer = metadata.fence(&head).await.unwrap();
    writer
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(10), 1000, vec![vec![visible.clone()]])
        .await
        .unwrap();
    let reservation = writer.reserve().await.unwrap();
    let before = metadata.load().await.unwrap().unwrap();
    let mut at_limit = record(b"a", 20, None);
    at_limit.version.epoch = head.epoch;
    at_limit.value = Some(Bytes::from(vec![b'x'; SST_BLOCK_TARGET]));

    // Each tombstone violates just one bound and is in a later block.
    for (epoch, position) in [(Epoch(1), 21), (Epoch(3), 19)] {
        let mut deleted = record(b"k", position, None);
        deleted.version.epoch = epoch;
        let future = write_table(&tables, &[at_limit.clone(), deleted]).await;
        assert!(matches!(
            reservation
                .publish(LogPosition(20), 2000, vec![vec![visible.clone(), future.clone()]])
                .await,
            Err(ManifestError::TableVerification { path, source })
                if path == future.path
                    && matches!(source.as_ref(), SstStoreError::BeyondAppliedPrefix(path) if *path == future.path)
        ));
    }

    let after = metadata.load().await.unwrap().unwrap();
    assert_eq!(after.current, before.current);
    assert_eq!(after.manifest, before.manifest);
    let path = scope.manifest_path(reservation.version()).unwrap();
    assert!(matches!(
        env.objects.head(&path).await,
        Err(StoreError::NotFound(_))
    ));
    let snapshot = BaseSnapshot::load(&env, scope).await.unwrap();
    assert_eq!(snapshot.applied_position(), LogPosition(10));
    assert_eq!(snapshot.get(b"k").await.unwrap(), Some(live));

    let valid = write_table(&tables, &[at_limit]).await;
    reservation
        .publish(LogPosition(20), 2000, vec![vec![visible, valid]])
        .await
        .unwrap();
}
