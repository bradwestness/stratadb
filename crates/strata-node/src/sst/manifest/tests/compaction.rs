use crate::repl::crc32c;
use crate::sst::{BaseSnapshot, SstStore, SstStoreError};

use super::table_lifecycle::{record, write_table};
use super::*;

async fn visible(
    store: &TestManifestStore<'_>,
    head: &PartitionHead,
    levels: Vec<Vec<SstRef>>,
) -> ManifestSnapshot {
    store
        .fence(head)
        .await
        .unwrap()
        .reserve()
        .await
        .unwrap()
        .publish(LogPosition(12), 100, levels)
        .await
        .unwrap()
}

async fn replace_metadata(env: &TestEnv, path: &ObjectPath, value: &impl serde::Serialize) -> u32 {
    let bytes = Bytes::from(serde_json::to_vec(value).unwrap());
    let checksum = crc32c(&bytes);
    let token = env.primary_store().head(path).await.unwrap().token;
    env.primary_store()
        .put(path, bytes, PutMode::Update(token))
        .await
        .unwrap();
    checksum
}

#[tokio::test]
async fn compaction_merges_the_oldest_table_and_preserves_the_visible_key_versions() {
    let (env, scope, head) = fixture().await;
    let tables = SstStore::new(&env, scope.clone());
    let newest = write_table(&tables, &[record(b"c", 8, None)]).await;
    let oldest = write_table(
        &tables,
        &[
            record(b"b", 7, None),
            record(b"c", 8, Some(b"8")),
            record(b"d", 3, Some(b"3")),
            record(b"e", 6, Some(b"6")),
        ],
    )
    .await;
    let earlier = write_table(&tables, &[record(b"a", 1, Some(b"1"))]).await;
    let overlap = write_table(
        &tables,
        &[
            record(b"b", 2, Some(b"2")),
            record(b"c", 4, Some(b"4")),
            record(b"d", 9, Some(b"9")),
            record(b"e", 6, Some(b"60")),
        ],
    )
    .await;
    let later = write_table(&tables, &[record(b"f", 5, Some(b"5"))]).await;
    let deeper = write_table(&tables, &[record(b"b", 1, Some(b"12"))]).await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = visible(
        &store,
        &head,
        vec![
            vec![newest.clone(), oldest.clone()],
            vec![earlier.clone(), overlap.clone(), later.clone()],
            vec![deeper.clone()],
        ],
    )
    .await;
    let before = BaseSnapshot::load(&env, scope.clone()).await.unwrap();
    let manifest = published.manifest.unwrap();
    let compacted = tables
        .prepare_level_zero_compaction()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(compacted.source_version(), manifest.manifest_version);
    assert_eq!(compacted.levels()[0], [newest]);
    assert_eq!(compacted.levels()[1][0], earlier);
    assert_eq!(compacted.levels()[1][2], later);
    assert_eq!(compacted.levels()[2], [deeper]);
    assert_eq!(compacted.tables().len(), 1);
    let replacement = &compacted.tables()[0];
    assert!(matches!(
        env.primary_store().head(replacement.path()).await,
        Err(StoreError::NotFound(_))
    ));
    tables.upload(replacement).await.unwrap();
    visible(&store, &head, compacted.levels().to_vec()).await;

    let after = BaseSnapshot::load(&env, scope).await.unwrap();
    for key in [b"a", b"b", b"c", b"d", b"e", b"f"] {
        assert_eq!(
            after.get(key).await.unwrap(),
            before.get(key).await.unwrap()
        );
    }
    assert_eq!(after.get(b"b").await.unwrap().unwrap().value, None);
    assert_eq!(after.get(b"c").await.unwrap().unwrap().value, None);
    assert_eq!(after.get(b"d").await.unwrap().unwrap().value.unwrap(), "9");
    assert_eq!(after.get(b"e").await.unwrap().unwrap().value.unwrap(), "6");
    for prior in [oldest, overlap] {
        assert!(env.primary_store().head(&prior.path).await.is_ok());
    }
}

#[tokio::test]
async fn a_disjoint_table_moves_to_level_one_without_rewriting_it() {
    let (env, scope, head) = fixture().await;
    let tables = SstStore::new(&env, scope.clone());
    let old = write_table(&tables, &[record(b"b", 1, None)]).await;
    let a = write_table(&tables, &[record(b"a", 2, Some(b"2"))]).await;
    let c = write_table(&tables, &[record(b"c", 3, Some(b"3"))]).await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    visible(
        &store,
        &head,
        vec![vec![old.clone()], vec![a.clone(), c.clone()]],
    )
    .await;
    let compacted = tables
        .prepare_level_zero_compaction()
        .await
        .unwrap()
        .unwrap();
    assert!(compacted.tables().is_empty());
    assert_eq!(compacted.levels()[0], Vec::<SstRef>::new());
    assert_eq!(compacted.levels()[1], [a, old, c]);
}

#[tokio::test]
async fn compaction_rejects_reordered_or_incomplete_source_bytes() {
    let (env, scope, head) = fixture().await;
    let tables = SstStore::new(&env, scope.clone());
    let tombstone = write_table(&tables, &[record(b"k", 4, None)]).await;
    let value = write_table(&tables, &[record(b"k", 4, Some(b"4"))]).await;
    let disjoint = write_table(&tables, &[record(b"z", 2, Some(b"2"))]).await;
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = visible(
        &store,
        &head,
        vec![
            vec![tombstone.clone(), value.clone()],
            vec![disjoint.clone()],
        ],
    )
    .await;
    let manifest = published.manifest.unwrap();
    let plan = tables
        .prepare_level_zero_compaction()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(plan.source_version(), manifest.manifest_version);
    assert_eq!(plan.levels(), &[vec![tombstone], vec![value, disjoint]]);

    let path = scope.manifest_path(manifest.manifest_version).unwrap();
    let mut reordered = manifest.clone();
    reordered.levels[0].swap(0, 1);
    let mut incomplete = manifest;
    incomplete.levels[1].clear();
    for modified in [reordered, incomplete] {
        replace_metadata(&env, &path, &modified).await;
        assert!(matches!(
            tables.prepare_level_zero_compaction().await,
            Err(SstStoreError::Metadata(ManifestError::Checksum(found))) if found == path
        ));
    }
}

#[tokio::test]
async fn compaction_leaves_a_range_above_its_input_budget_unprepared() {
    let (env, scope, head) = fixture().await;
    let tables = SstStore::new(&env, scope.clone());
    let oldest = write_table(&tables, &[record(b"a", 1, None), record(b"z", 2, None)]).await;
    let mut level_one = Vec::new();
    for key in [
        b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j", b"k", b"l", b"m", b"n", b"o", b"p",
        b"q",
    ] {
        level_one.push(write_table(&tables, &[record(key, 1, Some(b"1"))]).await);
    }
    let store = TestManifestStore::new(&env, scope.clone()).unwrap();
    let published = visible(&store, &head, vec![vec![oldest], level_one]).await;
    assert!(
        tables
            .prepare_level_zero_compaction()
            .await
            .unwrap()
            .is_none()
    );

    // Model a validated manifest with large objects. Budget rejection happens before table reads.
    let mut manifest = published.manifest.unwrap();
    manifest.levels[1].truncate(2);
    for table in manifest.levels.iter_mut().flatten() {
        table.size_bytes = crate::sst::MAX_SST_BYTES as u64;
    }
    let path = scope.manifest_path(manifest.manifest_version).unwrap();
    let mut current = published.current;
    current.manifest_crc32c = Some(replace_metadata(&env, &path, &manifest).await);
    replace_metadata(&env, &scope.current_path().unwrap(), &current).await;
    assert!(
        tables
            .prepare_level_zero_compaction()
            .await
            .unwrap()
            .is_none()
    );
}
