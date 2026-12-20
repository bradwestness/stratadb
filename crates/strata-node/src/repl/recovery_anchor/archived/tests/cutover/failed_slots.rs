use super::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[tokio::test]
async fn startup_checkpoint_does_not_retry_a_missing_slot_for_each_later_catalog() {
    let (first, fixture) = staged_handoff(3, 3, 4).await;
    let class = first.retention_class;
    fixture
        .publish_windows(&first, 60_000, &[(class, 1, &fixture.entries[..1])])
        .await;
    fixture
        .publish_windows(&first, 120_000, &[(class, 2, &fixture.entries[1..2])])
        .await;
    let missing = crate::archive::segment_path(
        first.generation,
        class,
        &first.owner,
        first.owner_node_epoch,
        1,
    )
    .unwrap();
    fixture.store.delete(&missing).await.unwrap();
    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[..3])
        .await;
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let mut remaining = 2;
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(point(&fixture.entries[2])),
        &mut remaining,
    )
    .await
    .unwrap();
    assert_eq!(remaining, 0);

    let mut remaining = 2;
    assert!(matches!(
        scan_through_cut(&snapshot, &fixture.cut, None, Some(&mut remaining)).await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn blocked_catalog_yields_to_a_queued_uploader_after_a_slot_failure() {
    let (fixture, failed) = blocked_catalog().await;
    let store = unreadable_slot(&fixture, failed);
    verify_cut_in_four_reads(
        &fixture,
        &store,
        [RetentionClass::Standard, RetentionClass::Hot],
    )
    .await;
}

#[tokio::test]
async fn blocked_catalog_yields_to_a_queued_uploader_after_a_missing_slot() {
    let (fixture, missing) = blocked_catalog().await;
    fixture.store.delete(&missing).await.unwrap();
    verify_cut_in_four_reads(
        &fixture,
        &fixture.store,
        [RetentionClass::Standard, RetentionClass::Hot],
    )
    .await;
}

async fn blocked_catalog() -> (Fixture, strata_substrate::ObjectPath) {
    let mut first = initial_head();
    mark_staged(&mut first, 1);
    let mut second = next_owner(&first, "node-b", 2);
    mark_staged(&mut second, 2);
    let mut third = return_to_uploader(&first, &second, 3);
    mark_staged(&mut third, 5);
    let entries = vec![
        barrier(1, 1),
        barrier(2, 2),
        barrier(3, 3),
        LogEntry {
            epoch: Epoch(3),
            ..write(4, b"tail")
        },
        LogEntry {
            epoch: Epoch(3),
            ..write(5, b"tail")
        },
    ];
    let store = MemoryObjectStore::default();
    create_head(&store, &third).await.unwrap();
    let fixture = Fixture::with_cut(store, third, entries, 2)
        .await
        .with_staged_frames();
    let standard = RetentionClass::Standard;
    let hot = RetentionClass::Hot;
    fixture.publish_for(&first, &fixture.entries[..1]).await;
    fixture.publish_for(&second, &fixture.entries[..2]).await;
    fixture
        .publish_windows(
            &fixture.head,
            120_000,
            &[
                (hot, 1, &fixture.entries[2..3]),
                (hot, 2, &fixture.entries[3..4]),
                (hot, 3, &fixture.entries[4..5]),
            ],
        )
        .await;
    let failed = crate::archive::segment_path(
        first.generation,
        standard,
        &first.owner,
        first.owner_node_epoch,
        1,
    )
    .unwrap();
    (fixture, failed)
}

#[tokio::test]
async fn startup_checkpoint_resumes_a_bookmark_when_its_prefix_supplier_completes() {
    let mut first = initial_head();
    mark_staged(&mut first, 1);
    let mut second = next_owner(&first, "node-b", 2);
    mark_staged(&mut second, 3);
    let mut third = return_to_uploader(&first, &second, 4);
    mark_staged(&mut third, 4);
    let mut fourth = next_owner(&third, "node-d", 5);
    mark_staged(&mut fourth, 5);
    let fixture = Fixture::with_history(
        fourth,
        vec![
            barrier(1, 1),
            barrier(2, 2),
            LogEntry {
                epoch: Epoch(2),
                ..write(3, b"prefix")
            },
            barrier(4, 3),
            barrier(5, 4),
        ],
    )
    .await
    .with_staged_frames();
    let class = RetentionClass::Standard;
    // The first uploader bookmarks position 4 and then finds slot 2 missing.
    fixture
        .persist_slot(&third, class, 1, &fixture.entries[3..4])
        .await;
    // The second uploader reaches its history bound while unblocking position 4.
    fixture
        .persist_slot(&second, class, 1, &fixture.entries[..3])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[4..])
        .await;
    verify_cut_in_four_reads(&fixture, &fixture.store, [class]).await;
}

async fn verify_cut_in_four_reads<const N: usize>(
    fixture: &Fixture,
    store: &impl ObjectStore,
    classes: [RetentionClass; N],
) {
    let retention = CheckpointRetentionPolicy::new(classes.into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    let barrier = Some(fixture.cut.point);
    assert!(matches!(
        scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 3).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    let mut remaining = 4;
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut remaining)
        .await
        .unwrap();
    assert_eq!(remaining, 0);

    let (plan, _) = checkpoint_read_plan(&snapshot, fixture.cut.clone(), &mut 4)
        .await
        .unwrap();
    assert_eq!(plan.slot_reads(), 2);
    let planned = snapshot.with_checkpoint_plan(Arc::new(plan));
    scan_through_cut(&planned, &fixture.cut, None, Some(&mut 2))
        .await
        .unwrap();
}

#[tokio::test]
async fn verified_checkpoint_plan_skips_a_failed_bookmark_that_supplied_no_entries() {
    let fixture = Fixture::new().await;
    let standard = RetentionClass::Standard;
    let hot = RetentionClass::Hot;
    let bookmark = fixture
        .persist_slot(&fixture.head, standard, 1, &fixture.entries[2..3])
        .await;
    fixture
        .persist_slot(&fixture.head, standard, 2, &fixture.entries[..2])
        .await;
    fixture
        .persist_slot(&fixture.head, hot, 1, &fixture.entries[2..3])
        .await;
    let reads = AtomicU64::new(0);
    let store = CatalogRead {
        store: &fixture.store,
        path: bookmark.path,
        action: ReadAction::FailReread(&reads),
    };
    let retention = CheckpointRetentionPolicy::new([standard, hot].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    let mut remaining = 4;
    let (plan, _) = checkpoint_read_plan(&snapshot, fixture.cut.clone(), &mut remaining)
        .await
        .unwrap();
    assert_eq!(remaining, 0);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    let planned = snapshot.with_checkpoint_plan(Arc::new(plan));
    let mut remaining = 2;
    scan_through_cut(&planned, &fixture.cut, None, Some(&mut remaining))
        .await
        .unwrap();
    assert_eq!(remaining, 0);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn failed_prefix_probe_resumes_the_ready_catalog_bookmark_before_another_class() {
    let mut first = initial_head();
    mark_staged(&mut first, 2);
    let mut second = next_owner(&first, "node-b", 3);
    mark_staged(&mut second, 4);
    let mut third = return_to_uploader(&first, &second, 5);
    mark_staged(&mut third, 5);
    let entries = vec![
        barrier(1, 1),
        write(2, b"recovered"),
        barrier(3, 2),
        LogEntry {
            epoch: Epoch(2),
            ..write(4, b"retained")
        },
        barrier(5, 3),
    ];
    let store = MemoryObjectStore::default();
    create_head(&store, &third).await.unwrap();
    let fixture = Fixture::with_cut(store, third, entries, 2)
        .await
        .with_staged_frames();
    let class = RetentionClass::Standard;
    fixture.publish_for(&second, &fixture.entries[2..3]).await;
    let mut recovered = fixture.entries[..2].to_vec();
    // This recovered mutation occupies the published epoch-2 barrier.
    recovered.push(LogEntry {
        epoch: Epoch(2),
        ..write(3, b"invalid after the recovered prefix")
    });
    fixture
        .persist_slot(&fixture.head, class, 1, &recovered)
        .await;
    let retention =
        CheckpointRetentionPolicy::new([class, RetentionClass::Hot].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    assert!(matches!(
        scan_startup_cut(&snapshot, &fixture.cut, Some(fixture.cut.point), &mut 2).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    let mut remaining = 3;
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(fixture.cut.point),
        &mut remaining,
    )
    .await
    .unwrap();
    assert_eq!(remaining, 0);

    let (plan, _) = checkpoint_read_plan(&snapshot, fixture.cut.clone(), &mut 3)
        .await
        .unwrap();
    let planned = snapshot.with_checkpoint_plan(Arc::new(plan));
    scan_through_cut(&planned, &fixture.cut, None, Some(&mut 2))
        .await
        .unwrap();
}

#[tokio::test]
async fn startup_checkpoint_revisits_barrier_bookmarked_before_a_slot_failure() {
    let (_, fixture) = staged_handoff(3, 3, 4).await;
    let standard = RetentionClass::Standard;
    let hot = RetentionClass::Hot;
    fixture
        .persist_slot(&fixture.head, standard, 1, &fixture.entries[2..3])
        .await;
    let failed = fixture
        .persist_slot(&fixture.head, standard, 2, &fixture.entries[3..4])
        .await;
    fixture
        .persist_slot(&fixture.head, hot, 1, &fixture.entries[..2])
        .await;
    let store = unreadable_slot(&fixture, failed.path);
    let retention = CheckpointRetentionPolicy::new([standard, hot].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let mut remaining = 6;
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(point(&fixture.entries[2])),
        &mut remaining,
    )
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn startup_checkpoint_resumes_a_parked_uploader_before_the_next_forward_slot() {
    let (first, fixture) = staged_handoff(4, 4, 5).await;
    let class = first.retention_class;
    fixture
        .persist_slot(&first, class, 1, &fixture.entries[1..2])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[..1])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 2, &fixture.entries[2..4])
        .await;
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let mut remaining = 5;
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(point(&fixture.entries[3])),
        &mut remaining,
    )
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn startup_checkpoint_returns_later_outage_when_no_copy_can_prove_the_cut() {
    let (first, fixture) = staged_handoff(3, 3, 4).await;
    let class = first.retention_class;
    let failed = fixture
        .persist_slot(&first, class, 1, &fixture.entries[..2])
        .await;
    let survivor = fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[..2])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 2, &fixture.entries[2..3])
        .await;
    let store = CatalogRead {
        store: &fixture.store,
        path: failed.path.clone(),
        action: ReadAction::FailSlots(
            [
                (
                    failed.path.clone(),
                    StoreError::Unreadable {
                        path: failed.path.clone(),
                        reason: "unreadable historical slot".into(),
                    },
                ),
                (survivor.path, StoreError::Unavailable("timed out".into())),
            ]
            .into(),
        ),
    };
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let barrier = Some(point(&fixture.entries[2]));
    let error = scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 2)
        .await
        .unwrap_err();
    assert!(error.is_store_outage(), "{error:?}");

    let recovered = unreadable_slot(&fixture, failed.path);
    let snapshot = TakeoverSnapshot::load(&recovered, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 3)
        .await
        .unwrap();
}
