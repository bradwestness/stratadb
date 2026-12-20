use std::collections::BTreeMap;

use strata_substrate::{Epoch, ReplicaMeta, StoreError};

use crate::archive::{ArchiveReadError, CheckpointRetentionPolicy};
use crate::coord::A5ArchiveMode;
use crate::repl::recovery_anchor::verify_startup_protected_cut;
use crate::repl::shared_a5::verify_cutover_anchor;

use super::unreadable::{CatalogRead, ReadAction};
use super::*;

mod failed_slots;

#[tokio::test]
async fn startup_checkpoint_probes_unindexed_prefix_before_scanning_catalog_tail() {
    let (first, fixture) = staged_handoff(3, 4, 10).await;
    let class = first.retention_class;
    fixture
        .persist_slot(&first, class, 1, &fixture.entries[..2])
        .await;
    let windows: Vec<_> = fixture.entries[2..]
        .chunks(1)
        .enumerate()
        .map(|(index, entries)| (class, index as u64 + 1, entries))
        .collect();
    let catalog = fixture
        .publish_windows(&fixture.head, 60_000, &windows)
        .await;
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    let barrier = Some(point(&fixture.entries[2]));
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 4)
        .await
        .unwrap();
    let (plan, _) = checkpoint_read_plan(&snapshot, fixture.cut.clone(), &mut 4)
        .await
        .unwrap();
    let planned = snapshot.with_checkpoint_plan(std::sync::Arc::new(plan));
    scan_through_cut(&planned, &fixture.cut, None, Some(&mut 4))
        .await
        .unwrap();
    assert!(matches!(
        scan_through_cut(&snapshot, &fixture.cut, None, Some(&mut 4)).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    fixture.store.delete(&catalog).await.unwrap();
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 3)
        .await
        .unwrap();
}

#[tokio::test]
async fn startup_checkpoint_skips_unreadable_historical_tail_before_unindexed_cut() {
    // The successor recovered position 3 before its barrier, but the old
    // staged uploader was only acknowledged through position 2.
    let (first, fixture) = staged_handoff(4, 4, 5).await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    let class = first.retention_class;
    let tail = fixture
        .persist_slot(&first, class, 2, &fixture.entries[2..3])
        .await
        .path;
    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[2..4])
        .await;
    let store = unreadable_slot(&fixture, tail);
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let barrier = Some(point(&fixture.entries[3]));
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 2)
        .await
        .unwrap();
}

#[tokio::test]
async fn startup_checkpoint_uses_cataloged_recovered_copy_after_a_failed_probe() {
    let (first, fixture) = staged_handoff(3, 3, 4).await;
    let class = first.retention_class;
    let slot = fixture
        .persist_slot(&first, class, 1, &fixture.entries[..2])
        .await;
    fixture
        .publish_windows(
            &fixture.head,
            60_000,
            &[
                (class, 1, &fixture.entries[2..3]),
                (class, 2, &fixture.entries[..2]),
            ],
        )
        .await;
    let store = unreadable_slot(&fixture, slot.path);
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(point(&fixture.entries[2])),
        &mut 4,
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn startup_checkpoint_uses_uncataloged_copy_after_an_unreadable_historical_slot() {
    verify_uncataloged_copy_after_failed_slot(false).await;
}

#[tokio::test]
async fn startup_checkpoint_uses_uncataloged_copy_after_an_unreadable_cataloged_slot() {
    verify_uncataloged_copy_after_failed_slot(true).await;
}

async fn verify_uncataloged_copy_after_failed_slot(cataloged: bool) {
    let (first, fixture) = staged_handoff(3, 3, 4).await;
    let class = first.retention_class;
    let historical_slot = if cataloged {
        fixture.publish_for(&first, &fixture.entries[..2]).await;
        crate::archive::segment_path(
            first.generation,
            class,
            &first.owner,
            first.owner_node_epoch,
            1,
        )
        .unwrap()
    } else {
        fixture
            .persist_slot(&first, class, 1, &fixture.entries[..2])
            .await
            .path
    };
    let store = unreadable_slot(&fixture, historical_slot.clone());
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let barrier = Some(point(&fixture.entries[2]));

    assert!(matches!(
        scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 2).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::Store(StoreError::Unreadable { path, .. }))
        ))) if path == historical_slot
    ));

    fixture
        .persist_slot(&fixture.head, class, 1, &fixture.entries[..2])
        .await;
    fixture
        .persist_slot(&fixture.head, class, 2, &fixture.entries[2..3])
        .await;
    assert!(matches!(
        scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut 2).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    let mut remaining = 3;
    scan_startup_cut(&snapshot, &fixture.cut, barrier, &mut remaining)
        .await
        .unwrap();
    assert_eq!(remaining, 0);

    if cataloged {
        let mut remaining = 3;
        assert!(matches!(
            scan_through_cut(&snapshot, &fixture.cut, None, Some(&mut remaining)).await,
            Err(FencedRestoreError::Replay(FencedReplayError::Replay(
                ReplayError::Archive(ArchiveReadError::Store(StoreError::Unreadable { path, .. }))
            ))) if path == historical_slot
        ));
        assert_eq!(remaining, 2);

        let (plan, _) = checkpoint_read_plan(&snapshot, fixture.cut.clone(), &mut 3)
            .await
            .unwrap();
        let planned = snapshot.with_checkpoint_plan(std::sync::Arc::new(plan));
        scan_through_cut(&planned, &fixture.cut, None, Some(&mut 2))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn startup_checkpoint_can_use_another_protected_class_of_the_same_uploader() {
    let (first, fixture) = staged_handoff(3, 3, 4).await;
    let historical = fixture
        .persist_slot(&first, RetentionClass::Standard, 1, &fixture.entries[..2])
        .await;
    fixture
        .persist_slot(&first, RetentionClass::Hot, 1, &fixture.entries[..2])
        .await;
    fixture
        .persist_slot(
            &fixture.head,
            RetentionClass::Standard,
            1,
            &fixture.entries[2..3],
        )
        .await;
    let store = unreadable_slot(&fixture, historical.path);
    let retention = CheckpointRetentionPolicy::new(
        [RetentionClass::Standard, RetentionClass::Hot].into(),
        BTreeMap::new(),
    );
    let snapshot = TakeoverSnapshot::load(&store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let mut remaining = 3;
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
async fn startup_checkpoint_uses_unindexed_later_activation_of_the_same_uploader() {
    let mut first = initial_head();
    mark_staged(&mut first, 1);
    let mut second = next_owner(&first, "node-b", 2);
    mark_staged(&mut second, 2);
    let mut third = return_to_uploader(&first, &second, 3);
    mark_staged(&mut third, 4);
    let fixture = Fixture::with_history(
        third,
        vec![
            barrier(1, 1),
            barrier(2, 2),
            barrier(3, 3),
            LogEntry {
                epoch: Epoch(3),
                ..write(4, b"retained")
            },
        ],
    )
    .await
    .with_staged_frames();
    let class = first.retention_class;
    fixture.publish_for(&first, &fixture.entries[..1]).await;
    fixture.publish_for(&second, &fixture.entries[1..2]).await;
    fixture
        .persist_slot(&fixture.head, class, 2, &fixture.entries[2..3])
        .await;
    let retention = CheckpointRetentionPolicy::new([class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    scan_startup_cut(
        &snapshot,
        &fixture.cut,
        Some(point(&fixture.entries[2])),
        &mut 3,
    )
    .await
    .unwrap();
}

fn unreadable_slot(fixture: &Fixture, path: strata_substrate::ObjectPath) -> CatalogRead<'_> {
    CatalogRead {
        store: &fixture.store,
        action: ReadAction::Fail(StoreError::Unreadable {
            path: path.clone(),
            reason: "unreadable historical slot".into(),
        }),
        path,
    }
}

fn mark_staged(head: &mut PartitionHead, acknowledged: u64) {
    let activation = head.owner_history.get_mut(&head.epoch.0).unwrap();
    activation.last_position = Some(LogPosition(acknowledged));
    activation.a5_archive_mode = A5ArchiveMode::Staged;
}

async fn staged_handoff(barrier_position: u64, cut: u64, tip: u64) -> (PartitionHead, Fixture) {
    let mut first = initial_head();
    mark_staged(&mut first, 2);
    let mut second = next_owner(&first, "node-b", barrier_position);
    mark_staged(&mut second, tip);
    let mut entries = vec![barrier(1, 1)];
    entries.extend((2..barrier_position).map(|pos| write(pos, b"prefix")));
    entries.push(barrier(barrier_position, 2));
    entries.extend((barrier_position + 1..=tip).map(|pos| LogEntry {
        epoch: Epoch(2),
        ..write(pos, b"successor")
    }));
    let store = MemoryObjectStore::default();
    create_head(&store, &second).await.unwrap();
    let cut_index = usize::try_from(cut - 1).unwrap();
    (
        first,
        Fixture::with_cut(store, second, entries, cut_index)
            .await
            .with_staged_frames(),
    )
}

#[tokio::test]
async fn startup_checkpoint_shares_the_slot_budget_with_the_physical_fallback() {
    let fixture = Fixture::new().await;
    fixture.publish(&fixture.entries[..1]).await;
    fixture
        .persist_slot(
            &fixture.head,
            RetentionClass::Standard,
            2,
            &fixture.entries[1..3],
        )
        .await;
    let retention =
        CheckpointRetentionPolicy::new([RetentionClass::Standard].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    assert!(matches!(
        scan_startup_cut(&snapshot, &fixture.cut, None, &mut 1).await,
        Err(FencedRestoreError::Replay(FencedReplayError::Replay(
            ReplayError::Archive(ArchiveReadError::SlotReadLimit)
        )))
    ));
    let mut remaining = 2;
    scan_startup_cut(&snapshot, &fixture.cut, None, &mut remaining)
        .await
        .unwrap();
    assert_eq!(remaining, 0);

    let mut wrong_cut = fixture.cut.clone();
    wrong_cut.digest[0] ^= 1;
    assert!(matches!(
        scan_startup_cut(&snapshot, &wrong_cut, None, &mut 2).await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));
}

#[tokio::test]
async fn cutover_checkpoint_obeys_explicit_historical_classes() {
    let first = initial_head();
    let second = next_owner(&first, "node-b", 3);
    let entries = vec![
        barrier(1, 1),
        write(2, b"historical"),
        barrier(3, 2),
        LogEntry {
            epoch: second.epoch,
            ..write(4, b"retained")
        },
    ];
    let fixture = Fixture::with_history(second, entries).await;
    fixture
        .persist_slot(&first, RetentionClass::Standard, 1, &fixture.entries[..2])
        .await;
    fixture
        .publish_for(&fixture.head, &fixture.entries[2..3])
        .await;
    fixture.install().await;

    // Standard is protected, but the first uploader explicitly requires Hot.
    let retention = CheckpointRetentionPolicy::new(
        [RetentionClass::Standard, RetentionClass::Hot].into(),
        [(first.epoch, [RetentionClass::Hot].into())].into(),
    );
    assert!(matches!(
        verify_checkpoint(&fixture, &retention).await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));
    fixture
        .persist_slot(&first, RetentionClass::Hot, 1, &fixture.entries[..2])
        .await;
    verify_checkpoint(&fixture, &retention).await.unwrap();
}

async fn verify_checkpoint(
    fixture: &Fixture,
    retention: &CheckpointRetentionPolicy,
) -> Result<(), FencedRestoreError> {
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(retention));
    verify_startup_protected_cut(&fixture.log, &fixture.local, &snapshot, &fixture.cut, None).await
}

#[tokio::test]
async fn reclaimed_cutover_checkpoint_retries_contention_and_rejects_an_advanced_promise() {
    let fixture = Fixture::new().await;
    fixture.install().await;
    let lookup = || {
        fixture
            .local
            .reclaimed_cutover_checkpoint(&fixture.log, &fixture.head)
    };
    {
        let _busy = fixture.log.write_guard.lock().await;
        assert!(matches!(
            lookup().await,
            Err(ReplError::ReplayAnchorUnavailable)
        ));
    }
    assert_eq!(
        lookup().await.unwrap(),
        Some((fixture.log.live_anchor(), fixture.cut.clone()))
    );

    let successor = Epoch(fixture.head.epoch.0 + 1);
    fixture
        .log
        .save_meta(&ReplicaMeta {
            promised_epoch: successor,
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        lookup().await,
        Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor
    ));
}

#[tokio::test]
async fn cutover_anchor_guard_reports_a_promise_advanced_after_the_initial_check() {
    let epoch = Epoch(1);
    let log = CutLog::new(LogPoint::default(), epoch, &[]).await;
    let expected = log.live_anchor();
    let local = ReplicaState::open(PARTITION, &log).await.unwrap();
    assert_eq!(local.sync_promised_epoch(&log).await.unwrap(), epoch);
    // Model a recovery probe completing while the CAS callback verifies the boot.
    let successor = Epoch(2);
    log.save_meta(&ReplicaMeta {
        promised_epoch: successor,
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        verify_cutover_anchor(&log, epoch, &expected).await,
        Err(ReplError::Fenced { promised_epoch }) if promised_epoch == successor
    ));
}

#[tokio::test]
async fn cutover_anchor_guard_distinguishes_contention_from_attachment_replacement() {
    let epoch = Epoch(1);
    let log = CutLog::new(LogPoint::default(), epoch, &[]).await;
    let expected = log.live_anchor();
    {
        let _busy = log.write_guard.lock().await;
        assert!(matches!(
            verify_cutover_anchor(&log, epoch, &expected).await,
            Err(ReplError::ReplayAnchorUnavailable)
        ));
    }
    verify_cutover_anchor(&log, epoch, &expected).await.unwrap();
    log.reset(expected.base.point).await.unwrap();
    assert!(matches!(
        verify_cutover_anchor(&log, epoch, &expected).await,
        Err(ReplError::ReplayAnchorChanged)
    ));
}
