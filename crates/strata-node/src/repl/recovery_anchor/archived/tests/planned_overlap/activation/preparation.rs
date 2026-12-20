use std::num::NonZeroUsize;

use strata_substrate::{StoreError, VersionToken};
use tokio::sync::Mutex as AsyncMutex;

use crate::archive::{
    ArchivePartition, ArchiveProgress, CatalogBuilder, CheckpointRecovery, SealedPlanError,
    SegmentFence, SegmentUploader, TakeoverPreparationError, UploaderConfig, load_catalog,
};
use crate::coord::{A5ArchiveMode, liveness::liveness_path};
use crate::doc::JournalUploadQueue;
use crate::repl::takeover_and_activate_protected_staged;

use super::*;

// Two checkpoint scans and two legacy overlap scans leave room for precisely
// two stream slots in each replay pass.
const HISTORICAL_SLOTS_AT_LIMIT: u64 = (MAX_PLANNED_RESTORE_SLOTS - 4) / 4;

#[tokio::test]
async fn protected_takeover_reserves_checkpoint_and_legacy_rereads_before_retirement() {
    let fixture = long_checkpoint_prefix(2, false).await.0;
    seal(&fixture, &fixture.store, 3).await;
    let env = activation_env(fixture);
    let original = load_head(env.primary_store(), PARTITION).await.unwrap();
    let result = take_over_protected(&env).await;

    assert_budget_rejected(result, &env, original, 3).await;
}

#[tokio::test]
async fn protected_takeover_activates_at_the_checkpoint_and_legacy_read_limit() {
    let fixture = long_checkpoint_prefix(1, false).await.0;
    seal(&fixture, &fixture.store, 2).await;
    let env = activation_env(fixture);
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = take_over_protected(&env).await.unwrap()
    else {
        panic!("expected protected takeover and activation");
    };
    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(4));
}

#[tokio::test]
async fn a_late_segment_at_the_observed_gap_does_not_retire_the_uploader() {
    let fixture = long_checkpoint_prefix(1, false).await.0;
    let env = activation_env(fixture);
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    *env.store.late_segment.lock().unwrap() = Some((2, fixture.entries[2].clone()));

    let result = take_over_protected(&env).await;

    assert!(matches!(
        result,
        Err(ProtectedTakeoverError::RetryFence { sequence: 2, .. })
    ));
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
    assert!(fixture.store.head(&slot_path(fixture, 2)).await.is_ok());
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 3)).await,
        Err(StoreError::NotFound(_))
    ));
    let liveness = liveness_path(&fixture.head.owner).unwrap();
    assert!(matches!(
        fixture.store.head(&liveness).await,
        Err(StoreError::NotFound(_))
    ));
}

async fn long_checkpoint_prefix(current_slots: u64, shared: bool) -> (Fixture, PartitionHead) {
    let mut first = initial_head();
    first.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let mut current = next_owner(&first, "node-c", 3);
    current.owner_history.get_mut(&2).unwrap().last_position = Some(LogPosition(3));
    if shared {
        current.owner_history.get_mut(&2).unwrap().a5_archive_mode = A5ArchiveMode::Staged;
        current = current.next_enable_shared_a5(40).unwrap();
    }
    let fixture = Fixture::with_history(
        current,
        vec![barrier(1, 1), write(2, b"archived"), barrier(3, 2)],
    )
    .await;
    let windows: Vec<_> = (1..HISTORICAL_SLOTS_AT_LIMIT)
        .map(|sequence| (first.retention_class, sequence, &fixture.entries[..1]))
        .chain([(
            first.retention_class,
            HISTORICAL_SLOTS_AT_LIMIT,
            &fixture.entries[1..2],
        )])
        .collect();
    fixture.publish_windows(&first, 60_000, &windows).await;
    put_upload_in_epoch(&fixture, first.epoch, &fixture.entries[..2]).await;
    let current = &fixture.head;
    for sequence in 1..=current_slots {
        fixture
            .persist_slot(
                current,
                current.retention_class,
                sequence,
                &fixture.entries[2..],
            )
            .await;
    }
    fixture.install().await;
    (fixture, first)
}

#[tokio::test]
async fn protected_takeover_reserves_both_passes_of_reclaimed_stream_rewinds() {
    const CUT: u64 = 256;
    const COPIES: u64 = 124;
    let fixture = repeated_overlaps(CUT, COPIES).await;
    put_upload(&fixture, &fixture.entries[..usize::try_from(CUT).unwrap()]).await;
    seal(&fixture, &fixture.store, CUT + COPIES + 2).await;
    let env = activation_env(fixture);
    let original = load_head(env.primary_store(), PARTITION).await.unwrap();

    let result = take_over_protected(&env).await;

    assert_budget_rejected(result, &env, original, CUT + COPIES + 2).await;
}

#[tokio::test]
async fn shared_cutover_still_reserves_historical_legacy_overlap() {
    let fixture = long_checkpoint_prefix(2, true).await.0;
    seal(&fixture, &fixture.store, 3).await;
    let env = Arc::new(activation_env(fixture));
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    assert!(snapshot.head().requires_protected_a5_recovery());
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, _uploader) = SegmentUploader::new_for_partition(
        Arc::clone(&env),
        UploaderConfig {
            generation: snapshot.head().generation,
            retention_class: snapshot.head().retention_class,
            node_id: "node-b".into(),
            node_epoch: 10,
            flush_tick: Duration::from_millis(25),
            max_in_flight: 1,
        },
        partition.clone(),
    )
    .unwrap();
    let (queue, _receipts) = JournalUploadQueue::new(
        handle,
        partition,
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let result = Box::pin(takeover_and_activate_protected_staged(
        &*env,
        "node-b",
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        ProtectedArchiveTakeover {
            snapshot: &snapshot,
            local_replica: Arc::clone(&env.fixture().local),
            historical_classes: BTreeMap::new(),
            base_stagger: Duration::ZERO,
        },
        |_, _| FenceRetention::Protected(env.primary_store()),
        Arc::new(AsyncMutex::new(queue)),
    ))
    .await;

    let original = (snapshot.head().clone(), snapshot.token().clone());
    assert_budget_rejected(result, &env, original, 3).await;
}

#[tokio::test]
async fn late_catalog_cannot_expand_protected_takeover_at_the_read_limit() {
    let (fixture, first) = long_checkpoint_prefix(1, false).await;
    seal(&fixture, &fixture.store, 2).await;
    let copy = fixture
        .persist_slot(&first, RetentionClass::Hot, 1, &fixture.entries[..1])
        .await;
    let mut catalog =
        CatalogBuilder::new(first.generation, &first.owner, first.owner_node_epoch, 0).unwrap();
    catalog.record(&copy).unwrap();
    let draft = catalog
        .finish(&ArchiveProgress::new(first.generation))
        .unwrap();
    let env = activation_env(fixture);
    *env.store.late_catalog.lock().unwrap() = Some(draft);

    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = take_over_protected(&env).await.unwrap()
    else {
        panic!("expected protected takeover and activation");
    };

    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(4));
    assert!(
        load_catalog(
            env.primary_store(),
            first.generation,
            &first.owner,
            first.owner_node_epoch,
            0
        )
        .await
        .unwrap()
        .is_some()
    );
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let mut fresh = CheckpointRecovery::open(&snapshot).await.unwrap();
    let mut remaining = HISTORICAL_SLOTS_AT_LIMIT + 1;
    while fresh
        .next_entry(Some(&mut remaining))
        .await
        .unwrap()
        .unwrap()
        .position
        < env.fixture().cut.point.position
    {}
    assert_eq!(
        remaining, 0,
        "fresh discovery reads the extra cataloged slot"
    );
}

async fn assert_budget_rejected(
    result: Result<FailoverOutcome, ProtectedTakeoverError>,
    env: &ActivationEnv,
    original: (PartitionHead, VersionToken),
    terminal: u64,
) {
    assert!(
        matches!(
            result,
            Err(ProtectedTakeoverError::Preparation(TakeoverPreparationError::Plan(
                SealedPlanError::SlotLimit { required, limit: MAX_PLANNED_RESTORE_SLOTS }
            ))) if required > MAX_PLANNED_RESTORE_SLOTS
        ),
        "{:?}",
        result.err()
    );
    let fixture = env.fixture();
    assert_eq!(
        load_head(env.primary_store(), PARTITION).await.unwrap(),
        original
    );
    let current = &fixture.head;
    let liveness = liveness_path(&current.owner).unwrap();
    assert!(matches!(
        fixture.store.get(&liveness, None).await,
        Err(StoreError::NotFound(_))
    ));
    let fence = segment_path(
        current.generation,
        current.retention_class,
        &current.owner,
        current.owner_node_epoch,
        terminal,
    )
    .unwrap();
    let fence = fixture.store.get(&fence, None).await.unwrap();
    assert_eq!(
        SegmentFence::decode(&fence.bytes).unwrap().sequence,
        terminal
    );
}
