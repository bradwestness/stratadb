use std::num::NonZeroUsize;

use strata_substrate::{StoreError, VersionToken};
use tokio::sync::Mutex as AsyncMutex;

use crate::archive::{
    ArchivePartition, ArchiveProgress, CatalogBuilder, CheckpointRecovery, SealedPlanError,
    SegmentFence, SegmentUploader, TakeoverPreparationError, UploaderConfig, load_catalog,
};
use crate::coord::liveness::liveness_path;
use crate::coord::{A5ArchiveMode, LivenessRenewer, head_path};
use crate::doc::JournalUploadQueue;
use crate::repl::{
    MAX_ENTRIES_PER_RPC, takeover_and_activate_protected_staged, verify_archived_trim_prefix,
};

use super::*;

// Two checkpoint scans and two legacy overlap scans leave room for precisely
// two stream slots in each replay pass.
const HISTORICAL_SLOTS_AT_LIMIT: u64 = (MAX_PLANNED_RESTORE_SLOTS - 4) / 4;

#[tokio::test]
async fn oversized_successor_cut_is_rejected_and_protected_takeover_uses_the_prior_cut() {
    let mut first = initial_head();
    first.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
    let mut current = next_owner(&first, "node-c", 4);
    current.owner_history.get_mut(&2).unwrap().last_position = Some(LogPosition(5));
    let entries = vec![
        barrier(1, 1),
        write(2, b"a"),
        write(3, b"b"),
        barrier(4, 2),
        LogEntry {
            epoch: Epoch(2),
            ..write(5, b"expiration")
        },
    ];
    let store = MemoryObjectStore::default();
    create_head(&store, &current).await.unwrap();
    let fixture = Fixture::with_cut(store, current, entries, 2).await;
    fixture.install().await;

    // Both cuts are discoverable within the slot limit. The successor needs
    // more than a quarter of it, leaving too few reads for two protected passes.
    let class = first.retention_class;
    let windows: Vec<_> = [(class, 1, &fixture.entries[..3])]
        .into_iter()
        .chain((2..=MAX_PLANNED_RESTORE_SLOTS / 4).map(|slot| (class, slot, &fixture.entries[..1])))
        .collect();
    fixture.publish_windows(&first, 60_000, &windows).await;
    fixture.publish(&fixture.entries[3..]).await;
    put_upload_in_epoch(&fixture, first.epoch, &fixture.entries[..3]).await;
    put_upload(&fixture, &fixture.entries[3..]).await;
    seal(&fixture, &fixture.store, 2).await;

    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let through = point(&fixture.entries[3]);
    let witness = point(&fixture.entries[4]);
    let first_cut = verify_first_trim(&fixture, &snapshot, through, witness).await;
    let successor = verify_archived_trim_prefix(
        &fixture.log,
        &fixture.local,
        &snapshot,
        Some(&fixture.cut),
        crate::repl::ArchiveTrimRange::new(through, witness),
        BTreeMap::new(),
    )
    .await;
    for result in [first_cut, successor.map(|proof| proof.digest)] {
        assert_trim_budget_exceeded(&result);
    }

    let env = activation_env(fixture);
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = take_over_protected(&env).await.unwrap()
    else {
        panic!("expected protected takeover from the prior cut");
    };
    assert!(owner.head().activated);
    assert_eq!(barrier_pos, LogPosition(6));
    assert_eq!(
        env.fixture().local.replay_base().await,
        env.fixture().cut.point
    );
}

#[tokio::test]
async fn trim_reserves_sealed_stream_reads_in_addition_to_checkpoint_rereads() {
    for slots in [1, 2] {
        let (fixture, _) = long_checkpoint_prefix(slots, false).await;
        seal(&fixture, &fixture.store, slots + 1).await;
        let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
            .await
            .unwrap();
        let witness = point(fixture.entries.last().unwrap());
        let result = verify_first_trim(&fixture, &snapshot, fixture.cut.point, witness).await;
        if slots == 1 {
            assert_eq!(result.unwrap(), fixture.cut.digest);
        } else {
            assert_trim_budget_exceeded(&result);
        }
    }
}

async fn verify_first_trim(
    fixture: &Fixture,
    snapshot: &TakeoverSnapshot<'_, MemoryObjectStore>,
    through: LogPoint,
    witness: LogPoint,
) -> Result<[u8; 32], FencedRestoreError> {
    let log = MemoryLogDevice::default();
    log.append(None, &fixture.entries).await.unwrap();
    let local = ReplicaState::open(PARTITION, &log).await.unwrap();
    local.advance_commit_index(witness.position).await;
    verify_archived_trim_prefix(
        &log,
        &local,
        snapshot,
        None,
        crate::repl::ArchiveTrimRange::new(through, witness),
        BTreeMap::new(),
    )
    .await
    .map(|proof| proof.digest)
}

fn assert_trim_budget_exceeded(result: &Result<[u8; 32], FencedRestoreError>) {
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::TrimPreparation(TakeoverPreparationError::Plan(
                SealedPlanError::SlotLimit { required, limit: MAX_PLANNED_RESTORE_SLOTS }
            ))) if *required > MAX_PLANNED_RESTORE_SLOTS
        ),
        "{result:?}"
    );
}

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
    assert_eq!(barrier_pos, LogPosition(HISTORICAL_SLOTS_AT_LIMIT + 2));
}

#[tokio::test]
async fn a_late_segment_at_the_observed_gap_does_not_retire_the_uploader() {
    let fixture = long_checkpoint_prefix(1, false).await.0;
    let env = activation_env(fixture);
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    *env.store.late_segment.lock().unwrap() = Some((2, fixture.entries.last().unwrap().clone()));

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

pub(super) async fn long_checkpoint_prefix(
    current_slots: u64,
    shared: bool,
) -> (Fixture, PartitionHead) {
    let mut first = initial_head();
    let barrier_at = HISTORICAL_SLOTS_AT_LIMIT + 1;
    first.owner_history.get_mut(&1).unwrap().last_position =
        Some(LogPosition(HISTORICAL_SLOTS_AT_LIMIT));
    let mut current = next_owner(&first, "node-c", barrier_at);
    current.owner_history.get_mut(&2).unwrap().last_position = Some(LogPosition(barrier_at));
    if shared {
        current.owner_history.get_mut(&2).unwrap().a5_archive_mode = A5ArchiveMode::Staged;
        current = current.next_enable_shared_a5(40).unwrap();
    }
    let entries = std::iter::once(barrier(1, 1))
        .chain((2..barrier_at).map(|position| write(position, b"archived")))
        .chain([barrier(barrier_at, 2)])
        .collect();
    let fixture = Fixture::with_history(current, entries).await;
    let (last, prefix) = fixture.entries.split_last().unwrap();
    let windows: Vec<_> = (1..)
        .zip(prefix)
        .map(|(sequence, entry)| (first.retention_class, sequence, std::slice::from_ref(entry)))
        .collect();
    fixture.publish_windows(&first, 60_000, &windows).await;
    for entries in prefix.chunks(MAX_ENTRIES_PER_RPC) {
        put_upload_in_epoch(&fixture, first.epoch, entries).await;
    }
    let current = &fixture.head;
    for sequence in 1..=current_slots {
        fixture
            .persist_slot(
                current,
                current.retention_class,
                sequence,
                std::slice::from_ref(last),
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
    let original = load_head(env.primary_store(), PARTITION).await.unwrap();
    let result = take_over_shared(&env).await;
    assert_budget_rejected(result, &env, original, 3).await;
}

#[tokio::test]
async fn shared_reclaimed_takeover_checks_the_gap_budget_before_retirement() {
    let fixture = long_checkpoint_prefix(2, true).await.0;
    let env = Arc::new(activation_env(fixture));
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    let head_token = fixture
        .store
        .head(&head_path(PARTITION).unwrap())
        .await
        .unwrap()
        .token;

    assert!(matches!(
        take_over_shared(&env).await,
        Err(ProtectedTakeoverError::Preparation(TakeoverPreparationError::Plan(
            SealedPlanError::SlotLimit { required, limit: MAX_PLANNED_RESTORE_SLOTS }
        ))) if required > MAX_PLANNED_RESTORE_SLOTS
    ));
    let head = fixture
        .store
        .head(&head_path(PARTITION).unwrap())
        .await
        .unwrap();
    assert_eq!(head.token, head_token);
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
    assert!(matches!(
        fixture
            .store
            .head(&liveness_path(&fixture.head.owner).unwrap())
            .await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 3)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn shared_reclaimed_takeover_rebudgets_when_an_in_flight_segment_fills_the_gap() {
    let fixture = long_checkpoint_prefix(1, true).await.0;
    let env = Arc::new(activation_env(fixture));
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    let head = &fixture.head;
    LivenessRenewer::new(
        &head.owner,
        "local",
        "http://127.0.0.1:9000",
        head.owner_node_epoch + 1,
    )
    .unwrap()
    .renew(env.as_ref())
    .await
    .unwrap();
    let liveness = liveness_path(&head.owner).unwrap();
    let boot_token = fixture.store.head(&liveness).await.unwrap().token;
    *env.store.segment_at_fence_create.lock().unwrap() =
        Some((2, fixture.entries.last().unwrap().clone()));

    assert!(matches!(
        take_over_shared(&env).await,
        Err(ProtectedTakeoverError::RetryFence { sequence: 2, .. })
    ));
    assert!(matches!(
        take_over_shared(&env).await,
        Err(ProtectedTakeoverError::Preparation(TakeoverPreparationError::Plan(
            SealedPlanError::SlotLimit { required, limit: MAX_PLANNED_RESTORE_SLOTS }
        ))) if required > MAX_PLANNED_RESTORE_SLOTS
    ));
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
    assert_eq!(
        fixture.store.head(&liveness).await.unwrap().token,
        boot_token
    );
    assert!(fixture.store.head(&slot_path(fixture, 2)).await.is_ok());
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 3)).await,
        Err(StoreError::NotFound(_))
    ));
}

pub(super) async fn take_over_shared(
    env: &Arc<ActivationEnv>,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    assert!(snapshot.head().requires_protected_a5_recovery());
    let partition = ArchivePartition::parse(PARTITION).unwrap();
    let (handle, _uploader) = SegmentUploader::new_for_partition(
        Arc::clone(env),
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
    Box::pin(takeover_and_activate_protected_staged(
        env.as_ref(),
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
    .await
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
    assert_eq!(barrier_pos, LogPosition(HISTORICAL_SLOTS_AT_LIMIT + 2));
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
