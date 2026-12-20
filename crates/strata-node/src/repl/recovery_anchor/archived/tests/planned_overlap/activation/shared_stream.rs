use crate::archive::{
    ArchiveProgress, ArchiveTakeoverPreparation, ArchiveTakeoverStep, CatalogBuilder,
    SealedPlanError, SegmentFence, TakeoverPreparationError, publish_catalog,
};
use crate::coord::liveness::liveness_path;
use crate::coord::{A5ArchiveMode, LivenessRenewer};
use crate::repl::{MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES};
use strata_substrate::StoreError;

use super::super::super::trim::large_batch_payload;
use super::preparation::take_over_shared;
use super::*;

#[tokio::test]
async fn shared_reclaimed_takeover_checks_suffix_bytes_before_retirement() {
    let env = Arc::new(activation_env(shared_owner_with_large_suffix().await));
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    let liveness = liveness_path(&fixture.head.owner).unwrap();

    let outcome = take_over_shared(&env).await;
    assert!(matches!(
        fixture.store.head(&liveness).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 11)).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
    assert!(matches!(
        outcome,
        Err(ProtectedTakeoverError::Preparation(
            TakeoverPreparationError::ReplayBudget(_)
        ))
    ));
}

async fn shared_owner_with_large_suffix() -> Fixture {
    let mut first = initial_head();
    first.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let mut current = next_owner(&first, "node-c", 3);
    let activation = current.owner_history.get_mut(&2).unwrap();
    activation.last_position = Some(LogPosition(3));
    activation.a5_archive_mode = A5ArchiveMode::Staged;
    current = current.next_enable_shared_a5(40).unwrap();
    let fixture = Fixture::with_history(
        current,
        vec![barrier(1, 1), write(2, b"cut"), barrier(3, 2)],
    )
    .await;
    fixture.publish_for(&first, &fixture.entries[..2]).await;
    put_upload_in_epoch(&fixture, first.epoch, &fixture.entries[..2]).await;
    fixture.publish(&fixture.entries[2..]).await;

    // Nine valid batches exceed the byte limit while consuming only nine slots.
    let head = &fixture.head;
    let payload = large_batch_payload();
    for sequence in 2..=10 {
        let entry = LogEntry {
            position: LogPosition(sequence + 2),
            epoch: head.epoch,
            payload: payload.clone(),
        };
        fixture
            .persist_slot(head, head.retention_class, sequence, &[entry])
            .await;
    }
    fixture.install().await;
    fixture
}

#[tokio::test]
async fn older_activation_can_share_the_gap_of_the_retired_current_uploader() {
    let mut first = initial_head();
    first.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
    let mut head = next_owner(&first, &first.owner, 4);
    head.owner_node_epoch = first.owner_node_epoch;
    let active = head.owner_history.get_mut(&2).unwrap();
    active.node_epoch = first.owner_node_epoch;
    active.last_position = Some(LogPosition(4));
    active.a5_archive_mode = A5ArchiveMode::Staged;
    head = head.next_enable_shared_a5(40).unwrap();
    let store = MemoryObjectStore::default();
    create_head(&store, &head).await.unwrap();
    let fixture = Fixture::with_cut(
        store,
        head,
        vec![
            barrier(1, 1),
            write(2, b"cut"),
            write(3, b"retained"),
            barrier(4, 2),
        ],
        1,
    )
    .await;
    let head = &fixture.head;
    let class = head.retention_class;
    let mut catalog =
        CatalogBuilder::new(head.generation, &head.owner, head.owner_node_epoch, 60_000).unwrap();
    for (owner, slot, entries) in [
        (&first, 1, &fixture.entries[..3]),
        (head, 2, &fixture.entries[3..]),
    ] {
        catalog
            .record(&fixture.persist_slot(owner, class, slot, entries).await)
            .unwrap();
    }
    let draft = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    publish_catalog(&fixture.store, head.generation, &draft)
        .await
        .unwrap();
    let env = activation_env(fixture);
    let fixture = env.fixture();
    let head = &fixture.head;
    LivenessRenewer::new(
        &head.owner,
        "local",
        "http://127.0.0.1:9000",
        head.owner_node_epoch + 1,
    )
    .unwrap()
    .renew(&env)
    .await
    .unwrap();
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let path = segment_path(
        head.generation,
        class,
        &head.owner,
        head.owner_node_epoch,
        3,
    )
    .unwrap();
    let mut constrained = ArchiveTakeoverPreparation::with_reserved_reads(
        &snapshot,
        fixture.cut.point,
        BTreeMap::new(),
        0,
        MAX_PLANNED_RESTORE_SLOTS - 5 * PLANNED_RESTORE_PASSES,
    )
    .unwrap();
    constrained.reserve_reclaimed_overlap(fixture.cut.point.position, 1);
    assert!(matches!(
        finish_preparation(&env, &mut constrained).await,
        Err(TakeoverPreparationError::Plan(
            SealedPlanError::SlotLimit { .. }
        ))
    ));
    assert!(matches!(
        fixture.store.head(&path).await,
        Err(StoreError::NotFound(_))
    ));

    let mut preparation =
        ArchiveTakeoverPreparation::new(&snapshot, fixture.cut.point, BTreeMap::new(), 0).unwrap();
    preparation.reserve_reclaimed_overlap(fixture.cut.point.position, 1);
    finish_preparation(&env, &mut preparation).await.unwrap();
    assert_eq!(preparation.plan().await.unwrap().sources().len(), 2);
    let slot = fixture.store.get(&path, None).await.unwrap();
    assert_eq!(SegmentFence::decode(&slot.bytes).unwrap().sequence, 3);
}

async fn finish_preparation<'a>(
    env: &'a ActivationEnv,
    preparation: &mut ArchiveTakeoverPreparation<'a, ActivationStore>,
) -> Result<(), TakeoverPreparationError> {
    let (mut tracker, mut guard) = (LivenessTracker::default(), StormGuard::default());
    loop {
        match preparation
            .next(&mut tracker, &mut guard, env.clock(), |_, _| {
                FenceRetention::Protected(env.primary_store())
            })
            .await?
        {
            ArchiveTakeoverStep::Continue => {}
            ArchiveTakeoverStep::Complete => return Ok(()),
            step @ ArchiveTakeoverStep::Fence { .. } => {
                panic!("expected a seal for the retired current uploader, got {step:?}");
            }
        }
    }
}
