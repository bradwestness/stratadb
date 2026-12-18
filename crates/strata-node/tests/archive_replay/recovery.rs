use strata_node::archive::{
    ArchiveCandidate, ArchiveRecovery, RecoveryError, RecoveryStep, publish_catalog,
};
use strata_node::coord::head_path;

use super::*;

const SECOND: (&str, u64) = ("node-b", 10);
const CURRENT: (&str, u64) = ("node-c", 11);

fn recovery_head() -> PartitionHead {
    let mut head = initial_head();
    for (epoch, (node, incarnation), position) in [(2, SECOND, 3), (3, CURRENT, 5)] {
        let mut history = OwnerHistoryEntry::with_node_epoch(Epoch(epoch), node, incarnation);
        history.first_position = Some(LogPosition(position));
        head.owner_history.insert(epoch, history);
    }
    head.owner = CURRENT.0.into();
    head.replicas = BTreeSet::from([head.owner.clone()]);
    head.owner_node_epoch = CURRENT.1;
    head.epoch = Epoch(3);
    head
}

async fn catalog_slot(
    store: &MemoryObjectStore,
    (node, incarnation): (&str, u64),
    sequence: u64,
    upload_epoch: u64,
    frames: &[Bytes],
) {
    let header = SegmentHeader {
        sequence,
        node_epoch: incarnation,
        created_at_ms: 60_000,
    };
    let mut segment = SegmentBuilder::new(header).unwrap();
    for frame in frames {
        segment.push(Epoch(upload_epoch), frame).unwrap();
    }
    let path = segment_path(GENERATION, CLASS, node, incarnation, sequence).unwrap();
    let receipt = UploadedSegment {
        header,
        retention_class: CLASS,
        runs: segment.index().to_vec(),
        path,
    };
    store
        .put(&receipt.path, segment.finish(), PutMode::Create)
        .await
        .unwrap();
    let mut catalog = CatalogBuilder::new(GENERATION, node, incarnation, 60_000).unwrap();
    catalog.record(&receipt).unwrap();
    let draft = catalog.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    publish_catalog(store, GENERATION, &draft).await.unwrap();
}

async fn next_boundary(recovery: &mut ArchiveRecovery<'_, MemoryObjectStore>) -> RecoveryStep {
    for _ in 0..24 {
        let step = recovery.next().await.unwrap();
        if !matches!(step, RecoveryStep::Continue) {
            return step;
        }
    }
    panic!("archive cursor did not reach a boundary");
}

async fn next_entry(recovery: &mut ArchiveRecovery<'_, MemoryObjectStore>) -> ArchiveCandidate {
    let RecoveryStep::Candidate(candidate) = next_boundary(recovery).await else {
        panic!("expected a candidate archive entry");
    };
    candidate
}

#[tokio::test]
async fn stitching_uses_only_the_last_accepted_entry_as_anchor() {
    let store = MemoryObjectStore::default();
    let head = recovery_head();
    create_head(&store, &head).await.unwrap();
    catalog_slot(
        &store,
        (NODE, NODE_EPOCH),
        1,
        1,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    )
    .await;
    catalog_slot(
        &store,
        SECOND,
        1,
        2,
        &[
            write_frame(2, 1, 1),
            barrier_frame(3, 2, 1),
            write_frame(4, 2, 2),
        ],
    )
    .await;
    let mut recovery = ArchiveRecovery::open(&store, &head, LogPoint::default())
        .await
        .unwrap();
    let first = next_entry(&mut recovery).await;
    assert_eq!(first.entry.position, LogPosition(1));
    assert_eq!(next_entry(&mut recovery).await.entry, first.entry);
    assert_eq!(recovery.accepted_point(), LogPoint::default());
    recovery.accept();

    let rejected = next_entry(&mut recovery).await;
    assert_eq!(rejected.incarnation.node_id, NODE);
    assert_eq!(rejected.entry.position, LogPosition(2));
    recovery.skip_incarnation();
    assert_eq!(recovery.accepted_point(), point(1));
    for position in 2..=4 {
        let candidate = next_entry(&mut recovery).await;
        assert_eq!(candidate.entry.position, LogPosition(position));
        assert_eq!(candidate.incarnation.node_id, SECOND.0);
        assert_eq!(candidate.sequence.get(), 1);
        recovery.accept();
    }
    assert!(matches!(
        next_boundary(&mut recovery).await,
        RecoveryStep::Complete
    ));
    assert_eq!(recovery.accepted_point().position, LogPosition(4));
}

#[tokio::test]
async fn missing_earlier_slot_stays_at_the_same_verified_point_on_retry() {
    let store = MemoryObjectStore::default();
    let head = recovery_head();
    create_head(&store, &head).await.unwrap();
    catalog_slot(&store, (NODE, NODE_EPOCH), 2, 1, &[write_frame(2, 1, 1)]).await;
    let mut recovery = ArchiveRecovery::open(&store, &head, LogPoint::default())
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            next_boundary(&mut recovery).await,
            RecoveryStep::Gap { sequence: 1 }
        ));
        assert_eq!(recovery.accepted_point(), LogPoint::default());
    }
    let (receipt, bytes) = segment(1, &[(Epoch(1), barrier_frame(1, 1, 0))]);
    store
        .put(&receipt.path, bytes, PutMode::Create)
        .await
        .unwrap();
    for position in 1..=2 {
        let candidate = next_entry(&mut recovery).await;
        assert_eq!(candidate.entry.position, LogPosition(position));
        recovery.accept();
    }
}

#[tokio::test]
async fn retries_opening_the_same_catalog_after_a_head_read_failure() {
    let store = MemoryObjectStore::default();
    let head = recovery_head();
    create_head(&store, &head).await.unwrap();
    catalog_slot(&store, (NODE, NODE_EPOCH), 1, 1, &[barrier_frame(1, 1, 0)]).await;
    let mut recovery = ArchiveRecovery::open(&store, &head, LogPoint::default())
        .await
        .unwrap();
    let head_path = head_path(PARTITION).unwrap();
    store.delete(&head_path).await.unwrap();
    assert!(matches!(
        recovery.next().await,
        Err(RecoveryError::Replay(_))
    ));
    assert_eq!(recovery.accepted_point(), LogPoint::default());
    create_head(&store, &head).await.unwrap();
    assert_eq!(
        next_entry(&mut recovery).await.entry.position,
        LogPosition(1)
    );
}

#[tokio::test]
async fn reports_generation_change_when_opening_a_discovered_catalog() {
    let store = MemoryObjectStore::default();
    let head = recovery_head();
    create_head(&store, &head).await.unwrap();
    catalog_slot(&store, (NODE, NODE_EPOCH), 1, 1, &[barrier_frame(1, 1, 0)]).await;
    let mut recovery = ArchiveRecovery::open(&store, &head, LogPoint::default())
        .await
        .unwrap();

    // Let discovery finish while the authoritative head is unavailable.
    store.delete(&head_path(PARTITION).unwrap()).await.unwrap();
    assert!(matches!(
        recovery.next().await,
        Err(RecoveryError::Replay(_))
    ));

    let next_head = PartitionHead {
        generation: head.generation + 1,
        ..head.clone()
    };
    create_head(&store, &next_head).await.unwrap();
    let error = recovery.next().await.unwrap_err();
    assert!(
        matches!(error, RecoveryError::GenerationChanged),
        "expected a generation change, got {error:?}"
    );
    assert_eq!(recovery.accepted_point(), LogPoint::default());
}
