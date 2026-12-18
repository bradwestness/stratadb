use std::collections::BTreeMap;

use strata_node::archive::{
    ReplayCatalogHint, ReplayDiscoveryError, ReplayDiscoveryStep, ReplayStreamDiscovery, RunIndex,
    SealedPlanningStep, publish_catalog,
};
use strata_node::coord::CoordError;
use strata_substrate::StoreError;

use super::*;

async fn two_activations(
    store: &MemoryObjectStore,
) -> (PartitionHead, VersionToken, PartitionHead) {
    let first = initial_head();
    let token = create_head(store, &first).await.unwrap();
    let (second, token) = claim(store, &first, &token, SECOND, SECOND_STAMP).await;
    let (second, token) = activate(store, &second, &token, 3).await;
    (second, token, first)
}

async fn checkpointed_activations(
    store: &MemoryObjectStore,
    second_stamp: u64,
) -> TakeoverSnapshot<'_, MemoryObjectStore> {
    let first = initial_head();
    let token = create_head(store, &first).await.unwrap();
    let (second, token) = claim(store, &first, &token, SECOND, second_stamp).await;
    let (second, token) = activate(store, &second, &token, 2).await;
    let (third, token) = claim(store, &second, &token, NODE, NODE_EPOCH).await;
    let (mut head, mut token) = activate(store, &third, &token, 3).await;
    // The head evicts one epoch per claim, putting epochs 1 and 2 on separate pages.
    while head.epoch.0 < MAX_OWNER_HISTORY as u64 + 2 {
        (head, token) = claim(store, &head, &token, SECOND, SECOND_STAMP).await;
    }
    assert_eq!(head.owner_history.first_key_value().unwrap().0, &3);
    TakeoverSnapshot::load(store, PARTITION).await.unwrap()
}

async fn assert_checkpoint_rejection(
    second_stamp: u64,
    anchor: LogPoint,
    expected: impl Fn(&SealedPlanError) -> bool,
) {
    let store = MemoryObjectStore::default();
    let snapshot = checkpointed_activations(&store, second_stamp).await;
    let first = [barrier_frame(1, 1, 0)];
    let last = [barrier_frame(3, 3, 2)];
    let seal = seal_shared_stream(&store, &[(Epoch(1), &first), (Epoch(3), &last)]).await;
    let mut scan = ReplayStreamDiscovery::new(&snapshot, anchor).await.unwrap();
    for _ in 0..2 {
        let result = scan.next().await;
        assert!(
            matches!(&result, Err(ReplayDiscoveryError::Plan(err)) if expected(err)),
            "unexpected discovery result: {result:?}"
        );
        assert!(scan.required_uploads().is_none());
    }
    assert!(matches!(
        scan.into_planner().step(&[&seal], &BTreeMap::new()).await,
        Err(err) if expected(&err)
    ));
}

#[tokio::test]
async fn checkpointed_unstamped_activation_blocks_retry_and_seal_binding() {
    assert_checkpoint_rejection(0, LogPoint::default(), |error| {
        matches!(error, SealedPlanError::Unstamped(Epoch(2)))
    })
    .await;
}

#[tokio::test]
async fn checkpointed_anchor_mismatch_blocks_retry_and_seal_binding() {
    let anchor = point(2);
    assert_checkpoint_rejection(
        SECOND_STAMP,
        anchor,
        |error| matches!(error, SealedPlanError::Anchor(point) if *point == anchor),
    )
    .await;
}

#[tokio::test]
async fn discovery_retries_a_failed_checkpoint_read() {
    let store = MemoryObjectStore::default();
    let snapshot = checkpointed_activations(&store, SECOND_STAMP).await;
    let path = snapshot.head().history_checkpoint.as_ref().unwrap();
    let checkpoint = store.get(path, None).await.unwrap().bytes;
    store.delete(path).await.unwrap();
    let mut scan = ReplayStreamDiscovery::new(&snapshot, LogPoint::default())
        .await
        .unwrap();
    assert!(matches!(
        scan.next().await,
        Err(ReplayDiscoveryError::Plan(SealedPlanError::Coordination(
            CoordError::Store(StoreError::NotFound(missing))
        ))) if missing == *path
    ));
    store.put(path, checkpoint, PutMode::Create).await.unwrap();
    assert_eq!(collect(&mut scan).await, []);
    assert_eq!(scan.required_uploads().unwrap().len(), 3);
}

fn receipt(
    head: &PartitionHead,
    class: RetentionClass,
    seq: u64,
    frames: &[Bytes],
) -> UploadedSegment {
    let header = SegmentHeader {
        sequence: seq,
        node_epoch: head.owner_node_epoch,
        created_at_ms: 60_000,
    };
    let mut segment = SegmentBuilder::new(header).unwrap();
    for frame in frames {
        segment.push(head.epoch, frame).unwrap();
    }
    UploadedSegment {
        header,
        retention_class: class,
        runs: segment.index().to_vec(),
        path: segment_path(GENERATION, class, &head.owner, head.owner_node_epoch, seq).unwrap(),
    }
}

async fn publish(store: &MemoryObjectStore, head: &PartitionHead, receipts: &[UploadedSegment]) {
    let mut builder =
        CatalogBuilder::new(GENERATION, &head.owner, head.owner_node_epoch, 60_000).unwrap();
    for receipt in receipts {
        builder.record(receipt).unwrap();
    }
    let draft = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    publish_catalog(store, GENERATION, &draft).await.unwrap();
}

async fn collect(
    scan: &mut ReplayStreamDiscovery<'_, MemoryObjectStore>,
) -> Vec<ReplayCatalogHint> {
    let mut hints = Vec::new();
    for _ in 0..64 {
        match scan.next().await.unwrap() {
            ReplayDiscoveryStep::Hint(hint) => hints.push(hint),
            ReplayDiscoveryStep::Continue => {}
            ReplayDiscoveryStep::Complete => return hints,
            step => panic!("unexpected catalog discovery step {step:?}"),
        }
    }
    panic!("catalog scan did not finish");
}

#[tokio::test]
async fn catalogs_identify_original_and_recovered_spans_without_proving_slot_existence() {
    let store = MemoryObjectStore::default();
    let (next, _, first) = two_activations(&store).await;
    let original = receipt(
        &first,
        CLASS,
        1,
        &[barrier_frame(1, 1, 0), write_frame(2, 1, 1)],
    );
    let mut wrong_epoch = receipt(&first, CLASS, 2, &[write_frame(2, 1, 1)]);
    wrong_epoch.runs[0].upload_epoch = Epoch(2);
    let mut other_partition = receipt(&first, CLASS, 3, &[write_frame(2, 1, 1)]);
    other_partition.runs[0].partition_id += 1;
    publish(&store, &first, &[original, wrong_epoch, other_partition]).await;
    let copy = receipt(
        &next,
        CLASS,
        1,
        &[
            write_frame(2, 1, 1),
            barrier_frame(3, 2, 1),
            write_frame(4, 2, 2),
        ],
    );
    let wrong_class = receipt(&next, RetentionClass::Hot, 1, &[barrier_frame(3, 2, 1)]);
    publish(&store, &next, &[copy, wrong_class]).await;

    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut scan = ReplayStreamDiscovery::new(&snapshot, point(1))
        .await
        .unwrap();
    let hints = collect(&mut scan).await;
    assert_eq!(hints.len(), 2);
    assert_eq!(hints[0].upload_epoch, Epoch(1));
    assert_eq!(hints[0].first, LogPosition(2));
    assert_eq!(hints[0].last, LogPosition(2));
    assert_eq!(hints[1].upload_epoch, Epoch(2));
    assert_eq!(hints[1].activation_barrier, LogPosition(3));
    assert_eq!(hints[1].first, LogPosition(2));
    assert_eq!(hints[1].last, LogPosition(4));
    assert!(matches!(
        store.head(&hints[1].path).await,
        Err(StoreError::NotFound(_))
    ));
    let required: Vec<_> = scan.required_uploads().unwrap().collect();
    assert_eq!(required[0].through, Some(LogPosition(2)));
    assert_eq!(required[0].retention_class, None);
    assert_eq!(required[1].through, None);
    assert_eq!(required[1].retention_class, Some(CLASS));
}

#[tokio::test]
async fn the_latest_upload_requirement_survives_missing_catalogs_and_is_bound_to_the_head() {
    let store = MemoryObjectStore::default();
    let (head, token, _) = two_activations(&store).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let anchor = LogPoint {
        position: LogPosition(3),
        epoch: Epoch(2),
    };
    let mut scan = ReplayStreamDiscovery::new(&snapshot, anchor).await.unwrap();
    assert_eq!(collect(&mut scan).await, []);
    let required: Vec<_> = scan.required_uploads().unwrap().collect();
    assert_eq!(required.len(), 1);
    assert_eq!(required[0].incarnation.node_id, SECOND);
    assert_eq!(required[0].first, LogPosition(4));
    assert_eq!(required[0].through, None);

    let mut stale = ReplayStreamDiscovery::new(&snapshot, anchor).await.unwrap();
    assert!(matches!(
        stale.next().await.unwrap(),
        ReplayDiscoveryStep::Continue
    ));
    claim(&store, &head, &token, "node-c", SECOND_STAMP + 1).await;
    loop {
        match stale.next().await {
            Ok(ReplayDiscoveryStep::Continue) => {}
            Err(ReplayDiscoveryError::Head(FencedReplayError::HeadChanged)) => break,
            step => panic!("stale scan returned {step:?}"),
        }
    }
}

#[tokio::test]
async fn discovered_history_can_bind_seals_and_restore_without_catalogs() {
    let store = MemoryObjectStore::default();
    let source = returning_owner(&store).await;
    let anchor = LogPoint::default();
    let mut scan = ReplayStreamDiscovery::new(&source.snapshot, anchor)
        .await
        .unwrap();
    assert_eq!(collect(&mut scan).await, []);
    assert_eq!(scan.required_uploads().unwrap().len(), 3);
    let SealedPlanningStep::Ready(plan) = scan
        .into_planner()
        .step(&[&source.returning, &source.intervening], &BTreeMap::new())
        .await
        .unwrap()
    else {
        panic!("catalog discovery already traversed the required history");
    };
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let restored = restore_fenced_journal(&source.snapshot, plan.sources(), &replica, &log, anchor)
        .await
        .unwrap();
    assert_eq!(restored.barrier, LogPosition(7));
    assert_eq!(log.read(LogPosition(1), 6).await.unwrap(), source.entries);
}

#[tokio::test]
async fn discovery_bounds_the_work_of_scanning_unrelated_catalog_spans() {
    let store = MemoryObjectStore::default();
    let head = initial_head();
    create_head(&store, &head).await.unwrap();
    let mut uploaded = receipt(&head, CLASS, 1, &[barrier_frame(1, 1, 0)]);
    let required = uploaded.runs[0];
    let unrelated = (1..=64).map(|offset| RunIndex {
        partition_id: required.partition_id + offset,
        ..required
    });
    uploaded.runs = unrelated.chain([required]).collect();
    publish(&store, &head, &[uploaded]).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut scan = ReplayStreamDiscovery::new(&snapshot, LogPoint::default())
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(matches!(
            scan.next().await.unwrap(),
            ReplayDiscoveryStep::Continue
        ));
    }
    assert!(
        matches!(scan.next().await.unwrap(), ReplayDiscoveryStep::Hint(hint) if hint.first == LogPosition(1))
    );
}
