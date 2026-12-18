use std::collections::BTreeSet;

use bytes::Bytes;
use strata_node::archive::{
    ArchiveProgress, CatalogBuilder, CatalogReplay, NodeCatalog, ReplayError, ReplayStep,
    SegmentBuilder, SegmentFence, SegmentHeader, UploadedSegment, segment_path,
};
use strata_node::coord::{OwnerHistoryEntry, PartitionHead, RetentionClass, create_head};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::repl::{LogRecord, STLE_VERSION_JOURNAL, StleHeader, StleKind, encode_stle};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectStore, PutMode};

#[path = "archive_replay/activation.rs"]
mod activation;
#[path = "archive_replay/fenced.rs"]
mod fenced;
#[path = "archive_replay/recovery.rs"]
mod recovery;
#[path = "archive_replay/restore.rs"]
mod restore;

const GENERATION: u64 = 3;
const NODE: &str = "node-a";
const NODE_EPOCH: u64 = 9;
const PARTITION: &str = "0000000000000005";
const CLASS: RetentionClass = RetentionClass::Standard;

fn initial_head() -> PartitionHead {
    let mut head =
        PartitionHead::initial(PARTITION, NODE, BTreeSet::from([NODE.into()]), 1).unwrap();
    head.generation = GENERATION;
    head.owner_node_epoch = NODE_EPOCH;
    head.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), NODE, NODE_EPOCH),
    );
    activate_a5(&head, 2, LogPosition(1))
}

fn activate_a5(head: &PartitionHead, nonce: u64, barrier: LogPosition) -> PartitionHead {
    let mut head = head.next_activate_at(nonce, Some(barrier)).unwrap();
    head.owner_history
        .get_mut(&head.epoch.0)
        .unwrap()
        .last_position = Some(barrier);
    head
}

async fn store() -> MemoryObjectStore {
    let store = MemoryObjectStore::default();
    create_head(&store, &initial_head()).await.unwrap();
    store
}

fn journal_frame(position: u64, prev_epoch: u64) -> Bytes {
    if position == 1 {
        barrier_frame(position, 1, prev_epoch)
    } else {
        write_frame(position, 1, prev_epoch)
    }
}

fn barrier_frame(position: u64, epoch: u64, prev_epoch: u64) -> Bytes {
    let record = LogRecord::Barrier {
        epoch: Epoch(epoch),
    };
    frame(position, epoch, prev_epoch, StleKind::Barrier, 0, &record)
}

fn write_frame(position: u64, epoch: u64, prev_epoch: u64) -> Bytes {
    let payload = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(b"test"),
        }],
    }
    .encode()
    .unwrap();
    let record = LogRecord::Data { payload };
    frame(position, epoch, prev_epoch, StleKind::Write, 42, &record)
}

fn frame(
    position: u64,
    epoch: u64,
    prev_epoch: u64,
    kind: StleKind,
    hlc_us: u64,
    record: &LogRecord,
) -> Bytes {
    encode_stle(
        &StleHeader {
            version: STLE_VERSION_JOURNAL,
            kind,
            flags: 0,
            partition_id: 5,
            epoch: Epoch(epoch),
            position: LogPosition(position),
            hlc_us,
            prev_epoch: Epoch(prev_epoch),
        },
        &record.encode().unwrap(),
    )
    .unwrap()
}

fn segment(sequence: u64, frames: &[(Epoch, Bytes)]) -> (UploadedSegment, Bytes) {
    let header = SegmentHeader {
        sequence,
        node_epoch: NODE_EPOCH,
        created_at_ms: 60_000,
    };
    let mut segment = SegmentBuilder::new(header).unwrap();
    for (epoch, frame) in frames {
        segment.push(*epoch, frame).unwrap();
    }
    let path = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, sequence).unwrap();
    let receipt = UploadedSegment {
        header,
        retention_class: CLASS,
        runs: segment.index().to_vec(),
        path,
    };
    (receipt, segment.finish())
}

async fn land(
    store: &MemoryObjectStore,
    sequence: u64,
    frames: &[(Epoch, Bytes)],
) -> UploadedSegment {
    let (receipt, body) = segment(sequence, frames);
    store
        .put(&receipt.path, body, PutMode::Create)
        .await
        .unwrap();
    receipt
}

fn catalog(receipt: &UploadedSegment) -> NodeCatalog {
    let mut builder = CatalogBuilder::new(GENERATION, NODE, NODE_EPOCH, 60_000).unwrap();
    builder.record(receipt).unwrap();
    builder
        .finish(&ArchiveProgress::new(GENERATION))
        .unwrap()
        .catalog()
        .clone()
}

fn point(position: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(1),
    }
}

async fn expect_entry(replay: &mut CatalogReplay<'_, MemoryObjectStore>, position: u64) {
    let ReplayStep::Entry(entry) = replay.next().await.unwrap() else {
        panic!("expected entry at {position}");
    };
    assert_eq!(entry.position, LogPosition(position));
    assert_eq!(replay.last_point(), point(position));
}

#[tokio::test]
async fn follows_catalog_limits_from_a_verified_anchor() {
    let store = store().await;
    let first = land(
        &store,
        1,
        &[
            (Epoch(1), journal_frame(1, 0)),
            (Epoch(1), journal_frame(2, 1)),
        ],
    )
    .await;
    let second = land(&store, 2, &[(Epoch(1), journal_frame(3, 1))]).await;
    let mut initial = catalog(&first);
    initial
        .archived_hwm
        .insert(PARTITION.into(), LogPosition(999));
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &initial, point(1))
        .await
        .unwrap();
    expect_entry(&mut replay, 2).await;
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { sequence: 1 }
    ));
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::CatalogEnd
    ));
    assert_eq!(replay.last_point(), point(2));

    let mut wrong_stream = catalog(&second);
    wrong_stream.node_epoch += 1;
    assert!(matches!(
        replay.extend_window(&wrong_stream),
        Err(ReplayError::Catalog(_))
    ));
    replay.extend_window(&catalog(&second)).unwrap();
    expect_entry(&mut replay, 3).await;
}

#[tokio::test]
async fn retries_an_earlier_gap_even_when_the_catalog_lists_a_later_slot() {
    let store = store().await;
    let second = land(&store, 2, &[(Epoch(1), journal_frame(2, 1))]).await;
    let mut replay = CatalogReplay::open(
        &store,
        PARTITION,
        CLASS,
        &catalog(&second),
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::Gap { sequence: 1 }
    ));
    assert_eq!(replay.last_point(), LogPoint::default());
    land(&store, 1, &[(Epoch(1), journal_frame(1, 0))]).await;
    expect_entry(&mut replay, 1).await;
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { sequence: 1 }
    ));
    expect_entry(&mut replay, 2).await;
}

#[tokio::test]
async fn honors_a_fence_before_cataloged_segments() {
    let store = store().await;
    let second = land(&store, 2, &[(Epoch(1), journal_frame(2, 1))]).await;
    let fence = SegmentFence {
        fenced_node_epoch: NODE_EPOCH,
        sequence: 1,
        fenced_by_epoch: 2,
        created_at_ms: 60_000,
    };
    let path = segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, 1).unwrap();
    store
        .put(&path, fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();
    let mut replay = CatalogReplay::open(
        &store,
        PARTITION,
        CLASS,
        &catalog(&second),
        LogPoint::default(),
    )
    .await
    .unwrap();
    for _ in 0..2 {
        assert!(
            matches!(replay.next().await.unwrap(), ReplayStep::Fenced(found) if found == fence)
        );
    }
}

#[tokio::test]
async fn refuses_a_position_gap_or_conflicting_predecessor_on_retry() {
    for (position, previous) in [(3, 1), (2, 2)] {
        let store = store().await;
        let landed = land(
            &store,
            1,
            &[
                (Epoch(1), journal_frame(1, 0)),
                (Epoch(1), journal_frame(position, previous)),
            ],
        )
        .await;
        let mut replay = CatalogReplay::open(
            &store,
            PARTITION,
            CLASS,
            &catalog(&landed),
            LogPoint::default(),
        )
        .await
        .unwrap();
        expect_entry(&mut replay, 1).await;
        for _ in 0..2 {
            match (position, replay.next().await.unwrap_err()) {
                (
                    3,
                    ReplayError::Position {
                        expected: LogPosition(2),
                        actual: LogPosition(3),
                    },
                )
                | (2, ReplayError::JournalChain(LogPosition(2))) => {}
                (_, err) => panic!("unexpected replay error {err:?}"),
            }
            assert_eq!(replay.last_point(), point(1));
        }
    }
}

#[tokio::test]
async fn rejects_anchor_overlap_with_an_impossible_predecessor_on_retry() {
    let store = store().await;
    let landed = land(
        &store,
        1,
        &[
            (Epoch(1), journal_frame(1, 1)),
            (Epoch(1), journal_frame(2, 1)),
        ],
    )
    .await;
    let anchor = point(1);
    let mut replay = CatalogReplay::open(&store, PARTITION, CLASS, &catalog(&landed), anchor)
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            replay.next().await,
            Err(ReplayError::JournalChain(LogPosition(1)))
        ));
        assert_eq!(replay.last_point(), anchor);
    }
}

#[tokio::test]
async fn cataloged_runs_still_require_authoritative_activation() {
    let store = store().await;
    let landed = land(&store, 1, &[(Epoch(2), journal_frame(1, 0))]).await;
    let mut replay = CatalogReplay::open(
        &store,
        PARTITION,
        CLASS,
        &catalog(&landed),
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { sequence: 1 }
    ));
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::CatalogEnd
    ));
    assert_eq!(replay.last_point(), LogPoint::default());
}
