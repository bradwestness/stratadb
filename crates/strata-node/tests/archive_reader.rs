use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use strata_node::archive::{
    ArchiveError, ArchiveReadError, ArchiveReader, ArchiveStep, SegmentBuilder, SegmentFence,
    SegmentHeader, segment_path,
};
use strata_node::coord::{
    CoordError, HeadCasOutcome, MAX_OWNER_HISTORY, OwnerHistoryEntry, PartitionHead,
    RetentionClass, cas_update_head, create_head, head_path,
};
use strata_node::repl::{StleHeader, StleKind, encode_stle};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore, PutMode};

#[path = "archive_reader/fencing.rs"]
mod fencing;
#[path = "archive_reader/history.rs"]
mod history;
#[path = "archive_reader/journal.rs"]
mod journal;

const PARTITION: &str = "0000000000000001";
const NODE: &str = "node-a";
const NODE_EPOCH: u64 = 12;
const GENERATION: u64 = 3;
const CLASS: RetentionClass = RetentionClass::Archive;

fn entry(epoch: u64, node: &str, incarnation: u64, first: Option<u64>) -> OwnerHistoryEntry {
    let mut entry = OwnerHistoryEntry::with_node_epoch(Epoch(epoch), node, incarnation);
    entry.first_position = first.map(LogPosition);
    entry
}

fn head() -> PartitionHead {
    let mut head =
        PartitionHead::initial(PARTITION, NODE, BTreeSet::from([NODE.to_owned()]), 1).unwrap();
    head.generation = GENERATION;
    head.owner_node_epoch = NODE_EPOCH;
    head.owner_history
        .insert(1, entry(1, NODE, NODE_EPOCH, Some(1)));
    head.activated = true;
    head
}

fn slot(sequence: u64) -> ObjectPath {
    segment_path(GENERATION, CLASS, NODE, NODE_EPOCH, sequence).unwrap()
}

fn frame(partition_id: u64, epoch: u64, position: u64) -> Bytes {
    frame_with_kind(partition_id, epoch, position, StleKind::Write)
}

fn frame_with_kind(partition_id: u64, epoch: u64, position: u64, kind: StleKind) -> Bytes {
    encode_stle(
        &StleHeader {
            version: 1,
            kind,
            flags: 0,
            partition_id,
            epoch: Epoch(epoch),
            position: LogPosition(position),
            hlc_us: position,
            prev_epoch: Epoch(epoch),
        },
        b"payload",
    )
    .unwrap()
}

fn segment(header_sequence: u64, node_epoch: u64, frames: &[(Epoch, Bytes)]) -> Bytes {
    let mut writer = SegmentBuilder::new(SegmentHeader {
        node_epoch,
        sequence: header_sequence,
        created_at_ms: 42,
    })
    .unwrap();
    for (epoch, frame) in frames {
        writer.push(*epoch, frame).unwrap();
    }
    writer.finish()
}

async fn put(store: &impl ObjectStore, sequence: u64, body: Bytes) {
    store
        .put(&slot(sequence), body, PutMode::Create)
        .await
        .unwrap();
}

async fn reader<S: ObjectStore>(store: &S) -> ArchiveReader<'_, S> {
    ArchiveReader::open(store, PARTITION, CLASS, NODE, NODE_EPOCH)
        .await
        .unwrap()
}

#[tokio::test]
async fn refreshes_activation_evidence_without_rewinding_the_stream() {
    let store = MemoryObjectStore::default();
    let first = head();
    let token = create_head(&store, &first).await.unwrap();
    let mut reader = reader(&store).await;
    let first_barrier = [(Epoch(1), frame_with_kind(1, 1, 1, StleKind::Barrier))];
    put(&store, 1, segment(1, NODE_EPOCH, &first_barrier)).await;
    assert!(matches!(
        reader.next().await.unwrap(),
        ArchiveStep::Segment(_)
    ));
    let next = first.next_shrink_degraded(NODE, 2).unwrap();
    let HeadCasOutcome::Committed { token, .. } =
        cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("expected committed shrink");
    };
    assert!(!reader.confirm_epoch(Epoch(2)).await.unwrap());

    let activated = next.next_activate_at(3, Some(LogPosition(2))).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let second_barrier = [(Epoch(2), frame_with_kind(1, 2, 2, StleKind::Barrier))];
    put(&store, 2, segment(2, NODE_EPOCH, &second_barrier)).await;
    assert!(reader.confirm_epoch(Epoch(2)).await.unwrap());
    let ArchiveStep::Segment(archived) = reader.next().await.unwrap() else {
        panic!("expected second segment");
    };
    assert_eq!(archived.header.sequence, 2);
    assert_eq!(archived.runs()[0].index().first_pos, LogPosition(2));
}

#[tokio::test]
async fn rejects_zero_activation_position_in_head() {
    let store = MemoryObjectStore::default();
    let valid = head().to_json_bytes().unwrap();
    let mut body: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    body["owner_history"]["1"]["first_position"] = 0.into();
    store
        .put(
            &head_path(PARTITION).unwrap(),
            Bytes::from(body.to_string()),
            PutMode::Create,
        )
        .await
        .unwrap();
    put(
        &store,
        1,
        segment(
            1,
            NODE_EPOCH,
            &[(Epoch(1), frame_with_kind(1, 1, 1, StleKind::Barrier))],
        ),
    )
    .await;

    assert!(matches!(
        ArchiveReader::open(&store, PARTITION, CLASS, NODE, NODE_EPOCH).await,
        Err(ArchiveReadError::Coordination(CoordError::Codec(message)))
            if message.contains("first_position must be >= 1")
    ));
}

#[tokio::test]
async fn stops_at_first_gap_then_stops_permanently_at_fence() {
    let store = MemoryObjectStore::default();
    create_head(&store, &head()).await.unwrap();
    put(
        &store,
        2,
        segment(2, NODE_EPOCH, &[(Epoch(1), frame(1, 1, 2))]),
    )
    .await;
    let mut reader = reader(&store).await;
    assert!(matches!(
        reader.next().await.unwrap(),
        ArchiveStep::Gap { sequence: 1 }
    ));

    put(
        &store,
        1,
        segment(
            1,
            NODE_EPOCH,
            &[(Epoch(1), frame_with_kind(1, 1, 1, StleKind::Barrier))],
        ),
    )
    .await;
    for sequence in [1, 2] {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("expected segment {sequence}");
        };
        assert_eq!(segment.header.sequence, sequence);
        assert_eq!(segment.runs()[0].index().first_pos, LogPosition(sequence));
    }
    let fence = SegmentFence {
        fenced_node_epoch: NODE_EPOCH,
        sequence: 3,
        fenced_by_epoch: 4,
        created_at_ms: 54,
    };
    put(&store, 3, fence.encode().unwrap()).await;
    put(
        &store,
        4,
        segment(4, NODE_EPOCH, &[(Epoch(1), frame(1, 1, 3))]),
    )
    .await;
    for _ in 0..2 {
        assert!(
            matches!(reader.next().await.unwrap(), ArchiveStep::Fenced(actual) if actual == fence)
        );
    }
}

#[tokio::test]
async fn filters_unactivated_epochs_other_uploaders_and_other_partitions() {
    let store = MemoryObjectStore::default();
    let mut head = head();
    head.epoch = Epoch(6);
    head.revision = 7;
    head.owner_history = BTreeMap::from([
        (1, entry(1, NODE, NODE_EPOCH, Some(1))),
        (2, entry(2, NODE, NODE_EPOCH, None)),
        (3, entry(3, NODE, NODE_EPOCH + 1, Some(5))),
        (4, entry(4, NODE, NODE_EPOCH, Some(6))),
        (5, entry(5, "node-b", NODE_EPOCH, Some(7))),
        (6, entry(6, NODE, NODE_EPOCH, Some(8))),
    ]);
    create_head(&store, &head).await.unwrap();

    let trusted_a = frame_with_kind(1, 1, 1, StleKind::Barrier);
    let trusted_b = frame(1, 3, 5);
    let trusted_c = frame_with_kind(1, 4, 6, StleKind::Barrier);
    let frames = [
        (Epoch(1), trusted_a.clone()),
        (Epoch(1), frame(2, 1, 1)),
        (Epoch(2), frame(1, 2, 4)),
        (Epoch(3), frame(1, 3, 5)),
        (Epoch(4), trusted_b.clone()),
        (Epoch(4), trusted_c.clone()),
        (Epoch(5), frame(1, 5, 7)),
        (Epoch(7), frame(1, 7, 9)),
    ];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let ArchiveStep::Segment(result) = reader(&store).await.next().await.unwrap() else {
        panic!("expected a segment");
    };
    assert_eq!(result.runs().len(), 2);
    assert_eq!(
        result
            .runs()
            .iter()
            .flat_map(strata_node::archive::SegmentRun::frames)
            .collect::<Vec<_>>(),
        [trusted_a, trusted_b, trusted_c]
    );
}

#[tokio::test]
async fn enforces_activation_barrier_from_a_spilled_checkpoint() {
    let store = MemoryObjectStore::default();
    let mut head = head();
    head.owner_history.get_mut(&1).unwrap().first_position = Some(LogPosition(2));
    for epoch in 2..=MAX_OWNER_HISTORY as u64 {
        head.owner_history
            .insert(epoch, entry(epoch, NODE, NODE_EPOCH, None));
    }
    head.epoch = Epoch(MAX_OWNER_HISTORY as u64);
    head.activated = false;
    let token = create_head(&store, &head).await.unwrap();

    let next = head.next_shrink_degraded(NODE, 2).unwrap();
    let HeadCasOutcome::Committed { head, .. } =
        cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("expected committed head");
    };
    assert!(!head.owner_history.contains_key(&1));
    assert!(head.history_checkpoint.is_some());

    let mut reader = reader(&store).await;
    let mut frames = [(Epoch(1), frame(1, 1, 1)), (Epoch(1), frame(1, 1, 2))];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    assert!(matches!(
        reader.next().await,
        Err(ArchiveReadError::ActivationConflict(LogPosition(2)))
    ));

    store.delete(&slot(1)).await.unwrap();
    let boundary = frame_with_kind(1, 1, 2, StleKind::Barrier);
    frames[1].1 = boundary.clone();
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected to retry segment 1");
    };
    assert_eq!(result.header.sequence, 1);
    assert_eq!(result.runs()[0].frames().collect::<Vec<_>>(), [boundary]);
}

#[tokio::test]
async fn rejects_write_at_activation_and_retries_same_slot() {
    let store = MemoryObjectStore::default();
    let mut head = head();
    head.epoch = Epoch(2);
    head.owner_history
        .insert(2, entry(2, NODE, NODE_EPOCH, Some(5)));
    create_head(&store, &head).await.unwrap();
    let mut reader = reader(&store).await;

    let recovered = frame(1, 1, 4);
    let mut frames = [(Epoch(2), recovered.clone()), (Epoch(2), frame(1, 2, 5))];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    assert!(matches!(
        reader.next().await,
        Err(ArchiveReadError::ActivationConflict(LogPosition(5)))
    ));

    store.delete(&slot(1)).await.unwrap();
    let barrier = frame_with_kind(1, 2, 5, StleKind::Barrier);
    frames[1].1 = barrier.clone();
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected to retry segment 1");
    };
    assert_eq!(result.header.sequence, 1);
    let [run] = result.runs() else {
        panic!("expected one trusted run");
    };
    assert_eq!(run.frames().collect::<Vec<_>>(), [recovered, barrier]);
    assert!(matches!(
        reader.next().await.unwrap(),
        ArchiveStep::Gap { sequence: 2 }
    ));
}

#[tokio::test]
async fn rejects_recovered_frames_at_or_after_activation_and_retries_same_slot() {
    let store = MemoryObjectStore::default();
    let mut head = head();
    head.epoch = Epoch(2);
    head.owner_history
        .insert(2, entry(2, NODE, NODE_EPOCH, Some(5)));
    create_head(&store, &head).await.unwrap();
    let mut reader = reader(&store).await;

    let recovered = (Epoch(2), frame(1, 1, 4));
    let barrier = (Epoch(2), frame_with_kind(1, 2, 5, StleKind::Barrier));
    let cases = [
        vec![(Epoch(2), frame(1, 1, 5))],
        vec![
            recovered.clone(),
            barrier.clone(),
            (Epoch(2), frame(1, 1, 6)),
        ],
    ];
    for (frames, position) in cases.into_iter().zip([5, 6]) {
        put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
        assert!(matches!(
            reader.next().await,
            Err(ArchiveReadError::ActivationConflict(found)) if found == LogPosition(position)
        ));
        store.delete(&slot(1)).await.unwrap();
        assert!(matches!(
            reader.next().await.unwrap(),
            ArchiveStep::Gap { sequence: 1 }
        ));
    }

    let frames = [recovered.clone(), barrier.clone()];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected to retry segment 1");
    };
    assert_eq!(result.header.sequence, 1);
    let [run] = result.runs() else {
        panic!("expected one trusted run");
    };
    assert_eq!(run.frames().collect::<Vec<_>>(), [recovered.1, barrier.1]);
}

#[tokio::test]
async fn a_segment_or_fence_with_mismatched_identity_leaves_reader_at_the_same_slot() {
    let store = MemoryObjectStore::default();
    create_head(&store, &head()).await.unwrap();
    let mut reader = reader(&store).await;

    let cases = [
        segment(2, NODE_EPOCH, &[]),
        segment(1, NODE_EPOCH + 1, &[]),
        SegmentFence {
            fenced_node_epoch: NODE_EPOCH + 1,
            sequence: 1,
            fenced_by_epoch: 2,
            created_at_ms: 56,
        }
        .encode()
        .unwrap(),
    ];
    for bytes in cases {
        put(&store, 1, bytes).await;
        assert!(matches!(
            reader.next().await,
            Err(ArchiveReadError::Format(_))
        ));
        store.delete(&slot(1)).await.unwrap();
        assert!(matches!(
            reader.next().await.unwrap(),
            ArchiveStep::Gap { sequence: 1 }
        ));
    }

    put(&store, 1, segment(1, NODE_EPOCH, &[])).await;
    let ArchiveStep::Segment(result) = reader.next().await.unwrap() else {
        panic!("expected a segment");
    };
    assert_eq!(result.header.sequence, 1);
    assert!(result.runs().is_empty());
}

#[tokio::test]
async fn activation_evidence_is_scoped_to_the_opened_head_snapshot() {
    let store = MemoryObjectStore::default();
    let mut inactive = head();
    inactive.epoch = Epoch(2);
    inactive.activated = false;
    inactive
        .owner_history
        .insert(2, entry(2, NODE, NODE_EPOCH, None));
    let token = create_head(&store, &inactive).await.unwrap();
    let recovered_a = frame(1, 1, 2);
    let recovered_b = frame(1, 1, 4);
    let boundary = frame_with_kind(1, 2, 5, StleKind::Barrier);
    let later = frame(1, 2, 6);
    let frames = [
        (Epoch(2), frame(1, 2, 1)),
        (Epoch(2), recovered_a.clone()),
        (Epoch(2), frame(1, 2, 3)),
        (Epoch(2), recovered_b.clone()),
        (Epoch(2), boundary.clone()),
        (Epoch(2), later.clone()),
    ];
    put(&store, 1, segment(1, NODE_EPOCH, &frames)).await;
    let mut previous = reader(&store).await;

    let activated = inactive.next_activate_at(2, Some(LogPosition(5))).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &activated).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let ArchiveStep::Segment(old) = previous.next().await.unwrap() else {
        panic!("expected a segment");
    };
    let ArchiveStep::Segment(new) = reader(&store).await.next().await.unwrap() else {
        panic!("expected a segment");
    };
    assert!(old.runs().is_empty());
    let [first, second] = new.runs() else {
        panic!("expected two contiguous trusted spans");
    };
    assert_eq!(first.frames().collect::<Vec<_>>(), [recovered_a]);
    assert_eq!(
        second.frames().collect::<Vec<_>>(),
        [recovered_b, boundary, later]
    );
    assert_eq!(
        (first.index().first_pos, first.index().last_pos),
        (LogPosition(2), LogPosition(2))
    );
    assert_eq!(
        (second.index().first_pos, second.index().last_pos),
        (LogPosition(4), LogPosition(6))
    );
    assert_eq!(first.index().byte_offset, 32 + frames[0].1.len() as u64);
    assert_eq!(
        second.index().byte_offset,
        32 + frames[..3]
            .iter()
            .map(|(_, frame)| frame.len() as u64)
            .sum::<u64>()
    );
    assert_eq!(
        second.index().byte_len,
        frames[3..]
            .iter()
            .map(|(_, frame)| frame.len() as u64)
            .sum::<u64>()
    );
    assert_eq!(
        (second.index().min_hlc_us, second.index().max_hlc_us),
        (4, 6)
    );
}
