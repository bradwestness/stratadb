use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_node::archive::{ArchiveIncarnation, CatalogReplay, ReplayStep};
use strata_node::coord::{
    ArchiveFenceRef, HeadCasOutcome, OwnerHistoryEntry, PartitionHead, cas_update_head, create_head,
};
use strata_node::doc::{
    ArchiveJournal, ArchiveJournalFrame, ArchivePrefix, CommittedMutation, DocError, DocLogRecord,
    DocRecordKind,
};
use strata_node::repl::{
    AppendRequest, AppendResponse, LogRecord, ReplError, ReplicaState, STLE_FLAG_STAGED_A5,
    stle_to_log_entry,
};
use strata_substrate::{LogDevice, LogEntry, LogPoint, ReplicaMeta};

use super::*;

const PARTITION: &str = "0000000000000005";
const OWNER_EPOCH: Epoch = Epoch(2);
const BARRIER: LogPosition = LogPosition(3);

fn head() -> PartitionHead {
    let config = config(1);
    let owner = &config.node_id;
    let mut prior =
        PartitionHead::initial(PARTITION, owner, BTreeSet::from([owner.clone()]), 1).unwrap();
    prior.generation = config.generation;
    prior.owner_node_epoch = config.node_epoch - 1;
    prior.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), owner, prior.owner_node_epoch),
    );
    let previous = prior.next_activate_at(2, Some(LogPosition(1))).unwrap();
    previous
        .next_takeover_with_node_epoch(
            owner,
            config.node_epoch,
            3,
            Some(ArchiveFenceRef {
                survivor_node: owner.clone(),
                next_seq: 2,
            }),
        )
        .unwrap()
}

fn point(position: u64, epoch: Epoch) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch,
    }
}

fn entry(point: LogPoint, record: &LogRecord) -> LogEntry {
    LogEntry {
        epoch: point.epoch,
        position: point.position,
        payload: record.encode().unwrap(),
    }
}

fn data() -> LogRecord {
    LogRecord::Data {
        payload: DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: 42,
            request_fingerprint: 23,
            idempotency_key: Some("same-request".to_owned()),
            mutations: vec![CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"document"),
            }],
        }
        .encode()
        .unwrap(),
    }
}

fn journal() -> Vec<LogEntry> {
    vec![
        entry(point(1, Epoch(1)), &LogRecord::Barrier { epoch: Epoch(1) }),
        entry(point(2, Epoch(1)), &data()),
        entry(
            point(3, OWNER_EPOCH),
            &LogRecord::Barrier { epoch: OWNER_EPOCH },
        ),
        entry(point(4, OWNER_EPOCH), &data()),
        entry(point(5, OWNER_EPOCH), &data()),
    ]
}

async fn replica(entries: &[LogEntry]) -> (MemoryLogDevice, ReplicaState) {
    let log = MemoryLogDevice::default();
    log.append(None, entries).await.unwrap();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    replica.fence_epoch(&log, OWNER_EPOCH).await.unwrap();
    (log, replica)
}

fn committed(head: &PartitionHead, applied: LogPosition) -> ArchiveJournal<'_> {
    ArchiveJournal::committed(
        &head.partition_id,
        ArchivePrefix {
            generation: head.generation,
            retention_class: head.retention_class,
            node_epoch: head.owner_node_epoch,
            epoch: head.epoch,
            barrier: BARRIER,
            applied,
        },
    )
}

async fn land_frames(
    env: &Arc<TestEnv>,
    source: &ArchiveJournal<'_>,
    frames: &[ArchiveJournalFrame],
) {
    let (handle, uploader) = SegmentUploader::new(Arc::clone(env), config(1)).unwrap();
    let mut receipts = Vec::new();
    for frame in frames {
        receipts.push(
            handle
                .queue(source.upload_epoch(), frame.bytes.clone())
                .await
                .unwrap(),
        );
    }
    drop(handle);
    bounded(uploader.run()).await.unwrap();
    for receipt in receipts {
        assert_eq!(receipt.wait().await.unwrap().header.sequence, 1);
    }
}

fn publish_through(head: &mut PartitionHead, position: LogPosition) {
    head.owner_history
        .get_mut(&OWNER_EPOCH.0)
        .unwrap()
        .last_position = Some(position);
}

async fn replay_landed<'a>(
    store: &'a MemoryObjectStore,
    head: &PartitionHead,
    after: LogPoint,
) -> CatalogReplay<'a, MemoryObjectStore> {
    let incarnation = ArchiveIncarnation {
        node_id: head.owner.clone(),
        node_epoch: head.owner_node_epoch,
    };
    CatalogReplay::open_verified_slot(
        store,
        PARTITION,
        head.retention_class,
        &incarnation,
        NonZeroU64::MIN,
        after,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn landed_staged_tail_requires_published_a5_watermark() {
    let original = journal();
    let (log, replica) = replica(&original).await;
    replica.advance_commit_index(BARRIER).await;
    let mut head = head().next_activate_at(4, Some(BARRIER)).unwrap();
    publish_through(&mut head, BARRIER);
    let (env, _events) = setup(Behavior::Normal);
    let store = &env.store.inner;
    let token = create_head(store, &head).await.unwrap();
    let target = point(4, OWNER_EPOCH);
    let staged = ArchiveJournal::staged(&head, BARRIER, target).unwrap();
    let frames = staged
        .read(&log, &replica, LogPoint::default())
        .await
        .unwrap();
    land_frames(&env, &staged, &frames).await;

    let after = point(2, Epoch(1));
    let mut replay = replay_landed(store, &head, after).await;
    assert!(
        matches!(replay.next().await.unwrap(), ReplayStep::Entry(entry) if entry == original[2])
    );
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { .. }
    ));
    assert_eq!(replay.last_point(), point(3, OWNER_EPOCH));

    publish_through(&mut head, target.position);
    head.revision += 1;
    head.write_nonce += 1;
    assert!(matches!(
        cas_update_head(store, &token, &head).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let mut replay = replay_landed(store, &head, point(3, OWNER_EPOCH)).await;
    assert!(
        matches!(replay.next().await.unwrap(), ReplayStep::Entry(entry) if entry == original[3])
    );
    assert_eq!(replay.last_point(), target);
}

#[tokio::test]
async fn staged_frames_preserve_journal_entries_and_stop_at_exact_target() {
    let original = journal();
    let (log, replica) = replica(&original).await;
    let head = head();
    let target = point(4, OWNER_EPOCH);
    let staged = ArchiveJournal::staged(&head, BARRIER, target).unwrap();
    let frames = staged
        .read(&log, &replica, LogPoint::default())
        .await
        .unwrap();
    let committed = committed(&head, target.position);
    assert!(
        committed
            .read(&log, &replica, LogPoint::default())
            .await
            .unwrap()
            .is_empty()
    );

    let (env, _events) = setup(Behavior::Normal);
    land_frames(&env, &staged, &frames).await;
    let segment = Segment::decode(&env.store.get(&slot(1), None).await.unwrap().bytes).unwrap();
    let [run] = segment.runs() else {
        panic!("one contiguous staged run")
    };
    assert_eq!(run.index().upload_epoch, OWNER_EPOCH);
    assert_eq!(run.index().partition_id, 5);
    let landed = run.frames().collect::<Vec<_>>();
    assert!(landed.iter().eq(frames.iter().map(|frame| &frame.bytes)));
    let decoded = landed
        .iter()
        .map(|bytes| {
            let (header, entry) = stle_to_log_entry(bytes).unwrap();
            assert_eq!(header.flags, STLE_FLAG_STAGED_A5);
            (header, entry)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        decoded.iter().map(|(_, entry)| entry).collect::<Vec<_>>(),
        original[..4].iter().collect::<Vec<_>>()
    );
    assert_eq!(decoded[2].0.prev_epoch, Epoch(1));
    assert_eq!(decoded[3].0.hlc_us, 42);
    assert_eq!(frames.last().unwrap().point, target);

    replica.advance_commit_index(LogPosition(5)).await;
    let applied = committed
        .read(&log, &replica, LogPoint::default())
        .await
        .unwrap();
    assert_eq!(applied.len(), decoded.len());
    for (frame, (mut staged_header, staged_entry)) in applied.iter().zip(decoded) {
        staged_header.flags = 0;
        assert_eq!(
            stle_to_log_entry(&frame.bytes).unwrap(),
            (staged_header, staged_entry)
        );
    }
}

async fn assert_archive_rejects_history(entries: Vec<LogEntry>, after: LogPoint) {
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let target = point(4, OWNER_EPOCH);
    let request = AppendRequest {
        partition_id: PARTITION.to_owned(),
        epoch: OWNER_EPOCH,
        prev: LogPoint::default(),
        entries,
        leader_commit: LogPosition(0),
        catchup_target: None,
    };
    assert!(matches!(
        replica.handle_append(&log, &request).await.unwrap(),
        AppendResponse::Accepted { .. }
    ));
    let head = head();
    let staged = ArchiveJournal::staged(&head, BARRIER, target).unwrap();
    let staged_read = staged.read(&log, &replica, after).await;

    replica.advance_commit_index(target.position).await;
    let committed_read = committed(&head, target.position)
        .read(&log, &replica, after)
        .await;
    assert!(matches!(staged_read, Err(DocError::Codec(_))));
    assert!(matches!(committed_read, Err(DocError::Codec(_))));
}

#[tokio::test]
async fn archive_rejects_historical_barrier_that_repeats_epoch() {
    let mut entries = journal();
    let first = Epoch(1);
    entries[1] = entry(point(2, first), &LogRecord::Barrier { epoch: first });
    assert_archive_rejects_history(entries, point(1, first)).await;
}

#[tokio::test]
async fn archive_rejects_historical_write_that_starts_epoch() {
    let mut entries = journal();
    entries[0] = entry(point(1, Epoch(1)), &data());
    assert_archive_rejects_history(entries, LogPoint::default()).await;
}

#[tokio::test]
async fn staged_archive_rejects_stale_promises_and_wrong_journal_points() {
    let (log, replica) = replica(&journal()).await;
    let head = head();
    let staged = ArchiveJournal::staged(&head, BARRIER, point(4, OWNER_EPOCH)).unwrap();
    let wrong_predecessor = staged.read(&log, &replica, point(2, OWNER_EPOCH)).await;
    assert!(matches!(
        wrong_predecessor,
        Err(DocError::Repl(ReplError::InvalidRequest(_)))
    ));

    let missing = ArchiveJournal::staged(&head, BARRIER, point(6, OWNER_EPOCH)).unwrap();
    assert!(matches!(
        missing.read(&log, &replica, LogPoint::default()).await,
        Err(DocError::Repl(ReplError::InvalidRequest(_)))
    ));

    let wrong_barrier =
        ArchiveJournal::staged(&head, LogPosition(4), point(5, OWNER_EPOCH)).unwrap();
    assert!(matches!(
        wrong_barrier
            .read(&log, &replica, LogPoint::default())
            .await,
        Err(DocError::Repl(ReplError::InvalidRequest(_)))
    ));

    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(3),
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        staged.read(&log, &replica, LogPoint::default()).await,
        Err(DocError::Repl(ReplError::Fenced {
            promised_epoch: Epoch(3)
        }))
    ));
}
