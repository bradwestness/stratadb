use std::fs::{self, OpenOptions};
use std::num::NonZeroU64;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::task::{Context, Waker};

use strata_node::repl::{LogRecord, ReplError, ReplicaState};
use tempfile::TempDir;

use super::*;
use crate::journal::JournalDurability;
use crate::journal::shared_segment::header::HEADER_BYTES;
use crate::journal::shared_segment::staging::Staging;
use crate::journal::shared_segment::{
    JournalEntry, SealedSegment, SegmentRecord, segment_path, write_sealed_segment,
};

mod guarded_append;

fn entry(position: u64, epoch: u64) -> LogEntry {
    LogEntry {
        position: LogPosition(position),
        epoch: Epoch(epoch),
        payload: LogRecord::Barrier {
            epoch: Epoch(epoch),
        }
        .encode()
        .unwrap(),
    }
}

fn raw_entry(partition_id: u64, prev_epoch: u64, position: u64, epoch: u64) -> SegmentRecord {
    SegmentRecord::Entry(JournalEntry {
        partition_id,
        prev_epoch: Epoch(prev_epoch),
        entry: entry(position, epoch),
    })
}

fn metadata(epoch: u64) -> ReplicaMeta {
    ReplicaMeta {
        promised_epoch: Epoch(epoch),
        ..ReplicaMeta::default()
    }
}

async fn read_all(partition: &PartitionJournal) -> Vec<LogEntry> {
    partition.read(LogPosition(0), 100).await.unwrap()
}

#[tokio::test]
async fn handles_share_one_partition_view_and_replay_across_rotations() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig {
        durability: JournalDurability::PersistentVolume,
        max_segment_bytes: 256,
        ..JournalConfig::default()
    };
    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    let left = journal.partition(3).await.unwrap();
    let left_alias = journal.partition(3).await.unwrap();
    let right = journal.partition(17).await.unwrap();
    assert_eq!(left.durability(), DurabilityClass::Volume);
    left.save_meta(&metadata(8)).await.unwrap();
    right.save_meta(&metadata(9)).await.unwrap();
    let a = [entry(1, 2), entry(2, 3)];
    let b = [entry(1, 9)];
    let (a_written, b_written) = tokio::join!(left.append(None, &a), right.append(None, &b));
    a_written.unwrap();
    b_written.unwrap();
    assert_eq!(read_all(&left_alias).await, a);
    assert_eq!(read_all(&right).await, b);

    let replacement = [entry(2, 7), entry(3, 8)];
    left_alias
        .append(Some(LogPosition(1)), &replacement)
        .await
        .unwrap();
    right
        .reset(LogPoint {
            position: LogPosition(7),
            epoch: Epoch(9),
        })
        .await
        .unwrap();
    right.append(None, &[entry(8, 9)]).await.unwrap();
    assert_eq!(
        read_all(&left).await,
        [entry(1, 2), entry(2, 7), entry(3, 8)]
    );
    drop((right, left_alias, left, journal));

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let left = reopened.partition(3).await.unwrap();
    let right = reopened.partition(17).await.unwrap();
    assert_eq!(
        read_all(&left).await,
        [entry(1, 2), entry(2, 7), entry(3, 8)]
    );
    assert_eq!(read_all(&right).await, [entry(8, 9)]);
    assert_eq!(left.load_meta().await.unwrap(), Some(metadata(8)));
    assert_eq!(right.load_meta().await.unwrap(), Some(metadata(9)));
}

#[tokio::test]
async fn missing_promise_does_not_revive_an_old_partition_history() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig {
        max_segment_bytes: 128,
        ..JournalConfig::default()
    };
    let mut raw = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    // The orphan lacks position 1 and its predecessor epoch. The first live
    // append also rotates, exercising replay across sealed and active records.
    raw.append(&[raw_entry(7, 2, 2, 2)]).unwrap();
    drop(raw);

    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journal.partition(7).await.unwrap();
    assert_eq!(partition.load_meta().await.unwrap(), None);
    assert_eq!(read_all(&partition).await, [] as [LogEntry; 0]);
    assert!(matches!(
        partition.append(None, &[entry(1, 4)]).await,
        Err(LogError::Io(message)) if message.contains("durable replica promise")
    ));
    partition.save_meta(&metadata(4)).await.unwrap();
    partition.append(None, &[entry(1, 4)]).await.unwrap();
    drop((partition, journal));

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = reopened.partition(7).await.unwrap();
    assert_eq!(read_all(&partition).await, [entry(1, 4)]);
    assert_eq!(partition.load_meta().await.unwrap(), Some(metadata(4)));
}

#[tokio::test]
async fn first_promise_rejects_corrupt_sealed_orphan_records() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig::default();
    let sequence = NonZeroU64::MIN;
    let orphan = raw_entry(7, 2, 2, 2);
    let frame = orphan.encode().unwrap();
    write_sealed_segment(dir.path(), sequence, [orphan], config.max_segment_bytes).unwrap();

    let path = segment_path(dir.path(), sequence);
    let permissions = fs::metadata(&path).unwrap().permissions();
    fs::set_permissions(
        &path,
        fs::Permissions::from_mode(permissions.mode() | 0o200),
    )
    .unwrap();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    let checksum_offset = (HEADER_BYTES + frame.len() - 1) as u64;
    file.write_all_at(&[frame[frame.len() - 1] ^ 1], checksum_offset)
        .unwrap();
    fs::set_permissions(&path, permissions).unwrap();
    drop(file);
    SealedSegment::open(dir.path(), sequence).unwrap();

    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journal.partition(7).await.unwrap();
    assert_eq!(partition.load_meta().await.unwrap(), None);
    assert_eq!(read_all(&partition).await, [] as [LogEntry; 0]);
    assert!(matches!(
        partition.save_meta(&metadata(4)).await,
        Err(LogError::Corrupt(_))
    ));
    let peer = journal.partition(8).await.unwrap();
    peer.save_meta(&metadata(4)).await.unwrap();
    peer.append(None, &[entry(1, 4)]).await.unwrap();
    drop((peer, partition, journal));

    let reopened = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    assert_eq!(reopened.load_replica_meta(7).unwrap(), None);
    assert_eq!(reopened.load_replica_meta(8).unwrap(), Some(metadata(4)));
}

#[tokio::test]
async fn replica_retries_first_promise_after_orphan_scan_io_error() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("journal");
    fs::create_dir(&path).unwrap();
    let config = JournalConfig::default();
    let sequence = NonZeroU64::MIN;
    write_sealed_segment(
        &path,
        sequence,
        [raw_entry(7, 2, 2, 2)],
        config.max_segment_bytes,
    )
    .unwrap();
    let journal = PartitionJournals::open(&path, config).unwrap();
    let partition = journal.partition(7).await.unwrap();
    let replica = ReplicaState::open("7", &partition).await.unwrap();
    let entries = [entry(1, 4)];
    let hidden = dir.path().join("held-journal");

    fs::rename(&path, &hidden).unwrap();
    let first = replica
        .append_as_owner(&partition, "7", Epoch(4), LogPoint::default(), &entries)
        .await;
    fs::rename(&hidden, &path).unwrap();
    assert!(matches!(first, Err(ReplError::Log(LogError::Io(_)))));
    assert_eq!(partition.load_meta().await.unwrap(), None);
    assert!(partition.append(Some(LogPosition(0)), &[]).await.is_err());
    assert!(partition.reset(LogPoint::default()).await.is_err());

    replica
        .append_as_owner(&partition, "7", Epoch(4), LogPoint::default(), &entries)
        .await
        .unwrap();
    assert_eq!(partition.load_meta().await.unwrap(), Some(metadata(4)));
    assert_eq!(read_all(&partition).await, entries);
}

#[tokio::test]
async fn replay_rejects_predecessor_mismatch_after_latest_reset() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig::default();
    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journal.partition(7).await.unwrap();
    partition.save_meta(&metadata(4)).await.unwrap();
    drop((partition, journal));

    let mut raw = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    raw.append(&[raw_entry(7, 2, 1, 4)]).unwrap();
    drop(raw);

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    assert!(matches!(
        reopened.partition(7).await,
        Err(LogError::Corrupt(message)) if message.contains("predecessor epoch")
    ));
}

#[tokio::test]
async fn dropping_an_open_after_replay_releases_the_partition_view() {
    let dir = TempDir::new().unwrap();
    let journal = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let first = journal.partition(7).await.unwrap();
    first.save_meta(&metadata(4)).await.unwrap();
    first.append(None, &[entry(1, 4)]).await.unwrap();
    drop(first);

    let mut opening = Box::pin(journal.partition(7));
    {
        let _publication = journal.runtime.published.write().unwrap();
        let mut context = Context::from_waker(Waker::noop());
        assert!(opening.as_mut().poll(&mut context).is_pending());
    }
    let peer = journal.partition(8).await.unwrap();
    assert!(
        journal
            .runtime
            .read(7, |state| state.meta.is_some())
            .unwrap()
    );
    drop(opening);
    peer.append(None, &[]).await.unwrap();
    assert!(
        !journal
            .runtime
            .published
            .read()
            .unwrap()
            .partitions
            .contains_key(&7)
    );

    let reopened = journal.partition(7).await.unwrap();
    assert_eq!(read_all(&reopened).await, [entry(1, 4)]);
    drop(enqueue_append(
        &journal.runtime.queue,
        &reopened.attachment,
        None,
        vec![entry(2, 4)],
    ));
    drop(reopened);
    let reopened = journal.partition(7).await.unwrap();
    assert_eq!(read_all(&reopened).await, [entry(1, 4), entry(2, 4)]);
}

fn enqueue(
    queue: &WriteQueue<Command>,
    attachment: &Arc<Attachment>,
    operation: Operation,
) -> oneshot::Receiver<Result<(), LogError>> {
    let (reply, response) = oneshot::channel();
    queue
        .submit(WriteRequest {
            op: Command::Partition {
                attachment: Arc::clone(attachment),
                operation,
            },
            approx_bytes: 256,
            reply,
        })
        .unwrap();
    response
}

fn enqueue_append(
    queue: &WriteQueue<Command>,
    attachment: &Arc<Attachment>,
    truncate_after: Option<LogPosition>,
    entries: Vec<LogEntry>,
) -> oneshot::Receiver<Result<(), LogError>> {
    enqueue(
        queue,
        attachment,
        Operation::Write(JournalOp::Append {
            truncate_after,
            entries,
        }),
    )
}

#[tokio::test]
async fn encoding_errors_leave_other_requests_in_the_group_intact() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig::default();
    let raw = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    let published = Arc::new(RwLock::new(PublishedPartitions::default()));
    let queue = Arc::new(WriteQueue::new());
    let canceled = Arc::new(Attachment::new(9, &queue));
    drop(enqueue(&queue, &canceled, Operation::Attach));
    let [left, right] = [7, 8].map(|id| Arc::new(Attachment::new(id, &queue)));
    let setup = [&left, &right].map(|attachment| {
        [
            enqueue(&queue, attachment, Operation::Attach),
            enqueue(&queue, attachment, Operation::SaveMeta(metadata(4), None)),
        ]
    });

    // Preload the queue so every write is staged in the same group.
    let prefix = enqueue_append(&queue, &left, None, vec![entry(1, 4), entry(2, 4)]);
    let duplicate = enqueue_append(&queue, &left, None, vec![entry(2, 4)]);
    let invalid_reset = enqueue(
        &queue,
        &left,
        Operation::Write(JournalOp::Reset(LogPoint {
            position: LogPosition(0),
            epoch: Epoch(4),
        })),
    );
    let mut invalid_entry = entry(3, 5);
    invalid_entry.epoch = Epoch(4);
    let invalid_append = enqueue_append(
        &queue,
        &left,
        Some(LogPosition(1)),
        vec![entry(2, 3), invalid_entry],
    );
    let successor = enqueue_append(&queue, &left, None, vec![entry(3, 4)]);
    let peer = enqueue_append(&queue, &right, None, vec![entry(1, 4)]);
    queue.close();
    PartitionWriter::new(raw, Arc::clone(&published))
        .unwrap()
        .run(&queue, &config);
    assert!(!published.read().unwrap().partitions.contains_key(&9));

    for reply in setup.into_iter().flatten() {
        reply.await.unwrap().unwrap();
    }
    assert!(matches!(
        duplicate.await.unwrap(),
        Err(LogError::OutOfOrder {
            expected: 3,
            actual: 2
        })
    ));
    assert!(
        matches!(invalid_reset.await.unwrap(), Err(LogError::Corrupt(message)) if message.contains("STJC"))
    );
    assert!(
        matches!(invalid_append.await.unwrap(), Err(LogError::Corrupt(message)) if message.contains("shared segment entry"))
    );
    for reply in [prefix, successor, peer] {
        reply.await.unwrap().unwrap();
    }

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let left = reopened.partition(7).await.unwrap();
    let right = reopened.partition(8).await.unwrap();
    assert_eq!(
        read_all(&left).await,
        [entry(1, 4), entry(2, 4), entry(3, 4)]
    );
    assert_eq!(read_all(&right).await, [entry(1, 4)]);
}

#[tokio::test]
async fn failed_group_reports_commit_failure_for_tentative_sequence_errors() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig::default();
    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    for id in [7, 8] {
        let partition = journal.partition(id).await.unwrap();
        partition.save_meta(&metadata(4)).await.unwrap();
        partition.append(None, &[entry(1, 4)]).await.unwrap();
    }
    drop(journal);

    let raw = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    // Block creation of the new confirmed-end marker after the group is synced.
    fs::File::create(Staging::named_segment(dir.path())).unwrap();
    let queue = Arc::new(WriteQueue::new());
    let [left, right] = [7, 8].map(|id| Arc::new(Attachment::new(id, &queue)));
    let attached = [&left, &right].map(|attachment| enqueue(&queue, attachment, Operation::Attach));
    let first = enqueue_append(&queue, &left, None, vec![entry(2, 4)]);
    let duplicate = enqueue_append(&queue, &left, None, vec![entry(2, 4)]);
    let changed_expectation = enqueue_append(&queue, &left, None, vec![entry(4, 4)]);
    let same_partition = enqueue_append(&queue, &left, Some(LogPosition(1)), vec![entry(4, 4)]);
    let other_partition = enqueue_append(&queue, &right, None, vec![entry(4, 4)]);
    let barrier = enqueue_append(&queue, &left, None, vec![]);
    queue.close();
    PartitionWriter::new(raw, Arc::new(RwLock::new(PublishedPartitions::default())))
        .unwrap()
        .run(&queue, &config);

    for reply in attached {
        reply.await.unwrap().unwrap();
    }
    let Err(LogError::Io(commit_error)) = first.await.unwrap() else {
        panic!("expected marker creation to fail");
    };
    assert!(commit_error.contains("create temp segment"));
    for reply in [duplicate, changed_expectation, barrier] {
        assert!(matches!(reply.await.unwrap(), Err(LogError::Io(error)) if error == commit_error));
    }
    for reply in [same_partition, other_partition] {
        assert!(matches!(
            reply.await.unwrap(),
            Err(LogError::OutOfOrder {
                expected: 2,
                actual: 4
            })
        ));
    }

    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = reopened.partition(7).await.unwrap();
    assert_eq!(read_all(&partition).await, [entry(1, 4)]);
    partition.append(None, &[entry(2, 4)]).await.unwrap();
}

#[tokio::test]
async fn rejected_positions_leave_the_confirmed_prefix_unchanged() {
    let dir = TempDir::new().unwrap();
    let journal = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let partition = journal.partition(0).await.unwrap();
    partition.save_meta(&metadata(4)).await.unwrap();
    partition.append(None, &[entry(1, 4)]).await.unwrap();
    assert!(matches!(
        partition.append(None, &[entry(3, 4)]).await,
        Err(LogError::OutOfOrder {
            expected: 2,
            actual: 3
        })
    ));
    assert_eq!(read_all(&partition).await, [entry(1, 4)]);
    partition.append(None, &[entry(2, 4)]).await.unwrap();
    assert_eq!(read_all(&partition).await, [entry(1, 4), entry(2, 4)]);
}

#[tokio::test]
async fn promise_callback_checks_the_current_partition_and_epoch() {
    let dir = TempDir::new().unwrap();
    let journal = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let left = journal.partition(1).await.unwrap();
    let right = journal.partition(2).await.unwrap();
    left.save_meta(&metadata(5)).await.unwrap();
    right.save_meta(&metadata(7)).await.unwrap();
    left.save_meta(&metadata(4)).await.unwrap();

    let mut installed = 0;
    assert_eq!(
        left.with_promised_epoch(Epoch(5), || {
            installed += 1;
            true
        })
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        right
            .with_promised_epoch(Epoch(5), || {
                installed += 1;
                true
            })
            .unwrap(),
        Some(false)
    );
    assert_eq!(installed, 1);
}
