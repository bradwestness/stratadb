use futures::FutureExt;
use strata_node::repl::LogRecord;
use tempfile::TempDir;

use super::*;

#[tokio::test]
async fn append_without_a_roll_does_not_lock_the_notification_channel() {
    let dir = TempDir::new().unwrap();
    let journal = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let partition = journal.partition(7).await.unwrap();
    partition
        .save_meta(&ReplicaMeta {
            promised_epoch: Epoch(1),
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    let entry = LogEntry {
        position: LogPosition(1),
        epoch: Epoch(1),
        payload: LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap(),
    };

    // Hold the internal read lock to detect any attempted channel write.
    let before = journal.runtime.rolls.borrow();
    let entries = [entry];
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        partition.append(None, &entries),
    )
    .await;
    drop(before);
    result.unwrap().unwrap();
}

#[tokio::test]
async fn segment_roll_watch_reports_confirmed_advances_across_partitions() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig {
        // One reset and one barrier fit, but two barriers do not.
        max_segment_bytes: 117,
        ..JournalConfig::default()
    };
    let journal = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = journal.partition(7).await.unwrap();
    let mut rolls = partition.trimmer().watch_segment_rolls();
    let initial = rolls.latest();
    let meta = ReplicaMeta {
        promised_epoch: Epoch(1),
        ..ReplicaMeta::default()
    };
    partition.save_meta(&meta).await.unwrap();
    let payload = LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap();
    let entry = |position| LogEntry {
        position: LogPosition(position),
        epoch: Epoch(1),
        payload: payload.clone(),
    };
    partition.append(None, &[entry(1)]).await.unwrap();
    assert_eq!(initial.get(), 1);
    assert!(rolls.changed().now_or_never().is_none());
    assert!(partition.append(None, &[entry(2), entry(3)]).await.is_err());
    assert!(rolls.changed().now_or_never().is_none());

    let peer = journal.partition(19).await.unwrap();
    peer.save_meta(&meta).await.unwrap();
    assert_eq!(rolls.latest().get(), 2);
    assert_eq!(rolls.changed().now_or_never(), Some(NonZeroU64::new(2)));

    partition.append(None, &[entry(2)]).await.unwrap();
    partition.append(None, &[entry(3)]).await.unwrap();
    partition.append(None, &[entry(4)]).await.unwrap();
    assert_eq!(rolls.changed().now_or_never(), Some(NonZeroU64::new(4)));
    let mut late = journal.trimmer().watch_segment_rolls();
    assert_eq!(late.latest().get(), 4);
    assert!(late.changed().now_or_never().is_none());

    drop((peer, partition, journal));
    assert_eq!(rolls.changed().now_or_never(), Some(None));
    let reopened = PartitionJournals::open(dir.path(), config).unwrap();
    let mut recovered = reopened.trimmer().watch_segment_rolls();
    assert_eq!(recovered.latest().get(), 4);
    assert!(recovered.changed().now_or_never().is_none());
}
