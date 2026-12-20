use super::*;

#[tokio::test]
async fn guarded_append_checks_the_reset_in_writer_order() {
    let dir = TempDir::new().unwrap();
    let journals = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let journal = journals.partition(7).await.unwrap();
    let epoch = Epoch(4);
    let base = LogPoint {
        position: LogPosition(3),
        epoch,
    };
    journal.save_meta(&metadata(epoch.0)).await.unwrap();
    journal.reset(base).await.unwrap();
    let original = journal
        .with_replay_anchor(|anchor| anchor)
        .unwrap()
        .unwrap()
        .unwrap();
    let entries = [entry(4, epoch.0)];
    let (reset, append) = tokio::join!(
        biased;
        journal.reset(base),
        journal.append_with_replay_anchor(&original, epoch, None, &entries),
    );
    reset.unwrap();
    assert!(matches!(append, Err(LogError::ReplayAnchorChanged)));
    assert_eq!(read_all(&journal).await, [] as [LogEntry; 0]);
    let current = journal
        .with_replay_anchor(|anchor| anchor)
        .unwrap()
        .unwrap()
        .unwrap();
    journal
        .append_with_replay_anchor(&current, epoch, None, &entries)
        .await
        .unwrap();
    assert_eq!(read_all(&journal).await, entries);
}
