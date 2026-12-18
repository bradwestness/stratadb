use super::*;

#[tokio::test]
async fn stopping_the_uploader_wakes_a_producer_blocked_on_receipts() {
    let (log, replica) = replica(&journal()).await;
    let head = head();
    let source = ArchiveJournal::staged(&head, BARRIER, point(5, OWNER_EPOCH)).unwrap();
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let mut landed = uploader.subscribe_landed();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        point(3, OWNER_EPOCH),
        NonZeroUsize::MIN,
    )
    .unwrap();

    let mut preparing = Box::pin(queue.queue_staged(&log, &replica, &source));
    assert!(poll_once(preparing.as_mut()).await.is_pending());
    let (stop, stopping) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async { stopping.await.unwrap() }));
    advance_after_sleep(&env.clock, TICK).await;
    bounded(landed.changed()).await.unwrap();
    assert_eq!(landed.borrow().sequence, 1);

    // Leave the receipt channel full through shutdown and the producer's return.
    stop.send(()).unwrap();
    bounded(worker).await.unwrap().unwrap();
    let result = tokio::time::timeout(TIMEOUT, preparing)
        .await
        .expect("producer did not stop with the receipt queue full");
    assert!(matches!(
        result,
        Err(JournalUploadError::Upload(UploadError::Stopped))
    ));
    assert_eq!(queue.queued(), point(4, OWNER_EPOCH));
    drop(queue);

    let receipt = bounded(receipts.next()).await.unwrap().unwrap();
    assert_eq!(receipt.point, point(4, OWNER_EPOCH));
    assert_eq!(receipt.segment.path, slot(1));
    assert!(bounded(receipts.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn journal_claim_rejects_raw_submissions_from_clones() {
    let (log, replica) = replica(&journal()).await;
    replica.advance_commit_index(BARRIER).await;
    let applied = prefix(&head(), BARRIER);
    let source = ArchiveJournal::committed(&applied);
    let frames = source
        .read(&log, &replica, point(1, Epoch(1)))
        .await
        .unwrap();
    let next = &frames[0];
    assert_eq!(next.point.position, LogPosition(2));

    let (env, _events) = setup(Behavior::Normal);
    let (handle, _uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let partition = ArchivePartition::Canonical(5);
    let (queue, _receipts) = JournalUploadQueue::new(
        handle.clone(),
        partition.clone(),
        LogPoint::default(),
        NonZeroUsize::MIN,
    )
    .unwrap();

    assert!(matches!(
        handle.try_queue(source.upload_epoch(), next.bytes.clone()),
        Err(UploadError::JournalPartitionClaimed(found)) if found == partition
    ));
    assert!(matches!(
        bounded(handle.queue(source.upload_epoch(), next.bytes.clone())).await,
        Err(UploadError::JournalPartitionClaimed(found)) if found == partition
    ));
    drop(queue);
    assert!(matches!(
        handle.try_queue(source.upload_epoch(), next.bytes.clone()),
        Err(UploadError::JournalPartitionClaimed(found)) if found == partition
    ));
}

#[tokio::test]
async fn successful_raw_submission_precludes_a_journal_claim_for_its_partition() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, _uploader) = SegmentUploader::new(env, config(1)).unwrap();
    drop(handle.try_queue(Epoch(7), frame(5, 1)).unwrap());

    let open = |partition| {
        JournalUploadQueue::new(
            handle.clone(),
            ArchivePartition::Canonical(partition),
            LogPoint::default(),
            NonZeroUsize::MIN,
        )
    };
    assert!(matches!(
        open(5),
        Err(JournalUploadError::Upload(
            UploadError::RawPartitionAlreadyUsed(ArchivePartition::Canonical(5))
        ))
    ));
    assert!(open(6).is_ok());
}

#[tokio::test]
async fn raw_submission_waiting_for_capacity_cannot_bypass_a_later_claim() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    for position in 1.. {
        match handle.try_queue(Epoch(7), frame(6, position)) {
            Ok(_) => {}
            Err(UploadError::QueueFull) => break,
            Err(err) => panic!("failed to fill the uploader queue: {err}"),
        }
    }

    let mut raw = Box::pin(handle.queue(Epoch(7), frame(5, 2)));
    assert!(poll_once(raw.as_mut()).await.is_pending());
    let (queue, _receipts) = JournalUploadQueue::new(
        handle.clone(),
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::MIN,
    )
    .unwrap();

    let worker = tokio::spawn(uploader.run());
    assert!(matches!(
        bounded(raw).await,
        Err(UploadError::JournalPartitionClaimed(
            ArchivePartition::Canonical(5)
        ))
    ));
    drop(queue);
    drop(handle);
    bounded(worker).await.unwrap().unwrap();
}
