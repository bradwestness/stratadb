use std::pin::Pin;

use strata_node::archive::{ArchiveProgress, CatalogBuilder, UploadedSegment};

use super::*;

#[path = "queue/admission.rs"]
mod admission;

async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|ctx| Poll::Ready(future.as_mut().poll(ctx))).await
}

#[tokio::test]
async fn committed_and_staged_frames_share_one_cursor_and_wait_for_durable_receipts() {
    let (log, replica) = replica(&journal()).await;
    let head = head();
    replica.advance_commit_index(BARRIER).await;
    let (env, mut events) = setup(Behavior::HoldFirstResponse);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let applied = prefix(&head, BARRIER);
    let committed = ArchiveJournal::committed(&applied);
    assert!(queue.queue_batch(&log, &replica, &committed).await.unwrap());
    let target = point(4, OWNER_EPOCH);
    let source = ArchiveJournal::staged(&head, BARRIER, target).unwrap();
    let waiter = queue.queue_staged(&log, &replica, &source).await.unwrap();
    assert_eq!(queue.queued(), target);
    assert!(!queue.queue_batch(&log, &replica, &committed).await.unwrap());
    replica.advance_commit_index(LogPosition(5)).await;
    let later = prefix(&head, LogPosition(5));
    assert!(matches!(
        queue
            .queue_batch(&log, &replica, &ArchiveJournal::committed(&later))
            .await,
        Err(JournalUploadError::StagedPublicationPending(point)) if point == target
    ));
    drop(queue);

    let worker = tokio::spawn(uploader.run());
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let mut waiting = Box::pin(waiter.wait());
    assert!(poll_once(waiting.as_mut()).await.is_pending());
    env.store.first_gate.add_permits(1);

    for expected in 1..=4 {
        let receipt = bounded(receipts.next()).await.unwrap().unwrap();
        assert_eq!(receipt.point.position, LogPosition(expected));
        assert_eq!(receipt.segment.header.sequence, 1);
    }
    bounded(waiting).await.unwrap();
    assert!(bounded(receipts.next()).await.unwrap().is_none());
    bounded(worker).await.unwrap().unwrap();
}

#[tokio::test]
async fn cancelled_queue_and_receipt_waits_retry_without_requeueing_the_prefix() {
    let (log, replica) = replica(&journal()).await;
    let head = head();
    let source = ArchiveJournal::staged(&head, BARRIER, point(3, OWNER_EPOCH)).unwrap();
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();

    let mut preparing = Box::pin(queue.queue_staged(&log, &replica, &source));
    assert!(poll_once(preparing.as_mut()).await.is_pending());
    drop(preparing);
    assert_eq!(queue.queued(), point(2, Epoch(1)));

    let mut receiving = Box::pin(receipts.next());
    assert!(poll_once(receiving.as_mut()).await.is_pending());
    drop(receiving);
    let waiter = bounded(queue.queue_staged(&log, &replica, &source))
        .await
        .unwrap();
    drop(queue);

    let worker = tokio::spawn(uploader.run());
    for expected in 1..=3 {
        let receipt = bounded(receipts.next()).await.unwrap().unwrap();
        assert_eq!(receipt.point.position, LogPosition(expected));
    }
    bounded(waiter.wait()).await.unwrap();
    assert!(bounded(receipts.next()).await.unwrap().is_none());
    bounded(worker).await.unwrap().unwrap();
}

#[tokio::test]
async fn dropping_the_collector_wakes_a_producer_blocked_on_the_uploader() {
    let (log, replica) = replica(&journal()).await;
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let mut worker = std::pin::pin!(uploader.run());
    handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    assert!(poll_once(worker.as_mut()).await.is_pending());
    env.clock.clock.advance(TICK);
    assert!(poll_once(worker.as_mut()).await.is_pending());
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    for position in 2.. {
        match handle.try_queue(Epoch(7), frame(1, position)) {
            Ok(_) => {}
            Err(UploadError::QueueFull) => break,
            Err(err) => panic!("failed to fill the uploader queue: {err}"),
        }
    }

    let (mut queue, receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::MIN,
    )
    .unwrap();
    let head = head();
    let source = ArchiveJournal::staged(&head, BARRIER, point(3, OWNER_EPOCH)).unwrap();
    let mut preparing = Box::pin(queue.queue_staged(&log, &replica, &source));
    assert!(poll_once(preparing.as_mut()).await.is_pending());
    drop(receipts);
    assert!(matches!(
        bounded(preparing).await,
        Err(JournalUploadError::Upload(UploadError::Stopped))
    ));
    assert_eq!(queue.queued(), LogPoint::default());
}

#[tokio::test]
async fn staged_queue_rejects_the_wrong_retention_class_or_partition() {
    let (log, replica) = replica(&journal()).await;
    let (env, _events) = setup(Behavior::Normal);
    let (handle, _uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let (mut queue, _receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::MIN,
    )
    .unwrap();
    let mut wrong = head();
    wrong.retention_class = RetentionClass::Archive;
    let source = ArchiveJournal::staged(&wrong, BARRIER, point(3, OWNER_EPOCH)).unwrap();
    assert!(matches!(
        queue.queue_staged(&log, &replica, &source).await,
        Err(JournalUploadError::StreamMismatch)
    ));

    wrong.retention_class = RetentionClass::Standard;
    wrong.partition_id = "0000000000000006".to_owned();
    let source = ArchiveJournal::staged(&wrong, BARRIER, point(3, OWNER_EPOCH)).unwrap();
    assert!(matches!(
        queue.queue_staged(&log, &replica, &source).await,
        Err(JournalUploadError::StreamMismatch)
    ));
    assert_eq!(queue.queued(), LogPoint::default());
}

#[tokio::test]
async fn applied_queue_rejects_another_node_with_the_same_boot_incarnation() {
    let (log, replica) = replica(&journal()).await;
    replica.advance_commit_index(BARRIER).await;
    let applied = prefix(&head(), BARRIER);
    let (env, _events) = setup(Behavior::Normal);
    let mut wrong = config(1);
    wrong.node_id = "node-b".into();
    assert_eq!(applied.node_epoch, wrong.node_epoch);
    let (handle, _uploader) = SegmentUploader::new(env, wrong).unwrap();
    let (mut queue, _receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        LogPoint::default(),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();

    assert!(matches!(
        queue
            .queue_batch(&log, &replica, &ArchiveJournal::committed(&applied))
            .await,
        Err(JournalUploadError::StreamMismatch)
    ));
    assert_eq!(queue.queued(), LogPoint::default());
}

#[tokio::test]
async fn dropped_cursor_cannot_be_reopened_on_an_uploader_with_pending_frames() {
    let (log, replica) = replica(&journal()).await;
    let head = head();
    let source = ArchiveJournal::staged(&head, BARRIER, point(4, OWNER_EPOCH)).unwrap();
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let partition = ArchivePartition::Canonical(5);
    let limit = NonZeroUsize::new(8).unwrap();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle.clone(),
        partition.clone(),
        LogPoint::default(),
        limit,
    )
    .unwrap();
    let waiter = queue.queue_staged(&log, &replica, &source).await.unwrap();
    drop(waiter);
    drop(queue);

    assert!(matches!(
        JournalUploadQueue::new(handle.clone(), partition, LogPoint::default(), limit),
        Err(JournalUploadError::CursorAlreadyOpened)
    ));
    let other = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(6),
        LogPoint::default(),
        limit,
    )
    .unwrap();
    drop(other);
    bounded(uploader.run()).await.unwrap();
    for position in 1..=4 {
        assert_eq!(
            bounded(receipts.next())
                .await
                .unwrap()
                .unwrap()
                .point
                .position,
            LogPosition(position)
        );
    }
    assert!(bounded(receipts.next()).await.unwrap().is_none());
}

async fn regrow(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    barrier: LogPoint,
) -> PartitionHead {
    let mut token = create_head(store, head).await.unwrap();
    let learner = "node-b";
    let registered = head.next_add_learner(learner, 5).unwrap();
    let promoted = registered.next_promote_regrow(learner, 6).unwrap();
    assert_eq!(promoted.epoch, barrier.epoch);
    let successor = promoted
        .next_activate_at(7, Some(barrier.position))
        .unwrap();
    for update in [&registered, &promoted, &successor] {
        let HeadCasOutcome::Committed { token: next, .. } =
            cas_update_head(store, &token, update).await.unwrap()
        else {
            panic!("regrow head CAS lost");
        };
        token = next;
    }
    successor
}

async fn assert_regrow_replays(published: LogPosition) {
    let original = journal();
    let (log, replica) = replica(&original).await;
    let mut head = head().next_activate_at(4, Some(BARRIER)).unwrap();
    publish_through(&mut head, published);
    replica.advance_commit_index(published).await;
    let (env, mut events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        point(2, Epoch(1)),
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let source = ArchiveJournal::staged(&head, BARRIER, point(5, OWNER_EPOCH)).unwrap();
    let waiter = queue.queue_staged(&log, &replica, &source).await.unwrap();
    let mut worker = Box::pin(uploader.run());
    assert!(poll_once(worker.as_mut()).await.is_pending());
    env.clock.clock.advance(TICK);
    assert!(poll_once(worker.as_mut()).await.is_pending());
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    for position in 3..=5 {
        assert_eq!(
            bounded_after_poll(&mut worker, receipts.next())
                .await
                .unwrap()
                .unwrap()
                .point
                .position,
            LogPosition(position)
        );
    }
    drop(waiter);

    let barrier = point(6, Epoch(3));
    let successor = regrow(&env.store.inner, &head, barrier).await;
    let activation = entry(
        barrier,
        &LogRecord::Barrier {
            epoch: barrier.epoch,
        },
    );
    replica
        .append_as_owner(
            &log,
            PARTITION,
            barrier.epoch,
            point(5, OWNER_EPOCH),
            std::slice::from_ref(&activation),
        )
        .await
        .unwrap();
    replica.advance_commit_index(barrier.position).await;
    let applied = prefix(&successor, barrier.position);
    assert!(
        queue
            .queue_batch(&log, &replica, &ArchiveJournal::committed(&applied))
            .await
            .unwrap()
    );
    drop(queue);
    bounded(worker).await.unwrap();

    let first = receipts.next().await.unwrap().unwrap();
    assert_eq!(
        first.after,
        LogPoint {
            epoch: OWNER_EPOCH,
            position: published
        }
    );
    assert_eq!(first.point.position.0, published.0 + 1);
    assert_eq!(first.upload_epoch, successor.epoch);
    assert_replayed_entries(
        &env.store.inner,
        &successor,
        &first.segment,
        original[2..].iter().chain(std::iter::once(&activation)),
    )
    .await;
}

async fn assert_replayed_entries<'a>(
    store: &MemoryObjectStore,
    head: &PartitionHead,
    segment: &UploadedSegment,
    entries: impl Iterator<Item = &'a LogEntry>,
) {
    let mut catalog = CatalogBuilder::new(
        head.generation,
        &head.owner,
        head.owner_node_epoch,
        segment.header.created_at_ms,
    )
    .unwrap();
    catalog.record(segment).unwrap();
    let catalog = catalog
        .finish(&ArchiveProgress::new(head.generation))
        .unwrap();
    let mut replay = replay_landed(store, head, point(2, Epoch(1))).await;
    replay.extend_window(catalog.catalog()).unwrap();
    for expected in entries {
        let mut step = replay.next().await.unwrap();
        if matches!(step, ReplayStep::SegmentEnd { .. }) {
            step = replay.next().await.unwrap();
        }
        assert!(
            matches!(&step, ReplayStep::Entry(found) if found == expected),
            "expected position {:?}, got {step:?}",
            expected.position
        );
    }
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::SegmentEnd { .. }
    ));
    assert!(matches!(
        replay.next().await.unwrap(),
        ReplayStep::CatalogEnd
    ));
}

async fn bounded_after_poll<F, T>(worker: &mut Pin<Box<F>>, future: impl Future<Output = T>) -> T
where
    F: Future,
{
    bounded(async {
        tokio::select! {
            biased;
            result = future => result,
            _ = worker => panic!("uploader stopped while draining receipts"),
        }
    })
    .await
}

#[tokio::test]
async fn cancelled_staged_tail_is_reuploaded_after_regrow() {
    assert_regrow_replays(BARRIER).await;
}

#[tokio::test]
async fn regrow_keeps_the_published_part_of_a_partially_covered_staged_tail() {
    assert_regrow_replays(LogPosition(4)).await;
    assert_regrow_replays(LogPosition(5)).await;
}

#[tokio::test]
async fn successor_waiter_requires_a_new_receipt_after_replacing_a_staged_tail() {
    let (log, replica) = replica(&journal()).await;
    let mut head = head().next_activate_at(4, Some(BARRIER)).unwrap();
    publish_through(&mut head, BARRIER);
    replica.advance_commit_index(BARRIER).await;
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let (mut queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        point(3, OWNER_EPOCH),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();
    let source = ArchiveJournal::staged(&head, BARRIER, point(5, OWNER_EPOCH)).unwrap();
    let old = queue.queue_staged(&log, &replica, &source).await.unwrap();
    let mut worker = Box::pin(uploader.run());
    assert!(poll_once(worker.as_mut()).await.is_pending());
    env.clock.clock.advance(TICK);
    for position in 4..=5 {
        let receipt = bounded_after_poll(&mut worker, receipts.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(receipt.point.position, LogPosition(position));
    }
    bounded(old.wait()).await.unwrap();

    let successor = head.next_shrink_degraded(&head.owner, 5).unwrap();
    let target = point(4, successor.epoch);
    let activation = entry(
        target,
        &LogRecord::Barrier {
            epoch: target.epoch,
        },
    );
    replica
        .append_as_owner(
            &log,
            PARTITION,
            target.epoch,
            point(3, OWNER_EPOCH),
            &[activation],
        )
        .await
        .unwrap();
    let source = ArchiveJournal::staged(&successor, target.position, target).unwrap();
    let waiter = queue.queue_staged(&log, &replica, &source).await.unwrap();
    let mut waiting = Box::pin(waiter.wait());
    assert!(poll_once(waiting.as_mut()).await.is_pending());

    drop(queue);
    bounded(worker).await.unwrap();
    let receipt = receipts.next().await.unwrap().unwrap();
    assert_eq!(receipt.point, target);
    assert_eq!(receipt.segment.header.sequence, 2);
    bounded(waiting).await.unwrap();
}
