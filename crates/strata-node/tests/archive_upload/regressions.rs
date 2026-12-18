use std::sync::mpsc;

use strata_node::archive::ArchiveError;
use strata_node::repl::{LogRecord, MAX_LOG_RECORD_BYTES, STLE_VERSION_JOURNAL};

use super::*;

#[tokio::test]
async fn resumed_uploader_requires_a_contiguous_unfenced_prefix() {
    let (env, _) = setup(Behavior::Normal);
    let mut segment =
        strata_node::archive::SegmentBuilder::new(strata_node::archive::SegmentHeader {
            sequence: 2,
            node_epoch: config(1).node_epoch,
            created_at_ms: 0,
        })
        .unwrap();
    segment.push(Epoch(7), &frame(1, 1)).unwrap();
    env.store
        .inner
        .put(&slot(2), segment.finish(), PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        SegmentUploader::resume(Arc::clone(&env), config(1), None).await,
        Err(UploadError::ResumeGap)
    ));

    let fence = SegmentFence {
        fenced_node_epoch: config(1).node_epoch,
        sequence: 1,
        fenced_by_epoch: 8,
        created_at_ms: 0,
    };
    env.store
        .inner
        .put(&slot(1), fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        SegmentUploader::resume(env, config(1), None).await,
        Err(UploadError::SlotOccupied(path)) if path == slot(1)
    ));
}

#[tokio::test]
async fn malformed_journal_write_cannot_queue_or_land() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let header = StleHeader {
        version: STLE_VERSION_JOURNAL,
        kind: StleKind::Barrier,
        flags: 0,
        partition_id: 1,
        epoch: Epoch(7),
        position: LogPosition(1),
        hlc_us: 0,
        prev_epoch: Epoch(0),
    };
    let barrier = LogRecord::Barrier {
        epoch: header.epoch,
    }
    .encode()
    .unwrap();
    let receipt = handle
        .try_queue(header.epoch, encode_stle(&header, &barrier).unwrap())
        .unwrap();
    let write = StleHeader {
        kind: StleKind::Write,
        position: LogPosition(2),
        prev_epoch: header.epoch,
        hlc_us: 20,
        ..header
    };
    let payload = LogRecord::Data {
        payload: Bytes::from_static(b"\x01"),
    }
    .encode()
    .unwrap();
    assert!(matches!(
        handle
            .queue(write.epoch, encode_stle(&write, &payload).unwrap())
            .await,
        Err(UploadError::Archive(ArchiveError::Frame(_)))
    ));

    drop(handle);
    bounded(uploader.run()).await.unwrap();
    let landed = bounded(receipt.wait()).await.unwrap();
    let object = env.store.get(&landed.path, None).await.unwrap();
    let segment = Segment::decode(&object.bytes).unwrap();
    assert_eq!(segment.runs()[0].index().last_pos, header.position);
}

#[tokio::test(flavor = "current_thread")]
async fn shutdown_publishes_a_completed_upload_before_closing_the_watch() {
    let (env, mut events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let mut landed = uploader.subscribe_landed();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle); // Flush the batch without waiting for the clock.
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = uploader.run_until(async {
        stopped.await.unwrap();
    });
    tokio::pin!(worker);
    poll_fn(|cx| {
        assert!(worker.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;

    // On this current-thread runtime the upload task returns after sending Land,
    // before the test resumes. The worker is still unpolled and cannot join it.
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    assert_eq!(landed.borrow().sequence, 0);
    stop.send(()).unwrap();
    bounded(worker).await.unwrap();

    bounded(landed.changed())
        .await
        .expect("the final landed prefix includes the completed upload");
    let prefix = *landed.borrow_and_update();
    assert_eq!(prefix.sequence, 1);
    assert_eq!(prefix.upload_epoch, Epoch(7));
    assert!(bounded(landed.changed()).await.is_err());
    assert_eq!(bounded(receipt.wait()).await.unwrap().path, slot(1));
}

#[tokio::test]
async fn shutdown_reconciles_a_durable_segment_with_its_put_response_still_pending() {
    let (env, mut events) = setup(Behavior::HoldFirstResponse);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let mut landed = uploader.subscribe_landed();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async {
        stopped.await.unwrap();
    }));

    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    assert_eq!(landed.borrow().sequence, 0);
    stop.send(()).unwrap();
    bounded(worker).await.unwrap().unwrap();

    bounded(landed.changed()).await.unwrap();
    let prefix = *landed.borrow_and_update();
    assert_eq!(prefix.sequence, 1);
    assert_eq!(prefix.upload_epoch, Epoch(7));
    assert!(bounded(landed.changed()).await.is_err());
    assert_eq!(bounded(receipt.wait()).await.unwrap().path, slot(1));
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_retries_readback_when_canceled_create_has_yet_to_commit() {
    let (env, mut events) = setup(Behavior::CommitAfterCancellation);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let mut landed = uploader.subscribe_landed();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async {
        stopped.await.unwrap();
    }));

    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    let Event::Accepted(path, bytes) = next_event(&mut events).await else {
        panic!("store did not accept the create");
    };
    stop.send(()).unwrap();
    assert_eq!(next_event(&mut events).await, Event::Missing(path.clone()));
    assert_eq!(landed.borrow().sequence, 0);
    // The accepted request commits independently after its caller was canceled.
    env.store
        .inner
        .put(&path, bytes, PutMode::Create)
        .await
        .unwrap();
    env.clock.clock.advance(TICK);

    bounded(worker).await.unwrap().unwrap();
    bounded(landed.changed()).await.unwrap();
    let prefix = *landed.borrow_and_update();
    assert_eq!(prefix.sequence, 1);
    assert_eq!(prefix.upload_epoch, Epoch(7));
    assert!(bounded(landed.changed()).await.is_err());
    assert_eq!(bounded(receipt.wait()).await.unwrap().path, path);
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_bounds_unavailable_readback_without_publishing_a_receipt() {
    let (env, mut events) = setup(Behavior::VisibleButUnconfirmed);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let mut landed = uploader.subscribe_landed();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async {
        stopped.await.unwrap();
    }));

    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    bounded(env.clock.sleeping.notified()).await;
    stop.send(()).unwrap();

    advance_after_sleep(&env.clock, Duration::from_secs(1)).await;
    bounded(worker).await.unwrap().unwrap();
    assert!(bounded(landed.changed()).await.is_err());
    assert_eq!(landed.borrow().sequence, 0);
    assert!(matches!(receipt.wait().await, Err(UploadError::Stopped)));
}

#[tokio::test]
async fn shutdown_joins_a_blocked_upload_and_stops_its_receipt() {
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async {
        stopped.await.unwrap();
    }));

    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    drop(handle);
    stop.send(()).unwrap();
    advance_after_sleep(&env.clock, Duration::from_millis(250)).await;
    bounded(worker).await.unwrap().unwrap();
    assert_eq!(
        Arc::strong_count(&env),
        1,
        "upload released its environment before shutdown returned"
    );
    assert!(matches!(receipt.wait().await, Err(UploadError::Stopped)));
    assert!(matches!(
        env.store.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn shutdown_wakes_a_producer_waiting_for_queue_capacity() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let mut position = 1;
    while handle.try_queue(Epoch(7), frame(1, position)).is_ok() {
        position += 1;
    }
    assert!(position > 1);

    let enqueue = handle.queue(Epoch(7), frame(1, position));
    tokio::pin!(enqueue);
    poll_fn(|cx| {
        assert!(enqueue.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    bounded(uploader.run_until(std::future::ready(())))
        .await
        .unwrap();
    assert!(matches!(bounded(enqueue).await, Err(UploadError::Stopped)));
}

#[tokio::test]
async fn saturated_clock_stops_create_and_readback_retries() {
    for behavior in [Behavior::UnavailableOnce, Behavior::ReadbackUnavailableOnce] {
        let (mut env, _events) = setup(behavior);
        Arc::get_mut(&mut env).unwrap().clock.clock = ManualClock::new(u64::MAX, 0);
        let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
        let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
        drop(handle);

        let result = bounded(uploader.run()).await;
        assert!(
            matches!(result, Err(UploadError::RetryDeadlineExhausted)),
            "{behavior:?} returned {result:?}"
        );
        assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
        assert!(matches!(receipt.wait().await, Err(UploadError::Stopped)));
    }
}

struct TrackedFrameOwner {
    backing: Vec<u8>,
    released: Arc<AtomicBool>,
}

impl AsRef<[u8]> for TrackedFrameOwner {
    fn as_ref(&self) -> &[u8] {
        &self.backing
    }
}

impl Drop for TrackedFrameOwner {
    fn drop(&mut self) {
        self.released.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn queued_slice_releases_large_backing_with_upload_slot_stalled() {
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let worker = tokio::spawn(uploader.run());
    let first = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));

    let exact = frame(1, 2);
    let released = Arc::new(AtomicBool::new(false));
    let mut backing = vec![0; MAX_SEGMENT_BYTES];
    backing[..exact.len()].copy_from_slice(&exact);
    let slice = Bytes::from_owner(TrackedFrameOwner {
        backing,
        released: Arc::clone(&released),
    })
    .slice(..exact.len());
    let second = handle.try_queue(Epoch(7), slice).unwrap();
    assert!(released.load(Ordering::SeqCst));

    env.store.first_gate.add_permits(1);
    drop(handle);
    assert_eq!(bounded(first.wait()).await.unwrap().path, slot(1));
    assert_eq!(bounded(second.wait()).await.unwrap().path, slot(2));
    let stored = env.store.get(&slot(2), None).await.unwrap();
    let segment = Segment::decode(&stored.bytes).unwrap();
    assert_eq!(segment.runs()[0].frames().next().unwrap(), exact);
    bounded(worker).await.unwrap().unwrap();
}

struct PausedFrameOwner {
    frame: Bytes,
    copied: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl AsRef<[u8]> for PausedFrameOwner {
    fn as_ref(&self) -> &[u8] {
        &self.frame
    }
}

impl Drop for PausedFrameOwner {
    fn drop(&mut self) {
        self.copied.send(()).unwrap();
        self.resume.recv_timeout(TIMEOUT).unwrap();
    }
}

#[tokio::test]
async fn shutdown_wakes_a_producer_waiting_for_byte_capacity() {
    assert_byte_waiter_stops(|uploader| async move {
        bounded(uploader.run_until(std::future::ready(())))
            .await
            .unwrap();
    })
    .await;
}

#[tokio::test]
async fn worker_drop_wakes_a_producer_waiting_for_byte_capacity() {
    assert_byte_waiter_stops(|uploader| async move { drop(uploader) }).await;
}

async fn assert_byte_waiter_stops<F>(stop: impl FnOnce(SegmentUploader<TestEnv>) -> F)
where
    F: Future<Output = ()>,
{
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let large_frame = encode_stle(
        &StleHeader {
            version: 1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: 1,
            epoch: Epoch(7),
            position: LogPosition(1),
            hlc_us: 20,
            prev_epoch: Epoch(7),
        },
        &vec![0; MAX_LOG_RECORD_BYTES],
    )
    .unwrap();
    assert!(large_frame.len() * 2 > MAX_SEGMENT_BYTES);
    let (copied, copying_done) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let paused_frame = Bytes::from_owner(PausedFrameOwner {
        frame: large_frame.clone(),
        copied,
        resume: paused,
    });
    let producer_handle = handle.clone();
    let producer = std::thread::spawn(move || producer_handle.try_queue(Epoch(7), paused_frame));
    copying_done.recv_timeout(TIMEOUT).unwrap();

    let enqueue = handle.queue(Epoch(7), large_frame);
    tokio::pin!(enqueue);
    let before_stop = poll_fn(|cx| Poll::Ready(enqueue.as_mut().poll(cx))).await;
    stop(uploader).await;
    let after_stop = poll_fn(|cx| Poll::Ready(enqueue.as_mut().poll(cx))).await;

    resume.send(()).unwrap();
    assert!(matches!(
        producer.join().unwrap(),
        Err(UploadError::Stopped)
    ));
    assert!(before_stop.is_pending());
    assert!(matches!(after_stop, Poll::Ready(Err(UploadError::Stopped))));
}

#[test]
fn reserved_producer_cannot_publish_after_worker_drop() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(env, config(1)).unwrap();
    let (copied, copying_done) = mpsc::channel();
    let (resume, paused) = mpsc::channel();
    let paused_frame = Bytes::from_owner(PausedFrameOwner {
        frame: frame(1, 1),
        copied,
        resume: paused,
    });

    std::thread::scope(|scope| {
        let producer = scope.spawn(|| handle.try_queue(Epoch(7), paused_frame));
        copying_done.recv_timeout(TIMEOUT).unwrap();
        drop(uploader);
        resume.send(()).unwrap();
        assert!(matches!(
            producer.join().unwrap(),
            Err(UploadError::Stopped)
        ));
    });
    assert!(matches!(
        handle.try_queue(Epoch(7), frame(1, 2)),
        Err(UploadError::Stopped)
    ));
}

#[tokio::test]
async fn fence_at_first_gap_prevents_receipts_for_later_landed_segments() {
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(2)).unwrap();
    let landed = uploader.subscribe_landed();
    let worker = tokio::spawn(uploader.run());
    let first = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));

    let second = handle.try_queue(Epoch(7), frame(1, 2)).unwrap();
    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(2)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(2)));

    let fence = SegmentFence {
        fenced_node_epoch: 43,
        sequence: 1,
        fenced_by_epoch: 8,
        created_at_ms: env.clock.wall().0 / 1000,
    };
    env.store
        .inner
        .put(&slot(1), fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();
    env.store.first_gate.add_permits(1);
    assert!(matches!(
        bounded(worker).await.unwrap(),
        Err(UploadError::SlotOccupied(path)) if path == slot(1)
    ));
    assert!(matches!(
        bounded(first.wait()).await,
        Err(UploadError::Stopped)
    ));
    assert!(matches!(
        bounded(second.wait()).await,
        Err(UploadError::Stopped)
    ));
    assert!(landed.has_changed().is_err());
    assert_eq!(landed.borrow().sequence, 0);
    assert_eq!(
        SegmentFence::decode(&env.store.get(&slot(1), None).await.unwrap().bytes).unwrap(),
        fence
    );
}
