use std::sync::mpsc;

use strata_node::archive::ArchiveError;
use strata_node::repl::{LogRecord, MAX_LOG_RECORD_BYTES, STLE_VERSION_JOURNAL};

use super::*;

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

#[tokio::test]
async fn shutdown_joins_a_blocked_upload_and_stops_its_receipt() {
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let worker = tokio::spawn(uploader.run_until(async {
        stopped.await.unwrap();
    }));

    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    stop.send(()).unwrap();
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
