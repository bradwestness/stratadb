use std::sync::mpsc;

use super::*;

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
