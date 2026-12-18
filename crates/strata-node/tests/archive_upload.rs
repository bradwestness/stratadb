use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::archive::{
    MAX_SEGMENT_BYTES, Segment, SegmentFence, SegmentUploader, UploadError, UploaderConfig,
    segment_path,
};
use strata_node::coord::RetentionClass;
use strata_node::repl::{StleHeader, StleKind, encode_stle};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Clock, Env, Epoch, LogPosition, MonoTime, Object, ObjectMeta, ObjectPath,
    ObjectStore, PutMode, Redundancy, StoreError, Stored, WallTime,
};
use tokio::sync::{Semaphore, mpsc};

#[path = "archive_upload/regressions.rs"]
mod regressions;

const TICK: Duration = Duration::from_millis(100);
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct TestClock {
    clock: ManualClock,
    sleeping: tokio::sync::Notify,
    advance_on_registration: AtomicBool,
}

impl TestClock {
    fn register_timer(&self) {
        if self.advance_on_registration.swap(false, Ordering::SeqCst) {
            self.clock.advance(TICK);
        }
    }

    async fn signal_sleep(&self, sleep: impl Future<Output = ()> + Send) {
        tokio::pin!(sleep);
        let mut started = false;
        poll_fn(|cx| {
            let poll = sleep.as_mut().poll(cx);
            if !started && poll.is_pending() {
                started = true;
                self.sleeping.notify_one();
            }
            poll
        })
        .await;
    }
}

impl Clock for TestClock {
    fn now(&self) -> MonoTime {
        self.clock.now()
    }

    fn wall(&self) -> WallTime {
        self.clock.wall()
    }

    async fn sleep(&self, duration: Duration) {
        self.register_timer();
        self.signal_sleep(self.clock.sleep(duration)).await;
    }

    async fn sleep_until(&self, deadline: MonoTime) {
        self.register_timer();
        self.signal_sleep(self.clock.sleep_until(deadline)).await;
    }
}

struct TestEnv {
    store: TestStore,
    clock: TestClock,
    transport: NoopTransport,
}

impl Env for TestEnv {
    type PrimaryStore = TestStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = TestClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut SmallRng::seed_from_u64(0))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Behavior {
    Normal,
    HoldFirst,
    AppliedButIndeterminate,
    VisibleButUnconfirmed,
    ReadbackUnavailableOnce,
    UnavailableOnce,
    CreateConflictOnce,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Create(ObjectPath),
    Conflict(ObjectPath, Bytes),
    Land(ObjectPath),
}

struct TestStore {
    inner: MemoryObjectStore,
    behavior: Behavior,
    events: mpsc::UnboundedSender<Event>,
    first_gate: Semaphore,
    attempts: AtomicUsize,
}

impl ObjectStore for TestStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let object = self.inner.get(path, range).await?;
        if matches!(
            self.behavior,
            Behavior::VisibleButUnconfirmed | Behavior::ReadbackUnavailableOnce
        ) && self.first_gate.available_permits() == 0
        {
            if self.behavior == Behavior::ReadbackUnavailableOnce {
                self.first_gate.add_permits(1);
            }
            return Err(StoreError::Unavailable(
                "injected directory sync failure".into(),
            ));
        }
        Ok(object)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        assert!(matches!(mode, PutMode::Create));
        self.events.send(Event::Create(path.clone())).unwrap();
        if path == &slot(1) && self.behavior == Behavior::HoldFirst {
            self.first_gate.acquire().await.unwrap().forget();
        }
        if self.behavior == Behavior::UnavailableOnce && attempt == 0 {
            return Err(StoreError::Unavailable("injected temporary outage".into()));
        }
        if self.behavior == Behavior::CreateConflictOnce && attempt == 0 {
            self.events
                .send(Event::Conflict(path.clone(), body))
                .unwrap();
            return Err(StoreError::Indeterminate("injected create conflict".into()));
        }
        let stored = self.inner.put(path, body, mode).await?;
        self.events.send(Event::Land(path.clone())).unwrap();
        if matches!(
            self.behavior,
            Behavior::AppliedButIndeterminate
                | Behavior::VisibleButUnconfirmed
                | Behavior::ReadbackUnavailableOnce
        ) {
            return Err(StoreError::Indeterminate("injected lost response".into()));
        }
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

fn setup(behavior: Behavior) -> (Arc<TestEnv>, mpsc::UnboundedReceiver<Event>) {
    let (events, receiver) = mpsc::unbounded_channel();
    let env = Arc::new(TestEnv {
        store: TestStore {
            inner: MemoryObjectStore::default(),
            behavior,
            events,
            first_gate: Semaphore::new(0),
            attempts: AtomicUsize::new(0),
        },
        clock: TestClock::default(),
        transport: NoopTransport,
    });
    (env, receiver)
}

fn config(max_in_flight: usize) -> UploaderConfig {
    UploaderConfig {
        generation: 7,
        retention_class: RetentionClass::Standard,
        node_id: "node-a".into(),
        node_epoch: 43,
        flush_tick: TICK,
        max_in_flight,
    }
}

fn slot(sequence: u64) -> ObjectPath {
    segment_path(7, RetentionClass::Standard, "node-a", 43, sequence).unwrap()
}

fn frame(partition_id: u64, position: u64) -> Bytes {
    encode_stle(
        &StleHeader {
            version: 1,
            kind: StleKind::Write,
            flags: 0,
            partition_id,
            epoch: Epoch(7),
            position: LogPosition(position),
            hlc_us: 20,
            prev_epoch: Epoch(7),
        },
        b"payload",
    )
    .unwrap()
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TIMEOUT, future).await.unwrap()
}

async fn next_event(events: &mut mpsc::UnboundedReceiver<Event>) -> Event {
    bounded(events.recv()).await.unwrap()
}

async fn advance_after_sleep(clock: &TestClock, duration: Duration) {
    bounded(clock.sleeping.notified()).await;
    clock.clock.advance(duration);
}

#[tokio::test]
async fn shares_one_idle_silent_tick_across_partitions() {
    let (env, mut events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let worker = tokio::spawn(uploader.run());
    env.clock.clock.advance(Duration::from_secs(300));
    let first = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    let second = handle.try_queue(Epoch(8), frame(2, 2)).unwrap();
    advance_after_sleep(&env.clock, TICK).await;
    let first = bounded(first.wait()).await.unwrap();
    let second = bounded(second.wait()).await.unwrap();
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(first.header.sequence, 1);
    assert_eq!(first.runs.len(), 2);
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));

    let object = env.store.get(&first.path, None).await.unwrap();
    let stored = Segment::decode(&object.bytes).unwrap();
    assert_eq!(stored.header, first.header);
    assert_eq!(stored.runs()[1].index().upload_epoch, Epoch(8));
    drop(handle);
    bounded(worker).await.unwrap().unwrap();
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn closing_the_queue_flushes_an_ambiguous_create_once() {
    let (env, mut events) = setup(Behavior::AppliedButIndeterminate);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let first = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    bounded(uploader.run()).await.unwrap();
    assert_eq!(bounded(first.wait()).await.unwrap().path, slot(1));
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn transient_failure_retries_the_same_sequence() {
    let (env, mut events) = setup(Behavior::UnavailableOnce);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let first = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    let worker = tokio::spawn(uploader.run());
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    assert_eq!(bounded(first.wait()).await.unwrap().path, slot(1));
    bounded(worker).await.unwrap().unwrap();
}

#[tokio::test]
async fn create_conflict_retries_the_same_bytes_after_missing_readback() {
    let (env, mut events) = setup(Behavior::CreateConflictOnce);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    drop(handle);
    let worker = tokio::spawn(uploader.run());

    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    let Event::Conflict(path, original) = next_event(&mut events).await else {
        panic!("expected a retryable create conflict");
    };
    assert_eq!(path, slot(1));
    advance_after_sleep(&env.clock, TICK).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    assert_eq!(bounded(receipt.wait()).await.unwrap().path, path);
    assert_eq!(
        env.store.inner.get(&path, None).await.unwrap().bytes,
        original
    );
    bounded(worker).await.unwrap().unwrap();
}

#[tokio::test]
async fn clock_advance_during_timer_registration_flushes_at_original_deadline() {
    let (env, _events) = setup(Behavior::Normal);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    env.clock
        .advance_on_registration
        .store(true, Ordering::SeqCst);
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap();
    let worker = tokio::spawn(uploader.run());

    assert_eq!(bounded(receipt.wait()).await.unwrap().path, slot(1));
    assert_eq!(env.clock.now(), MonoTime(100_000_000));
    drop(handle);
    bounded(worker).await.unwrap().unwrap();
}

#[tokio::test]
async fn ambiguous_create_waits_for_durable_readback() {
    let (env, mut events) = setup(Behavior::VisibleButUnconfirmed);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(1)).unwrap();
    let receipt = handle.try_queue(Epoch(7), frame(1, 1)).unwrap().wait();
    tokio::pin!(receipt);
    let worker = tokio::spawn(uploader.run());
    advance_after_sleep(&env.clock, TICK).await;

    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    bounded(env.clock.sleeping.notified()).await;
    assert!(env.store.inner.head(&slot(1)).await.is_ok());
    poll_fn(|cx| {
        assert!(receipt.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;

    env.store.first_gate.add_permits(1);
    env.clock.clock.advance(TICK);
    assert_eq!(bounded(receipt).await.unwrap().path, slot(1));
    drop(handle);
    bounded(worker).await.unwrap().unwrap();
    assert!(events.try_recv().is_err());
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

#[tokio::test]
async fn fence_at_first_gap_prevents_receipts_for_later_landed_segments() {
    let (env, mut events) = setup(Behavior::HoldFirst);
    let (handle, uploader) = SegmentUploader::new(Arc::clone(&env), config(2)).unwrap();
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
    assert_eq!(
        SegmentFence::decode(&env.store.get(&slot(1), None).await.unwrap().bytes).unwrap(),
        fence
    );
}
