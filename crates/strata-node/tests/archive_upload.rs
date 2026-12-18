use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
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
#[path = "archive_upload/staged.rs"]
mod staged;

const TICK: Duration = Duration::from_millis(100);
const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct TestClock {
    clock: ManualClock,
    sleeping: tokio::sync::Notify,
    upload_sleeping: tokio::sync::Notify,
    advance_on_registration: AtomicBool,
}

impl TestClock {
    fn register_timer(&self) {
        if self.advance_on_registration.swap(false, Ordering::SeqCst) {
            self.clock.advance(TICK);
        }
    }

    async fn signal_sleep(&self, sleep: impl Future<Output = ()> + Send, upload: bool) {
        tokio::pin!(sleep);
        let mut started = false;
        poll_fn(|cx| {
            let poll = sleep.as_mut().poll(cx);
            if !started && poll.is_pending() {
                started = true;
                self.sleeping.notify_one();
                if upload {
                    self.upload_sleeping.notify_one();
                }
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
        self.signal_sleep(self.clock.sleep(duration), false).await;
    }

    async fn sleep_until(&self, deadline: MonoTime) {
        self.register_timer();
        self.signal_sleep(self.clock.sleep_until(deadline), true)
            .await;
    }
}

struct TestEnv {
    store: TestStore,
    clock: TestClock,
    transport: NoopTransport,
    log: Option<MemoryLogDevice>,
    boot: Option<NonZeroU64>,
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
        self.log.as_ref()
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        (node_id == "node-a").then_some(self.boot).flatten()
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut SmallRng::seed_from_u64(0))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Behavior {
    Normal,
    HoldFirst,
    HoldFirstResponse,
    CommitAfterCancellation,
    AppliedButIndeterminate,
    VisibleButUnconfirmed,
    ReadbackUnavailableOnce,
    UnavailableOnce,
    CreateConflictOnce,
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Create(ObjectPath),
    Accepted(ObjectPath, Bytes),
    Conflict(ObjectPath, Bytes),
    Land(ObjectPath),
    Missing(ObjectPath),
}

struct TestStore {
    inner: MemoryObjectStore,
    behavior: Behavior,
    events: mpsc::UnboundedSender<Event>,
    first_gate: Semaphore,
    attempts: AtomicUsize,
    hold_resume_reads: AtomicBool,
    resume_read_count: AtomicUsize,
    resume_read_entered: tokio::sync::Notify,
    resume_read_release: Semaphore,
    hold_next_head_cas: AtomicBool,
    head_cas_entered: tokio::sync::Notify,
    head_cas_release: Semaphore,
    hold_next_legacy_put: AtomicBool,
    legacy_put_entered: tokio::sync::Notify,
    legacy_put_release: Semaphore,
}

impl TestStore {
    async fn put_metadata(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path.as_str().ends_with("/head")
            && matches!(mode, PutMode::Update(_))
            && self.hold_next_head_cas.swap(false, Ordering::SeqCst)
        {
            self.head_cas_entered.notify_one();
            self.head_cas_release.acquire().await.unwrap().forget();
        }
        if path.as_str().contains("/degraded/")
            && self.hold_next_legacy_put.swap(false, Ordering::SeqCst)
        {
            self.legacy_put_entered.notify_one();
            self.legacy_put_release.acquire().await.unwrap().forget();
        }
        self.inner.put(path, body, mode).await
    }
}

impl ObjectStore for TestStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.hold_resume_reads.load(Ordering::SeqCst) && *path == slot(2) {
            self.resume_read_count.fetch_add(1, Ordering::SeqCst);
            self.resume_read_entered.notify_one();
            self.resume_read_release.acquire().await.unwrap().forget();
        }
        let result = self.inner.get(path, range).await;
        if self.behavior == Behavior::CommitAfterCancellation
            && matches!(result, Err(StoreError::NotFound(_)))
        {
            self.events.send(Event::Missing(path.clone())).unwrap();
        }
        let object = result?;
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
        if path.as_str().split('/').nth(1) != Some("segments") {
            return self.put_metadata(path, body, mode).await;
        }
        let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
        assert!(matches!(mode, PutMode::Create));
        self.events.send(Event::Create(path.clone())).unwrap();
        if path == &slot(1) && self.behavior == Behavior::HoldFirst {
            self.first_gate.acquire().await.unwrap().forget();
        }
        if self.behavior == Behavior::CommitAfterCancellation {
            self.events
                .send(Event::Accepted(path.clone(), body))
                .unwrap();
            return std::future::pending().await;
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
        if path == &slot(1) && self.behavior == Behavior::HoldFirstResponse {
            self.first_gate.acquire().await.unwrap().forget();
        }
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
            hold_resume_reads: AtomicBool::new(false),
            resume_read_count: AtomicUsize::new(0),
            resume_read_entered: tokio::sync::Notify::new(),
            resume_read_release: Semaphore::new(0),
            hold_next_head_cas: AtomicBool::new(false),
            head_cas_entered: tokio::sync::Notify::new(),
            head_cas_release: Semaphore::new(0),
            hold_next_legacy_put: AtomicBool::new(false),
            legacy_put_entered: tokio::sync::Notify::new(),
            legacy_put_release: Semaphore::new(0),
        },
        clock: TestClock::default(),
        transport: NoopTransport,
        log: None,
        boot: None,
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
    let landed = uploader.subscribe_landed();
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
    let prefix = *landed.borrow();
    assert_eq!(prefix.sequence, first.header.sequence);
    assert_eq!(prefix.upload_epoch, Epoch(8));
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
