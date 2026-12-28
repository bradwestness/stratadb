//! Deterministic simulation tests for stateless `object` / `memory-object` object-store log (`O1`).

use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use strata_node::TierProfile;
use strata_node::coord::{PartitionHead, RetentionClass, create_head};
use strata_node::oblog::{
    DEFAULT_OBLOG_FLUSH_TICK, DEFAULT_OBLOG_MAX_IN_FLIGHT, OblogConfig, OblogError, OblogOwner,
    takeover_oblog_partition,
};
use strata_node::repl::StleKind;
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{
    ByteRange, Env, Epoch, LogPosition, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode,
    Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

const GEN: NonZeroU64 = NonZeroU64::MIN;
const PARTITION: &str = "0000000000000001";

/// Deterministic store wrapper that holds a specific object path's `Put` until released,
/// allowing later `seq` uploads to land out of order (`O1` gap test).
#[derive(Clone)]
struct GateStore {
    inner: NodeObjectStore,
    held_suffix: Arc<Mutex<Option<String>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl GateStore {
    fn new(inner: NodeObjectStore) -> Self {
        Self {
            inner,
            held_suffix: Arc::new(Mutex::new(None)),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }

    fn hold_suffix(&self, suffix: &str) {
        *self.held_suffix.lock().unwrap() = Some(suffix.to_owned());
    }

    fn release_all(&self) {
        *self.held_suffix.lock().unwrap() = None;
        self.release.notify_waiters();
    }
}

impl ObjectStore for GateStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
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
        let should_hold = self
            .held_suffix
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|suffix| path.as_str().ends_with(suffix));
        if should_hold {
            let wait = self.release.notified();
            tokio::pin!(wait);
            wait.as_mut().enable();
            self.entered.notify_waiters();
            while self
                .held_suffix
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|suffix| path.as_str().ends_with(suffix))
            {
                wait.as_mut().await;
            }
        }
        self.inner.put(path, body, mode).await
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

struct GateEnv {
    sim: SimEnv,
    store: GateStore,
}

impl Env for GateEnv {
    type PrimaryStore = GateStore;
    type Log = SimLogDevice;
    type PeerTransport = SimTransport;
    type EnvClock = SimClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.sim.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.sim.clock()
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.sim.with_rng(f)
    }
}

async fn advance_clock(store: &SimObjectStore, duration: Duration) {
    tokio::task::yield_now().await;
    store.world_clock().advance(duration);
    tokio::task::yield_now().await;
}

#[tokio::test]
async fn idle_silent_flush_tick_emits_zero_puts_and_validates_config() {
    assert_eq!(DEFAULT_OBLOG_FLUSH_TICK, Duration::from_millis(100));
    assert_eq!(DEFAULT_OBLOG_MAX_IN_FLIGHT, 4);

    let bad_low = OblogConfig {
        flush_tick: Duration::from_millis(24),
        ..OblogConfig::default()
    };
    assert!(matches!(bad_low.validate(), Err(OblogError::InvalidConfig)));
    let bad_high = OblogConfig {
        flush_tick: Duration::from_millis(1001),
        ..OblogConfig::default()
    };
    assert!(matches!(
        bad_high.validate(),
        Err(OblogError::InvalidConfig)
    ));
    let bad_inflight = OblogConfig {
        max_in_flight: 5,
        ..OblogConfig::default()
    };
    assert!(matches!(
        bad_inflight.validate(),
        Err(OblogError::InvalidConfig)
    ));

    let store = Arc::new(SimObjectStore::new(7101, Redundancy::MultiZone));
    let env = Arc::new(SimEnv::for_node("n1", "az-a", 7102, &store, false));
    let (handle, uploader) = OblogConfig::default()
        .spawn_uploader(
            Arc::clone(&env),
            GEN,
            "n1",
            NonZeroU64::MIN,
            Some(PARTITION),
        )
        .unwrap();
    let task = tokio::spawn(uploader.run());

    for _ in 0..20 {
        advance_clock(&store, Duration::from_millis(500)).await;
    }
    let seg_prefix = ObjectPath::parse("gen-1/segments").unwrap();
    let objects = env
        .primary_store()
        .list(Some(&seg_prefix), None)
        .await
        .unwrap();
    assert!(
        objects.is_empty(),
        "idle stateless uploader must emit zero PUTs"
    );

    drop(handle);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn o1_parallel_puts_commit_strictly_in_contiguous_seq_prefix_order() {
    let store = Arc::new(SimObjectStore::new(7103, Redundancy::MultiZone));
    let sim = SimEnv::for_node("n1", "az-a", 7104, &store, false);
    let gate = GateStore::new(sim.primary_store().clone());
    let env = Arc::new(GateEnv {
        sim,
        store: gate.clone(),
    });

    let cfg = OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    };
    let (handle, uploader) = cfg
        .spawn_uploader(
            Arc::clone(&env),
            GEN,
            "n1",
            NonZeroU64::MIN,
            Some(PARTITION),
        )
        .unwrap();
    let uploader_task = tokio::spawn(uploader.run());

    let head = PartitionHead::initial_stateless(
        PARTITION,
        "n1",
        NonZeroU64::MIN,
        TierProfile::Object,
        RetentionClass::Standard,
        Vec::new(),
        1,
    )
    .unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let mut owner =
        OblogOwner::new("n1", NonZeroU64::MIN, head, token, handle, Vec::new()).unwrap();

    // Unactivated owner must refuse commits until barrier activation succeeds.
    assert!(matches!(
        owner
            .commit_batch(env.as_ref(), vec![Bytes::from_static(b"early")])
            .await,
        Err(OblogError::NotActivated(Epoch(1)))
    ));

    // Activate (lands seq = 1).
    let act_task = {
        let store_ref = Arc::clone(&store);
        tokio::spawn(async move {
            for _ in 0..10 {
                advance_clock(&store_ref, Duration::from_millis(30)).await;
            }
        })
    };
    let barrier_pos = owner.activate(env.as_ref()).await.unwrap();
    act_task.await.unwrap();
    assert_eq!(barrier_pos, LogPosition(1));

    // Hold seq = 2 so seq = 3 lands out of order while seq = 2 is still in flight.
    gate.hold_suffix("000000000002.stsg");
    let p2 = owner
        .submit_batch(env.as_ref(), vec![Bytes::from_static(b"batch-2")])
        .await
        .unwrap();
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    advance_clock(&store, Duration::from_millis(30)).await;
    entered.await;

    // Submit batch 3 -> flushes into seq = 3 and lands in object storage immediately!
    let p3 = owner
        .submit_batch(env.as_ref(), vec![Bytes::from_static(b"batch-3")])
        .await
        .unwrap();
    let seq3_path = ObjectPath::parse("gen-1/segments/standard/n1/1/000000000003.stsg").unwrap();
    for _ in 0..10 {
        advance_clock(&store, Duration::from_millis(30)).await;
        if env.primary_store().head(&seq3_path).await.is_ok() {
            break;
        }
    }
    assert!(
        env.primary_store().head(&seq3_path).await.is_ok(),
        "seq 3 must have landed out of order"
    );

    // Crucial O1 invariant: despite seq 3 being durable, neither p2 nor p3 may commit across gap 2!
    let mut f2 = std::pin::pin!(p2.wait());
    let mut f3 = std::pin::pin!(p3.wait());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::future::Future::poll(f2.as_mut(), &mut cx).is_pending());
    assert!(std::future::Future::poll(f3.as_mut(), &mut cx).is_pending());

    // Release seq 2 -> contiguous prefix advances through 2 and 3, unblocking both commits!
    gate.release_all();
    let c2 = f2.await.unwrap();
    let c3 = f3.await.unwrap();
    assert_eq!(c2[0].position, LogPosition(2));
    assert_eq!(c3[0].position, LogPosition(3));
    owner.acknowledge_committed(c2);
    owner.acknowledge_committed(c3);
    assert_eq!(owner.commit_index(), LogPosition(3));

    drop(owner);
    uploader_task.await.unwrap().unwrap();
}

fn fast_oblog_config() -> OblogConfig {
    OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    }
}

fn spawn_sim_uploader(
    env: &Arc<SimEnv>,
    node_id: &str,
    boot: u64,
) -> (
    strata_node::archive::UploadHandle,
    tokio::task::JoinHandle<Result<(), strata_node::archive::UploadError>>,
) {
    let (handle, uploader) = fast_oblog_config()
        .spawn_uploader(
            Arc::clone(env),
            GEN,
            node_id,
            NonZeroU64::new(boot).unwrap(),
            Some(PARTITION),
        )
        .unwrap();
    (handle, tokio::spawn(uploader.run()))
}

fn start_clock_driver(
    store: &Arc<SimObjectStore>,
) -> (
    Arc<std::sync::atomic::AtomicBool>,
    tokio::task::JoinHandle<()>,
) {
    let driver_store = Arc::clone(store);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = tokio::spawn(async move {
        while !flag.load(std::sync::atomic::Ordering::SeqCst) {
            advance_clock(&driver_store, Duration::from_millis(30)).await;
        }
    });
    (stop, handle)
}

async fn plant_post_gap_segment(env: &SimEnv) {
    let seq2 = ObjectPath::parse("gen-1/segments/standard/n1/1/000000000002.stsg").unwrap();
    let seq4 = ObjectPath::parse("gen-1/segments/standard/n1/1/000000000004.stsg").unwrap();
    let bytes = env.primary_store().get(&seq2, None).await.unwrap().bytes;
    env.primary_store()
        .put(&seq4, bytes, PutMode::Create)
        .await
        .unwrap();
}

#[tokio::test]
async fn o1_takeover_fences_first_gap_drops_post_gap_segments_and_stops_deposed_owner() {
    let store = Arc::new(SimObjectStore::new(7105, Redundancy::MultiZone));
    let env1 = Arc::new(SimEnv::for_node("n1", "az-a", 7106, &store, false));
    let env2 = Arc::new(SimEnv::for_node("n2", "az-b", 7107, &store, false));
    let env3 = Arc::new(SimEnv::for_node("n3", "az-c", 7108, &store, false));

    let (h1, u1_task) = spawn_sim_uploader(&env1, "n1", 1);
    let head = PartitionHead::initial_stateless(
        PARTITION,
        "n1",
        NonZeroU64::new(1).unwrap(),
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec!["n2".to_owned()],
        1,
    )
    .unwrap();
    let token = create_head(env1.primary_store(), &head).await.unwrap();
    let mut owner1 = OblogOwner::new(
        "n1",
        NonZeroU64::new(1).unwrap(),
        head,
        token,
        h1,
        Vec::new(),
    )
    .unwrap();

    let (stop_driver, driver) = start_clock_driver(&store);
    owner1.activate(env1.as_ref()).await.unwrap();
    assert_eq!(
        owner1
            .commit_batch(env1.as_ref(), vec![Bytes::from_static(b"acked-1")])
            .await
            .unwrap(),
        vec![LogPosition(2)]
    );
    plant_post_gap_segment(env1.as_ref()).await;

    // Candidate n2 places STFN at first gap (seq = 3), replays [1..3), and activates epoch 2.
    let (h2, u2_task) = spawn_sim_uploader(&env2, "n2", 2);
    let (mut owner2, outcome2) = takeover_oblog_partition(
        env2.as_ref(),
        "n2",
        NonZeroU64::new(2).unwrap(),
        PARTITION,
        h2,
    )
    .await
    .unwrap();
    assert_eq!(outcome2.head.epoch, Epoch(2));
    assert!(outcome2.head.activated);
    assert_eq!(outcome2.fences_placed[0].1.sequence, 3);
    assert_eq!(outcome2.replayed_frames.len(), 2);
    assert_eq!(outcome2.barrier_position, LogPosition(3));

    // Deposed owner1 hits STFN at seq = 3 and is immediately fenced.
    let err = owner1
        .commit_batch(env1.as_ref(), vec![Bytes::from_static(b"zombie-write")])
        .await
        .unwrap_err();
    assert!(matches!(err, OblogError::Fenced));
    assert!(owner1.is_stepped_down());

    // Owner2 commits epoch-2 data, then n3 takes over to verify multi-epoch lineage replay.
    assert_eq!(
        owner2
            .commit_batch(env2.as_ref(), vec![Bytes::from_static(b"acked-2")])
            .await
            .unwrap(),
        vec![LogPosition(4)]
    );
    let (h3, u3_task) = spawn_sim_uploader(&env3, "n3", 3);
    let (owner3, outcome3) = takeover_oblog_partition(
        env3.as_ref(),
        "n3",
        NonZeroU64::new(3).unwrap(),
        PARTITION,
        h3,
    )
    .await
    .unwrap();
    let data_payloads: Vec<Bytes> = outcome3
        .replayed_frames
        .iter()
        .filter(|f| f.kind == StleKind::Write)
        .map(|f| f.payload.clone())
        .collect();
    assert_eq!(
        data_payloads,
        vec![
            Bytes::from_static(b"acked-1"),
            Bytes::from_static(b"acked-2")
        ]
    );
    assert_eq!(owner3.head().epoch, Epoch(3));

    stop_driver.store(true, std::sync::atomic::Ordering::SeqCst);
    driver.await.unwrap();
    drop(owner1);
    drop(owner2);
    drop(owner3);
    let _ = u1_task.await;
    u2_task.await.unwrap().unwrap();
    u3_task.await.unwrap().unwrap();
}
