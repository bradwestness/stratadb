//! Deterministic simulation tests for `memory-object` warm followers (`O2`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::coord::{
    DEFAULT_LIVENESS_EXPIRY, LivenessRecord, LivenessRenewer, LivenessTracker, PartitionHead,
    RetentionClass, create_head,
};
use strata_node::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion, PreviousDocSnapshot,
};
use strata_node::oblog::{
    DEFAULT_MEMORY_OBJECT_FOLLOWERS, MAX_MEMORY_OBJECT_FOLLOWERS, OblogConfig, OblogFollower,
    OblogOwner, select_oblog_takeover_order, takeover_oblog_partition,
};
use strata_node::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{
    ByteRange, Env, Epoch, LogPosition, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode,
    Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

const GEN: NonZeroU64 = NonZeroU64::MIN;
const PARTITION: &str = "0000000000000002";

#[derive(Clone)]
struct HoldStore {
    inner: NodeObjectStore,
    held_suffix: Arc<Mutex<Option<String>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl HoldStore {
    fn new(inner: NodeObjectStore) -> Self {
        Self {
            inner,
            held_suffix: Arc::new(Mutex::new(None)),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
        }
    }

    fn hold(&self, suffix: &str) {
        *self.held_suffix.lock().unwrap() = Some(suffix.to_owned());
    }

    fn release(&self) {
        *self.held_suffix.lock().unwrap() = None;
        self.release.notify_waiters();
    }
}

impl ObjectStore for HoldStore {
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
            .is_some_and(|s| path.as_str().ends_with(s));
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
                .is_some_and(|s| path.as_str().ends_with(s))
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

struct HoldEnv {
    sim: SimEnv,
    store: HoldStore,
}

impl Env for HoldEnv {
    type PrimaryStore = HoldStore;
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

fn doc_put_payload(key_name: &str, json: &'static [u8], hlc_us: i64) -> Bytes {
    let key = encode_tuple(&[KeyElement::str(key_name)]).unwrap();
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: hlc_us,
        mutations: vec![CommittedMutation::Put {
            key,
            new_json: Bytes::from_static(json),
            previous: None,
            expiry: strata_node::doc::DocumentExpiry::default(),
        }],
    };
    rec.encode().unwrap()
}

fn doc_delete_payload(key_name: &str, prev: DocumentVersion, hlc_us: i64) -> Bytes {
    let key = encode_tuple(&[KeyElement::str(key_name)]).unwrap();
    let rec = DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: hlc_us,
        mutations: vec![CommittedMutation::Delete {
            key,
            previous: PreviousDocSnapshot {
                json: Bytes::from_static(br#"{"v":1}"#),
                version: prev,
                updated_at_micros: 100,
                expiry: strata_node::doc::DocumentExpiry::default(),
            },
            reason: strata_node::doc::DeleteReason::default(),
        }],
    };
    rec.encode().unwrap()
}

async fn advance(store: &SimObjectStore, dur: Duration) {
    tokio::task::yield_now().await;
    store.world_clock().advance(dur);
    tokio::task::yield_now().await;
}

async fn renew_live(env: &SimEnv, node_id: &str, zone: &str) -> (String, LivenessRecord) {
    let mut r = LivenessRenewer::new(node_id, zone, format!("127.0.0.1:{node_id}"), 1).unwrap();
    r.renew(env).await.unwrap();
    let mut t = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    t.poll_node(env.primary_store(), node_id, env.clock())
        .await
        .unwrap();
    (node_id.to_owned(), t.peer(node_id).unwrap().record.clone())
}

#[tokio::test]
async fn o2_warm_follower_serves_only_committed_writes_and_never_blocks_owner_commits() {
    assert_eq!(DEFAULT_MEMORY_OBJECT_FOLLOWERS, 1);
    assert_eq!(MAX_MEMORY_OBJECT_FOLLOWERS, 2);

    let store = Arc::new(SimObjectStore::new(7201, Redundancy::MultiZone));
    let sim1 = SimEnv::for_node("n1", "az-a", 7202, &store, false);
    let gate = HoldStore::new(sim1.primary_store().clone());
    let env1 = Arc::new(HoldEnv {
        sim: sim1,
        store: gate.clone(),
    });

    let cfg = OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    };
    let (h1, u1) = cfg
        .spawn_uploader(
            Arc::clone(&env1),
            GEN,
            "n1",
            NonZeroU64::MIN,
            Some(PARTITION),
        )
        .unwrap();
    let u1_task = tokio::spawn(u1.run());

    let head = PartitionHead::initial_stateless(
        PARTITION,
        "n1",
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec!["n2".into()],
        1,
    )
    .unwrap();
    let token = create_head(env1.primary_store(), &head).await.unwrap();
    let mut owner = OblogOwner::new("n1", NonZeroU64::MIN, head, token, h1, Vec::new()).unwrap();

    let mut live_rx = owner.subscribe_committed();
    let clock_task = {
        let s = Arc::clone(&store);
        tokio::spawn(async move {
            for _ in 0..20 {
                advance(&s, Duration::from_millis(30)).await;
            }
        })
    };
    // Owner activates and commits even while NO follower is connected (non-quorum!).
    owner.activate(env1.as_ref()).await.unwrap();
    owner
        .commit_batch(
            env1.as_ref(),
            vec![doc_put_payload("alpha", br#"{"v":1}"#, 100)],
        )
        .await
        .unwrap();
    clock_task.await.unwrap();

    // Warm follower catches up and serves sub-ms eventual read with zero object-store reads.
    let mut follower = OblogFollower::new(PARTITION).unwrap();
    assert_eq!(follower.catch_up_from_owner(&owner).unwrap(), 2);
    let key_alpha = encode_tuple(&[KeyElement::str("alpha")]).unwrap();
    assert_eq!(
        follower.get_eventual(&key_alpha).unwrap().json,
        Bytes::from_static(br#"{"v":1}"#)
    );

    // Drain catch-up frames from live_rx and verify uncommitted in-flight writes NEVER appear!
    while live_rx.try_recv().is_ok() {}
    gate.hold("000000000003.stsg");
    let pending = owner
        .submit_batch(
            env1.as_ref(),
            vec![doc_delete_payload(
                "alpha",
                DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(2),
                },
                200,
            )],
        )
        .await
        .unwrap();
    let entered = gate.entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    advance(&store, Duration::from_millis(30)).await;
    entered.await;

    // While seq 3 is uncommitted, live_rx has nothing and follower still sees committed {"v":1}.
    assert!(live_rx.try_recv().is_err());
    assert_eq!(
        follower.get_eventual(&key_alpha).unwrap().json,
        Bytes::from_static(br#"{"v":1}"#)
    );

    // Release seq 3 -> commits, broadcasts, and follower applies the delete in order.
    gate.release();
    let committed = pending.wait().await.unwrap();
    owner.acknowledge_committed(committed);
    let live_frame = live_rx.recv().await.unwrap();
    assert!(
        follower
            .apply_committed_stle(live_frame.raw_stle, owner.commit_index())
            .unwrap()
    );
    assert!(follower.get_eventual(&key_alpha).is_none());
    assert_eq!(follower.applied_position(), LogPosition(3));

    drop(owner);
    u1_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn o2_follower_rejects_uncommitted_and_gap_frames() {
    let mut follower = OblogFollower::new(PARTITION).unwrap();
    let bad_uncommitted = encode_stle(
        &StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: 2,
            epoch: Epoch(1),
            position: LogPosition(1),
            hlc_us: 10,
            prev_epoch: Epoch(0),
        },
        b"payload",
    )
    .unwrap();
    assert!(
        follower
            .apply_committed_stle(bad_uncommitted.clone(), LogPosition(0))
            .is_err()
    );
    assert_eq!(follower.applied_position(), LogPosition(0));

    // Apply pos 1 legitimately, then verify duplicate is ignored and gap pos 3 is rejected.
    assert!(
        follower
            .apply_committed_stle(bad_uncommitted.clone(), LogPosition(1))
            .unwrap()
    );
    assert!(
        !follower
            .apply_committed_stle(bad_uncommitted, LogPosition(1))
            .unwrap()
    );
    let gap_frame = encode_stle(
        &StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: 2,
            epoch: Epoch(1),
            position: LogPosition(3),
            hlc_us: 12,
            prev_epoch: Epoch(1),
        },
        b"gap",
    )
    .unwrap();
    assert!(
        follower
            .apply_committed_stle(gap_frame, LogPosition(3))
            .is_err()
    );
}

#[tokio::test]
async fn o2_warm_followers_take_over_in_head_priority() {
    // Failover ordering prioritizes warm head.followers in head order ahead of general peers.
    let store = Arc::new(SimObjectStore::new(7203, Redundancy::MultiZone));
    let env_a = Arc::new(SimEnv::for_node("n-alpha", "az-a", 7204, &store, false));
    let env_b = Arc::new(SimEnv::for_node("n-f2", "az-b", 7205, &store, false));
    let env_c = Arc::new(SimEnv::for_node("n-f1", "az-c", 7206, &store, false));

    let head = PartitionHead::initial_stateless(
        PARTITION,
        "n-owner",
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec!["n-f1".into(), "n-f2".into()],
        1,
    )
    .unwrap();
    create_head(env_c.primary_store(), &head).await.unwrap();
    let live = BTreeMap::from([
        renew_live(&env_a, "n-alpha", "az-a").await,
        renew_live(&env_b, "n-f2", "az-b").await,
        renew_live(&env_c, "n-f1", "az-c").await,
    ]);
    assert_eq!(
        select_oblog_takeover_order(&head, &live),
        vec!["n-f1".to_owned(), "n-f2".to_owned(), "n-alpha".to_owned()]
    );

    // First-priority warm follower n-f1 takes over cleanly via first-gap STFN fence.
    let cfg = OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    };
    let (hf1, uf1) = cfg
        .spawn_uploader(
            Arc::clone(&env_c),
            GEN,
            "n-f1",
            NonZeroU64::new(2).unwrap(),
            Some(PARTITION),
        )
        .unwrap();
    let uf1_task = tokio::spawn(uf1.run());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let s = Arc::clone(&store);
    let driver = tokio::spawn(async move {
        while !flag.load(std::sync::atomic::Ordering::SeqCst) {
            advance(&s, Duration::from_millis(30)).await;
        }
    });
    let (new_owner, outcome) = takeover_oblog_partition(
        env_c.as_ref(),
        "n-f1",
        NonZeroU64::new(2).unwrap(),
        PARTITION,
        hf1,
    )
    .await
    .unwrap();
    assert_eq!(new_owner.head().owner, "n-f1");
    assert_eq!(outcome.head.epoch, Epoch(2));
    assert!(outcome.head.activated);

    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    driver.await.unwrap();
    drop(new_owner);
    uf1_task.await.unwrap().unwrap();
}
