//! Regression tests for `strata-node::coord` covering CAS `Indeterminate` resolution,
//! A1/A6 fencing invariants, `StormGuard` startup rate limiting, bounded `OS5` reads,
//! input/codec validation, and liveness regression immunity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, DEFAULT_LIVENESS_EXPIRY, HeadCasOutcome, LivenessRecord,
    LivenessRenewer, LivenessTracker, PartitionHead, StormGuard, StormGuardConfig, TakeoverOutcome,
    archive_fence_path, attempt_takeover, cas_update_head, create_head, head_path, liveness_path,
    load_head, place_archive_fence,
};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Clock, Env, Epoch, LogDevice, MonoTime, Object, ObjectMeta, ObjectPath, ObjectStore,
    PutMode, Redundancy, ReplicaMeta, StoreError, Stored, VersionToken,
};

/// Wrapper around [`MemoryObjectStore`] that records `get` byte ranges and can inject
/// targeted read/write/prefix faults (pre-apply `Indeterminate`, write-only `Unavailable`,
/// `cluster/nodes/*` outage, or full outage).
struct FaultyRangeStore {
    inner: MemoryObjectStore,
    fail_put_indeterminate_without_apply: AtomicBool,
    fail_put_unavailable: AtomicBool,
    fail_get_unavailable: AtomicBool,
    fail_nodes_unavailable: AtomicBool,
    fail_all_unavailable: AtomicBool,
    observed_get_ranges: Mutex<Vec<Option<ByteRange>>>,
}

impl FaultyRangeStore {
    fn new() -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::MultiZone),
            fail_put_indeterminate_without_apply: AtomicBool::new(false),
            fail_put_unavailable: AtomicBool::new(false),
            fail_get_unavailable: AtomicBool::new(false),
            fail_nodes_unavailable: AtomicBool::new(false),
            fail_all_unavailable: AtomicBool::new(false),
            observed_get_ranges: Mutex::new(Vec::new()),
        }
    }

    fn set_indeterminate_no_apply(&self, enabled: bool) {
        self.fail_put_indeterminate_without_apply
            .store(enabled, Ordering::SeqCst);
    }

    fn set_put_unavailable(&self, enabled: bool) {
        self.fail_put_unavailable.store(enabled, Ordering::SeqCst);
    }

    fn set_get_unavailable(&self, enabled: bool) {
        self.fail_get_unavailable.store(enabled, Ordering::SeqCst);
    }

    fn set_nodes_unavailable(&self, enabled: bool) {
        self.fail_nodes_unavailable.store(enabled, Ordering::SeqCst);
    }

    fn set_all_unavailable(&self, enabled: bool) {
        self.fail_all_unavailable.store(enabled, Ordering::SeqCst);
    }

    fn take_get_ranges(&self) -> Vec<Option<ByteRange>> {
        let mut guard = self.observed_get_ranges.lock().expect("ranges mutex");
        std::mem::take(&mut *guard)
    }
}

impl ObjectStore for FaultyRangeStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.observed_get_ranges
            .lock()
            .expect("ranges mutex")
            .push(range.clone());
        if self.fail_all_unavailable.load(Ordering::SeqCst)
            || self.fail_get_unavailable.load(Ordering::SeqCst)
            || (self.fail_nodes_unavailable.load(Ordering::SeqCst)
                && path.as_str().starts_with("cluster/nodes/"))
        {
            return Err(StoreError::Unavailable("injected get outage".to_owned()));
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        if self.fail_all_unavailable.load(Ordering::SeqCst)
            || (self.fail_nodes_unavailable.load(Ordering::SeqCst)
                && path.as_str().starts_with("cluster/nodes/"))
        {
            return Err(StoreError::Unavailable("injected head outage".to_owned()));
        }
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if self.fail_all_unavailable.load(Ordering::SeqCst)
            || self.fail_put_unavailable.load(Ordering::SeqCst)
        {
            return Err(StoreError::Unavailable("injected put outage".to_owned()));
        }
        if self
            .fail_put_indeterminate_without_apply
            .load(Ordering::SeqCst)
        {
            return Err(StoreError::Indeterminate(
                "injected pre-apply timeout".to_owned(),
            ));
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

struct LocalEnv {
    store: FaultyRangeStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
}

impl LocalEnv {
    fn new(seed: u64) -> Self {
        Self {
            store: FaultyRangeStore::new(),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(seed)),
        }
    }
}

impl Env for LocalEnv {
    type PrimaryStore = FaultyRangeStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        &self.transport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().expect("rng mutex");
        f(&mut guard)
    }
}

#[tokio::test]
async fn cas_update_head_same_epoch_unapplied_indeterminate_is_ambiguous_not_conflict() {
    let store = FaultyRangeStore::new();
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        10,
    )
    .expect("initial");
    let tok = create_head(&store, &head).await.expect("create");

    // Same-epoch transition (next_activate): epoch stays 1, revision becomes 2.
    let activated = head.next_activate(11).expect("activate");
    assert_eq!(activated.epoch, head.epoch);
    assert_eq!(activated.revision, head.revision + 1);

    // Pre-apply Indeterminate leaves head unchanged at `tok`; must return AmbiguousWrite!
    store.set_indeterminate_no_apply(true);
    assert!(matches!(
        cas_update_head(&store, &tok, &activated).await,
        Err(CoordError::AmbiguousWrite(_))
    ));

    // Same for next_add_learner (same-epoch transition).
    let with_learner = head.next_add_learner("n3", 12).expect("add learner");
    assert!(matches!(
        cas_update_head(&store, &tok, &with_learner).await,
        Err(CoordError::AmbiguousWrite(_))
    ));

    // Once another writer actually moves the token, Indeterminate resolves to Conflict.
    store.set_indeterminate_no_apply(false);
    let _ = cas_update_head(&store, &tok, &with_learner)
        .await
        .expect("learner committed");
    store.set_indeterminate_no_apply(true);
    assert!(matches!(
        cas_update_head(&store, &tok, &activated).await,
        Ok(HeadCasOutcome::Conflict { current, .. }) if current == with_learner
    ));
}

#[tokio::test]
async fn create_and_cas_indeterminate_propagate_codec_and_check_full_equality() {
    let store = FaultyRangeStore::new();
    let head_a = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        77,
    )
    .expect("head_a");
    let tok = create_head(&store, &head_a).await.expect("create a");

    // Different replicas with identical (partition_id, epoch, revision, owner, write_nonce)
    // must NOT falsely resolve as Committed on Indeterminate create_head.
    let head_b = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n3".to_owned()]),
        77,
    )
    .expect("head_b");
    store.set_indeterminate_no_apply(true);
    assert!(matches!(
        create_head(&store, &head_b).await,
        Err(CoordError::HeadAlreadyExists(ref pid)) if pid == "p0"
    ));

    // Corrupt stored head JSON: Indeterminate on both create_head and cas_update_head MUST
    // propagate CoordError::Codec rather than masking corruption as AmbiguousWrite.
    store.set_indeterminate_no_apply(false);
    let path = head_path("p0").expect("path");
    let _ = store
        .put(
            &path,
            Bytes::from_static(b"{corrupt-json"),
            PutMode::Update(tok.clone()),
        )
        .await
        .expect("overwrite corrupt");
    store.set_indeterminate_no_apply(true);
    assert!(matches!(
        create_head(&store, &head_a).await,
        Err(CoordError::Codec(_))
    ));
    let next = head_a.next_activate(78).expect("activate");
    assert!(matches!(
        cas_update_head(&store, &tok, &next).await,
        Err(CoordError::Codec(_))
    ));
}

#[tokio::test]
async fn liveness_renewer_indeterminate_create_does_not_false_match_existing_record() {
    let env = LocalEnv::new(42);
    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    let tok1 = r1.renew(&env).await.expect("r1 create");
    assert_eq!(r1.heartbeat_seq(), 1);

    // Fresh renewer with same incarnation=1 and heartbeat_seq=0 attempts PutMode::Create
    // which returns pre-apply Indeterminate; different write_nonce must reject false match!
    let mut r1_fresh = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1_fresh");
    env.store.set_indeterminate_no_apply(true);
    assert!(matches!(
        r1_fresh.renew(&env).await,
        Err(CoordError::AmbiguousWrite(_))
    ));
    assert_eq!(r1_fresh.last_token(), Some(&tok1));
}

#[test]
fn liveness_tracker_observe_ignores_regressed_incarnation_and_seq() {
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let newer = LivenessRecord {
        node_id: "n1".to_owned(),
        zone: "az-a".to_owned(),
        advertise_addr: "10.0.0.99:7000".to_owned(),
        incarnation: 2,
        heartbeat_seq: 1,
        write_nonce: 100,
        wall_us: 1_000,
    };
    tracker.observe(
        newer.clone(),
        VersionToken::new("t2"),
        MonoTime(5_000_000_000),
    );

    // Regressed zombie record (incarnation=1, heartbeat_seq=99) at t=14s must be ignored.
    let zombie = LivenessRecord {
        node_id: "n1".to_owned(),
        zone: "az-a".to_owned(),
        advertise_addr: "10.0.0.1:7000".to_owned(),
        incarnation: 1,
        heartbeat_seq: 99,
        write_nonce: 101,
        wall_us: 2_000,
    };
    tracker.observe(zombie, VersionToken::new("t1"), MonoTime(14_000_000_000));

    let peer = tracker.peer("n1").expect("peer");
    assert_eq!(peer.record, newer);
    assert_eq!(peer.unchanged_since, MonoTime(5_000_000_000));
    // Expires at t=20s (15s after t=5s), proving zombie did not reset unchanged_since.
    assert!(tracker.is_expired("n1", MonoTime(20_000_000_000)));
}

#[test]
fn storm_guard_enforces_rate_limit_at_mono_time_zero_and_before_window() {
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 3,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 2,
        window: Duration::from_secs(60),
    });

    // Two takeovers at MonoTime(0) must saturate the window (never immediately evicted!).
    guard.check_allowed(MonoTime(0)).expect("attempt 1 allowed");
    guard.record_takeover_attempt(MonoTime(0));
    guard.check_allowed(MonoTime(0)).expect("attempt 2 allowed");
    guard.record_takeover_attempt(MonoTime(0));

    // 3rd attempt at MonoTime(0) MUST be blocked.
    assert!(matches!(
        guard.check_allowed(MonoTime(0)),
        Err(CoordError::StormGuardOpen { .. })
    ));

    // Still blocked at t = 15s (cooldown elapsed, but t < 60s window so both t=0 entries remain!).
    let t15 = MonoTime(15_000_000_000);
    assert!(matches!(
        guard.check_allowed(t15),
        Err(CoordError::StormGuardOpen { .. })
    ));

    // Once t >= 60s + cooldown (70s), entries recorded at t=0 are evicted and takeovers resume.
    let t70 = MonoTime(70_000_000_000);
    guard
        .check_allowed(t70)
        .expect("allowed after window + cooldown");
}

#[tokio::test]
async fn place_archive_fence_and_attempt_takeover_validate_before_mutating_state() {
    let env = LocalEnv::new(99);
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("initial degraded");
    create_head(env.primary_store(), &head)
        .await
        .expect("create");

    let fence = ArchiveFenceRef {
        survivor_node: "n1".to_owned(),
        next_seq: 42,
    };

    // place_archive_fence rejects invalid claimed_by and Epoch(0) with zero writes.
    assert!(matches!(
        place_archive_fence(env.primary_store(), "p0", &fence, "bad\"id", Epoch(2)).await,
        Err(CoordError::InvalidId { .. })
    ));
    assert!(matches!(
        place_archive_fence(env.primary_store(), "p0", &fence, "n2", Epoch(0)).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let fpath = archive_fence_path("p0", "n1", Epoch(2), 42).expect("fpath");
    assert!(env.primary_store().head(&fpath).await.is_err());

    // attempt_takeover rejects invalid self_node_id BEFORE touching log_device or placing fence.
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();
    assert!(matches!(
        attempt_takeover(
            &env,
            "bad\"id",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            Some(fence.clone()),
        )
        .await,
        Err(CoordError::InvalidId { .. })
    ));
    assert_eq!(env.log.load_meta().await.expect("meta"), None);
    assert!(env.primary_store().head(&fpath).await.is_err());

    // Valid place_archive_fence writes valid JSON parseable by serde_json.
    place_archive_fence(env.primary_store(), "p0", &fence, "n2", Epoch(2))
        .await
        .expect("valid fence");
    let obj = env
        .primary_store()
        .get(&fpath, None)
        .await
        .expect("get fence");
    let parsed: serde_json::Value =
        serde_json::from_slice(&obj.bytes).expect("fence must be valid JSON");
    assert_eq!(parsed["survivor_node"], "n1");
    assert_eq!(parsed["next_seq"], 42);
    assert_eq!(parsed["fenced_by"], "n2");
    assert_eq!(parsed["epoch"], 2);
}

#[tokio::test]
async fn validation_enforces_degraded_owner_history_advertise_addr_and_bounded_reads() {
    // 1. Single-replica head with degraded=false MUST be rejected (A5/I1 hazard).
    let mut bad_degraded =
        PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1).expect("initial");
    bad_degraded.degraded = false;
    assert!(matches!(bad_degraded.validate(), Err(CoordError::Codec(_))));

    // 2. owner_history with epoch 0, future epoch, or invalid node ID MUST be rejected.
    let mut bad_hist = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    bad_hist.owner_history.insert(0, "n1".to_owned());
    assert!(matches!(bad_hist.validate(), Err(CoordError::Codec(_))));
    bad_hist.owner_history.remove(&0);
    bad_hist.owner_history.insert(99, "n1".to_owned());
    assert!(matches!(bad_hist.validate(), Err(CoordError::Codec(_))));
    bad_hist.owner_history = BTreeMap::from([(1, "n1".to_owned())]);
    bad_hist.epoch = Epoch(2);
    bad_hist.owner_history.insert(2, "n1".to_owned());
    bad_hist.owner_history.insert(1, "../bad".to_owned());
    assert!(matches!(
        bad_hist.validate(),
        Err(CoordError::InvalidId { .. })
    ));

    // 3. LivenessRenewer rejects empty, overly long, or control-char advertise_addr.
    assert!(LivenessRenewer::new("n1", "az-a", "", 1).is_err());
    assert!(LivenessRenewer::new("n1", "az-a", "a".repeat(300), 1).is_err());
    assert!(LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000\n", 1).is_err());

    // 4. All coordination store.get calls pass a bounded OS5 ByteRange (<= 256 KiB + 1).
    let env = LocalEnv::new(55);
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(env.primary_store(), &head)
        .await
        .expect("create");
    let _ = env.store.take_get_ranges();
    let _ = load_head(env.primary_store(), "p0").await.expect("load");
    let ranges = env.store.take_get_ranges();
    assert_eq!(ranges, vec![Some(0..(256 * 1024 + 1))]);

    // Oversized head stored directly is rejected by load_head using bounded range.
    let huge_head_path = head_path("p-huge").expect("path");
    env.store
        .put(
            &huge_head_path,
            Bytes::from(vec![b'a'; 300 * 1024]),
            PutMode::Create,
        )
        .await
        .expect("put huge");
    let _ = env.store.take_get_ranges();
    assert!(matches!(
        load_head(env.primary_store(), "p-huge").await,
        Err(CoordError::Codec(_))
    ));
    let huge_ranges = env.store.take_get_ranges();
    assert_eq!(huge_ranges, vec![Some(0..(256 * 1024 + 1))]);

    // Liveness poll_all also passes bounded ByteRange on get.
    let mut r1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("r1");
    r1.renew(&env).await.expect("renew");
    let _ = env.store.take_get_ranges();
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let _ = tracker
        .poll_all(env.primary_store(), env.clock())
        .await
        .expect("poll_all");
    let liveness_ranges = env.store.take_get_ranges();
    assert_eq!(liveness_ranges, vec![Some(0..(256 * 1024 + 1))]);
    let _ = liveness_path("n1").expect("liveness_path");
}

#[tokio::test]
async fn memory_log_device_save_meta_is_monotonic() {
    let log = MemoryLogDevice::new();
    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(5),
        ..ReplicaMeta::default()
    })
    .await
    .expect("save 5");
    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(3),
        ..ReplicaMeta::default()
    })
    .await
    .expect("save 3 is no-op");
    assert_eq!(
        log.load_meta().await.expect("load"),
        Some(ReplicaMeta {
            promised_epoch: Epoch(5),
            ..ReplicaMeta::default()
        })
    );
}

#[tokio::test]
async fn storm_guard_trips_on_write_only_archive_fence_outage_and_rate_limits_retries() {
    let env = LocalEnv::new(801);
    let head = PartitionHead::initial("p0", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("initial degraded");
    create_head(env.primary_store(), &head)
        .await
        .expect("create");

    let fence = ArchiveFenceRef {
        survivor_node: "n1".to_owned(),
        next_seq: 7,
    };

    // Reads (`load_head`, `poll_node`) succeed while PUTs (`place_archive_fence`) return 503.
    env.store.set_put_unavailable(true);
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 3,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 10,
        window: Duration::from_secs(60),
    });

    for expected_failures in 1..=3_u32 {
        assert!(matches!(
            attempt_takeover(
                &env,
                "n2",
                "p0",
                &mut tracker,
                &mut guard,
                Duration::ZERO,
                Some(fence.clone()),
            )
            .await,
            Err(CoordError::Store(StoreError::Unavailable(_)))
        ));
        assert_eq!(guard.consecutive_failures(), expected_failures);
    }
    assert!(guard.is_open(env.clock().now()));
    assert!(matches!(
        attempt_takeover(
            &env,
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            Some(fence.clone()),
        )
        .await,
        Err(CoordError::StormGuardOpen {
            consecutive_failures: 3,
            ..
        })
    ));

    // Also verify failing archive-fence writes are bounded by max_takeovers_per_window.
    let mut rate_guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 10,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 2,
        window: Duration::from_secs(60),
    });
    for _ in 0..2 {
        assert!(matches!(
            attempt_takeover(
                &env,
                "n2",
                "p0",
                &mut tracker,
                &mut rate_guard,
                Duration::ZERO,
                Some(fence.clone()),
            )
            .await,
            Err(CoordError::Store(StoreError::Unavailable(_)))
        ));
    }
    assert!(matches!(
        attempt_takeover(
            &env,
            "n2",
            "p0",
            &mut tracker,
            &mut rate_guard,
            Duration::ZERO,
            Some(fence),
        )
        .await,
        Err(CoordError::StormGuardOpen { .. })
    ));
}

#[tokio::test]
async fn storm_guard_trips_on_liveness_prefix_outage_while_head_reads_succeed() {
    let env = LocalEnv::new(802);
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(env.primary_store(), &head)
        .await
        .expect("create");

    // `GET partitions/p0/head` succeeds while `HEAD/GET cluster/nodes/n1` returns Unavailable.
    env.store.set_nodes_unavailable(true);
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 3,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 10,
        window: Duration::from_secs(60),
    });

    for expected_failures in 1..=3_u32 {
        assert!(matches!(
            attempt_takeover(
                &env,
                "n2",
                "p0",
                &mut tracker,
                &mut guard,
                Duration::ZERO,
                None,
            )
            .await,
            Err(CoordError::Store(StoreError::Unavailable(_)))
        ));
        assert_eq!(guard.consecutive_failures(), expected_failures);
    }
    assert!(guard.is_open(env.clock().now()));
    assert!(matches!(
        attempt_takeover(
            &env,
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None,
        )
        .await,
        Err(CoordError::StormGuardOpen {
            consecutive_failures: 3,
            ..
        })
    ));
}

#[tokio::test]
async fn storm_guard_half_open_probe_retrips_when_reads_recover_but_writes_still_fail() {
    let env = LocalEnv::new(803);
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    create_head(env.primary_store(), &head)
        .await
        .expect("create");

    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::new(StormGuardConfig {
        failure_threshold: 3,
        cooldown: Duration::from_secs(10),
        max_takeovers_per_window: 10,
        window: Duration::from_secs(60),
    });

    // 1. Trip breaker via full outage.
    env.store.set_all_unavailable(true);
    for _ in 0..3 {
        assert!(matches!(
            attempt_takeover(
                &env,
                "n2",
                "p0",
                &mut tracker,
                &mut guard,
                Duration::ZERO,
                None,
            )
            .await,
            Err(CoordError::Store(StoreError::Unavailable(_)))
        ));
    }
    assert!(guard.is_open(env.clock().now()));
    assert_eq!(guard.consecutive_failures(), 3);

    // 2. Cooldown expires; reads recover while PUTs (cas_update_head) are still failing.
    env.clock.advance(Duration::from_secs(11));
    env.store.set_all_unavailable(false);
    env.store.set_indeterminate_no_apply(true);

    // Single half-open probe fails with AmbiguousWrite and MUST immediately re-open the breaker.
    assert!(matches!(
        attempt_takeover(
            &env,
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None,
        )
        .await,
        Err(CoordError::AmbiguousWrite(_))
    ));
    assert_eq!(guard.consecutive_failures(), 4);
    assert!(guard.is_open(env.clock().now()));
    assert!(matches!(
        attempt_takeover(
            &env,
            "n2",
            "p0",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None,
        )
        .await,
        Err(CoordError::StormGuardOpen {
            consecutive_failures: 4,
            ..
        })
    ));

    // 3. Cooldown expires again and writes recover -> takeover succeeds and resets failure count.
    env.clock.advance(Duration::from_secs(11));
    env.store.set_indeterminate_no_apply(false);
    let out = attempt_takeover(
        &env,
        "n2",
        "p0",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        None,
    )
    .await
    .expect("takeover succeeds after full recovery");
    assert!(matches!(out, TakeoverOutcome::Won { head, .. } if head.epoch == Epoch(2)));
    assert_eq!(guard.consecutive_failures(), 0);
    assert!(!guard.is_open(env.clock().now()));
}

#[tokio::test]
async fn cas_update_head_precondition_with_unavailable_reload_returns_ambiguous_write() {
    let env = LocalEnv::new(105);
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let stale_tok = create_head(env.primary_store(), &head)
        .await
        .expect("create");

    // Another writer advances the head, invalidating `stale_tok`.
    let head2 = head.next_takeover("n2", 2, None).expect("e2");
    cas_update_head(env.primary_store(), &stale_tok, &head2)
        .await
        .expect("e2 cas");

    // Inject transient GET outage so the follow-up load_head after Precondition fails.
    env.store.set_get_unavailable(true);
    let stale_proposal = head.next_shrink_degraded("n1", 3).expect("shrink");
    assert!(matches!(
        cas_update_head(env.primary_store(), &stale_tok, &stale_proposal).await,
        Err(CoordError::AmbiguousWrite(_))
    ));
}

#[tokio::test]
async fn place_archive_fence_separates_epochs_and_verifies_existing_content() {
    let env = LocalEnv::new(106);
    let fence = ArchiveFenceRef {
        survivor_node: "n1".to_owned(),
        next_seq: 6,
    };

    // Distinct epochs at identical (survivor_node, next_seq) write distinct fence objects.
    place_archive_fence(env.primary_store(), "p0", &fence, "n3", Epoch(3))
        .await
        .expect("epoch 3 fence");
    place_archive_fence(env.primary_store(), "p0", &fence, "n4", Epoch(5))
        .await
        .expect("epoch 5 fence");

    let path3 = archive_fence_path("p0", "n1", Epoch(3), 6).expect("path3");
    let path5 = archive_fence_path("p0", "n1", Epoch(5), 6).expect("path5");
    assert_ne!(path3, path5);
    let obj5 = env.primary_store().get(&path5, None).await.expect("get5");
    let parsed5: serde_json::Value = serde_json::from_slice(&obj5.bytes).expect("json5");
    assert_eq!(parsed5["epoch"], 5);
    assert_eq!(parsed5["fenced_by"], "n4");

    // Re-placing the exact same epoch+seq fence succeeds via AlreadyExists verification.
    place_archive_fence(env.primary_store(), "p0", &fence, "n5", Epoch(5))
        .await
        .expect("idempotent same-epoch fence");

    // Corrupt/lower-epoch content at the target path MUST fail verification instead of silently succeeding.
    let path7 = archive_fence_path("p0", "n1", Epoch(7), 6).expect("path7");
    let bogus =
        Bytes::from_static(br#"{"survivor_node":"n1","next_seq":6,"fenced_by":"n3","epoch":3}"#);
    env.primary_store()
        .put(&path7, bogus, PutMode::Create)
        .await
        .expect("seed bogus lower-epoch fence");
    assert!(matches!(
        place_archive_fence(env.primary_store(), "p0", &fence, "n4", Epoch(7)).await,
        Err(CoordError::Codec(_))
    ));
}
