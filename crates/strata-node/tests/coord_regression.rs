//! Regression tests for `strata-node::coord` covering CAS `Indeterminate` resolution,
//! A1/A6 fencing invariants, `StormGuard` startup rate limiting, bounded `OS5` reads,
//! input/codec validation, and liveness regression immunity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, DEFAULT_LIVENESS_EXPIRY, FreshMember, HeadCasOutcome, KeyRangeHex,
    LivenessRecord, LivenessRenewer, LivenessTracker, MAX_FRESH_MEMBERS, MAX_OWNED_LIST_LEN,
    MAX_STANDBY, NodeCapabilities, OwnerHistoryEntry, PartitionHead, PartitionState,
    RetentionClass, StormGuard, StormGuardConfig, TakeoverOutcome, TierProfile, archive_fence_path,
    attempt_takeover, cas_update_head, create_head, head_path, liveness_path, load_head,
    place_archive_fence, read_previous_liveness_incarnation,
};
use strata_node::repl::{
    PartitionOwner, ReplError, ReplicaState, compute_archive_fence, takeover_and_activate,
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
        renewed_at_ms: 1,
        capabilities: NodeCapabilities::default(),
        degraded_owned: Vec::new(),
        degraded_owned_truncated: false,
        oblog_owned: Vec::new(),
        oblog_owned_truncated: false,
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
        renewed_at_ms: 2,
        capabilities: NodeCapabilities::default(),
        degraded_owned: Vec::new(),
        degraded_owned_truncated: false,
        oblog_owned: Vec::new(),
        oblog_owned_truncated: false,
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
    bad_hist
        .owner_history
        .insert(0, OwnerHistoryEntry::new(Epoch(0), "n1"));
    assert!(matches!(bad_hist.validate(), Err(CoordError::Codec(_))));
    bad_hist.owner_history.remove(&0);
    bad_hist
        .owner_history
        .insert(99, OwnerHistoryEntry::new(Epoch(99), "n1"));
    assert!(matches!(bad_hist.validate(), Err(CoordError::Codec(_))));
    bad_hist.owner_history = BTreeMap::from([(1, OwnerHistoryEntry::new(Epoch(1), "n1"))]);
    bad_hist.epoch = Epoch(2);
    bad_hist
        .owner_history
        .insert(2, OwnerHistoryEntry::new(Epoch(2), "n1"));
    bad_hist
        .owner_history
        .insert(1, OwnerHistoryEntry::new(Epoch(1), "../bad"));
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

#[tokio::test]
async fn coordination_json_is_forward_compatible_and_tracks_rich_metadata() {
    let mut head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        11,
    )
    .expect("initial");
    head.tier_profile = TierProfile::Full;
    head.retention_class = RetentionClass::Hot;
    head.state = PartitionState::Active;
    head.fresh_members.push(FreshMember {
        node_id: "n3".to_owned(),
        node_epoch: 5,
    });
    head.range = Some(KeyRangeHex {
        min_key_hex: "00000001".to_owned(),
        max_key_hex: "00000002".to_owned(),
    });
    let activated = head
        .next_activate_at(12, Some(strata_substrate::LogPosition(42)))
        .expect("activate");
    assert_eq!(
        activated
            .owner_history
            .get(&1)
            .and_then(|e| e.first_position),
        Some(strata_substrate::LogPosition(42))
    );

    // Inject unknown future JSON fields into PartitionHead and verify clean deserialize.
    let mut head_val: serde_json::Value =
        serde_json::from_slice(&activated.to_json_bytes().expect("encode head")).expect("json");
    head_val["future_rolling_upgrade_field"] = serde_json::json!({"nested": [1, 2, 3]});
    let decoded_head = PartitionHead::from_json_bytes(&serde_json::to_vec(&head_val).expect("vec"))
        .expect("forward-compat head decode");
    assert_eq!(decoded_head, activated);

    // Shrink records removed replica in standby.
    let shrunk = activated.next_shrink_degraded("n1", 13).expect("shrink");
    assert!(shrunk.standby.contains("n2"));

    // LivenessRecord: capabilities, capped owned lists, monotonic renewed_at_ms, and forward-compat JSON.
    let env = LocalEnv::new(202);
    let mut renewer = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 7).expect("renewer");
    renewer
        .set_capabilities(NodeCapabilities::stateless(4 * 1024 * 1024 * 1024))
        .expect("stateless caps");
    let many_ids: Vec<String> = (0..(MAX_OWNED_LIST_LEN + 25))
        .map(|i| format!("p{i:04}"))
        .collect();
    renewer.set_oblog_owned(many_ids);

    let _ = renewer.renew(&env).await.expect("renew 1");
    let obj1 = env
        .primary_store()
        .get(&liveness_path("n1").expect("path"), None)
        .await
        .expect("get1");
    let rec1 = LivenessRecord::from_json_bytes(&obj1.bytes).expect("rec1");
    assert_eq!(rec1.oblog_owned.len(), MAX_OWNED_LIST_LEN);
    assert!(rec1.oblog_owned_truncated);
    assert_eq!(rec1.capabilities.log_device, "none");

    // Second renewal with identical wall clock still strictly increments renewed_at_ms.
    let _ = renewer.renew(&env).await.expect("renew 2");
    let obj2 = env
        .primary_store()
        .get(&liveness_path("n1").expect("path"), None)
        .await
        .expect("get2");
    let rec2 = LivenessRecord::from_json_bytes(&obj2.bytes).expect("rec2");
    assert!(rec2.renewed_at_ms > rec1.renewed_at_ms);

    // Inject unknown future field into LivenessRecord JSON.
    let mut live_val: serde_json::Value = serde_json::from_slice(&obj2.bytes).expect("json");
    live_val["future_liveness_metric"] = serde_json::json!(true);
    let decoded_live =
        LivenessRecord::from_json_bytes(&serde_json::to_vec(&live_val).expect("vec"))
            .expect("forward-compat liveness decode");
    assert_eq!(decoded_live, rec2);
}

#[test]
fn object_and_memory_object_activated_heads_require_a6_fence_and_transition_without_prev_quorum() {
    for profile in [TierProfile::Object, TierProfile::MemoryObject] {
        let mut head = PartitionHead::initial("p-obj", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        head.tier_profile = profile;
        head.degraded = false;
        head.validate().expect("1-replica object head valid");

        // Multi-replica Object/MemoryObject heads must fail validation.
        let mut bad_multi = head.clone();
        bad_multi.replicas.insert("n2".to_owned());
        assert!(matches!(bad_multi.validate(), Err(CoordError::Codec(_))));

        // Activating the 1-replica head succeeds.
        let activated = head.next_activate(2).expect("activate object head");
        assert!(activated.activated && !activated.degraded);

        // Learner registration and promotion are rejected on Object/MemoryObject profiles.
        assert!(matches!(
            activated.next_add_learner("n2", 3),
            Err(CoordError::InvalidTransition(_))
        ));

        // Unfenced takeover on single-replica Object/MemoryObject head MUST be rejected (A6).
        assert!(matches!(
            activated.next_takeover("n2", 3, None),
            Err(CoordError::InvalidTransition(_))
        ));

        // Fenced takeover succeeds without generating an invalid 1-replica prev_quorum.
        let fence = ArchiveFenceRef {
            survivor_node: "n1".to_owned(),
            next_seq: 9,
        };
        let taken = activated
            .next_takeover("n2", 4, Some(fence.clone()))
            .expect("fenced takeover on activated object head succeeds");
        assert_eq!(taken.epoch, Epoch(2));
        assert_eq!(taken.owner, "n2");
        assert_eq!(taken.replicas, BTreeSet::from(["n2".to_owned()]));
        assert!(!taken.degraded);
        assert!(!taken.activated);
        assert_eq!(taken.prev_quorum, None);
        assert_eq!(taken.archive_fence, Some(fence));

        // Same-owner shrink on activated 1-replica object head also succeeds cleanly.
        let shrunk = activated
            .next_shrink_degraded("n1", 5)
            .expect("shrink on activated object head succeeds");
        assert_eq!(shrunk.epoch, Epoch(2));
        assert_eq!(shrunk.prev_quorum, None);
        assert!(!shrunk.degraded);
    }
}

#[test]
fn shrink_and_takeover_preserve_or_reset_owner_node_epoch_and_validate_history_match() {
    let mut head = PartitionHead::initial(
        "p-inc",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    head.owner_node_epoch = 7;
    head.owner_history
        .insert(1, OwnerHistoryEntry::with_node_epoch(Epoch(1), "n1", 7));
    head.validate().expect("valid with matching node_epoch");

    // Validation must reject owner_history[epoch].node_epoch != head.owner_node_epoch.
    let mut mismatched = head.clone();
    mismatched.owner_node_epoch = 8;
    assert!(matches!(mismatched.validate(), Err(CoordError::Codec(_))));

    // Same-owner shrink keeps n1's owner_node_epoch.
    let same_shrink = head.next_shrink_degraded("n1", 2).expect("same shrink");
    assert_eq!(same_shrink.owner, "n1");
    assert_eq!(same_shrink.owner_node_epoch, 7);
    assert_eq!(
        same_shrink.owner_history.get(&2).map(|e| e.node_epoch),
        Some(7)
    );

    // Owner-changing shrink resets owner_node_epoch to 0 rather than inheriting n1's incarnation.
    let other_shrink = head.next_shrink_degraded("n2", 3).expect("other shrink");
    assert_eq!(other_shrink.owner, "n2");
    assert_eq!(other_shrink.owner_node_epoch, 0);
    assert_eq!(
        other_shrink.owner_history.get(&2).map(|e| e.node_epoch),
        Some(0)
    );

    // Owner-changing takeover resets owner_node_epoch to 0 by default, and *_with_node_epoch stamps it.
    let taken_default = head.next_takeover("n2", 4, None).expect("takeover default");
    assert_eq!(taken_default.owner, "n2");
    assert_eq!(taken_default.owner_node_epoch, 0);
    assert_eq!(
        taken_default.owner_history.get(&2).map(|e| e.node_epoch),
        Some(0)
    );

    let taken_explicit = head
        .next_takeover_with_node_epoch("n2", 11, 5, None)
        .expect("takeover explicit");
    assert_eq!(taken_explicit.owner, "n2");
    assert_eq!(taken_explicit.owner_node_epoch, 11);
    assert_eq!(
        taken_explicit.owner_history.get(&2).map(|e| e.node_epoch),
        Some(11)
    );
}

#[test]
fn shrink_and_takeover_clear_fresh_members_and_bound_standby_and_validate_invariants() {
    let mut head = PartitionHead::initial(
        "p-bounds",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    head = head.next_add_learner("n3", 2).expect("add learner");
    head.fresh_members.push(FreshMember {
        node_id: "n3".to_owned(),
        node_epoch: 5,
    });
    head.validate().expect("valid with learner + fresh_member");

    // Both shrink and takeover must clear learners AND fresh_members so no stale entries leak.
    let shrunk = head.next_shrink_degraded("n1", 3).expect("shrink");
    assert!(shrunk.learners.is_empty());
    assert_eq!(shrunk.fresh_members, Vec::new());

    let taken = head.next_takeover("n2", 4, None).expect("takeover");
    assert!(taken.learners.is_empty());
    assert_eq!(taken.fresh_members, Vec::new());

    // Repeated takeovers across > MAX_STANDBY unique node IDs keep standby bounded and valid.
    let mut rolling = PartitionHead::initial(
        "p-roll",
        "node-000",
        BTreeSet::from(["node-000".to_owned(), "node-001".to_owned()]),
        10,
    )
    .expect("initial rolling");
    for i in 2..(MAX_STANDBY + 20) {
        let new_owner = format!("node-{i:03}");
        let prev_owner = rolling.owner.clone();
        let fence = rolling.degraded.then(|| ArchiveFenceRef {
            survivor_node: prev_owner.clone(),
            next_seq: i as u64,
        });
        rolling = rolling
            .next_takeover(new_owner, 10 + i as u64, fence)
            .expect("bounded rolling takeover");
        assert!(rolling.standby.len() <= MAX_STANDBY);
        assert!(rolling.standby.contains(&prev_owner));
        assert!(!rolling.standby.contains(&rolling.owner));
    }
    let encoded = rolling.to_json_bytes().expect("bounded head encodes");
    assert_eq!(
        PartitionHead::from_json_bytes(&encoded).expect("roundtrip"),
        rolling
    );

    // Validation rejects standby overlap with replicas, excess standby, excess/duplicate fresh_members.
    let mut overlap = shrunk.clone();
    overlap.standby.insert("n1".to_owned());
    assert!(matches!(overlap.validate(), Err(CoordError::Codec(_))));

    let mut too_many_standby = shrunk.clone();
    for i in 0..=MAX_STANDBY {
        too_many_standby.standby.insert(format!("sb-{i:03}"));
    }
    assert!(matches!(
        too_many_standby.validate(),
        Err(CoordError::Codec(_))
    ));

    let mut dup_fresh = shrunk.clone();
    dup_fresh.fresh_members.push(FreshMember {
        node_id: "n9".to_owned(),
        node_epoch: 1,
    });
    dup_fresh.fresh_members.push(FreshMember {
        node_id: "n9".to_owned(),
        node_epoch: 2,
    });
    assert!(matches!(dup_fresh.validate(), Err(CoordError::Codec(_))));

    let mut too_many_fresh = shrunk;
    for i in 0..=MAX_FRESH_MEMBERS {
        too_many_fresh.fresh_members.push(FreshMember {
            node_id: format!("fm-{i:03}"),
            node_epoch: 1,
        });
    }
    assert!(matches!(
        too_many_fresh.validate(),
        Err(CoordError::Codec(_))
    ));
}

type JsonMutation = (&'static str, fn(&mut serde_json::Value));

#[test]
fn head_from_json_bytes_maps_corrupt_identifiers_to_codec() {
    let base_head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial head");
    let base_val: serde_json::Value =
        serde_json::from_slice(&base_head.to_json_bytes().expect("encode head")).expect("json");

    let head_mutations: &[JsonMutation] = &[
        ("empty owner", |v| {
            v["owner"] = serde_json::json!("");
            v["replicas"] = serde_json::json!(["", "n2"]);
            v["owner_history"]["1"]["node_id"] = serde_json::json!("");
        }),
        ("slash in owner", |v| {
            v["owner"] = serde_json::json!("n/1");
            v["replicas"] = serde_json::json!(["n/1", "n2"]);
            v["owner_history"]["1"]["node_id"] = serde_json::json!("n/1");
        }),
        ("corrupt standby", |v| {
            v["standby"] = serde_json::json!(["../evil"]);
        }),
        ("corrupt fresh_members", |v| {
            v["fresh_members"] = serde_json::json!([{"node_id": "bad/node", "node_epoch": 1}]);
        }),
        ("corrupt followers", |v| {
            v["followers"] = serde_json::json!(["bad/follower"]);
        }),
        ("corrupt archive_fence", |v| {
            v["archive_fence"] = serde_json::json!({"survivor_node": "n/1", "next_seq": 1});
        }),
        ("corrupt prev_quorum", |v| {
            v["epoch"] = serde_json::json!(2);
            v["owner_history"]["2"] = serde_json::json!({
                "partition_epoch": 2,
                "node_id": "n1",
                "node_epoch": 0
            });
            v["prev_quorum"] = serde_json::json!({"epoch": 1, "replicas": ["n1", "bad/r"]});
        }),
    ];
    for &(label, mutate) in head_mutations {
        let mut mutated = base_val.clone();
        mutate(&mut mutated);
        let bytes = serde_json::to_vec(&mutated).expect("serialize");
        let err = PartitionHead::from_json_bytes(&bytes)
            .expect_err(&format!("expected error for {label}"));
        assert!(
            matches!(err, CoordError::Codec(_)),
            "{label}: expected CoordError::Codec, got {err:?}"
        );
    }

    // Direct caller-supplied bad IDs still return CoordError::InvalidId.
    assert!(matches!(
        PartitionHead::initial("bad/pid", "n1", BTreeSet::from(["n1".to_owned()]), 1),
        Err(CoordError::InvalidId { .. })
    ));
}

#[tokio::test]
async fn liveness_from_json_bytes_maps_corrupt_identifiers_to_codec() {
    let env = LocalEnv::new(303);
    let mut renewer = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 1).expect("renewer");
    let _ = renewer.renew(&env).await.expect("renew");
    let lpath = liveness_path("n1").expect("liveness path");
    let live_obj = env
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get liveness");
    let live_val: serde_json::Value = serde_json::from_slice(&live_obj.bytes).expect("json");

    let live_mutations: &[JsonMutation] = &[
        ("empty node_id", |v| v["node_id"] = serde_json::json!("")),
        ("slash in zone", |v| v["zone"] = serde_json::json!("az/a")),
        ("corrupt degraded_owned", |v| {
            v["degraded_owned"] = serde_json::json!(["../p0"]);
        }),
        ("corrupt oblog_owned", |v| {
            v["oblog_owned"] = serde_json::json!(["p/1"]);
        }),
    ];
    for &(label, mutate) in live_mutations {
        let mut mutated = live_val.clone();
        mutate(&mut mutated);
        let bytes = serde_json::to_vec(&mutated).expect("serialize");
        let err = LivenessRecord::from_json_bytes(&bytes)
            .expect_err(&format!("expected error for {label}"));
        assert!(
            matches!(err, CoordError::Codec(_)),
            "{label}: expected CoordError::Codec, got {err:?}"
        );
    }

    // Storing a liveness record with a corrupted zone causes LivenessTracker::poll_node to return
    // CoordError::Codec (the variant next_boot_incarnation recovers from).
    let mut corrupt_live = live_val;
    corrupt_live["zone"] = serde_json::json!("az/corrupt");
    env.primary_store()
        .put(
            &lpath,
            Bytes::from(serde_json::to_vec(&corrupt_live).expect("vec")),
            PutMode::Update(live_obj.token),
        )
        .await
        .expect("overwrite corrupt liveness");
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let poll_err = tracker
        .poll_node(env.primary_store(), "n1", env.clock())
        .await
        .expect_err("corrupt liveness must fail poll_node");
    assert!(
        matches!(poll_err, CoordError::Codec(_)),
        "expected CoordError::Codec from poll_node, got {poll_err:?}"
    );

    // Direct caller-supplied bad IDs still return CoordError::InvalidId.
    assert!(matches!(
        LivenessRenewer::new("bad/node", "az-a", "10.0.0.1:7400", 1),
        Err(CoordError::InvalidId { .. })
    ));
}

#[tokio::test]
async fn terminal_split_and_dropped_heads_reject_all_transitions_and_takeover() {
    for terminal_state in [PartitionState::Split, PartitionState::Dropped] {
        let mut head = PartitionHead::initial(
            "p-term",
            "n1",
            BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            1,
        )
        .expect("initial");
        head = head.next_add_learner("n3", 2).expect("add learner");
        head.state = terminal_state;
        head.validate()
            .expect("terminal head itself is valid JSON state");

        assert!(matches!(
            head.next_activate(3),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_activate_at(3, Some(strata_substrate::LogPosition(1))),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_shrink_degraded("n1", 4),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_takeover("n2", 5, None),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_add_learner("n4", 6),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_remove_learner("n3", 7),
            Err(CoordError::InvalidTransition(_))
        ));
        assert!(matches!(
            head.next_promote_regrow("n3", 8),
            Err(CoordError::InvalidTransition(_))
        ));

        // End-to-end attempt_takeover also fails closed on Split/Dropped heads without writing.
        let env = LocalEnv::new(404);
        create_head(env.primary_store(), &head)
            .await
            .expect("create terminal head");
        let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
        let mut guard = StormGuard::default();
        let err = attempt_takeover(
            &env,
            "n2",
            "p-term",
            &mut tracker,
            &mut guard,
            Duration::ZERO,
            None,
        )
        .await
        .expect_err("takeover on terminal head must fail");
        assert!(matches!(err, CoordError::InvalidTransition(_)));
        let (reloaded, _) = load_head(env.primary_store(), "p-term")
            .await
            .expect("reload");
        assert_eq!(reloaded.epoch, Epoch(1));
        assert_eq!(reloaded.state, terminal_state);
    }
}

#[tokio::test]
async fn non_full_profiles_and_terminal_states_fail_closed_in_failover_and_owner() {
    let env = LocalEnv::new(505);
    let replica = Arc::new(
        ReplicaState::open("p-obj", env.log_device().expect("log"))
            .await
            .expect("open replica"),
    );

    for profile in [TierProfile::Object, TierProfile::MemoryObject] {
        let mut head = PartitionHead::initial("p-obj", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        head.tier_profile = profile;
        head.degraded = false;
        head.validate().expect("valid object-profile head");

        // compute_archive_fence must fail closed explicitly (never return Ok(None)).
        let fence_err = compute_archive_fence(env.primary_store(), &head)
            .await
            .expect_err("non-Full compute_archive_fence must fail closed");
        assert!(
            matches!(&fence_err, ReplError::Coord(CoordError::InvalidTransition(msg)) if msg.contains("oblog")),
            "expected explicit oblog InvalidTransition for {profile:?}, got {fence_err:?}"
        );

        // PartitionOwner::new must refuse non-Full heads so it cannot silently commit locally.
        let owner_err = PartitionOwner::new(
            "n1",
            head.clone(),
            VersionToken::new("t1"),
            Arc::clone(&replica),
        )
        .err()
        .expect("PartitionOwner::new must reject non-Full profile");
        assert!(
            matches!(&owner_err, ReplError::InvalidRequest(msg) if msg.contains("oblog")),
            "expected explicit InvalidRequest for {profile:?}, got {owner_err:?}"
        );
    }

    // End-to-end takeover_and_activate on an Object head returns the explicit oblog error,
    // not a misleading missing-A6-fence error.
    let mut obj_head = PartitionHead::initial("p-obj", "n1", BTreeSet::from(["n1".to_owned()]), 1)
        .expect("initial");
    obj_head.tier_profile = TierProfile::Object;
    obj_head.degraded = false;
    create_head(env.primary_store(), &obj_head)
        .await
        .expect("create obj head");
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard = StormGuard::default();
    let failover_err = takeover_and_activate(
        &env,
        "n2",
        "p-obj",
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        Arc::clone(&replica),
    )
    .await
    .err()
    .expect("takeover_and_activate on Object head must fail closed");
    assert!(
        matches!(&failover_err, ReplError::Coord(CoordError::InvalidTransition(msg)) if msg.contains("oblog")),
        "expected explicit oblog InvalidTransition from takeover_and_activate, got {failover_err:?}"
    );

    // PartitionOwner::new also refuses terminal Split and Dropped heads.
    for terminal_state in [PartitionState::Split, PartitionState::Dropped] {
        let mut head = PartitionHead::initial("p-obj", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        head.state = terminal_state;
        let owner_err =
            PartitionOwner::new("n1", head, VersionToken::new("t1"), Arc::clone(&replica))
                .err()
                .expect("PartitionOwner::new must reject terminal head");
        assert!(matches!(
            owner_err,
            ReplError::Coord(CoordError::InvalidTransition(_))
        ));
    }
}

#[tokio::test]
async fn corrupt_self_liveness_heals_truncated_and_oversized_on_boot() {
    let env = LocalEnv::new(606);
    let lpath = liveness_path("n1").expect("liveness path");

    // 1. Truncated/malformed JSON at cluster/nodes/n1 heals atomically on boot.
    env.primary_store()
        .put(
            &lpath,
            Bytes::from_static(b"{\"node_id\":\"n1\""),
            PutMode::Create,
        )
        .await
        .expect("seed truncated liveness");
    assert_eq!(
        read_previous_liveness_incarnation(env.primary_store(), "n1")
            .await
            .expect("read truncated prev incarnation"),
        0
    );
    let mut boot_renewer = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 10).expect("ren");
    let tok1 = boot_renewer
        .renew(&env)
        .await
        .expect("boot renewal must heal truncated liveness");
    let healed1 = env
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get healed1");
    assert_eq!(healed1.token, tok1);
    let rec1 = LivenessRecord::from_json_bytes(&healed1.bytes).expect("valid healed1");
    assert_eq!(rec1.incarnation, 10);
    assert_eq!(rec1.heartbeat_seq, 1);

    // 2. Oversized corrupt payload (> 256 KiB) heals atomically on boot.
    env.primary_store()
        .put(
            &lpath,
            Bytes::from(vec![b'x'; 300 * 1024]),
            PutMode::Update(tok1),
        )
        .await
        .expect("seed oversized liveness");
    assert_eq!(
        read_previous_liveness_incarnation(env.primary_store(), "n1")
            .await
            .expect("read oversized prev incarnation"),
        0
    );
    let mut boot_renewer2 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 11).expect("ren2");
    let tok2 = boot_renewer2
        .renew(&env)
        .await
        .expect("boot renewal must heal oversized liveness");
    let healed2 = env
        .primary_store()
        .get(&lpath, None)
        .await
        .expect("get healed2");
    assert_eq!(healed2.token, tok2);
    assert_eq!(
        LivenessRecord::from_json_bytes(&healed2.bytes)
            .expect("valid healed2")
            .incarnation,
        11
    );
}

#[tokio::test]
async fn corrupt_self_liveness_fences_zombies_preserves_monotonicity_and_fails_midflight() {
    let env = LocalEnv::new(607);
    let lpath = liveness_path("n1").expect("liveness path");

    // 1. Corrupt JSON with invalid zone but readable high incarnation & renewed_at_ms:
    //    lower-incarnation zombie fails closed; higher-incarnation boot heals monotonically.
    let corrupt_high = serde_json::json!({
        "node_id": "n1",
        "zone": "az/corrupt",
        "advertise_addr": "10.0.0.1:7400",
        "incarnation": 500,
        "heartbeat_seq": 4,
        "write_nonce": 1,
        "wall_us": 1000,
        "renewed_at_ms": 9_000_000_000_u64
    });
    let stored_corrupt = env
        .primary_store()
        .put(
            &lpath,
            Bytes::from(serde_json::to_vec(&corrupt_high).expect("vec")),
            PutMode::Create,
        )
        .await
        .expect("seed corrupt zone");
    assert_eq!(
        read_previous_liveness_incarnation(env.primary_store(), "n1")
            .await
            .expect("read corrupt high incarnation"),
        500
    );
    let mut zombie = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 499).expect("zombie");
    let zombie_err = zombie
        .renew(&env)
        .await
        .expect_err("lower-incarnation zombie must fail closed");
    assert!(matches!(zombie_err, CoordError::InvalidTransition(_)));
    assert_eq!(
        env.primary_store()
            .get(&lpath, None)
            .await
            .expect("get still corrupt")
            .token,
        stored_corrupt.token
    );

    let mut fresh = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 501).expect("fresh");
    let tok3 = fresh
        .renew(&env)
        .await
        .expect("higher-incarnation boot must heal corrupt zone");
    let rec3 = LivenessRecord::from_json_bytes(
        &env.primary_store()
            .get(&lpath, None)
            .await
            .expect("get healed3")
            .bytes,
    )
    .expect("valid healed3");
    assert_eq!(rec3.incarnation, 501);
    assert!(rec3.renewed_at_ms > 9_000_000_000);

    // 2. Legacy `node_epoch` alias in corrupt JSON also fences lower incarnations.
    let corrupt_alias = serde_json::json!({
        "node_id": "n1",
        "zone": "az/corrupt",
        "node_epoch": 700,
        "renewed_at_ms": 10_000_000_000_u64
    });
    let _ = env
        .primary_store()
        .put(
            &lpath,
            Bytes::from(serde_json::to_vec(&corrupt_alias).expect("vec")),
            PutMode::Update(tok3),
        )
        .await
        .expect("seed corrupt alias");
    assert_eq!(
        read_previous_liveness_incarnation(env.primary_store(), "n1")
            .await
            .expect("read node_epoch alias"),
        700
    );
    let mut zombie_alias =
        LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 699).expect("zombie alias");
    assert!(matches!(
        zombie_alias.renew(&env).await,
        Err(CoordError::InvalidTransition(_))
    ));

    // 3. Mid-flight renewal (`heartbeat_seq > 0`) MUST fail closed on Codec corruption.
    let mut live_renewer = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 701).expect("live");
    let tok5 = live_renewer.renew(&env).await.expect("initial live renew");
    assert_eq!(live_renewer.heartbeat_seq(), 1);
    let _ = env
        .primary_store()
        .put(
            &lpath,
            Bytes::from_static(b"{midflight-corrupt"),
            PutMode::Update(tok5),
        )
        .await
        .expect("corrupt mid-flight");
    assert!(matches!(
        live_renewer.renew(&env).await,
        Err(CoordError::Codec(_))
    ));
}

type HeadMutator = fn(&mut PartitionHead);

const TERMINAL_AND_NON_FULL_MUTATIONS: &[(&str, HeadMutator)] = &[
    ("Split", |h| h.state = PartitionState::Split),
    ("Dropped", |h| h.state = PartitionState::Dropped),
    ("Object", |h| {
        h.tier_profile = TierProfile::Object;
        h.degraded = false;
    }),
    ("MemoryObject", |h| {
        h.tier_profile = TierProfile::MemoryObject;
        h.degraded = false;
    }),
];

struct RaceOnHeadUpdateStore {
    inner: MemoryObjectStore,
    head_path: ObjectPath,
    mutated_bytes: Mutex<Option<Bytes>>,
}

impl ObjectStore for RaceOnHeadUpdateStore {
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
        if *path == self.head_path
            && let PutMode::Update(ref tok) = mode
        {
            let injected = self.mutated_bytes.lock().expect("race mutex").take();
            if let Some(injected) = injected {
                let _ = self
                    .inner
                    .put(path, injected, PutMode::Update(tok.clone()))
                    .await?;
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

struct RaceEnv {
    store: RaceOnHeadUpdateStore,
    log: MemoryLogDevice,
    clock: ManualClock,
    transport: NoopTransport,
    rng: Mutex<SmallRng>,
}

impl Env for RaceEnv {
    type PrimaryStore = RaceOnHeadUpdateStore;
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
async fn activation_cas_conflict_fences_owner_on_terminal_and_non_full_head() {
    for &(label, mutate) in TERMINAL_AND_NON_FULL_MUTATIONS {
        let head = PartitionHead::initial("p-act", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        let mut mutated = head.clone();
        mutated.activated = true;
        mutated.write_nonce = 2;
        mutate(&mut mutated);
        let mutated_bytes = mutated.to_json_bytes().expect("encode mutated head");

        let env = RaceEnv {
            store: RaceOnHeadUpdateStore {
                inner: MemoryObjectStore::new(Redundancy::MultiZone),
                head_path: head_path("p-act").expect("head path"),
                mutated_bytes: Mutex::new(Some(mutated_bytes)),
            },
            log: MemoryLogDevice::default(),
            clock: ManualClock::default(),
            transport: NoopTransport,
            rng: Mutex::new(SmallRng::seed_from_u64(701)),
        };
        let replica = Arc::new(
            ReplicaState::open("p-act", env.log_device().expect("log"))
                .await
                .expect("open replica"),
        );
        let tok = create_head(env.primary_store(), &head)
            .await
            .expect("create head");
        let mut owner = PartitionOwner::new("n1", head, tok, Arc::clone(&replica)).expect("owner");

        let err = owner
            .recover_and_activate(&env)
            .await
            .expect_err(&format!("{label}: activate_head_record must be fenced"));
        assert!(
            matches!(err, ReplError::Fenced { promised_epoch } if promised_epoch == Epoch(1)),
            "{label}: expected Fenced(1), got {err:?}"
        );
        assert!(
            env.store
                .mutated_bytes
                .lock()
                .expect("race mutex")
                .is_none(),
            "{label}: injected CAS conflict must have been triggered"
        );
        assert!(owner.is_stepped_down(), "{label}: owner must step down");
        assert!(!owner.is_ready(), "{label}: owner must not be ready");
        assert!(matches!(
            owner
                .commit_batch(&env, vec![Bytes::from_static(b"x")])
                .await,
            Err(ReplError::SteppedDown)
        ));
    }
}

#[tokio::test]
async fn same_epoch_learner_and_degraded_authority_fence_on_terminal_and_non_full_head() {
    for &(label, mutate) in TERMINAL_AND_NON_FULL_MUTATIONS {
        // 1. `cas_same_epoch_head_update` via `add_learner` (even when learner already present).
        let env = LocalEnv::new(702);
        let replica = Arc::new(
            ReplicaState::open("p-same", env.log_device().expect("log"))
                .await
                .expect("open replica"),
        );
        let head = PartitionHead::initial("p-same", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        let tok = create_head(env.primary_store(), &head)
            .await
            .expect("create head");
        let mut owner = PartitionOwner::new("n1", head, tok, Arc::clone(&replica)).expect("owner");
        owner.recover_and_activate(&env).await.expect("activate");

        let mut mutated = owner.head().clone();
        mutated.learners.insert("n2".to_owned());
        mutated.write_nonce = 99;
        mutate(&mut mutated);
        mutated.validate().expect("mutated head valid");
        let _ = cas_update_head(env.primary_store(), owner.head_token(), &mutated)
            .await
            .expect("overwrite mutated head");

        let err = owner
            .add_learner(&env, "n2")
            .await
            .expect_err(&format!("{label}: add_learner must be fenced"));
        assert!(matches!(
            err,
            ReplError::Fenced { promised_epoch } if promised_epoch == Epoch(1)
        ));
        assert!(owner.is_stepped_down());
        assert!(!owner.is_ready());

        // 2. `verify_degraded_authority` via `promote_learner` / `read_index`.
        let env2 = LocalEnv::new(703);
        let replica2 = Arc::new(
            ReplicaState::open("p-deg", env2.log_device().expect("log"))
                .await
                .expect("open replica"),
        );
        let head2 = PartitionHead::initial("p-deg", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        let tok2 = create_head(env2.primary_store(), &head2)
            .await
            .expect("create head");
        let mut owner2 =
            PartitionOwner::new("n1", head2, tok2, Arc::clone(&replica2)).expect("owner");
        owner2.recover_and_activate(&env2).await.expect("activate");
        owner2.add_learner(&env2, "n2").await.expect("add learner");

        let mut mutated2 = owner2.head().clone();
        mutated2.write_nonce = 100;
        mutate(&mut mutated2);
        mutated2.validate().expect("mutated head valid");
        let _ = cas_update_head(env2.primary_store(), owner2.head_token(), &mutated2)
            .await
            .expect("overwrite mutated head");

        let err2 = owner2
            .promote_learner(&env2, "n2")
            .await
            .expect_err(&format!("{label}: promote_learner must be fenced"));
        assert!(matches!(
            err2,
            ReplError::Fenced { promised_epoch } if promised_epoch == Epoch(1)
        ));
        assert!(owner2.is_stepped_down());
        assert!(!owner2.is_ready());
        assert!(matches!(
            owner2.read_index(&env2).await,
            Err(ReplError::SteppedDown)
        ));
    }
}

#[tokio::test]
async fn reconcile_and_epoch_reconfig_cas_conflicts_fence_on_terminal_and_non_full_head() {
    for &(label, mutate) in TERMINAL_AND_NON_FULL_MUTATIONS {
        // 1. `reconcile_head_from_store` on restart over mutated Split/Dropped/non-Full head.
        let env = LocalEnv::new(704);
        let replica = Arc::new(
            ReplicaState::open("p-recon", env.log_device().expect("log"))
                .await
                .expect("open replica"),
        );
        let head = PartitionHead::initial("p-recon", "n1", BTreeSet::from(["n1".to_owned()]), 1)
            .expect("initial");
        let tok = create_head(env.primary_store(), &head)
            .await
            .expect("create head");
        let mut initial_owner =
            PartitionOwner::new("n1", head, tok, Arc::clone(&replica)).expect("owner");
        initial_owner
            .recover_and_activate(&env)
            .await
            .expect("activate");
        let activated_head = initial_owner.head().clone();
        let activated_tok = initial_owner.head_token().clone();

        let mut mutated = activated_head.clone();
        mutated.write_nonce = 200;
        mutate(&mut mutated);
        mutated.validate().expect("mutated head valid");
        let _ = cas_update_head(env.primary_store(), &activated_tok, &mutated)
            .await
            .expect("overwrite mutated head");

        let mut restarted =
            PartitionOwner::new("n1", activated_head, activated_tok, Arc::clone(&replica))
                .expect("restarted owner");
        let err = restarted
            .recover_and_activate(&env)
            .await
            .expect_err(&format!("{label}: reconcile_head_from_store must fence"));
        assert!(matches!(
            err,
            ReplError::Fenced { promised_epoch } if promised_epoch == Epoch(1)
        ));
        assert!(restarted.is_stepped_down());
        assert!(!restarted.is_ready());

        // 2. Direct `cas_epoch_reconfig_head` conflict via `shrink_to_degraded` on RF-2 owner.
        let env2 = LocalEnv::new(705);
        let replica2 = Arc::new(
            ReplicaState::open("p-shrink", env2.log_device().expect("log"))
                .await
                .expect("open replica"),
        );
        let mut rf2_head = PartitionHead::initial(
            "p-shrink",
            "n1",
            BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
            1,
        )
        .expect("initial");
        rf2_head.activated = true;
        let tok2 = create_head(env2.primary_store(), &rf2_head)
            .await
            .expect("create rf2 head");
        let mut owner2 =
            PartitionOwner::new("n1", rf2_head.clone(), tok2.clone(), Arc::clone(&replica2))
                .expect("owner");
        let barrier_entry = strata_substrate::LogEntry {
            position: strata_substrate::LogPosition(1),
            epoch: Epoch(1),
            payload: strata_node::repl::LogRecord::Barrier { epoch: Epoch(1) }
                .encode()
                .expect("encode barrier"),
        };
        replica2
            .append_as_owner(
                env2.log_device().expect("log"),
                "p-shrink",
                Epoch(1),
                strata_substrate::LogPoint::default(),
                &[barrier_entry],
            )
            .await
            .expect("append local barrier");

        let mut mutated2 = rf2_head;
        mutated2.write_nonce = 300;
        if label == "Object" || label == "MemoryObject" {
            mutated2.replicas = BTreeSet::from(["n1".to_owned()]);
        }
        mutate(&mut mutated2);
        mutated2.validate().expect("mutated head valid");
        let _ = cas_update_head(env2.primary_store(), &tok2, &mutated2)
            .await
            .expect("overwrite mutated head");

        let err2 = owner2
            .shrink_to_degraded(&env2)
            .await
            .expect_err(&format!("{label}: shrink_to_degraded must be fenced"));
        assert!(matches!(
            err2,
            ReplError::Fenced { promised_epoch } if promised_epoch == Epoch(1)
        ));
        assert!(owner2.is_stepped_down());
        assert!(!owner2.is_ready());
    }
}

#[tokio::test]
async fn owned_partition_lists_with_max_len_ids_stay_within_coord_json_limit() {
    let env = LocalEnv::new(777);
    let mut renewer = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7400", 1).expect("renewer");
    let prefix = "p".repeat(120);
    let deg_ids: Vec<String> = (0..1000).map(|i| format!("{prefix}-{i:07}")).collect();
    let ob_ids: Vec<String> = (0..1000).map(|i| format!("{prefix}_{i:07}")).collect();
    renewer.set_degraded_owned(deg_ids);
    renewer.set_oblog_owned(ob_ids);

    // Renewal MUST succeed (capped cleanly below MAX_COORD_JSON_BYTES with truncation flags set).
    let _ = renewer
        .renew(&env)
        .await
        .expect("liveness renewal with 1000 max-len IDs per list must not exceed 256 KiB");
    let obj = env
        .primary_store()
        .get(&liveness_path("n1").expect("path"), None)
        .await
        .expect("get liveness");
    let rec = LivenessRecord::from_json_bytes(&obj.bytes).expect("valid liveness");
    assert!(rec.degraded_owned_truncated);
    assert!(rec.oblog_owned_truncated);
    assert_ne!(rec.degraded_owned.len(), 0);
    assert_ne!(rec.oblog_owned.len(), 0);
}
