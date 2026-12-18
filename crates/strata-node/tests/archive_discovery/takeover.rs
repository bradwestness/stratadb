use std::sync::Mutex;
use std::time::Duration;

use rand::{SeedableRng, rngs::SmallRng};
use strata_node::coord::{
    ArchiveFenceRef, CoordError, LivenessTracker, StormGuard, TakeoverOutcome, archive_fence_path,
    attempt_takeover,
};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Env, Epoch, ObjectStore, PutMode};

use super::{INCARNATION, OWNER, TierProfile, create_head, head, heartbeat, liveness_path};
use super::{next_batch, observe_expired, open_scan, update_heartbeat};

const PARTITION: &str = "p-discovered";
const CANDIDATE: &str = "node-b";

#[tokio::test]
async fn newer_live_incarnation_protects_only_recovered_and_unstamped_heads() {
    let env = TestEnv::new();
    let mut record = heartbeat();
    record.incarnation += 1;
    env.store
        .put(
            &liveness_path(OWNER).unwrap(),
            record.to_json_bytes().unwrap(),
            PutMode::Create,
        )
        .await
        .unwrap();
    let abandoned = head(PARTITION, OWNER, INCARNATION, TierProfile::Full);
    create_head(&env.store, &abandoned).await.unwrap();
    for (id, incarnation) in [("recovered", record.incarnation), ("legacy", 0)] {
        create_head(&env.store, &head(id, OWNER, incarnation, TierProfile::Full))
            .await
            .unwrap();
    }
    let mut tracker = LivenessTracker::default();
    let mut scan = open_scan(&env.store, &mut tracker, &env.clock).await;
    let batch = next_batch(&mut scan, &mut tracker, &env.clock).await;
    assert_eq!(batch.candidates, [abandoned]);

    for id in ["recovered", "legacy"] {
        let outcome = claim(&env, id, &mut tracker, Duration::ZERO).await;
        assert!(matches!(outcome, Err(CoordError::OwnerStillLive { owner }) if owner == OWNER));
    }
    let outcome = claim(&env, PARTITION, &mut tracker, Duration::ZERO)
        .await
        .unwrap();
    assert!(matches!(outcome, TakeoverOutcome::Won { head, .. } if head.owner == CANDIDATE));
}

#[tokio::test]
async fn discovered_head_can_be_fenced_while_an_older_incarnation_renews() {
    let mut env = TestEnv::new();
    let mut record = heartbeat();
    let (mut tracker, clock) = observe_expired(&env.store, &record).await;
    env.clock = clock;
    let abandoned = head(PARTITION, OWNER, INCARNATION + 1, TierProfile::Full);
    create_head(&env.store, &abandoned).await.unwrap();
    let mut scan = open_scan(&env.store, &mut tracker, &env.clock).await;
    record.heartbeat_seq += 1;
    update_heartbeat(&env.store, &record).await;
    let batch = next_batch(&mut scan, &mut tracker, &env.clock).await;
    assert_eq!(batch.candidates, [abandoned]);

    record.heartbeat_seq += 1;
    update_heartbeat(&env.store, &record).await;
    let outcome = claim(
        &env,
        &batch.candidates[0].partition_id,
        &mut tracker,
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert!(matches!(outcome, TakeoverOutcome::Won { head, .. } if head.owner == CANDIDATE));
    let fence = archive_fence_path(PARTITION, OWNER, Epoch(2), 1).unwrap();
    assert!(env.store.head(&fence).await.is_ok());
}

#[tokio::test]
async fn takeover_rechecks_the_authoritative_incarnation_after_staggering() {
    let env = TestEnv::new();
    let mut record = heartbeat();
    let path = liveness_path(OWNER).unwrap();
    env.store
        .put(&path, record.to_json_bytes().unwrap(), PutMode::Create)
        .await
        .unwrap();
    let abandoned = head(PARTITION, OWNER, INCARNATION + 1, TierProfile::Full);
    create_head(&env.store, &abandoned).await.unwrap();
    let mut tracker = LivenessTracker::default();

    let stagger = Duration::from_millis(1);
    let takeover = claim(&env, PARTITION, &mut tracker, stagger);
    tokio::pin!(takeover);
    tokio::select! {
        biased;
        result = &mut takeover => panic!("takeover returned before staggering: {result:?}"),
        () = std::future::ready(()) => {}
    }

    record.incarnation += 1;
    update_heartbeat(&env.store, &record).await;
    env.clock.advance(stagger * 3);
    assert!(matches!(takeover.await, Err(CoordError::OwnerStillLive { owner }) if owner == OWNER));
}

async fn claim(
    env: &TestEnv,
    partition_id: &str,
    tracker: &mut LivenessTracker,
    stagger: Duration,
) -> Result<TakeoverOutcome, CoordError> {
    attempt_takeover(
        env,
        CANDIDATE,
        partition_id,
        tracker,
        &mut StormGuard::default(),
        stagger,
        Some(ArchiveFenceRef {
            survivor_node: OWNER.into(),
            next_seq: 1,
        }),
    )
    .await
}

struct TestEnv {
    store: MemoryObjectStore,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        Self {
            store: MemoryObjectStore::default(),
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(1)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        None
    }

    fn transport(&self) -> &Self::PeerTransport {
        &NoopTransport
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
}
