//! Deterministic simulation tests for coalesced node-wide owner read-index `GET` checks (`§2.3`).

use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use strata_node::coord::LivenessRenewer;
use strata_node::oblog::{CoalescedNodeEpochChecker, OblogError};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};
use tokio::sync::Notify;

#[derive(Clone)]
struct CountingGateStore {
    inner: NodeObjectStore,
    gets: Arc<AtomicUsize>,
    hold_first_get: Arc<AtomicBool>,
    first_get_entered: Arc<Notify>,
    release_first_get: Arc<Notify>,
}

impl CountingGateStore {
    fn new(inner: NodeObjectStore) -> Self {
        Self {
            inner,
            gets: Arc::new(AtomicUsize::new(0)),
            hold_first_get: Arc::new(AtomicBool::new(false)),
            first_get_entered: Arc::new(Notify::new()),
            release_first_get: Arc::new(Notify::new()),
        }
    }

    fn get_count(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }
}

impl ObjectStore for CountingGateStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let count = self.gets.fetch_add(1, Ordering::SeqCst);
        if count == 0 && self.hold_first_get.load(Ordering::SeqCst) {
            let wait = self.release_first_get.notified();
            tokio::pin!(wait);
            wait.as_mut().enable();
            self.first_get_entered.notify_waiters();
            while self.hold_first_get.load(Ordering::SeqCst) {
                wait.as_mut().await;
            }
        }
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

struct CountingEnv {
    sim: SimEnv,
    store: CountingGateStore,
}

impl Env for CountingEnv {
    type PrimaryStore = CountingGateStore;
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

#[tokio::test]
async fn concurrent_owner_reads_coalesce_node_epoch_gets_and_detect_supersession() {
    let raw_store = Arc::new(SimObjectStore::new(7301, Redundancy::MultiZone));
    let sim = SimEnv::for_node("n1", "az-a", 7302, &raw_store, false);
    let mut renewer = LivenessRenewer::new("n1", "az-a", "127.0.0.1:7000", 1).unwrap();
    renewer.renew(&sim).await.unwrap();

    let counting = CountingGateStore::new(sim.primary_store().clone());
    counting.hold_first_get.store(true, Ordering::SeqCst);
    let env = Arc::new(CountingEnv {
        sim,
        store: counting.clone(),
    });
    let checker = Arc::new(CoalescedNodeEpochChecker::new("n1", NonZeroU64::MIN));

    // Launch first reader so round 1 enters GET and blocks at the gate.
    let entered = counting.first_get_entered.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let first = {
        let c = Arc::clone(&checker);
        let e = Arc::clone(&env);
        tokio::spawn(async move { c.confirm(e.as_ref()).await })
    };
    entered.await;
    assert_eq!(counting.get_count(), 1);

    // Launch 39 concurrent readers while round 1 is in flight; all 39 must coalesce into ONE round-2 GET!
    let mut waiters = Vec::with_capacity(39);
    for _ in 0..39 {
        let c = Arc::clone(&checker);
        let e = Arc::clone(&env);
        waiters.push(tokio::spawn(async move { c.confirm(e.as_ref()).await }));
    }
    let mut attempts = 0usize;
    while checker.pending_cohort_len() < 39 {
        attempts += 1;
        assert!(
            attempts < 10_000,
            "all 39 concurrent readers must queue for round 2"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(checker.pending_cohort_len(), 39);
    assert_eq!(counting.get_count(), 1);

    // Release round 1: round 1 finishes, then ONE single round-2 GET confirms all 39 waiters!
    counting.hold_first_get.store(false, Ordering::SeqCst);
    counting.release_first_get.notify_waiters();
    first.await.unwrap().unwrap();
    for handle in waiters {
        handle.await.unwrap().unwrap();
    }
    assert_eq!(
        counting.get_count(),
        2,
        "40 concurrent Owner reads must coalesce into exactly 2 object-store GETs"
    );

    // Bump node_epoch to incarnation 2 (simulating reboot/supersession): checker immediately fences!
    let mut rebooted = LivenessRenewer::new("n1", "az-a", "127.0.0.1:7000", 2).unwrap();
    rebooted.renew(env.as_ref()).await.unwrap();
    let fenced = checker.confirm(env.as_ref()).await.unwrap_err();
    assert!(matches!(fenced, OblogError::Fenced));
}
