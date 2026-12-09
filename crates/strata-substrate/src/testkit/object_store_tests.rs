//! Regression tests for `run_object_store_suite` cleanup and task-draining guarantees.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use tokio::sync::Barrier;

use crate::memory::MemoryObjectStore;
use crate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use crate::traits::ObjectStore;
use crate::types::{
    ByteRange, Object, ObjectMeta, ObjectPath, PutMode, Redundancy, StoreError, Stored,
};

struct FailOs11HeadStore {
    inner: MemoryObjectStore,
}

impl FailOs11HeadStore {
    fn new() -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::SingleZone),
        }
    }
}

impl ObjectStore for FailOs11HeadStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        if path.as_str().ends_with("/os11-large") {
            return Err(StoreError::Unavailable("injected os11 head failure".into()));
        }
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

#[tokio::test]
async fn run_object_store_suite_cleans_up_prefix_on_check_failure() {
    let store = Arc::new(FailOs11HeadStore::new());
    let mut cfg = ObjectStoreSuiteConfig::fast();
    cfg.prefix = ObjectPath::parse("testkit/fail-cleanup").expect("prefix");
    cfg.concurrency = 4;
    cfg.large_object_bytes = 4096;

    let err = run_object_store_suite(Arc::clone(&store), cfg.clone())
        .await
        .expect_err("injected OS11 head failure must fail suite");
    assert_eq!(err.check, "OS11");

    let leftover = store
        .list(Some(&cfg.prefix), None)
        .await
        .expect("list after failed suite");
    assert!(
        leftover.is_empty(),
        "failed suite must still clean up all objects under prefix, found: {leftover:?}"
    );
}

struct InFlightGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct RacingDrainStore {
    inner: MemoryObjectStore,
    target_suffix: &'static str,
    target_update_only: bool,
    barrier: Barrier,
    racer_idx: AtomicUsize,
    in_flight: AtomicUsize,
    completed: AtomicUsize,
    cleanup_saw_in_flight: AtomicBool,
}

impl RacingDrainStore {
    fn new(target_suffix: &'static str, target_update_only: bool, racers: usize) -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::SingleZone),
            target_suffix,
            target_update_only,
            barrier: Barrier::new(racers),
            racer_idx: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            cleanup_saw_in_flight: AtomicBool::new(false),
        }
    }

    fn matches_race(&self, path: &ObjectPath, mode: &PutMode) -> bool {
        let mode_matches = if self.target_update_only {
            matches!(mode, PutMode::Update(_))
        } else {
            matches!(mode, PutMode::Create)
        };
        mode_matches && path.as_str().ends_with(self.target_suffix)
    }
}

impl ObjectStore for RacingDrainStore {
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
        if !self.matches_race(path, &mode) {
            return self.inner.put(path, body, mode).await;
        }

        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let _guard = InFlightGuard(&self.in_flight);
        let idx = self.racer_idx.fetch_add(1, Ordering::SeqCst);
        self.barrier.wait().await;

        if idx == 0 {
            self.completed.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::Unavailable(
                "injected fast failure on racer 0".into(),
            ));
        }

        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let res = self.inner.put(path, body, mode).await;
        self.completed.fetch_add(1, Ordering::SeqCst);
        res
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if self.in_flight.load(Ordering::SeqCst) > 0 {
            self.cleanup_saw_in_flight.store(true, Ordering::SeqCst);
        }
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn racing_checks_drain_all_in_flight_tasks_before_cleanup_and_return() {
    let cases = [
        ("OS1", "/os1-race", false, 4usize, 4usize),
        ("OS2", "/os2-cas", true, 4usize, 4usize),
        ("OS11", "/os11-large", false, 4usize, 2usize),
    ];

    for (expected_check, suffix, update_only, concurrency, expected_racers) in cases {
        let store = Arc::new(RacingDrainStore::new(suffix, update_only, expected_racers));
        let mut cfg = ObjectStoreSuiteConfig::fast();
        cfg.prefix = ObjectPath::parse(format!("testkit/drain-{}", expected_check.to_lowercase()))
            .expect("prefix");
        cfg.concurrency = concurrency;
        cfg.large_object_bytes = 4096;

        let err = run_object_store_suite(Arc::clone(&store), cfg.clone())
            .await
            .expect_err("injected fast failure must fail check");
        assert_eq!(err.check, expected_check);
        assert_eq!(
            store.in_flight.load(Ordering::SeqCst),
            0,
            "{expected_check}: all spawned tasks must finish before returning"
        );
        assert_eq!(
            store.completed.load(Ordering::SeqCst),
            expected_racers,
            "{expected_check}: all {expected_racers} racing tasks must be awaited"
        );
        assert!(
            !store.cleanup_saw_in_flight.load(Ordering::SeqCst),
            "{expected_check}: cleanup_prefix must not overlap with in-flight racing puts"
        );

        let leftover = store.list(Some(&cfg.prefix), None).await.expect("list");
        assert!(
            leftover.is_empty(),
            "{expected_check}: no objects may remain after drained failure + cleanup: {leftover:?}"
        );
    }
}
