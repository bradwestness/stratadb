use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rand::{SeedableRng, rngs::SmallRng};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored, VersionToken,
};
use tokio::sync::Barrier;

#[derive(Default)]
pub(super) struct CheckpointFaultStore {
    inner: MemoryObjectStore,
    // true applies the checkpoint before losing the response.
    indeterminate: Mutex<Option<bool>>,
    create_barrier: Mutex<Option<Arc<Barrier>>>,
    fail_head_update: AtomicBool,
    reservation_barrier: Mutex<Option<Arc<Barrier>>>,
    lose_reservation_response: AtomicBool,
    concurrent_head_update: Mutex<Option<(Bytes, VersionToken)>>,
    fail_fence_create: AtomicBool,
    fail_degraded_create: AtomicBool,
    reject_recursive_partition_list: AtomicBool,
}

impl CheckpointFaultStore {
    pub(super) fn lose_checkpoint_response(&self, apply: bool) {
        *self.indeterminate.lock().unwrap() = Some(apply);
    }

    pub(super) fn synchronize_next_checkpoint_creates(&self) {
        *self.create_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    }

    pub(super) fn fail_next_head_update(&self) {
        self.fail_head_update.store(true, Ordering::SeqCst);
    }

    pub(super) fn synchronize_next_boot_reservations(&self) {
        *self.reservation_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    }

    pub(super) fn lose_next_boot_reservation_response(&self) {
        self.lose_reservation_response.store(true, Ordering::SeqCst);
    }

    pub(super) fn update_head_during_checkpoint(&self, body: Bytes, token: VersionToken) {
        *self.concurrent_head_update.lock().unwrap() = Some((body, token));
    }

    pub(super) fn fail_next_fence_create(&self) {
        self.fail_fence_create.store(true, Ordering::SeqCst);
    }

    pub(super) fn fail_next_degraded_create(&self) {
        self.fail_degraded_create.store(true, Ordering::SeqCst);
    }

    pub(super) fn reject_recursive_partition_list(&self) {
        self.reject_recursive_partition_list
            .store(true, Ordering::SeqCst);
    }

    async fn intercept_archive_write(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let failure = if path.as_str().contains("/fences/") {
            self.fail_fence_create.swap(false, Ordering::SeqCst)
        } else if path.as_str().contains("/degraded/") {
            self.fail_degraded_create.swap(false, Ordering::SeqCst)
        } else {
            false
        };
        if failure {
            return Err(StoreError::Unavailable(
                "injected archive write failure".into(),
            ));
        }
        if path.as_str().contains("/history/") {
            let update = self.concurrent_head_update.lock().unwrap().take();
            if let Some((body, token)) = update {
                let head_path = strata_node::coord::head_path(super::PARTITION).unwrap();
                self.inner
                    .put(&head_path, body, PutMode::Update(token))
                    .await?;
            }
        }
        Ok(())
    }
}

impl ObjectStore for CheckpointFaultStore {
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
        self.intercept_archive_write(path).await?;
        if path.as_str().ends_with("/head")
            && matches!(mode, PutMode::Update(_))
            && self.fail_head_update.swap(false, Ordering::SeqCst)
        {
            return Err(StoreError::Indeterminate(
                "injected head update timeout".into(),
            ));
        }
        if path.as_str().starts_with("cluster/node-incarnations/") {
            let barrier = self.reservation_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait().await;
                self.reservation_barrier.lock().unwrap().take();
            }
            if self.lose_reservation_response.swap(false, Ordering::SeqCst) {
                self.inner.put(path, body, mode).await?;
                return Err(StoreError::Indeterminate(
                    "injected reservation timeout".into(),
                ));
            }
        }
        let failure = if path.as_str().contains("/history/") {
            let barrier = self.create_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait().await;
                self.create_barrier.lock().unwrap().take();
            }
            self.indeterminate.lock().unwrap().take()
        } else {
            None
        };
        if let Some(apply) = failure {
            if apply {
                self.inner.put(path, body, mode).await?;
            }
            return Err(StoreError::Indeterminate(
                "injected checkpoint timeout".into(),
            ));
        }
        self.inner.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if prefix.is_some_and(|p| p.as_str() == "partitions")
            && self.reject_recursive_partition_list.load(Ordering::SeqCst)
        {
            return Err(StoreError::Unavailable(
                "unexpected recursive partition listing".into(),
            ));
        }
        let mut listed = self.inner.list(prefix, start_after).await?;
        for object in &mut listed {
            if object.path.as_str().contains("/degraded/") {
                // Some providers omit version fields on LIST responses.
                object.token = VersionToken::new("degraded-list-token");
            }
        }
        Ok(listed)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list_child_prefixes(prefix).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

pub(super) struct TestEnv {
    pub(super) store: Arc<CheckpointFaultStore>,
    clock: ManualClock,
    pub(super) log: MemoryLogDevice,
    node_id: &'static str,
    incarnation: u64,
    rng: Mutex<SmallRng>,
}

impl TestEnv {
    pub(super) fn new(
        store: Arc<CheckpointFaultStore>,
        node_id: &'static str,
        incarnation: u64,
    ) -> Self {
        Self {
            store,
            clock: ManualClock::default(),
            log: MemoryLogDevice::new(),
            node_id,
            incarnation,
            rng: Mutex::new(SmallRng::seed_from_u64(incarnation)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = CheckpointFaultStore;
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
        &NoopTransport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        NonZeroU64::new(self.incarnation).filter(|_| node_id == self.node_id)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
}
