//! Deterministic clock and read-only write-counting store test doubles for `StandbyReadReplica`.

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Clock, MonoTime, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy,
    StoreError, Stored, WallTime,
};

pub(super) struct FixedClock {
    wall_us: AtomicUsize,
}

impl FixedClock {
    pub(super) fn new(wall_us: u64) -> Self {
        Self {
            wall_us: AtomicUsize::new(usize::try_from(wall_us).unwrap_or(usize::MAX)),
        }
    }

    pub(super) fn set_wall_us(&self, wall_us: u64) {
        self.wall_us.store(
            usize::try_from(wall_us).unwrap_or(usize::MAX),
            Ordering::SeqCst,
        );
    }
}

impl Clock for FixedClock {
    fn now(&self) -> MonoTime {
        MonoTime(self.wall_us.load(Ordering::SeqCst) as u64 * 1_000)
    }

    fn wall(&self) -> WallTime {
        WallTime(self.wall_us.load(Ordering::SeqCst) as u64)
    }

    async fn sleep(&self, _dur: std::time::Duration) {}

    async fn sleep_until(&self, _deadline: MonoTime) {}
}

pub(super) struct ReadOnlyCountingStore {
    inner: MemoryObjectStore,
    puts: AtomicUsize,
    deletes: AtomicUsize,
}

impl ReadOnlyCountingStore {
    pub(super) fn new(inner: MemoryObjectStore) -> Self {
        Self {
            inner,
            puts: AtomicUsize::new(0),
            deletes: AtomicUsize::new(0),
        }
    }

    pub(super) fn write_ops(&self) -> usize {
        self.puts.load(Ordering::SeqCst) + self.deletes.load(Ordering::SeqCst)
    }
}

impl ObjectStore for ReadOnlyCountingStore {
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
        self.puts.fetch_add(1, Ordering::SeqCst);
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
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete(path).await
    }
}
