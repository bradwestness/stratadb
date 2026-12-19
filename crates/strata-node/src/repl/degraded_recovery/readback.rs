//! Bounds each storage request during the pre-admission archive scan.

use std::future::{Future, ready};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{
    ByteRange, Clock, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored,
};

pub(super) struct ArchiveReadback<'a, S, C> {
    store: &'a S,
    clock: &'a C,
    timeout: Duration,
}

impl<'a, S, C: Clock> ArchiveReadback<'a, S, C> {
    pub(super) const fn new(store: &'a S, clock: &'a C, timeout: Duration) -> Self {
        Self {
            store,
            clock,
            timeout,
        }
    }

    async fn read<T>(
        &self,
        request: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        tokio::select! {
            biased;
            () = self.clock.sleep(self.timeout) => {
                Err(StoreError::Unavailable("legacy A5 archive read timed out".into()))
            }
            result = request => result,
        }
    }
}

impl<S: ObjectStore, C: Clock> ObjectStore for ArchiveReadback<'_, S, C> {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.read(self.store.get_for_readback(path, range)).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.read(self.store.list(prefix, start_after)).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.read(self.store.head(path)).await
    }

    fn put(
        &self,
        _: &ObjectPath,
        _: Bytes,
        _: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> {
        ready(Err(StoreError::Invalid(
            "legacy A5 archive readback is read-only".into(),
        )))
    }

    fn delete(&self, _: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> {
        ready(Err(StoreError::Invalid(
            "legacy A5 archive readback is read-only".into(),
        )))
    }
}
