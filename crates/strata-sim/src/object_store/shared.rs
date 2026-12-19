//! Shared handle for direct access to the simulated store.

use super::{
    Arc, ByteRange, Bytes, Object, ObjectMeta, ObjectPath, ObjectStore, PutAdmission, PutMode,
    Redundancy, SimObjectStore, StoreError, Stored,
};

/// Adapter implementing [`ObjectStore`] for `Arc<SimObjectStore>` so simulated
/// nodes share one cluster object store cleanly.
#[derive(Clone, Debug)]
pub struct SharedSimStore(pub Arc<SimObjectStore>);

impl ObjectStore for SharedSimStore {
    fn redundancy(&self) -> Redundancy {
        self.0.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.0.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.0.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.0.put(path, body, mode).await
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        self.0.put_admitted(path, body, mode, admission).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.0.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.0.delete(path).await
    }
}
