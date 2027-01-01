//! Concrete host [`strata_substrate::Env`] wiring (`ConfiguredObjectStore`, `ConfiguredLogDevice`,
//! `TonicPeerTransport`, and `SystemClock`).

use std::num::NonZeroUsize;

use bytes::Bytes;
use strata_cloud::CloudObjectStore;
use strata_host::FilesystemObjectStore;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, StoreError, Stored,
};

mod boot;
mod encrypted_store;
mod journal;
mod mirror_observer;
mod partition_env;
mod plain_store;
mod server_env;
pub use boot::{boot_node, build_primary_store};
pub use encrypted_store::{EncryptedObjectStore, PlainObjectStore};
pub use journal::ConfiguredLogDevice;
pub(crate) use mirror_observer::{DrMirrorNotifier, MirrorObservedStore, UnobservedObjectStore};
pub use partition_env::PartitionEnv;
pub use server_env::ServerEnv;
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod test_store;

/// Static-dispatch enum over compiled-in [`ObjectStore`] adapters.
pub enum ConfiguredObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
    Encrypted(Box<EncryptedObjectStore>),
    Observed(Box<MirrorObservedStore>),
    #[cfg(all(test, target_os = "linux"))]
    PausedMemory(test_store::PausedMemoryStore),
}

impl ConfiguredObjectStore {
    /// Returns the underlying local filesystem store when unencrypted (safe for advisory
    /// reads and direct filesystem write reservations without bypassing KMS).
    #[must_use]
    pub(crate) const fn as_filesystem(&self) -> Option<&FilesystemObjectStore> {
        match self {
            Self::Filesystem(s) => Some(s),
            Self::Observed(obs) => obs.as_filesystem(),
            _ => None,
        }
    }

    /// Returns `true` if backed by a KMS-encrypted local filesystem store (uses `ReclaimMode::Pinned`
    /// through the encrypted primary store rather than raw unencrypted filesystem reservations).
    #[must_use]
    pub(crate) const fn is_encrypted_filesystem(&self) -> bool {
        match self {
            Self::Encrypted(s) => s.is_filesystem(),
            Self::Observed(obs) => obs.is_encrypted_filesystem(),
            _ => false,
        }
    }

    /// Returns `true` if backed directly by a cloud object store adapter (unwrapping KMS
    /// envelope encryption and DR mirror observation wrappers).
    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        match self {
            Self::Cloud(_) => true,
            Self::Encrypted(s) => s.is_cloud(),
            Self::Observed(obs) => obs.is_cloud(),
            _ => false,
        }
    }
}

impl ObjectStore for ConfiguredObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(s) => s.redundancy(),
            Self::Memory(s) => s.redundancy(),
            Self::Cloud(s) => s.redundancy(),
            Self::Encrypted(s) => s.redundancy(),
            Self::Observed(s) => s.redundancy(),
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get(path, range).await,
            Self::Memory(s) => s.get(path, range).await,
            Self::Cloud(s) => s.get(path, range).await,
            Self::Encrypted(s) => Box::pin(s.get(path, range)).await,
            Self::Observed(s) => Box::pin(s.get(path, range)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.delay_read().await;
                s.pause(path, test_store::Operation::Read).await;
                s.inner.get(path, range).await
            }
        }
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(store) => store.get_for_readback(path, range).await,
            Self::Cloud(store) => store.get_for_readback(path, range).await,
            Self::Encrypted(store) => Box::pin(store.get_for_readback(path, range)).await,
            Self::Observed(store) => Box::pin(store.get_for_readback(path, range)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(_) => self.get(path, range).await,
            Self::Memory(store) => store.get_for_readback(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Filesystem(s) => s.head(path).await,
            Self::Memory(s) => s.head(path).await,
            Self::Cloud(s) => s.head(path).await,
            Self::Encrypted(s) => Box::pin(s.head(path)).await,
            Self::Observed(s) => Box::pin(s.head(path)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.delay_head().await;
                s.inner.head(path).await
            }
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(s) => s.put(path, body, mode).await,
            Self::Memory(s) => s.put(path, body, mode).await,
            Self::Cloud(s) => s.put(path, body, mode).await,
            Self::Encrypted(s) => Box::pin(s.put(path, body, mode)).await,
            Self::Observed(s) => Box::pin(s.put(path, body, mode)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                let stored = s.inner.put(path, body, mode).await?;
                s.pause(path, test_store::Operation::WriteReceipt).await;
                Ok(stored)
            }
        }
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Memory(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Cloud(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Encrypted(s) => Box::pin(s.put_admitted(path, body, mode, admission)).await,
            Self::Observed(s) => Box::pin(s.put_admitted(path, body, mode, admission)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.pause(path, test_store::Operation::AdmittedWrite).await;
                s.inner.put_admitted(path, body, mode, admission).await
            }
        }
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(store) => store.put_background(path, body, mode).await,
            Self::Encrypted(store) => Box::pin(store.put_background(path, body, mode)).await,
            Self::Observed(store) => Box::pin(store.put_background(path, body, mode)).await,
            _ => self.put(path, body, mode).await,
        }
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        match self {
            Self::Filesystem(store) => {
                store
                    .put_admitted_background(path, body, mode, admission)
                    .await
            }
            Self::Encrypted(store) => {
                Box::pin(store.put_admitted_background(path, body, mode, admission)).await
            }
            Self::Observed(store) => {
                Box::pin(store.put_admitted_background(path, body, mode, admission)).await
            }
            _ => self.put_admitted(path, body, mode, admission).await,
        }
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list(prefix, start_after).await,
            Self::Memory(s) => s.list(prefix, start_after).await,
            Self::Cloud(s) => s.list(prefix, start_after).await,
            Self::Encrypted(s) => Box::pin(s.list(prefix, start_after)).await,
            Self::Observed(s) => Box::pin(s.list(prefix, start_after)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list(prefix, start_after).await,
        }
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(store) => store.list_for_readback(prefix, start_after).await,
            Self::Encrypted(store) => Box::pin(store.list_for_readback(prefix, start_after)).await,
            Self::Observed(store) => Box::pin(store.list_for_readback(prefix, start_after)).await,
            _ => self.list(prefix, start_after).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Filesystem(s) => s.delete(path).await,
            Self::Memory(s) => s.delete(path).await,
            Self::Cloud(s) => s.delete(path).await,
            Self::Encrypted(s) => Box::pin(s.delete(path)).await,
            Self::Observed(s) => Box::pin(s.delete(path)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.delete(path).await,
        }
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
            Self::Memory(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
            Self::Cloud(store) => {
                store
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
            Self::Encrypted(store) => {
                Box::pin(store.list_child_objects_page(prefix, continuation, limit)).await
            }
            Self::Observed(store) => {
                Box::pin(store.list_child_objects_page(prefix, continuation, limit)).await
            }
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => {
                s.inner
                    .list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(store) => {
                store
                    .list_child_objects_page_for_readback(prefix, continuation, limit)
                    .await
            }
            Self::Encrypted(store) => {
                Box::pin(store.list_child_objects_page_for_readback(prefix, continuation, limit))
                    .await
            }
            Self::Observed(store) => {
                Box::pin(store.list_child_objects_page_for_readback(prefix, continuation, limit))
                    .await
            }
            _ => {
                self.list_child_objects_page(prefix, continuation, limit)
                    .await
            }
        }
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        match self {
            Self::Filesystem(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Memory(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Cloud(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Encrypted(store) => store.child_object_listing(prefix, limit, for_readback),
            Self::Observed(store) => store.child_object_listing(prefix, limit, for_readback),
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(store) => {
                store
                    .inner
                    .child_object_listing(prefix, limit, for_readback)
            }
        }
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes(prefix).await,
            Self::Memory(s) => s.list_child_prefixes(prefix).await,
            Self::Cloud(s) => s.list_child_prefixes(prefix).await,
            Self::Encrypted(s) => Box::pin(s.list_child_prefixes(prefix)).await,
            Self::Observed(s) => Box::pin(s.list_child_prefixes(prefix)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list_child_prefixes(prefix).await,
        }
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Memory(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Cloud(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Encrypted(s) => Box::pin(s.list_child_prefixes_page(prefix, continuation)).await,
            Self::Observed(s) => Box::pin(s.list_child_prefixes_page(prefix, continuation)).await,
            #[cfg(all(test, target_os = "linux"))]
            Self::PausedMemory(s) => s.inner.list_child_prefixes_page(prefix, continuation).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use strata_host::FilesystemObjectStore;
    use strata_node::security::LocalStaticKms;
    use tempfile::TempDir;

    use super::{
        ConfiguredObjectStore, DrMirrorNotifier, EncryptedObjectStore, MirrorObservedStore,
        PlainObjectStore, UnobservedObjectStore,
    };

    #[test]
    fn encrypted_store_preserves_kms_boundary_and_pinned_reclaim_detection() {
        let dir = TempDir::new().expect("tempdir");
        let fs = FilesystemObjectStore::open(dir.path()).expect("fs");
        let kms = LocalStaticKms::new();
        let enc = EncryptedObjectStore::new(PlainObjectStore::Filesystem(fs), "k1".into(), kms);
        let store = ConfiguredObjectStore::Encrypted(Box::new(enc));
        assert!(store.as_filesystem().is_none());
        assert!(store.is_encrypted_filesystem());
        assert!(!store.is_cloud());

        let fs2 = FilesystemObjectStore::open(dir.path()).expect("fs2");
        let kms2 = LocalStaticKms::new();
        let enc2 = EncryptedObjectStore::new(PlainObjectStore::Filesystem(fs2), "k1".into(), kms2);
        let obs = MirrorObservedStore::new(
            UnobservedObjectStore::Encrypted(Box::new(enc2)),
            Arc::new(DrMirrorNotifier::new()),
        );
        let observed = ConfiguredObjectStore::Observed(Box::new(obs));
        assert!(observed.as_filesystem().is_none());
        assert!(observed.is_encrypted_filesystem());
        assert!(!observed.is_cloud());
    }
}
