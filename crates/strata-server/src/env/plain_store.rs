//! Non-recursive concrete backing [`ObjectStore`] enum wrapped by [`super::EncryptedObjectStore`].

use std::num::NonZeroUsize;

use bytes::Bytes;
use strata_cloud::CloudObjectStore;
use strata_host::FilesystemObjectStore;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, StoreError, Stored,
};

/// Non-recursive concrete backing store wrapped by [`super::EncryptedObjectStore`].
pub enum PlainObjectStore {
    Filesystem(FilesystemObjectStore),
    Memory(MemoryObjectStore),
    Cloud(CloudObjectStore),
}

impl PlainObjectStore {
    /// Returns the underlying local filesystem store if backed by local filesystem storage.
    #[must_use]
    pub(crate) const fn as_filesystem(&self) -> Option<&FilesystemObjectStore> {
        match self {
            Self::Filesystem(s) => Some(s),
            Self::Memory(_) | Self::Cloud(_) => None,
        }
    }

    /// Returns `true` if backed directly by a cloud object store adapter.
    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        matches!(self, Self::Cloud(_))
    }
}

impl ObjectStore for PlainObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Filesystem(s) => s.redundancy(),
            Self::Memory(s) => s.redundancy(),
            Self::Cloud(s) => s.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get(path, range).await,
            Self::Memory(s) => s.get(path, range).await,
            Self::Cloud(s) => s.get(path, range).await,
        }
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Filesystem(s) => s.get_for_readback(path, range).await,
            Self::Memory(s) => s.get_for_readback(path, range).await,
            Self::Cloud(s) => s.get_for_readback(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Filesystem(s) => s.head(path).await,
            Self::Memory(s) => s.head(path).await,
            Self::Cloud(s) => s.head(path).await,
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
        }
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Filesystem(s) => s.put_background(path, body, mode).await,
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
            Self::Filesystem(s) => s.put_admitted_background(path, body, mode, admission).await,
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
        }
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_for_readback(prefix, start_after).await,
            _ => self.list(prefix, start_after).await,
        }
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(s) => s.list_child_objects_page(prefix, continuation, limit).await,
            Self::Memory(s) => s.list_child_objects_page(prefix, continuation, limit).await,
            Self::Cloud(s) => s.list_child_objects_page(prefix, continuation, limit).await,
        }
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Filesystem(s) => {
                s.list_child_objects_page_for_readback(prefix, continuation, limit)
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
            Self::Filesystem(s) => s.child_object_listing(prefix, limit, for_readback),
            Self::Memory(s) => s.child_object_listing(prefix, limit, for_readback),
            Self::Cloud(s) => s.child_object_listing(prefix, limit, for_readback),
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
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Filesystem(s) => s.delete(path).await,
            Self::Memory(s) => s.delete(path).await,
            Self::Cloud(s) => s.delete(path).await,
        }
    }
}
