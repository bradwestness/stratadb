//! Event-driven primary [`ObjectStore`] observer notifying the DR secondary mirror worker
//! immediately on eligible immutable and metadata writes without bucket-wide `LIST` polling.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex as StdMutex};

use bytes::Bytes;
use strata_host::FilesystemObjectStore;
use strata_node::dr::should_mirror_path;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutAdmission, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

use super::{EncryptedObjectStore, PlainObjectStore};

/// Maximum hinted paths buffered before coalescing into a full reconciliation pass.
const MAX_HINT_PATHS: usize = 4_096;

#[derive(Default)]
struct PendingHints {
    paths: BTreeSet<ObjectPath>,
    needs_full_reconcile: bool,
}

/// Lock-light bounded event queue waking the DR mirror worker on primary object writes.
#[derive(Default)]
pub(crate) struct DrMirrorNotifier {
    pending: StdMutex<PendingHints>,
    wake: Notify,
}

impl DrMirrorNotifier {
    /// Creates an empty event-driven mirror notifier.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Records a newly written primary `path` if eligible for DR mirroring and wakes the worker.
    pub(crate) fn observe(&self, path: &ObjectPath) {
        let raw = path.as_str();
        if !should_mirror_path(raw) && !is_mirror_metadata_path(raw) {
            return;
        }
        {
            let mut guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.paths.len() >= MAX_HINT_PATHS {
                guard.needs_full_reconcile = true;
            } else {
                guard.paths.insert(path.clone());
            }
        }
        self.wake.notify_one();
    }

    /// Drains all buffered hinted paths and whether an overflow full reconciliation is required.
    #[must_use]
    pub(crate) fn take_pending(&self) -> (Vec<ObjectPath>, bool) {
        let mut guard = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let needs_full = std::mem::take(&mut guard.needs_full_reconcile);
        let paths = std::mem::take(&mut guard.paths).into_iter().collect();
        (paths, needs_full)
    }

    /// Waits until at least one eligible primary write has been observed.
    ///
    /// Registers with the underlying [`Notify`] *before* checking pending state so a concurrent
    /// `observe()` call cannot lose its wakeup between the empty check and awaiting.
    pub(crate) async fn notified(&self) {
        let notified = self.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !guard.paths.is_empty() || guard.needs_full_reconcile {
                return;
            }
        }
        notified.await;
    }
}

/// Non-recursive concrete store wrapped by [`MirrorObservedStore`].
pub enum UnobservedObjectStore {
    Plain(PlainObjectStore),
    Encrypted(Box<EncryptedObjectStore>),
}

impl UnobservedObjectStore {
    #[must_use]
    pub(crate) const fn as_filesystem(&self) -> Option<&FilesystemObjectStore> {
        match self {
            Self::Plain(s) => s.as_filesystem(),
            Self::Encrypted(_) => None,
        }
    }

    #[must_use]
    pub(crate) const fn is_encrypted_filesystem(&self) -> bool {
        match self {
            Self::Encrypted(s) => s.is_filesystem(),
            Self::Plain(_) => false,
        }
    }

    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        match self {
            Self::Plain(s) => s.is_cloud(),
            Self::Encrypted(s) => s.is_cloud(),
        }
    }
}

impl ObjectStore for UnobservedObjectStore {
    fn redundancy(&self) -> Redundancy {
        match self {
            Self::Plain(s) => s.redundancy(),
            Self::Encrypted(s) => s.redundancy(),
        }
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        match self {
            Self::Plain(s) => s.get(path, range).await,
            Self::Encrypted(s) => s.get(path, range).await,
        }
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        match self {
            Self::Plain(s) => s.get_for_readback(path, range).await,
            Self::Encrypted(s) => s.get_for_readback(path, range).await,
        }
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        match self {
            Self::Plain(s) => s.head(path).await,
            Self::Encrypted(s) => s.head(path).await,
        }
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Plain(s) => s.put(path, body, mode).await,
            Self::Encrypted(s) => s.put(path, body, mode).await,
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
            Self::Plain(s) => s.put_admitted(path, body, mode, admission).await,
            Self::Encrypted(s) => s.put_admitted(path, body, mode, admission).await,
        }
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self {
            Self::Plain(s) => s.put_background(path, body, mode).await,
            Self::Encrypted(s) => s.put_background(path, body, mode).await,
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
            Self::Plain(s) => s.put_admitted_background(path, body, mode, admission).await,
            Self::Encrypted(s) => s.put_admitted_background(path, body, mode, admission).await,
        }
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Plain(s) => s.list(prefix, start_after).await,
            Self::Encrypted(s) => s.list(prefix, start_after).await,
        }
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        match self {
            Self::Plain(s) => s.list_for_readback(prefix, start_after).await,
            Self::Encrypted(s) => s.list_for_readback(prefix, start_after).await,
        }
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        match self {
            Self::Plain(s) => s.delete(path).await,
            Self::Encrypted(s) => s.delete(path).await,
        }
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Plain(s) => s.list_child_objects_page(prefix, continuation, limit).await,
            Self::Encrypted(s) => s.list_child_objects_page(prefix, continuation, limit).await,
        }
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        match self {
            Self::Plain(s) => {
                s.list_child_objects_page_for_readback(prefix, continuation, limit)
                    .await
            }
            Self::Encrypted(s) => {
                s.list_child_objects_page_for_readback(prefix, continuation, limit)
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
            Self::Plain(s) => s.child_object_listing(prefix, limit, for_readback),
            Self::Encrypted(s) => s.child_object_listing(prefix, limit, for_readback),
        }
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        match self {
            Self::Plain(s) => s.list_child_prefixes(prefix).await,
            Self::Encrypted(s) => s.list_child_prefixes(prefix).await,
        }
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        match self {
            Self::Plain(s) => s.list_child_prefixes_page(prefix, continuation).await,
            Self::Encrypted(s) => s.list_child_prefixes_page(prefix, continuation).await,
        }
    }
}

/// Transparent [`ObjectStore`] wrapper notifying [`DrMirrorNotifier`] after successful puts.
pub struct MirrorObservedStore {
    inner: UnobservedObjectStore,
    notifier: Arc<DrMirrorNotifier>,
}

impl MirrorObservedStore {
    /// Wraps `inner` to notify `notifier` on every successful eligible primary write.
    #[must_use]
    pub(crate) const fn new(inner: UnobservedObjectStore, notifier: Arc<DrMirrorNotifier>) -> Self {
        Self { inner, notifier }
    }

    #[must_use]
    pub(crate) const fn as_filesystem(&self) -> Option<&FilesystemObjectStore> {
        self.inner.as_filesystem()
    }

    #[must_use]
    pub(crate) const fn is_encrypted_filesystem(&self) -> bool {
        self.inner.is_encrypted_filesystem()
    }

    #[must_use]
    pub(crate) const fn is_cloud(&self) -> bool {
        self.inner.is_cloud()
    }
}

impl ObjectStore for MirrorObservedStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        self.inner.get_for_readback(path, range).await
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
        let stored = self.inner.put(path, body, mode).await?;
        self.notifier.observe(path);
        Ok(stored)
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let stored = self.inner.put_admitted(path, body, mode, admission).await?;
        self.notifier.observe(path);
        Ok(stored)
    }

    async fn put_background(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let stored = self.inner.put_background(path, body, mode).await?;
        self.notifier.observe(path);
        Ok(stored)
    }

    async fn put_admitted_background<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        let stored = self
            .inner
            .put_admitted_background(path, body, mode, admission)
            .await?;
        self.notifier.observe(path);
        Ok(stored)
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn list_for_readback(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list_for_readback(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.inner
            .list_child_objects_page(prefix, continuation, limit)
            .await
    }

    async fn list_child_objects_page_for_readback(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.inner
            .list_child_objects_page_for_readback(prefix, continuation, limit)
            .await
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        for_readback: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        self.inner.child_object_listing(prefix, limit, for_readback)
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        self.inner.list_child_prefixes(prefix).await
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        self.inner
            .list_child_prefixes_page(prefix, continuation)
            .await
    }
}

fn is_mirror_metadata_path(path: &str) -> bool {
    let is_head = path
        .strip_prefix("partitions/")
        .and_then(|rest| rest.strip_suffix("/head"))
        .is_some_and(|pid| !pid.is_empty() && !pid.contains('/'));
    if is_head {
        return true;
    }
    path.starts_with("gen-") && path.ends_with("/schema.json")
}
