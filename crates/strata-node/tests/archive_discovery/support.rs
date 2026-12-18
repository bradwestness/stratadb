use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, ChildPrefixPage, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy,
    StoreError, Stored,
};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct TestStore {
    pub(super) inner: MemoryObjectStore,
    pub(super) head_reads: AtomicUsize,
    pub(super) unavailable: Option<ObjectPath>,
    pub(super) pause: Option<ObjectPath>,
    pub(super) paused: Notify,
    pub(super) resume: Notify,
    pub(super) pages: Option<Mutex<VecDeque<ListPage>>>,
}

pub(super) struct ListPage {
    pub(super) requested_continuation: Option<&'static str>,
    pub(super) result: Result<ChildPrefixPage, StoreError>,
}

impl ObjectStore for TestStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path.as_str().starts_with("partitions/") {
            self.head_reads.fetch_add(1, Ordering::Relaxed);
        }
        if self.unavailable.as_ref() == Some(path) {
            return Err(StoreError::Unavailable(format!("unreadable object {path}")));
        }
        if self.pause.as_ref() == Some(path) {
            self.paused.notify_one();
            self.resume.notified().await;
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
        let Some(pages) = &self.pages else {
            return self
                .inner
                .list_child_prefixes_page(prefix, continuation)
                .await;
        };
        assert_eq!(prefix.as_str(), "partitions");
        let page = pages
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected page request");
        assert_eq!(continuation, page.requested_continuation);
        page.result
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
