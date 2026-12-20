//! Bounds each storage request during the pre-admission archive scan.

use std::future::{Future, ready};
use std::num::NonZeroUsize;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{
    ByteRange, ChildObjectListing, ChildObjectPage, ChildObjectPageFuture, ChildPrefixPage, Clock,
    Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};

pub(crate) struct ArchiveReadback<'a, S, C> {
    store: &'a S,
    clock: &'a C,
    timeout: Duration,
}

impl<'a, S, C: Clock> ArchiveReadback<'a, S, C> {
    pub(crate) const fn new(store: &'a S, clock: &'a C, timeout: Duration) -> Self {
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

struct ReadbackListing<'a, 's, S, C> {
    readback: &'a ArchiveReadback<'s, S, C>,
    listing: Box<dyn ChildObjectListing + 'a>,
}

impl<S: ObjectStore, C: Clock> ChildObjectListing for ReadbackListing<'_, '_, S, C> {
    fn next_page(&mut self) -> ChildObjectPageFuture<'_> {
        Box::pin(self.readback.read(self.listing.next_page()))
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
        self.read(self.store.list_for_readback(prefix, start_after))
            .await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        self.read(
            self.store
                .list_child_objects_page_for_readback(prefix, continuation, limit),
        )
        .await
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        self.read(self.store.list_child_prefixes(prefix)).await
    }

    fn child_object_listing(
        &self,
        prefix: &ObjectPath,
        limit: NonZeroUsize,
        _: bool,
    ) -> Box<dyn ChildObjectListing + '_> {
        Box::new(ReadbackListing {
            readback: self,
            listing: self.store.child_object_listing(prefix, limit, true),
        })
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        self.read(self.store.list_child_prefixes_page(prefix, continuation))
            .await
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

#[cfg(test)]
mod tests {
    use strata_substrate::memory::ManualClock;

    use super::*;

    struct PagedStore;

    impl ObjectStore for PagedStore {
        fn redundancy(&self) -> Redundancy {
            Redundancy::SingleZone
        }

        fn get(
            &self,
            _: &ObjectPath,
            _: Option<ByteRange>,
        ) -> impl Future<Output = Result<Object, StoreError>> {
            ready(Err(StoreError::Invalid("unexpected object read".into())))
        }

        fn head(&self, _: &ObjectPath) -> impl Future<Output = Result<ObjectMeta, StoreError>> {
            ready(Err(StoreError::Invalid("unexpected metadata read".into())))
        }

        fn list(
            &self,
            _: Option<&ObjectPath>,
            _: Option<&ObjectPath>,
        ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> {
            ready(Err(StoreError::Invalid(
                "readback must use native pagination".into(),
            )))
        }

        fn list_child_objects_page(
            &self,
            prefix: &ObjectPath,
            continuation: Option<&str>,
            limit: NonZeroUsize,
        ) -> impl Future<Output = Result<ChildObjectPage, StoreError>> {
            assert_eq!(limit, NonZeroUsize::MIN);
            ready(match continuation {
                None => Ok(ChildObjectPage {
                    paths: vec![prefix.child("first").unwrap()],
                    continuation: Some("opaque cursor".into()),
                }),
                Some("opaque cursor") => Ok(ChildObjectPage {
                    paths: vec![prefix.child("second").unwrap()],
                    continuation: None,
                }),
                _ => panic!("readback changed the store cursor"),
            })
        }

        fn put(
            &self,
            _: &ObjectPath,
            _: Bytes,
            _: PutMode,
        ) -> impl Future<Output = Result<Stored, StoreError>> {
            ready(Err(StoreError::Invalid("unexpected object write".into())))
        }

        fn delete(&self, _: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> {
            ready(Err(StoreError::Invalid(
                "unexpected object deletion".into(),
            )))
        }
    }

    #[tokio::test]
    async fn readback_preserves_native_object_pages_and_continuations() {
        let clock = ManualClock::default();
        let readback = ArchiveReadback::new(&PagedStore, &clock, Duration::from_secs(2));
        let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
        let mut listing = readback.child_object_listing(&prefix, NonZeroUsize::MIN, false);
        let first = listing.next_page().await.unwrap();
        assert_eq!(first.paths, [prefix.child("first").unwrap()]);
        assert_eq!(first.continuation.as_deref(), Some("opaque cursor"));
        let second = listing.next_page().await.unwrap();
        assert_eq!(second.paths, [prefix.child("second").unwrap()]);
        assert!(second.continuation.is_none());
    }
}
