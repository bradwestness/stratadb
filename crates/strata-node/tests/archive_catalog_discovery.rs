use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use strata_node::archive::{
    ArchiveProgress, CatalogBuilder, CatalogDiscovery, CatalogDiscoveryStep, CatalogError,
    RunIndex, SegmentHeader, UploadedSegment, catalog_path, publish_catalog, segment_path,
};
use strata_node::coord::RetentionClass;
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Epoch, LogPosition, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode,
    Redundancy, StoreError, Stored,
};

const GENERATION: u64 = 5;
const NODE: &str = "Node-A";
const INCARNATION: u64 = 13;
const MINUTE_MS: u64 = 60_000;

async fn publish(store: &impl ObjectStore, minute: u64) -> ObjectPath {
    let at_ms = minute * MINUTE_MS;
    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, at_ms).unwrap();
    builder
        .record(&UploadedSegment {
            header: SegmentHeader {
                sequence: 1,
                node_epoch: INCARNATION,
                created_at_ms: at_ms,
            },
            retention_class: RetentionClass::Standard,
            path: segment_path(GENERATION, RetentionClass::Standard, NODE, INCARNATION, 1).unwrap(),
            runs: vec![RunIndex {
                partition_id: 1,
                upload_epoch: Epoch(1),
                first_pos: LogPosition(1),
                last_pos: LogPosition(1),
                byte_offset: 32,
                byte_len: 60,
                min_hlc_us: 0,
                max_hlc_us: 0,
            }],
        })
        .unwrap();
    let draft = builder.finish(&ArchiveProgress::new(GENERATION)).unwrap();
    publish_catalog(store, GENERATION, &draft)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn discovers_catalogs_across_empty_pages_and_skips_corrupt_minutes() {
    let store = MemoryObjectStore::default();
    let prefix = ObjectPath::parse("gen-5/catalogs/_4e6f64652d41/13").unwrap();
    // This occupies the first listing page without introducing a catalog candidate.
    for n in 0..64 {
        let unrelated = prefix.child(&format!("-ignored-{n:03}")).unwrap();
        store
            .put(&unrelated, Bytes::new(), PutMode::Create)
            .await
            .unwrap();
    }
    for minute in 0..68 {
        if minute != 2 {
            publish(&store, minute).await;
        }
    }
    let corrupt = catalog_path(GENERATION, NODE, INCARNATION, 2 * MINUTE_MS).unwrap();
    store
        .put(
            &corrupt,
            Bytes::from_static(b"invalid catalog"),
            PutMode::Create,
        )
        .await
        .unwrap();
    let other = catalog_path(GENERATION, NODE, INCARNATION + 1, 0).unwrap();
    store
        .put(&other, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    let nested = prefix.child("nested/19700101T0000.json").unwrap();
    store
        .put(&nested, Bytes::new(), PutMode::Create)
        .await
        .unwrap();

    let mut discovery = CatalogDiscovery::new(GENERATION, NODE, INCARNATION).unwrap();
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Continue
    ));
    for minute in 0..68 {
        match discovery.next(&store).await.unwrap() {
            CatalogDiscoveryStep::Catalog(catalog) => {
                assert_ne!(minute, 2);
                assert_eq!(catalog.created_at_ms, minute * MINUTE_MS);
            }
            CatalogDiscoveryStep::Invalid {
                path,
                error: CatalogError::Codec(_),
            } => {
                assert_eq!(minute, 2);
                assert_eq!(path, corrupt);
            }
            other => panic!("unexpected discovery step {other:?}"),
        }
    }
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Complete
    ));
}

#[derive(Default)]
struct RetryStore {
    inner: MemoryObjectStore,
    fail_get: AtomicBool,
    lists: AtomicUsize,
}

impl ObjectStore for RetryStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.fail_get.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Unavailable(
                "injected catalog read failure".into(),
            ));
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
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

#[tokio::test]
async fn transient_read_retries_the_same_candidate_and_missing_catalog_is_reported() {
    let store = RetryStore::default();
    publish(&store, 0).await;
    let second = publish(&store, 1).await;
    let mut discovery = CatalogDiscovery::new(GENERATION, NODE, INCARNATION).unwrap();
    store.fail_get.store(true, Ordering::SeqCst);
    assert!(matches!(
        discovery.next(&store).await,
        Err(CatalogError::Store(StoreError::Unavailable(_)))
    ));

    let CatalogDiscoveryStep::Catalog(catalog) = discovery.next(&store).await.unwrap() else {
        panic!("expected the first catalog to be retried");
    };
    assert_eq!(catalog.created_at_ms, 0);
    store.delete(&second).await.unwrap();
    assert!(
        matches!(discovery.next(&store).await.unwrap(), CatalogDiscoveryStep::Missing(path) if path == second)
    );
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Complete
    ));
    assert_eq!(store.lists.load(Ordering::SeqCst), 1);
}
