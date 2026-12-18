use strata_node::archive::{
    ArchiveProgress, CatalogBuilder, SegmentBuilder, SegmentHeader, UploadedSegment, load_catalog,
    publish_catalog, segment_path,
};
use strata_node::coord::RetentionClass;
use strata_sim::object_store::{ObjectStoreFaults, SimObjectStore};
use strata_substrate::{ObjectStore, PutMode, Redundancy};

#[tokio::test]
async fn catalog_create_with_a_lost_response_is_confirmed_by_readback() {
    let store = SimObjectStore::new(28, Redundancy::MultiZone);
    let receipt = UploadedSegment {
        header: SegmentHeader {
            node_epoch: 9,
            sequence: 1,
            created_at_ms: 60_000,
        },
        retention_class: RetentionClass::Standard,
        path: segment_path(2, RetentionClass::Standard, "node-a", 9, 1).unwrap(),
        runs: Vec::new(),
    };
    let segment = SegmentBuilder::new(receipt.header).unwrap().finish();
    store
        .put(&receipt.path, segment, PutMode::Create)
        .await
        .unwrap();
    store.set_faults(ObjectStoreFaults {
        indeterminate_prob: 1.0,
        ..ObjectStoreFaults::default()
    });
    let mut catalog = CatalogBuilder::new(2, "node-a", 9, 60_000).unwrap();
    catalog.record(&receipt).unwrap();
    let draft = catalog.finish(&ArchiveProgress::new(2)).unwrap();
    let path = publish_catalog(&store, 2, &draft).await.unwrap().unwrap();

    let token = store.head(&path).await.unwrap().token;
    let loaded = load_catalog(&store, 2, "node-a", 9, 60_001)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&loaded, draft.catalog());
    assert_eq!(
        publish_catalog(&store, 2, &draft).await.unwrap(),
        Some(path.clone())
    );
    assert_eq!(store.head(&path).await.unwrap().token, token);
}
