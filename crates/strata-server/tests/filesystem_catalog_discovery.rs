#![cfg(unix)]

use std::fs::OpenOptions;

use strata_host::FilesystemObjectStore;
use strata_node::archive::{
    ArchiveProgress, CatalogBuilder, CatalogDiscovery, CatalogDiscoveryStep, CatalogDraft,
    CatalogError, RunIndex, SegmentHeader, UploadedSegment, publish_catalog, segment_path,
};
use strata_node::coord::RetentionClass;
use strata_server::ConfiguredObjectStore;
use strata_substrate::{Epoch, LogPosition, ObjectPath, StoreError};

const GENERATION: u64 = 1;
const NODE: &str = "node-a";
const INCARNATION: u64 = 2;

async fn publish_minute(store: &ConfiguredObjectStore, at_ms: u64, sequence: u64) -> ObjectPath {
    publish_catalog(store, GENERATION, &catalog_draft(at_ms, sequence))
        .await
        .unwrap()
        .unwrap()
}

fn catalog_draft(at_ms: u64, sequence: u64) -> CatalogDraft {
    let retention = RetentionClass::Standard;
    let mut builder = CatalogBuilder::new(GENERATION, NODE, INCARNATION, at_ms).unwrap();
    builder
        .record(&UploadedSegment {
            header: SegmentHeader {
                sequence,
                node_epoch: INCARNATION,
                created_at_ms: at_ms,
            },
            retention_class: retention,
            path: segment_path(GENERATION, retention, NODE, INCARNATION, sequence).unwrap(),
            runs: vec![RunIndex {
                partition_id: 1,
                upload_epoch: Epoch(1),
                first_pos: LogPosition(sequence),
                last_pos: LogPosition(sequence),
                byte_offset: 32,
                byte_len: 60,
                min_hlc_us: 0,
                max_hlc_us: 0,
            }],
        })
        .unwrap();
    builder.finish(&ArchiveProgress::new(GENERATION)).unwrap()
}

#[tokio::test]
async fn publication_treats_a_truncated_occupied_frame_as_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let store = ConfiguredObjectStore::Filesystem(FilesystemObjectStore::open(dir.path()).unwrap());
    let occupied = publish_minute(&store, 0, 1).await;
    let frame = dir.path().join(format!("objects/{occupied}@obj"));
    OpenOptions::new()
        .write(true)
        .open(&frame)
        .unwrap()
        .set_len(8)
        .unwrap();
    let original = std::fs::read(&frame).unwrap();

    assert!(matches!(
        publish_catalog(&store, GENERATION, &catalog_draft(0, 1)).await,
        Err(CatalogError::Conflict(path)) if path == occupied
    ));
    assert_eq!(std::fs::read(&frame).unwrap(), original);
    publish_minute(&store, 60_000, 2).await;
}

#[tokio::test]
async fn discovery_reports_a_truncated_frame_and_reaches_the_next_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let store = ConfiguredObjectStore::Filesystem(FilesystemObjectStore::open(dir.path()).unwrap());
    let corrupt = publish_minute(&store, 0, 1).await;
    publish_minute(&store, 60_000, 2).await;

    let frame = dir.path().join(format!("objects/{corrupt}@obj"));
    OpenOptions::new()
        .write(true)
        .open(frame)
        .unwrap()
        .set_len(8)
        .unwrap();

    let mut discovery = CatalogDiscovery::new(GENERATION, NODE, INCARNATION).unwrap();
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Invalid {
            path,
            error: CatalogError::Store(StoreError::Corrupt { .. }),
        } if path == corrupt
    ));
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Catalog(catalog) if catalog.created_at_ms == 60_000
    ));
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Complete
    ));
}
