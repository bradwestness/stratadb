use strata_host::FilesystemObjectStore;
use strata_node::archive::{
    CatalogDiscovery, CatalogDiscoveryStep, NodeCatalog, Segment, SegmentBuilder, catalog_path,
};
use strata_substrate::PutMode;

use super::*;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn resumed_catalog_records_only_its_suffix_and_a_later_restart_can_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let config = || rf1_config(dir.path());
    let (old_incarnation, prior) = publish_prior_archive(config()).await;
    let store = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    latest_catalog(&store, old_incarnation).await;
    let second = RunningNode::start(config()).await.unwrap();
    let new_incarnation = second.env().local_node_epoch("node-a").unwrap().get();
    let new_write = put_document(&second, "new").await;
    archived_write(&second, point(&prior), new_write.position, "new").await;
    let old_segment = old_stream(old_incarnation)
        .child("000000000001.stsg")
        .unwrap();
    store.delete(&old_segment).await.unwrap();

    second.shutdown().await.unwrap();

    let catalog = latest_catalog(&store, new_incarnation).await;
    assert!(!catalog.archived_hwm.contains_key("p0"));
    assert!(
        catalog
            .segments
            .iter()
            .flat_map(|segment| &segment.partitions)
            .all(|span| span.first_pos > LogPosition(prior.position))
    );

    let third = RunningNode::start(config()).await.unwrap();
    archived_write(&third, LogPoint::default(), prior.position, "prior").await;
    third.shutdown().await.unwrap();
}

async fn latest_catalog(store: &FilesystemObjectStore, incarnation: u64) -> NodeCatalog {
    let mut discovery = CatalogDiscovery::new(1, "node-a", incarnation).unwrap();
    let mut latest = None;
    loop {
        match discovery.next(store).await.unwrap() {
            CatalogDiscoveryStep::Catalog(catalog) => latest = Some(catalog),
            CatalogDiscoveryStep::Continue => {}
            CatalogDiscoveryStep::Complete => return latest.expect("expected a published catalog"),
            step => panic!("unexpected catalog discovery result {step:?}"),
        }
    }
}

fn rf1_config(dir: &Path) -> ServerConfig {
    let mut cfg = dev_config("node-a".into(), "zone-a".into(), dir, false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg
}

fn old_stream(incarnation: u64) -> ObjectPath {
    ObjectPath::parse(format!("gen-1/segments/p0/standard/node-a/{incarnation}")).unwrap()
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn restart_rebuilds_with_missing_segments_invalid_catalogs_or_conflicting_entries() {
    for failure in [
        ArchiveFailure::Missing,
        ArchiveFailure::InvalidCatalog,
        ArchiveFailure::PayloadMismatch,
    ] {
        verify_rearchive(failure).await;
    }
}

enum ArchiveFailure {
    Missing,
    InvalidCatalog,
    PayloadMismatch,
}

async fn verify_rearchive(failure: ArchiveFailure) {
    let dir = tempfile::tempdir().unwrap();
    let config = || rf1_config(dir.path());
    let (incarnation, version) = publish_prior_archive(config()).await;
    let store = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    latest_catalog(&store, incarnation).await;
    let anchor = match failure {
        ArchiveFailure::Missing => {
            store
                .delete(&old_stream(incarnation).child("000000000001.stsg").unwrap())
                .await
                .unwrap();
            LogPoint::default()
        }
        ArchiveFailure::InvalidCatalog => {
            invalidate_catalogs(&store, incarnation).await;
            LogPoint::default()
        }
        ArchiveFailure::PayloadMismatch => {
            replace_archived_write(
                &store,
                &old_stream(incarnation),
                LogPosition(version.position),
            )
            .await;
            LogPoint {
                position: LogPosition(1),
                epoch: Epoch(version.epoch),
            }
        }
    };

    let restarted = RunningNode::start(config()).await.unwrap();
    assert_eq!(
        archived_write(&restarted, anchor, version.position, "prior")
            .await
            .0,
        Epoch(version.epoch)
    );
    restarted.shutdown().await.unwrap();
}

async fn invalidate_catalogs(store: &FilesystemObjectStore, incarnation: u64) {
    let prefix = ObjectPath::parse(format!("gen-1/catalogs/node-a/{incarnation}")).unwrap();
    // If publishing crosses a minute boundary, an older catalog can still cover the barrier.
    for catalog in store.list(Some(&prefix), None).await.unwrap() {
        store
            .put(
                &catalog.path,
                Bytes::from_static(b"invalid catalog"),
                PutMode::Update(catalog.token),
            )
            .await
            .unwrap();
    }
}

async fn replace_archived_write(
    store: &FilesystemObjectStore,
    stream: &ObjectPath,
    position: LogPosition,
) {
    for meta in store.list(Some(stream), None).await.unwrap() {
        let object = store.get(&meta.path, None).await.unwrap();
        let segment = Segment::decode(&object.bytes).unwrap();
        if let Some(body) = change_archived_fingerprint(&segment, position) {
            store
                .put(&meta.path, body, PutMode::Update(object.token))
                .await
                .unwrap();
            return;
        }
    }
    panic!("expected archived write at {position:?}");
}

fn change_archived_fingerprint(segment: &Segment, position: LogPosition) -> Option<Bytes> {
    let mut replacement = SegmentBuilder::new(segment.header).unwrap();
    let mut changed = false;
    for run in segment.runs() {
        for frame in run.frames() {
            let raw = decode_stle(&frame).unwrap();
            let frame = if raw.header.position == position {
                let LogRecord::Data { payload } = LogRecord::decode(&raw.payload).unwrap() else {
                    panic!("expected a write");
                };
                let mut record = DocLogRecord::decode(&payload).unwrap();
                record.request_fingerprint ^= 1;
                let payload = LogRecord::Data {
                    payload: record.encode().unwrap(),
                }
                .encode()
                .unwrap();
                changed = true;
                encode_stle(&raw.header, &payload).unwrap()
            } else {
                frame
            };
            replacement.push(run.index().upload_epoch, &frame).unwrap();
        }
    }
    changed.then(|| replacement.finish())
}

async fn publish_prior_archive(config: ServerConfig) -> (u64, DocumentVersion) {
    let owner = RunningNode::start(config).await.unwrap();
    let incarnation = owner.env().local_node_epoch("node-a").unwrap().get();
    let version = put_document(&owner, "prior").await;
    archived_write(&owner, LogPoint::default(), version.position, "prior").await;
    owner.shutdown().await.unwrap();
    (incarnation, version)
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn archived_retry_revalidates_the_original_slot_after_catalog_removal() {
    use strata_proto::v1::Durability;

    let dir = tempfile::tempdir().unwrap();
    let config = || rf1_config(dir.path());
    let (incarnation, prior) = publish_prior_archive(config()).await;
    let store = FilesystemObjectStore::open(dir.path().join("store")).unwrap();
    let catalog = latest_catalog(&store, incarnation).await;
    let restarted = RunningNode::start(config()).await.unwrap();
    let new = put_document(&restarted, "new").await;
    // This requires the new uploader to have skipped the verified prefix.
    archived_write(&restarted, point(&prior), new.position, "new").await;
    store
        .delete(&catalog_path(1, "node-a", incarnation, catalog.created_at_ms).unwrap())
        .await
        .unwrap();

    let mut client = StrataDataClient::connect(restarted.endpoint_uri())
        .await
        .unwrap();
    let request = PutRequest {
        durability: Durability::Archived as i32,
        ..put_request("prior")
    };
    let response = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(response.achieved_durability(), Durability::Archived);
    assert!(response.deduplicated);
    assert_eq!(response.version, Some(prior));

    replace_archived_write(
        &store,
        &old_stream(incarnation),
        LogPosition(prior.position),
    )
    .await;
    assert_eq!(
        client.put(request).await.unwrap_err().code(),
        tonic::Code::Unavailable
    );
    restarted.shutdown().await.unwrap();
}
