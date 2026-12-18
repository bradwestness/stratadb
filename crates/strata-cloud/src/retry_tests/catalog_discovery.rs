#[cfg(feature = "gcs")]
use strata_node::archive::{
    ArchiveProgress, CatalogBuilder, CatalogDraft, RunIndex, SegmentHeader, UploadedSegment,
    publish_catalog, segment_path,
};
use strata_node::archive::{CatalogDiscovery, CatalogDiscoveryStep, CatalogError};
#[cfg(feature = "gcs")]
use strata_node::coord::RetentionClass;
#[cfg(feature = "gcs")]
use strata_substrate::{Epoch, LogPosition};
use strata_substrate::{Redundancy, StoreError};

use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
use crate::CloudObjectStore;
#[cfg(feature = "gcs")]
use crate::builder::{build_gcs_from_builder, gcs_builder_from_env};

const BAD: &str = "gen-1/catalogs/node/2/19700101T0000.json";
const GOOD: &str = "gen-1/catalogs/node/2/19700101T0001.json";
const METADATA: &str = "ETag: \"test\"\r\nLast-Modified: Thu, 01 Jan 1970 00:01:00 GMT\r\n";

const CATALOG: &str = r#"{
    "schema_version": 1,
    "created_at_ms": 60000,
    "node_id": "node",
    "node_epoch": 2,
    "segments": [{
        "retention_class": "standard",
        "seq": 1,
        "path": "gen-1/segments/standard/node/2/000000000001.stsg",
        "partitions": [{
            "partition_id": "0000000000000001",
            "upload_epoch": 1,
            "first_pos": 1,
            "last_pos": 1
        }]
    }],
    "archived_hwm": {}
}"#;

fn listing_response() -> String {
    let listing = format!(
        "<ListBucketResult><Contents><Key>{BAD}</Key></Contents>\
         <Contents><Key>{GOOD}</Key></Contents></ListBucketResult>"
    );
    http_response("200 OK", "Content-Type: application/xml\r\n", &listing)
}

fn valid_catalog_response() -> String {
    let end = CATALOG.len() - 1;
    let total = CATALOG.len();
    http_response(
        "206 Partial Content",
        &format!("{METADATA}Content-Range: bytes 0-{end}/{total}\r\n"),
        CATALOG,
    )
}

#[cfg(feature = "gcs")]
fn transcoded_response() -> String {
    format!(
        "HTTP/1.1 200 OK\r\n{METADATA}x-goog-stored-content-encoding: gzip\r\n\
         x-goog-stored-content-length: 12\r\nConnection: close\r\n\r\n"
    )
}

#[cfg(feature = "gcs")]
fn gcs_store(endpoint: &str) -> CloudObjectStore {
    let builder = gcs_builder_from_env([], "catalogs", Some(endpoint), true)
        .with_bearer_token("wire-test")
        .with_retry(fast_retry_config());
    build_gcs_from_builder(builder, Redundancy::MultiZone).unwrap()
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_discovery_advances_past_a_transcoded_range_response() {
    let server = ScriptedHttpServer::start(vec![
        listing_response(),
        transcoded_response(),
        valid_catalog_response(),
    ])
    .await;
    let store = gcs_store(&server.base_url);
    let mut discovery = CatalogDiscovery::new(1, "node", 2).unwrap();
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Invalid {
            path,
            error: CatalogError::Store(StoreError::Unreadable { path: unreadable, .. }),
        } if path.as_str() == BAD && unreadable == path
    ));
    let step = discovery.next(&store).await.unwrap();
    assert!(
        matches!(&step, CatalogDiscoveryStep::Catalog(catalog) if catalog.created_at_ms == 60_000),
        "{step:?}"
    );
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Complete
    ));
    let targets = server.request_targets.lock().await;
    assert_eq!(targets.len(), 3);
    assert_eq!(
        targets[1],
        "/catalogs/gen%2D1%2Fcatalogs%2Fnode%2F2%2F19700101T0000%2Ejson"
    );
    assert_eq!(
        targets[2],
        "/catalogs/gen%2D1%2Fcatalogs%2Fnode%2F2%2F19700101T0001%2Ejson"
    );
}

#[cfg(feature = "gcs")]
fn draft(at_ms: u64) -> CatalogDraft {
    let mut builder = CatalogBuilder::new(1, "node", 2, at_ms).unwrap();
    builder
        .record(&UploadedSegment {
            header: SegmentHeader {
                sequence: 1,
                node_epoch: 2,
                created_at_ms: at_ms,
            },
            retention_class: RetentionClass::Standard,
            path: segment_path(1, RetentionClass::Standard, "node", 2, 1).unwrap(),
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
    builder.finish(&ArchiveProgress::new(1)).unwrap()
}

#[cfg(feature = "gcs")]
fn successful_put() -> String {
    http_response("200 OK", &format!("{METADATA}x-goog-generation: 1\r\n"), "")
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_transcoded_collision_does_not_block_publishing_the_next_minute() {
    let server = ScriptedHttpServer::start(vec![
        http_response("412 Precondition Failed", "", ""),
        transcoded_response(),
        successful_put(),
    ])
    .await;
    let store = gcs_store(&server.base_url);
    assert!(matches!(
        publish_catalog(&store, 1, &draft(0)).await,
        Err(CatalogError::Conflict(path)) if path.as_str() == BAD
    ));
    let path = publish_catalog(&store, 1, &draft(60_000))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(path.as_str(), GOOD);
    assert_eq!(server.attempts(), 3);
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_deleted_collision_retries_the_same_create() {
    let server = ScriptedHttpServer::start(vec![
        http_response("412 Precondition Failed", "", ""),
        http_response("404 Not Found", "", ""),
        successful_put(),
    ])
    .await;
    let store = gcs_store(&server.base_url);
    let draft = draft(0);
    assert!(matches!(
        publish_catalog(&store, 1, &draft).await,
        Err(CatalogError::Store(StoreError::Unavailable(_)))
    ));
    let path = publish_catalog(&store, 1, &draft).await.unwrap().unwrap();
    assert_eq!(path.as_str(), BAD);
    assert_eq!(server.attempts(), 3);
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_unreadable_readback_preserves_an_ambiguous_create() {
    let server = ScriptedHttpServer::start(vec![
        http_response("503 Service Unavailable", "", ""),
        transcoded_response(),
    ])
    .await;
    let store = gcs_store(&server.base_url);
    assert!(matches!(
        publish_catalog(&store, 1, &draft(0)).await,
        Err(CatalogError::AmbiguousWrite(_))
    ));
    assert_eq!(server.attempts(), 2);
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_discovery_retries_access_denied_and_advances_past_an_offline_object() {
    use crate::builder::{build_s3_from_builder, s3_builder_from_env};

    let server = ScriptedHttpServer::start(vec![
        listing_response(),
        http_response(
            "403 Forbidden",
            "",
            "<Error><Code>AccessDenied</Code><Message>InvalidObjectState</Message></Error>",
        ),
        http_response(
            "403 Forbidden",
            "",
            "<Error><Code>InvalidObjectState</Code><StorageClass>GLACIER</StorageClass></Error>",
        ),
        valid_catalog_response(),
    ])
    .await;
    let builder = s3_builder_from_env([], "catalogs", "us-east-1", Some(&server.base_url), true)
        .with_skip_signature(true)
        .with_retry(fast_retry_config());
    let store: CloudObjectStore = build_s3_from_builder(builder, Redundancy::MultiZone).unwrap();
    let mut discovery = CatalogDiscovery::new(1, "node", 2).unwrap();
    assert!(matches!(
        discovery.next(&store).await,
        Err(CatalogError::Store(StoreError::Unavailable(_)))
    ));
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Invalid {
            path,
            error: CatalogError::Store(StoreError::Unreadable { path: offline, .. }),
        } if path.as_str() == BAD && offline == path
    ));
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Catalog(catalog) if catalog.created_at_ms == 60_000
    ));
    assert!(matches!(
        discovery.next(&store).await.unwrap(),
        CatalogDiscoveryStep::Complete
    ));
    assert_eq!(server.attempts(), 4);
}
