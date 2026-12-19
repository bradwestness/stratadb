use strata_substrate::{ObjectPath, ObjectStore, Redundancy, StoreError};

use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
use crate::CloudObjectStore;
use crate::builder::{build_s3_from_builder, s3_builder_from_env};

const PARTIAL: &str = "HTTP/1.1 206 Partial Content\r\n";
const METADATA: &str = "ETag: \"test\"\r\nLast-Modified: Thu, 01 Jan 1970 00:00:00 GMT\r\n";

fn store(endpoint: &str) -> CloudObjectStore {
    let builder = s3_builder_from_env([], "catalogs", "us-east-1", Some(endpoint), true)
        .with_skip_signature(true)
        .with_retry(fast_retry_config());
    build_s3_from_builder(builder, Redundancy::MultiZone).unwrap()
}

#[tokio::test]
async fn ranged_readback_preserves_a_permission_denial() {
    let response = http_response(
        "403 Forbidden",
        "",
        "<Error><Code>AccessDenied</Code><Message>permission denied</Message></Error>",
    );
    let server = ScriptedHttpServer::start(vec![response]).await;
    let key = ObjectPath::parse("p/CURRENT").unwrap();
    assert!(matches!(
        store(&server.base_url).get_for_readback(&key, Some(0..4)).await,
        Err(StoreError::Unreadable { path, reason })
            if path == key && reason.contains("403")
    ));
    assert_eq!(server.attempts(), 1);
}

#[tokio::test]
async fn ranged_read_rejects_body_longer_than_content_range() {
    let response = http_response(
        "206 Partial Content",
        &format!("{METADATA}Content-Range: bytes 0-3/8\r\n"),
        "abcdefgh",
    );
    let server = ScriptedHttpServer::start(vec![response]).await;
    let key = ObjectPath::parse("p/body").unwrap();
    assert!(matches!(
        store(&server.base_url).get(&key, Some(0..4)).await,
        Err(StoreError::Corrupt { path, .. }) if path == key
    ));
    assert_eq!(server.attempts(), 1);
}

#[tokio::test]
async fn ranged_read_rejects_overlong_body_after_arrow_retries() {
    let disconnected = format!(
        "{PARTIAL}{METADATA}Content-Range: bytes 0-3/8\r\n\
         Content-Length: 4\r\nConnection: close\r\n\r\nab"
    );
    let superseding = http_response(
        "206 Partial Content",
        &format!("{METADATA}Content-Range: bytes 0-7/8\r\n"),
        "abcdefgh",
    );
    let server = ScriptedHttpServer::start(vec![disconnected, superseding]).await;
    let key = ObjectPath::parse("p/body").unwrap();
    assert!(matches!(
        store(&server.base_url).get(&key, Some(0..4)).await,
        Err(StoreError::Corrupt { path, .. }) if path == key
    ));
    assert_eq!(server.attempts(), 2);
}
