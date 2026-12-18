use std::num::NonZeroUsize;

use strata_substrate::{ObjectPath, ObjectStore, Redundancy};

use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
use crate::CloudObjectStore;

const TOKEN: &str = "next+page&more=";
const XML_HEADER: &str = "Content-Type: application/xml\r\n";

#[cfg(any(feature = "s3", feature = "gcs"))]
const S3_XML_PAGES: [&str; 2] = [
    concat!(
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        "<IsTruncated>true</IsTruncated>",
        "<CommonPrefixes><Prefix>gen-1/catalogs/node/2/dir&#x0;/</Prefix></CommonPrefixes>",
        "<Contents><Key>gen-1/catalogs/node/2/bad&#x0;.json</Key>",
        "<LastModified>2026-12-18T09:00:00Z</LastModified><Size>1</Size></Contents>",
        "<NextContinuationToken>next+page&amp;more=</NextContinuationToken>",
        "</ListBucketResult>",
    ),
    concat!(
        "<ListBucketResult><IsTruncated>false</IsTruncated>",
        "<Contents><Key>gen-1/catalogs/node/2/20261218T0900.json</Key></Contents>",
        "<Contents><Key>gen-1/catalogs/node/2/20261218T0901&#0;.json</Key></Contents>",
        "<CommonPrefixes><Prefix>gen-1/catalogs/node/2/folder/</Prefix></CommonPrefixes>",
        "<Contents><Key>gen-1/catalogs/node/2/20261218T0901.json </Key></Contents>",
        "<Contents><Key>gen-1/catalogs/node/20/20261218T0902.json</Key></Contents>",
        "</ListBucketResult>",
    ),
];

#[cfg(feature = "azure")]
const AZURE_XML_PAGES: [&str; 2] = [
    concat!(
        "<EnumerationResults><Blobs>",
        "<BlobPrefix><Name>gen-1/catalogs/node/2/./</Name></BlobPrefix>",
        "<Blob><Name>gen-1/catalogs/node/2/.</Name></Blob>",
        "</Blobs><NextMarker>next+page&amp;more=</NextMarker></EnumerationResults>",
    ),
    concat!(
        "<EnumerationResults><Blobs>",
        "<Blob><Name>gen-1/catalogs/node/2/20261218T0900.json</Name></Blob>",
        "<BlobPrefix><Name>gen-1/catalogs/node/2/folder/</Name></BlobPrefix>",
        "<Blob><Name>gen-1/catalogs/node/2/20261218T0901.json</Name>",
        "<Properties><ResourceType>directory</ResourceType></Properties></Blob>",
        "<Blob><Name>gen-1/catalogs/node/20/20261218T0902.json</Name></Blob>",
        "</Blobs><NextMarker/></EnumerationResults>",
    ),
];

async fn listing_server([first, second]: [&str; 2]) -> ScriptedHttpServer {
    ScriptedHttpServer::start(vec![
        http_response("200 OK", XML_HEADER, first),
        http_response("503 Service Unavailable", "", "retry this request"),
        http_response("200 OK", XML_HEADER, second),
    ])
    .await
}

async fn assert_listing(
    store: CloudObjectStore,
    server: &ScriptedHttpServer,
    limit_param: &str,
    token_param: &str,
) {
    let prefix = ObjectPath::parse("gen-1/catalogs/node/2").unwrap();
    let limit = NonZeroUsize::MIN.saturating_add(4);

    let first = store
        .list_child_objects_page(&prefix, None, limit)
        .await
        .unwrap();
    assert_eq!(first.paths, [] as [ObjectPath; 0]);
    assert_eq!(first.continuation.as_deref(), Some(TOKEN));
    assert_eq!(server.attempts(), 1);

    let second = store
        .list_child_objects_page(&prefix, first.continuation.as_deref(), limit)
        .await
        .unwrap();
    assert_eq!(second.paths, [prefix.child("20261218T0900.json").unwrap()]);
    assert_eq!(second.continuation, None);
    assert_eq!(server.attempts(), 3);

    let targets = server.request_targets.lock().await;
    for (index, target) in targets.iter().enumerate() {
        let (_, query) = target.split_once('?').unwrap();
        let params: std::collections::BTreeMap<_, _> =
            url::form_urlencoded::parse(query.as_bytes()).collect();
        assert_eq!(params["prefix"], "gen-1/catalogs/node/2/");
        assert_eq!(params["delimiter"], "/");
        assert_eq!(params[limit_param], "5");
        assert_eq!(
            params.get(token_param).map(std::borrow::Cow::as_ref),
            (index > 0).then_some(TOKEN),
        );
    }
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_immediate_listing_continues_past_unsupported_names() {
    use crate::builder::{build_s3_from_builder, s3_builder_from_env};

    let server = listing_server(S3_XML_PAGES).await;
    let builder = s3_builder_from_env([], "catalogs", "us-east-1", Some(&server.base_url), true)
        .with_access_key_id("wire-test")
        .with_secret_access_key("wire-test")
        .with_retry(fast_retry_config());
    let store = build_s3_from_builder(builder, Redundancy::MultiZone).unwrap();
    assert_listing(store, &server, "max-keys", "continuation-token").await;
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_listing_ignores_oversized_terminal_error_body_and_retains_status() {
    use strata_substrate::StoreError;

    use crate::builder::{build_s3_from_builder, s3_builder_from_env};

    let body = "x".repeat(16 * 1024 * 1024 + 1);
    let server = ScriptedHttpServer::start(vec![http_response("403 Forbidden", "", &body)]).await;
    let builder = s3_builder_from_env([], "catalogs", "us-east-1", Some(&server.base_url), true)
        .with_skip_signature(true)
        .with_retry(fast_retry_config());
    let store = build_s3_from_builder(builder, Redundancy::MultiZone).unwrap();
    let prefix = ObjectPath::parse("gen-1/catalogs/node/2").unwrap();
    let error = store
        .list_child_objects_page(&prefix, None, NonZeroUsize::MIN)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        StoreError::Unavailable(message) if message.contains("403") && message.len() < 1024
    ));
    assert_eq!(server.attempts(), 1);
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_immediate_listing_continues_past_unsupported_names() {
    use crate::builder::{build_gcs_from_builder, gcs_builder_from_env};

    let server = listing_server(S3_XML_PAGES).await;
    let builder = gcs_builder_from_env([], "catalogs", Some(&server.base_url), true)
        .with_bearer_token("wire-test")
        .with_retry(fast_retry_config());
    let store = build_gcs_from_builder(builder, Redundancy::MultiZone).unwrap();
    assert_listing(store, &server, "max-keys", "continuation-token").await;
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_immediate_listing_continues_past_unsupported_names() {
    use crate::builder::{azure_builder_from_env, build_azure_from_builder};

    let server = listing_server(AZURE_XML_PAGES).await;
    let builder = azure_builder_from_env(
        [],
        "devstoreaccount1",
        "catalogs",
        Some(&server.base_url),
        true,
    )
    .with_skip_signature(true)
    .with_retry(fast_retry_config());
    let store = build_azure_from_builder(builder, Redundancy::MultiZone).unwrap();
    assert_listing(store, &server, "maxresults", "marker").await;
}
