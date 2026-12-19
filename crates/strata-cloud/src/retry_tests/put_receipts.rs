use bytes::Bytes;
#[cfg(any(feature = "s3", feature = "gcs"))]
use strata_substrate::UnguardedPut;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

#[cfg(feature = "azure")]
use super::azure_retry_tests::azure_builder;
#[cfg(feature = "gcs")]
use super::gcs_retry_tests::gcs_builder;
use super::http_retry_harness::{ScriptedHttpServer, http_response};
#[cfg(feature = "s3")]
use super::s3_retry_tests::s3_builder;
use crate::CloudObjectStore;
#[cfg(feature = "azure")]
use crate::builder::build_azure_from_builder;
#[cfg(feature = "gcs")]
use crate::builder::build_gcs_from_builder;
#[cfg(feature = "s3")]
use crate::builder::build_s3_from_builder;
#[cfg(any(feature = "s3", feature = "gcs"))]
use crate::object_listing::ListPageConnector;
use crate::token::encode_token;

#[cfg(any(feature = "s3", feature = "azure"))]
async fn verify_etag_receipts(build: impl FnOnce(&str) -> CloudObjectStore) {
    let server = ScriptedHttpServer::start(vec![
        http_response("200 OK", "ETag:\r\n", ""),
        http_response("200 OK", "ETag: \"v1\"\r\n", ""),
        http_response("200 OK", "ETag: \"v2\"\r\n", ""),
    ])
    .await;
    let store = build(&server.base_url);
    let path = ObjectPath::parse("p/head").unwrap();
    let result = store.put(&path, Bytes::new(), PutMode::Create).await;
    assert!(
        matches!(&result, Err(StoreError::Indeterminate(message)) if message.contains("required e_tag")),
        "{result:?}"
    );
    assert_eq!(server.attempts(), 1);

    let created = store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    assert_eq!(created.token, encode_token(Some("\"v1\"".into()), None));
    let updated = store
        .put(&path, Bytes::new(), PutMode::Update(created.token))
        .await
        .unwrap();
    assert_eq!(updated.token, encode_token(Some("\"v2\"".into()), None));
    assert_eq!(server.attempts(), 3);
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_ordinary_put_validates_etag_receipts() {
    verify_etag_receipts(|url| {
        build_s3_from_builder(s3_builder(url), Redundancy::MultiZone).unwrap()
    })
    .await;
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_ordinary_put_validates_etag_receipts() {
    verify_etag_receipts(|url| {
        build_azure_from_builder(azure_builder(url), Redundancy::MultiZone).unwrap()
    })
    .await;
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_guarded_put_does_not_follow_a_redirect_or_return_a_receipt() {
    let server = ScriptedHttpServer::start(vec![
        http_response("303 See Other", "Location: /readback\r\n", ""),
        http_response("200 OK", "ETag: \"old\"\r\n", ""),
    ])
    .await;
    let builder = s3_builder(&server.base_url).with_http_connector(ListPageConnector::S3);
    let mut store = build_s3_from_builder(builder, Redundancy::MultiZone).unwrap();
    store.guarded_put = true;
    let path = ObjectPath::parse("p/head").unwrap();
    let token = encode_token(Some("\"old\"".into()), None);

    let result = store
        .put_admitted(
            &path,
            Bytes::from_static(b"new"),
            PutMode::Update(token),
            UnguardedPut,
        )
        .await;
    assert_eq!(server.attempts(), 1);
    assert!(
        matches!(result, Err(StoreError::Indeterminate(_))),
        "{result:?}"
    );
}

#[cfg(feature = "gcs")]
async fn verify_gcs_receipts(build: impl FnOnce(&str) -> CloudObjectStore) {
    let server = ScriptedHttpServer::start(vec![
        http_response("200 OK", "ETag: \"v0\"\r\nx-goog-generation: 0\r\n", ""),
        http_response("200 OK", "ETag: \"v1\"\r\nx-goog-generation: 1\r\n", ""),
        http_response("200 OK", "ETag: \"v2\"\r\nx-goog-generation: 2\r\n", ""),
    ])
    .await;
    let store = build(&server.base_url);
    let path = ObjectPath::parse("p/head").unwrap();

    let receipt = store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    assert!(matches!(
        store.put(&path, Bytes::new(), PutMode::Update(receipt.token)).await,
        Err(StoreError::Invalid(message)) if message.contains("positive decimal")
    ));
    assert_eq!(server.attempts(), 1);

    let created = store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    assert_eq!(
        created.token,
        encode_token(Some("\"v1\"".into()), Some("1".into()))
    );
    let updated = store
        .put(&path, Bytes::new(), PutMode::Update(created.token))
        .await
        .unwrap();
    assert_eq!(
        updated.token,
        encode_token(Some("\"v2\"".into()), Some("2".into()))
    );
    assert_eq!(server.attempts(), 3);
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn wrapped_gcs_put_only_reuses_receipts_with_positive_generations() {
    verify_gcs_receipts(|url| {
        let inner = std::sync::Arc::new(gcs_builder(url).build().unwrap());
        CloudObjectStore::from_inner(inner, Redundancy::MultiZone)
    })
    .await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn prefixed_gcs_put_only_reuses_receipts_with_positive_generations() {
    verify_gcs_receipts(|url| {
        let gcs = gcs_builder(url).build().unwrap();
        let inner = std::sync::Arc::new(object_store::prefix::PrefixStore::new(gcs, "nested"));
        CloudObjectStore::from_gcs_inner(inner, Redundancy::MultiZone)
    })
    .await;
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_requires_a_usable_generation_on_guarded_put_receipts() {
    let unusable = [
        "ETag: \"v1\"\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: 0\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: 00\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: invalid\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: +1\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: -1\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: 9223372036854775808\r\n",
    ];
    let responses = [
        "ETag: \"v0\"\r\n",
        "ETag: \"v1\"\r\nx-goog-generation: 0\r\n",
    ]
    .into_iter()
    .chain(unusable)
    .chain(["ETag: \"v2\"\r\nx-goog-generation: 2\r\n"])
    .map(|headers| http_response("200 OK", headers, ""))
    .collect();
    let server = ScriptedHttpServer::start(responses).await;
    let builder = gcs_builder(&server.base_url).with_http_connector(ListPageConnector::GCS);
    let mut store = build_gcs_from_builder(builder, Redundancy::MultiZone).unwrap();
    store.guarded_put = true;
    let path = ObjectPath::parse("p/head").unwrap();
    let ordinary = store
        .put(&path, Bytes::new(), PutMode::Create)
        .await
        .unwrap();
    assert_eq!(ordinary.token, encode_token(Some("\"v0\"".into()), None));
    let previous = encode_token(Some("\"v1\"".into()), Some("1".into()));
    let ordinary = store
        .put(&path, Bytes::new(), PutMode::Update(previous.clone()))
        .await
        .unwrap();
    assert_eq!(
        ordinary.token,
        encode_token(Some("\"v1\"".into()), Some("0".into()))
    );
    assert!(matches!(
        store.put(&path, Bytes::new(), PutMode::Update(ordinary.token)).await,
        Err(StoreError::Invalid(message)) if message.contains("GCS generation")
    ));
    assert_eq!(server.attempts(), 2);

    for headers in unusable {
        let result = store
            .put_admitted(&path, Bytes::new(), PutMode::Create, UnguardedPut)
            .await;
        assert!(
            matches!(&result, Err(StoreError::Indeterminate(message)) if message.contains("generation")),
            "expected an indeterminate receipt for {headers:?}, got {result:?}"
        );
    }
    let receipt = store
        .put_admitted(&path, Bytes::new(), PutMode::Update(previous), UnguardedPut)
        .await
        .unwrap();
    assert_eq!(
        receipt.token,
        encode_token(Some("\"v2\"".into()), Some("2".into()))
    );
    assert_eq!(server.attempts(), unusable.len() + 3);
}
