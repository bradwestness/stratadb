use bytes::Bytes;
#[cfg(feature = "s3")]
use strata_substrate::UnguardedPut;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

#[cfg(feature = "gcs")]
use super::gcs_retry_tests::gcs_builder;
use super::http_retry_harness::{ScriptedHttpServer, http_response};
#[cfg(feature = "s3")]
use super::s3_retry_tests::s3_builder;
#[cfg(feature = "gcs")]
use crate::builder::build_gcs_from_builder;
#[cfg(feature = "s3")]
use crate::builder::build_s3_from_builder;
use crate::object_listing::ListPageConnector;
use crate::token::encode_token;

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
#[tokio::test]
async fn gcs_put_without_a_generation_has_an_indeterminate_receipt() {
    let server = ScriptedHttpServer::start(vec![
        http_response("200 OK", "ETag: \"v1\"\r\n", ""),
        http_response("200 OK", "ETag: \"v2\"\r\nx-goog-generation: 2\r\n", ""),
    ])
    .await;
    let builder = gcs_builder(&server.base_url).with_http_connector(ListPageConnector::GCS);
    let store = build_gcs_from_builder(builder, Redundancy::MultiZone).unwrap();
    let path = ObjectPath::parse("p/head").unwrap();
    assert!(matches!(
        store.put(&path, Bytes::new(), PutMode::Create).await,
        Err(StoreError::Indeterminate(message)) if message.contains("generation/version")
    ));
    let previous = encode_token(Some("\"v1\"".into()), Some("1".into()));
    let receipt = store
        .put(&path, Bytes::new(), PutMode::Update(previous))
        .await
        .unwrap();
    assert_eq!(
        receipt.token,
        encode_token(Some("\"v2\"".into()), Some("2".into()))
    );
    assert_eq!(server.attempts(), 2);
}
