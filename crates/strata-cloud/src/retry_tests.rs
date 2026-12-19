//! Regression tests verifying that `CloudObjectStore` dispatches conditional
//! `put` calls through a dedicated zero-retry client (`put_inner`) while
//! keeping retry-enabled `inner` for safe reads and deletes (`OS1`, `OS2`, `OS10`).

use std::sync::Arc;

use bytes::Bytes;
use object_store::memory::InMemory;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

use crate::CloudObjectStore;
use crate::token::TokenRequirement;

#[cfg(any(feature = "s3", feature = "gcs"))]
mod catalog_discovery;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
mod object_listing;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
mod put_receipts;
#[cfg(feature = "s3")]
mod ranged_reads;

#[tokio::test]
async fn put_dispatches_to_put_inner_while_reads_and_deletes_use_inner() {
    let read_store = Arc::new(InMemory::new());
    let put_store = Arc::new(InMemory::new());
    let store = CloudObjectStore::with_token_req(
        Arc::clone(&read_store) as _,
        Arc::clone(&put_store) as _,
        Redundancy::MultiZone,
        TokenRequirement::Any,
    );

    let path = ObjectPath::parse("p/head").expect("path");
    store
        .put(&path, Bytes::from_static(b"from-put"), PutMode::Create)
        .await
        .expect("put succeeds on put_inner");

    // `get` and `head` read from `inner`, which does not have the object written to `put_inner`.
    assert!(matches!(
        store.head(&path).await,
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.get(&path, None).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        store.list(None, None).await.expect("list on inner").len(),
        0
    );

    // Seed `inner` directly and confirm `get`, `head`, `list`, and `delete` all operate on `inner`.
    let read_only =
        CloudObjectStore::from_inner(Arc::clone(&read_store) as _, Redundancy::MultiZone);
    read_only
        .put(&path, Bytes::from_static(b"from-inner"), PutMode::Create)
        .await
        .expect("seed inner");

    let obj = store.get(&path, None).await.expect("get from inner");
    assert_eq!(obj.bytes, Bytes::from_static(b"from-inner"));
    assert_eq!(store.head(&path).await.expect("head").size, 10);
    assert_eq!(store.list(None, None).await.expect("list").len(), 1);

    store.delete(&path).await.expect("delete on inner");
    assert!(matches!(
        store.head(&path).await,
        Err(StoreError::NotFound(_))
    ));

    // `put_inner` still holds the originally written object untouched by `delete` on `inner`.
    let put_only = CloudObjectStore::from_inner(put_store, Redundancy::MultiZone);
    let kept = put_only.get(&path, None).await.expect("put_inner intact");
    assert_eq!(kept.bytes, Bytes::from_static(b"from-put"));
}

#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
mod http_retry_harness {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use object_store::{BackoffConfig, RetryConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tokio::task::JoinHandle;

    pub(super) struct ScriptedHttpServer {
        pub(super) base_url: String,
        attempts: Arc<AtomicUsize>,
        pub(super) request_targets: Arc<Mutex<Vec<String>>>,
        handle: JoinHandle<()>,
    }

    impl ScriptedHttpServer {
        pub(super) async fn start(responses: Vec<String>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            let addr = listener.local_addr().expect("local addr");
            let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_bg = Arc::clone(&attempts);
            let request_targets = Arc::new(Mutex::new(Vec::new()));
            let targets_bg = Arc::clone(&request_targets);

            let handle = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let next_resp = queue.lock().await.pop_front();
                    let Some(resp) = next_resp else {
                        break;
                    };
                    attempts_bg.fetch_add(1, Ordering::SeqCst);

                    // Drain HTTP request headers and any Content-Length body before replying.
                    let mut buf = Vec::with_capacity(1024);
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            break buf.len();
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let headers = String::from_utf8_lossy(&buf[..header_end]);
                    if let Some(target) = headers.split_whitespace().nth(1) {
                        targets_bg.lock().await.push(target.to_owned());
                    }
                    let content_len: usize = headers
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len().saturating_sub(header_end) < content_len {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }

                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                }
            });

            Self {
                base_url: format!("http://{addr}"),
                attempts,
                request_targets,
                handle,
            }
        }

        pub(super) fn attempts(&self) -> usize {
            self.attempts.load(Ordering::SeqCst)
        }
    }

    impl Drop for ScriptedHttpServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    pub(super) fn http_response(status: &str, extra_headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n{body}",
            body.len()
        )
    }

    pub(super) fn fast_retry_config() -> RetryConfig {
        RetryConfig {
            backoff: BackoffConfig {
                init_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(5),
                base: 2.0,
            },
            max_retries: 2,
            retry_timeout: Duration::from_secs(5),
        }
    }
}

#[cfg(feature = "s3")]
mod s3_retry_tests {
    use bytes::Bytes;
    use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
    use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

    use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
    use crate::builder::build_s3_from_builder;
    use crate::token::encode_token;

    pub(super) fn s3_builder(endpoint: &str) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_bucket_name("test-bucket")
            .with_region("us-east-1")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_skip_signature(true)
            .with_retry(fast_retry_config())
    }

    #[tokio::test]
    async fn shallow_listing_exposes_one_provider_page_per_call() {
        let server = ScriptedHttpServer::start(vec![
            http_response(
                "200 OK",
                "Content-Type: application/xml\r\n",
                concat!(
                    "<ListBucketResult><IsTruncated>true</IsTruncated>",
                    "<NextContinuationToken>page-two</NextContinuationToken>",
                    "<CommonPrefixes><Prefix>partitions/first/</Prefix></CommonPrefixes>",
                    "</ListBucketResult>",
                ),
            ),
            http_response(
                "200 OK",
                "Content-Type: application/xml\r\n",
                concat!(
                    "<ListBucketResult><IsTruncated>false</IsTruncated>",
                    "<CommonPrefixes><Prefix>partitions/second/</Prefix></CommonPrefixes>",
                    "</ListBucketResult>",
                ),
            ),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let prefix = ObjectPath::parse("partitions").unwrap();

        let first = store.list_child_prefixes_page(&prefix, None).await.unwrap();
        assert_eq!(server.attempts(), 1);
        assert_eq!(first.prefixes, [prefix.child("first").unwrap()]);
        assert_eq!(first.continuation.as_deref(), Some("page-two"));

        let second = store
            .list_child_prefixes_page(&prefix, first.continuation.as_deref())
            .await
            .unwrap();
        assert_eq!(server.attempts(), 2);
        assert_eq!(second.prefixes, [prefix.child("second").unwrap()]);
        assert_eq!(second.continuation, None);
        let targets = server.request_targets.lock().await;
        for target in targets.iter() {
            assert!(target.contains("prefix=partitions%2F"), "{target}");
            assert!(target.contains("delimiter=%2F"), "{target}");
        }
        assert!(targets[1].contains("continuation-token=page-two"));
    }

    #[tokio::test]
    async fn s3_create_409_can_reconcile_an_empty_key_and_retry() {
        let server = ScriptedHttpServer::start(vec![
            http_response(
                "409 Conflict",
                "",
                "<Error><Code>ConditionalRequestConflict</Code></Error>",
            ),
            http_response("404 Not Found", "", ""),
            http_response("200 OK", "ETag: \"v1\"\r\n", ""),
            http_response("412 Precondition Failed", "", "object already exists"),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let path = ObjectPath::parse("p/0001.seg").expect("path");
        let payload = Bytes::from_static(b"segment");

        assert!(matches!(
            store.put(&path, payload.clone(), PutMode::Create).await,
            Err(StoreError::Indeterminate(_))
        ));
        assert!(matches!(
            store.get(&path, Some(0..1024)).await,
            Err(StoreError::NotFound(missing)) if missing == path
        ));
        store
            .put(&path, payload.clone(), PutMode::Create)
            .await
            .expect("retry succeeds");
        assert!(matches!(
            store.put(&path, payload, PutMode::Create).await,
            Err(StoreError::AlreadyExists(occupied)) if occupied == path
        ));
        assert_eq!(server.attempts(), 4);
    }

    #[tokio::test]
    async fn s3_create_500_does_not_retry_into_false_already_exists() {
        let server = ScriptedHttpServer::start(vec![
            http_response(
                "500 Internal Server Error",
                "",
                "transient failure after commit",
            ),
            http_response("412 Precondition Failed", "", "object already exists"),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let path = ObjectPath::parse("p/0001.seg").expect("path");

        let err = store
            .put(&path, Bytes::from_static(b"payload"), PutMode::Create)
            .await
            .expect_err("500 must fail");
        assert!(
            matches!(err, StoreError::Indeterminate(_)),
            "expected Indeterminate on S3 500 Create, got {err:?}"
        );
        assert_eq!(
            server.attempts(),
            1,
            "conditional Create must not retry after ambiguous 500"
        );
    }

    #[tokio::test]
    async fn s3_update_504_does_not_retry_into_false_precondition() {
        let server = ScriptedHttpServer::start(vec![
            http_response("504 Gateway Timeout", "", "timeout after commit"),
            http_response("412 Precondition Failed", "", "etag mismatch"),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let path = ObjectPath::parse("p/head").expect("path");
        let tok = encode_token(Some("\"etag-v1\"".to_owned()), None);

        let err = store
            .put(&path, Bytes::from_static(b"v2"), PutMode::Update(tok))
            .await
            .expect_err("504 must fail");
        assert!(
            matches!(err, StoreError::Indeterminate(_)),
            "expected Indeterminate on S3 504 Update, got {err:?}"
        );
        assert_eq!(
            server.attempts(),
            1,
            "conditional Update must not retry after ambiguous 504"
        );
    }

    #[tokio::test]
    async fn s3_create_200_xml_internal_error_does_not_retry_into_already_exists() {
        let xml_err = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InternalError</Code><Message>We encountered an internal error.</Message></Error>";
        let server = ScriptedHttpServer::start(vec![
            http_response("200 OK", "", xml_err),
            http_response("412 Precondition Failed", "", "object already exists"),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let path = ObjectPath::parse("p/fence").expect("path");

        let err = store
            .put(&path, Bytes::from_static(b"fence"), PutMode::Create)
            .await
            .expect_err("200 XML InternalError must fail");
        assert!(
            matches!(err, StoreError::Indeterminate(_)),
            "expected Indeterminate on S3 200 InternalError, got {err:?}"
        );
        assert_eq!(server.attempts(), 1);
    }

    #[tokio::test]
    async fn s3_get_retains_retries_on_503() {
        let server = ScriptedHttpServer::start(vec![
            http_response("503 Service Unavailable", "", "slow down"),
            http_response(
                "200 OK",
                "ETag: \"v1\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n",
                "hello",
            ),
        ])
        .await;
        let store = build_s3_from_builder(s3_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build s3");
        let path = ObjectPath::parse("p/head").expect("path");

        let obj = store.get(&path, None).await.expect("get retries on 503");
        assert_eq!(obj.bytes, Bytes::from_static(b"hello"));
        assert_eq!(server.attempts(), 2);
    }
}

#[cfg(feature = "azure")]
mod azure_retry_tests {
    use bytes::Bytes;
    use object_store::azure::MicrosoftAzureBuilder;
    use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

    use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
    use crate::builder::build_azure_from_builder;
    use crate::token::encode_token;

    pub(super) fn azure_builder(endpoint: &str) -> MicrosoftAzureBuilder {
        MicrosoftAzureBuilder::new()
            .with_account("devstoreaccount1")
            .with_container_name("test-container")
            .with_endpoint(endpoint.to_owned())
            .with_allow_http(true)
            .with_skip_signature(true)
            .with_retry(fast_retry_config())
    }

    #[tokio::test]
    async fn azure_conditional_put_does_not_retry_500_into_false_precondition() {
        let server = ScriptedHttpServer::start(vec![
            http_response("500 Internal Server Error", "", "after commit"),
            http_response("412 Precondition Failed", "", "already exists"),
        ])
        .await;
        let store =
            build_azure_from_builder(azure_builder(&server.base_url), Redundancy::MultiZone)
                .expect("build azure");
        let path = ObjectPath::parse("p/head").expect("path");
        let tok = encode_token(Some("\"0x8D\"".to_owned()), None);

        let err = store
            .put(&path, Bytes::from_static(b"v2"), PutMode::Update(tok))
            .await
            .expect_err("500 must fail");
        assert!(
            matches!(err, StoreError::Indeterminate(_)),
            "expected Indeterminate on Azure 500 Update, got {err:?}"
        );
        assert_eq!(server.attempts(), 1);
    }
}

#[cfg(feature = "gcs")]
mod gcs_retry_tests {
    use bytes::Bytes;
    use object_store::ClientOptions;
    use object_store::gcp::GoogleCloudStorageBuilder;
    use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError};

    use super::http_retry_harness::{ScriptedHttpServer, fast_retry_config, http_response};
    use crate::builder::build_gcs_from_builder;
    use crate::token::encode_token;

    pub(super) fn gcs_builder(endpoint: &str) -> GoogleCloudStorageBuilder {
        GoogleCloudStorageBuilder::new()
            .with_bucket_name("test-bucket")
            .with_base_url(endpoint)
            .with_client_options(ClientOptions::new().with_allow_http(true))
            .with_bearer_token("test-token")
            .with_retry(fast_retry_config())
    }

    #[tokio::test]
    async fn gcs_conditional_put_does_not_retry_503_into_false_precondition() {
        let server = ScriptedHttpServer::start(vec![
            http_response("503 Service Unavailable", "", "after commit"),
            http_response("412 Precondition Failed", "", "generation mismatch"),
        ])
        .await;
        let store = build_gcs_from_builder(gcs_builder(&server.base_url), Redundancy::MultiZone)
            .expect("build gcs");
        let path = ObjectPath::parse("p/head").expect("path");
        let tok = encode_token(None, Some("1700000000".to_owned()));

        let err = store
            .put(&path, Bytes::from_static(b"v2"), PutMode::Update(tok))
            .await
            .expect_err("503 must fail");
        assert!(
            matches!(err, StoreError::Indeterminate(_)),
            "expected Indeterminate on GCS 503 Update, got {err:?}"
        );
        assert_eq!(server.attempts(), 1);
    }
}
