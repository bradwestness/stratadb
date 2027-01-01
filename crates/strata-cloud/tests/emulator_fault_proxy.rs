//! End-to-end fault-injecting HTTP proxy tests against live S3-compatible and Azure Blob emulators.
//!
//! Verifies real wire-level cloud failure handling:
//! 1. Post-commit TCP drop on conditional `PutMode::Create` -> `StoreError::Indeterminate` (zero retry)
//!    and readback proves the write committed.
//! 2. Post-commit `500` on conditional `PutMode::Update(token)` -> `StoreError::Indeterminate` (zero
//!    retry) and readback proves v2 committed with an updated `VersionToken`.
//! 3. Pre-commit `503` on `GET` and `HEAD` -> transparent retry succeeds against the live emulator.
//! 4. Mid-body TCP truncation on a ranged `GET` -> fails cleanly without returning truncated bytes.
//!
//! Run via `./scripts/certify-emulators.sh` against VersityGW, `RustFS`, `SeaweedFS`, and Azurite.

#![cfg(any(feature = "s3-compatible", feature = "azure"))]

mod fault_proxy_support;

use std::sync::Arc;

use bytes::Bytes;
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use url::Url;

use fault_proxy_support::{EmulatorFaultProxy, FaultRule, ProxyFault};

fn rewrite_store_url_through_proxy(raw_store_url: &str, proxy_port: u16) -> (String, String) {
    let mut parsed = Url::parse(raw_store_url).expect("parse store url");
    let mut upstream_host_port = None;
    let mut new_pairs = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k == "endpoint" {
            let mut ep = Url::parse(&v).expect("parse endpoint query param");
            let host = ep.host_str().expect("endpoint host").to_owned();
            let port = ep.port_or_known_default().expect("endpoint port");
            upstream_host_port = Some(format!("{host}:{port}"));
            ep.set_host(Some("127.0.0.1")).expect("set proxy host");
            ep.set_port(Some(proxy_port)).expect("set proxy port");
            new_pairs.push((k.into_owned(), ep.to_string()));
        } else {
            new_pairs.push((k.into_owned(), v.into_owned()));
        }
    }
    {
        let mut qp = parsed.query_pairs_mut();
        qp.clear();
        for (k, v) in new_pairs {
            qp.append_pair(&k, &v);
        }
    }
    let upstream = upstream_host_port.expect("store URL must include endpoint=...");
    (upstream, parsed.to_string())
}

async fn assert_post_commit_drop_create(
    store: &CloudObjectStore,
    proxy: &EmulatorFaultProxy,
    prefix: &str,
) {
    let path = ObjectPath::parse(format!("{prefix}/drop-create")).expect("path");
    let _ = store.delete(&path).await;
    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "PUT".to_owned(),
        path_contains: "drop-create".to_owned(),
        fault: ProxyFault::DropAfterForward,
        remaining: 1,
    }]);

    let err = store
        .put(&path, Bytes::from_static(b"committed-v1"), PutMode::Create)
        .await
        .expect_err("post-commit TCP drop must return Indeterminate");
    assert!(
        matches!(err, StoreError::Indeterminate(_)),
        "expected Indeterminate on post-commit Create drop, got {err:?}"
    );
    assert_eq!(
        proxy.upstream_requests(),
        1,
        "conditional Create must not retry after post-commit TCP drop"
    );

    proxy.clear_rules();
    let got = store
        .get(&path, None)
        .await
        .expect("readback after dropped Create");
    assert_eq!(got.bytes.as_ref(), b"committed-v1");
    store.delete(&path).await.expect("cleanup drop-create");
}

async fn assert_post_commit_500_update(
    store: &CloudObjectStore,
    proxy: &EmulatorFaultProxy,
    prefix: &str,
) {
    let path = ObjectPath::parse(format!("{prefix}/500-update")).expect("path");
    let _ = store.delete(&path).await;
    let tok1 = store
        .put(&path, Bytes::from_static(b"v1-body"), PutMode::Create)
        .await
        .expect("seed v1")
        .token;

    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "PUT".to_owned(),
        path_contains: "500-update".to_owned(),
        fault: ProxyFault::ReplaceStatusAfterForward(500),
        remaining: 1,
    }]);

    let err = store
        .put(
            &path,
            Bytes::from_static(b"v2-body-updated"),
            PutMode::Update(tok1.clone()),
        )
        .await
        .expect_err("post-commit 500 on Update must return Indeterminate");
    assert!(
        matches!(err, StoreError::Indeterminate(_)),
        "expected Indeterminate on post-commit Update 500, got {err:?}"
    );
    assert_eq!(
        proxy.upstream_requests(),
        1,
        "conditional Update must not retry after ambiguous 500"
    );

    proxy.clear_rules();
    let got = store
        .get(&path, None)
        .await
        .expect("readback after ambiguous Update");
    assert_eq!(got.bytes.as_ref(), b"v2-body-updated");
    assert_ne!(
        got.token, tok1,
        "version token must advance after committed Update"
    );
    store.delete(&path).await.expect("cleanup 500-update");
}

async fn assert_transient_read_retries_and_truncation(
    store: &CloudObjectStore,
    proxy: &EmulatorFaultProxy,
    prefix: &str,
) {
    let path = ObjectPath::parse(format!("{prefix}/read-faults")).expect("path");
    let _ = store.delete(&path).await;
    let payload = Bytes::from(vec![0x5A_u8; 4096]);
    store
        .put(&path, payload.clone(), PutMode::Create)
        .await
        .expect("seed read-faults");

    // 1. Transient 503 on GET recovers cleanly via retry.
    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "GET".to_owned(),
        path_contains: "read-faults".to_owned(),
        fault: ProxyFault::ShortCircuitStatus(503),
        remaining: 1,
    }]);
    let got = store
        .get(&path, None)
        .await
        .expect("GET must recover from transient 503");
    assert_eq!(got.bytes, payload);
    assert_eq!(proxy.upstream_requests(), 1);
    assert!(
        proxy.client_requests() >= 2,
        "expected at least 2 client attempts (1 failed + 1 retry), got {}",
        proxy.client_requests()
    );

    // 2. Transient 503 on HEAD recovers cleanly via retry.
    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "HEAD".to_owned(),
        path_contains: "read-faults".to_owned(),
        fault: ProxyFault::ShortCircuitStatus(503),
        remaining: 1,
    }]);
    let meta = store
        .head(&path)
        .await
        .expect("HEAD must recover from transient 503");
    assert_eq!(meta.size, 4096);
    assert_eq!(proxy.upstream_requests(), 1);
    assert!(proxy.client_requests() >= 2);

    // 3. Single mid-body TCP truncation on ranged GET recovers full 1024 bytes (never partial).
    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "GET".to_owned(),
        path_contains: "read-faults".to_owned(),
        fault: ProxyFault::TruncateBody(128),
        remaining: 1,
    }]);
    let ranged = store
        .get(&path, Some(0..1024))
        .await
        .expect("single mid-body TCP truncation on ranged GET must recover full slice");
    assert_eq!(ranged.bytes.len(), 1024);
    assert!(
        proxy.upstream_requests() >= 2,
        "expected ranged GET resume/retry after mid-body TCP drop"
    );

    // 4. Short range body with matching shortened Content-Length must be rejected cleanly.
    proxy.reset_counts();
    proxy.set_rules(vec![FaultRule {
        method: "GET".to_owned(),
        path_contains: "read-faults".to_owned(),
        fault: ProxyFault::ShortRangeBody(128),
        remaining: 1,
    }]);
    let err = store
        .get(&path, Some(0..1024))
        .await
        .expect_err("short ranged GET body must fail instead of returning partial bytes");
    assert!(
        matches!(err, StoreError::Unavailable(_) | StoreError::Corrupt { .. }),
        "expected Unavailable/Corrupt on short ranged body, got {err:?}"
    );

    proxy.clear_rules();
    store.delete(&path).await.expect("cleanup read-faults");
}

async fn run_fault_proxy_suite(env_var: &str, prefix: &str) {
    let raw = std::env::var(env_var)
        .unwrap_or_else(|_| panic!("{env_var} must be set for live fault-proxy tests"));
    let (upstream, _) = rewrite_store_url_through_proxy(&raw, 1);
    let proxy = EmulatorFaultProxy::start(upstream).await;
    let (_, proxied_url) = rewrite_store_url_through_proxy(&raw, proxy.port());

    let cfg = CloudStoreConfig::from_url(&proxied_url).expect("parse proxied URL");
    let store = Arc::new(CloudObjectStore::from_config(&cfg).expect("build proxied store"));

    assert_post_commit_drop_create(&store, &proxy, prefix).await;
    assert_post_commit_500_update(&store, &proxy, prefix).await;
    assert_transient_read_retries_and_truncation(&store, &proxy, prefix).await;
}

#[cfg(feature = "s3-compatible")]
#[tokio::test]
#[ignore = "requires live S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn s3_compatible_fault_proxy_verifies_indeterminate_retries_and_truncation() {
    run_fault_proxy_suite("STRATA_TEST_S3_URL", "fault-proxy-s3").await;
}

#[cfg(feature = "azure")]
#[tokio::test]
#[ignore = "requires live Azurite emulator; run via scripts/certify-emulators.sh"]
async fn azure_blob_fault_proxy_verifies_indeterminate_retries_and_truncation() {
    run_fault_proxy_suite("STRATA_TEST_AZURE_URL", "fault-proxy-azure").await;
}
