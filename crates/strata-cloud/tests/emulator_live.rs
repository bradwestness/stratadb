//! Live PaaS emulator integration tests (`OS1`–`OS11`, including 64 MiB `OS11`).
//!
//! All tests in this file are `#[ignore]`d by default so `cargo test --workspace`
//! remains zero-container and fast. Run them against live emulator containers via
//! `./scripts/certify-emulators.sh` (or in CI's `substrate-emulators` job).

#![cfg(any(feature = "s3-compatible", feature = "azure", feature = "gcs"))]

use std::sync::Arc;

#[cfg(feature = "gcs")]
use bytes::Bytes;
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
#[cfg(feature = "gcs")]
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

fn store_from_env(var: &str) -> Arc<CloudObjectStore> {
    let raw = std::env::var(var)
        .unwrap_or_else(|_| panic!("{var} must be set when running live emulator tests"));
    let cfg = CloudStoreConfig::from_url(&raw)
        .unwrap_or_else(|e| panic!("invalid store URL in {var}: {e}"));
    Arc::new(
        CloudObjectStore::from_config(&cfg)
            .unwrap_or_else(|e| panic!("failed to build CloudObjectStore for {var}: {e}")),
    )
}

#[cfg(feature = "s3-compatible")]
#[tokio::test]
#[ignore = "requires live S3-compatible emulator; run via scripts/certify-emulators.sh"]
async fn s3_compatible_live_emulator_passes_full_64mib_os1_through_os11() {
    let store = store_from_env("STRATA_TEST_S3_URL");
    let report = run_object_store_suite(store, ObjectStoreSuiteConfig::full("s3-live-64mib"))
        .await
        .expect("S3-compatible emulator must pass full 64 MiB OS1-OS11");
    assert_eq!(
        report.passed,
        vec![
            "OS1", "OS2", "OS3", "OS4", "OS5", "OS7", "OS8", "OS6", "OS11"
        ]
    );
}

#[cfg(feature = "azure")]
#[tokio::test]
#[ignore = "requires live Azurite emulator; run via scripts/certify-emulators.sh"]
async fn azure_blob_live_emulator_passes_full_64mib_os1_through_os11() {
    let store = store_from_env("STRATA_TEST_AZURE_URL");
    let report = run_object_store_suite(store, ObjectStoreSuiteConfig::full("azure-live-64mib"))
        .await
        .expect("Azurite emulator must pass full 64 MiB OS1-OS11");
    assert_eq!(
        report.passed,
        vec![
            "OS1", "OS2", "OS3", "OS4", "OS5", "OS7", "OS8", "OS6", "OS11"
        ]
    );
}

/// Verifies real `tustvold/fake-gcs-server` behavior against `CloudObjectStore` (`gcs`):
/// 1. Non-conditional object I/O (`OS4` read-after-write, `OS5` ranged reads, `OS6` ordered
///    prefix listing, `OS7` head, `OS8` idempotent delete, and 64 MiB upload) succeeds.
/// 2. `run_object_store_suite` fails fast at `OS1` because `fake-gcs-server` does not honor
///    `x-goog-if-generation-match` on XML PUTs (upstream `fsouza/fake-gcs-server#994`),
///    proving StrataDB's certification gate rejects non-compliant endpoints.
#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "requires live fake-gcs-server; run via scripts/certify-emulators.sh"]
async fn gcs_fake_gcs_server_smoke_and_precondition_gap_detection() {
    let store = store_from_env("STRATA_TEST_FAKE_GCS_URL");

    // 1. Verify certification gate detects fake-gcs-server's missing XML Create precondition.
    let cert_err = run_object_store_suite(Arc::clone(&store), ObjectStoreSuiteConfig::fast())
        .await
        .expect_err("fake-gcs-server ignores x-goog-if-generation-match and must fail OS1");
    assert_eq!(
        cert_err.check, "OS1",
        "expected OS1 failure on fake-gcs-server, got {cert_err}"
    );

    // 2. Verify basic object operations + 64 MiB upload against the real container.
    let prefix = ObjectPath::parse("fake-gcs-smoke").expect("prefix");
    let small = prefix.child("obj-b").expect("small");
    let first = prefix.child("obj-a").expect("first");
    let large = prefix.child("obj-64mib").expect("large");
    for p in [&first, &small, &large] {
        let _ = store.delete(p).await;
    }

    store
        .put(
            &small,
            Bytes::from_static(b"0123456789abcdef"),
            PutMode::Create,
        )
        .await
        .expect("put small");
    store
        .put(&first, Bytes::from_static(b"first"), PutMode::Create)
        .await
        .expect("put first");

    let full = store.get(&small, None).await.expect("get small");
    assert_eq!(full.bytes.as_ref(), b"0123456789abcdef");

    let slice = store.get(&small, Some(4..10)).await.expect("ranged get");
    assert_eq!(slice.bytes.as_ref(), b"456789");

    let meta = store.head(&small).await.expect("head small");
    assert_eq!(meta.size, 16);

    let listed = store.list(Some(&prefix), None).await.expect("list prefix");
    let keys: Vec<&str> = listed.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(keys, vec!["fake-gcs-smoke/obj-a", "fake-gcs-smoke/obj-b"]);

    let after = store
        .list(Some(&prefix), Some(&first))
        .await
        .expect("list start_after");
    let after_keys: Vec<&str> = after.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(after_keys, vec!["fake-gcs-smoke/obj-b"]);

    // 64 MiB upload + head + tail ranged read.
    let mut big = vec![0x3C_u8; 64 * 1024 * 1024];
    big[..8].copy_from_slice(b"STRATA64");
    let tail_off = big.len() - 8;
    big[tail_off..].copy_from_slice(b"TAIL64MB");
    store
        .put(&large, Bytes::from(big), PutMode::Create)
        .await
        .expect("64 MiB put");
    assert_eq!(
        store.head(&large).await.expect("head 64 MiB").size,
        64 * 1024 * 1024
    );
    let tail = store
        .get(&large, Some(tail_off as u64..(64 * 1024 * 1024)))
        .await
        .expect("tail range on 64 MiB");
    assert_eq!(tail.bytes.as_ref(), b"TAIL64MB");

    for p in [&first, &small, &large] {
        store.delete(p).await.expect("delete");
        store.delete(p).await.expect("idempotent second delete");
    }
    assert!(matches!(
        store.head(&small).await,
        Err(StoreError::NotFound(_))
    ));
}

/// Certifies any real GCS bucket or fully compliant GCS XML endpoint via `STRATA_TEST_GCS_URL`.
#[cfg(feature = "gcs")]
#[tokio::test]
#[ignore = "requires real GCS bucket or compliant GCS XML endpoint; set STRATA_TEST_GCS_URL"]
async fn gcs_live_endpoint_passes_full_64mib_os1_through_os11() {
    let store = store_from_env("STRATA_TEST_GCS_URL");
    let report = run_object_store_suite(store, ObjectStoreSuiteConfig::full("gcs-live-64mib"))
        .await
        .expect("GCS endpoint must pass full 64 MiB OS1-OS11");
    assert_eq!(
        report.passed,
        vec![
            "OS1", "OS2", "OS3", "OS4", "OS5", "OS7", "OS8", "OS6", "OS11"
        ]
    );
}
