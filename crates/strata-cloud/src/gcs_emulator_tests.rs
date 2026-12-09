//! End-to-end `OS1`–`OS11` conformance tests for the real `gcs` HTTP adapter
//! (`GoogleCloudStorageBuilder` -> [`CloudObjectStore`]) against [`GcsXmlEmulator`].

use std::sync::Arc;

use object_store::ClientConfigKey;
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
use strata_substrate::{ObjectPath, ObjectStore, Redundancy, StoreError};

use crate::builder::build_gcs_from_builder;
use crate::gcs_wire_server::GcsXmlEmulator;

fn build_gcs_emulator_store(
    base_url: &str,
    bucket: &str,
    allow_http: bool,
) -> Arc<crate::CloudObjectStore> {
    let builder = GoogleCloudStorageBuilder::new()
        .with_bucket_name(bucket)
        .with_base_url(base_url)
        .with_bearer_token("emulator-token")
        .with_config(
            GoogleConfigKey::Client(ClientConfigKey::AllowHttp),
            allow_http.to_string(),
        );
    Arc::new(build_gcs_from_builder(builder, Redundancy::SingleZone).expect("build gcs store"))
}

#[tokio::test]
async fn gcs_wire_emulator_passes_fast_os1_through_os11() {
    let server = GcsXmlEmulator::start("strata-test").await;
    let store = build_gcs_emulator_store(&server.base_url, "strata-test", true);

    let report = run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
        .await
        .expect("GCS adapter must pass OS1-OS11 over XML wire protocol");
    assert_eq!(
        report.passed,
        vec![
            "OS1", "OS2", "OS3", "OS4", "OS5", "OS7", "OS8", "OS6", "OS11"
        ]
    );
}

#[tokio::test]
async fn gcs_rejects_plaintext_http_when_allow_http_is_false() {
    let server = GcsXmlEmulator::start("strata-test").await;
    let store = build_gcs_emulator_store(&server.base_url, "strata-test", false);
    let path = ObjectPath::parse("p/head").expect("path");

    let err = store
        .head(&path)
        .await
        .expect_err("http:// GCS endpoint must be rejected when allow_http=false");
    assert!(
        matches!(err, StoreError::Unavailable(_)),
        "expected transport/client rejection for disallowed http://, got {err:?}"
    );
}

#[tokio::test]
#[ignore = "64 MiB OS11 certification; run via scripts/certify-emulators.sh"]
async fn gcs_wire_emulator_passes_full_64mib_os1_through_os11() {
    let server = GcsXmlEmulator::start("strata-test").await;
    let store = build_gcs_emulator_store(&server.base_url, "strata-test", true);

    let report = run_object_store_suite(store, ObjectStoreSuiteConfig::full("gcs-wire-64mib"))
        .await
        .expect("GCS adapter must pass 64 MiB OS1-OS11 over XML wire protocol");
    assert_eq!(
        report.passed,
        vec![
            "OS1", "OS2", "OS3", "OS4", "OS5", "OS7", "OS8", "OS6", "OS11"
        ]
    );
}
