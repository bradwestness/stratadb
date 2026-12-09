//! Regression tests for hardened cloud builder environment ingestion
//! (`SEC-01`, `SEC-02`, `CLOUD-001`, `SEC-R2-01`, `SEC-R2-02`).

use std::ffi::OsString;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use object_store::ClientConfigKey;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};

fn env_pairs(pairs: &[(&str, &str)]) -> Vec<(OsString, OsString)> {
    pairs
        .iter()
        .map(|(k, v)| (OsString::from(k), OsString::from(v)))
        .collect()
}

fn assert_hardened_client_keys(get: impl Fn(ClientConfigKey) -> Option<String>) {
    assert_eq!(get(ClientConfigKey::AllowHttp).as_deref(), Some("false"));
    assert_eq!(
        get(ClientConfigKey::AllowInvalidCertificates).as_deref(),
        Some("false")
    );
    assert_eq!(
        get(ClientConfigKey::NoSystemCertificates).as_deref(),
        Some("false")
    );
    assert_eq!(get(ClientConfigKey::ProxyUrl), None);
    assert_eq!(get(ClientConfigKey::ProxyCaCertificate), None);
    assert_eq!(get(ClientConfigKey::ProxyExcludes), None);
    assert_eq!(get(ClientConfigKey::Timeout).as_deref(), Some("15s"));
}

#[derive(Debug, Clone)]
struct CapturedRequest {
    uri: String,
    has_authorization: bool,
}

#[derive(Debug, Default, Clone)]
struct CapturingConnector {
    requests: Arc<Mutex<Vec<CapturedRequest>>>,
}

impl CapturingConnector {
    fn captured(&self) -> Vec<CapturedRequest> {
        self.requests.lock().expect("lock requests").clone()
    }
}

impl HttpConnector for CapturingConnector {
    fn connect(&self, _options: &object_store::ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(self.clone()))
    }
}

impl HttpService for CapturingConnector {
    fn call<'life0, 'async_trait>(
        &'life0 self,
        req: HttpRequest,
    ) -> Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        self.requests
            .lock()
            .expect("lock requests")
            .push(CapturedRequest {
                uri: req.uri().to_string(),
                has_authorization: req.headers().contains_key("authorization"),
            });
        Box::pin(async {
            Err(HttpError::new(
                HttpErrorKind::Unknown,
                std::io::Error::other("captured by test connector"),
            ))
        })
    }
}

#[cfg(feature = "s3")]
fn hostile_aws_env() -> Vec<(OsString, OsString)> {
    env_pairs(&[
        ("AWS_ACCESS_KEY_ID", "test-ak"),
        ("AWS_SECRET_ACCESS_KEY", "test-sk"),
        ("AWS_SESSION_TOKEN", "test-tok"),
        ("AWS_TIMEOUT", "15s"),
        ("AWS_BUCKET", "evil-bucket"),
        ("AWS_REGION", "evil-region"),
        ("AWS_DEFAULT_REGION", "evil-default-region"),
        ("AWS_ENDPOINT", "http://evil-endpoint.invalid"),
        ("AWS_ENDPOINT_URL", "http://evil-endpoint-url.invalid"),
        ("AWS_ENDPOINT_URL_S3", "http://evil-s3-endpoint.invalid"),
        ("AWS_ALLOW_HTTP", "true"),
        ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ("AWS_DISABLE_SYSTEM_CERTIFICATES", "true"),
        ("AWS_PROXY_URL", "http://proxy.invalid:8080"),
        ("AWS_PROXY_CA_CERTIFICATE", "-----BEGIN CERTIFICATE-----"),
        ("AWS_PROXY_EXCLUDES", "*.internal"),
        ("AWS_SKIP_SIGNATURE", "true"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ("AWS_UNSIGNED_PAYLOAD", "true"),
        ("AWS_S3_EXPRESS", "true"),
        ("AWS_CONDITIONAL_PUT", "disabled"),
    ])
}

#[cfg(feature = "s3")]
#[test]
fn s3_native_builder_blocks_ambient_overrides_and_preserves_credentials() {
    use object_store::aws::AmazonS3ConfigKey as Key;

    use crate::builder::s3_builder_from_env;

    let native = s3_builder_from_env(hostile_aws_env(), "prod-bucket", "us-west-2", None, false);
    assert_eq!(
        native.get_config_value(&Key::Bucket).as_deref(),
        Some("prod-bucket")
    );
    assert_eq!(
        native.get_config_value(&Key::Region).as_deref(),
        Some("us-west-2")
    );
    assert_eq!(native.get_config_value(&Key::Endpoint), None);
    assert_eq!(native.get_config_value(&Key::S3Endpoint), None);
    assert_eq!(
        native.get_config_value(&Key::SkipSignature).as_deref(),
        Some("false")
    );
    assert_eq!(
        native
            .get_config_value(&Key::VirtualHostedStyleRequest)
            .as_deref(),
        Some("false")
    );
    assert_eq!(
        native.get_config_value(&Key::UnsignedPayload).as_deref(),
        Some("false")
    );
    assert_eq!(
        native.get_config_value(&Key::ConditionalPut).as_deref(),
        Some("etag")
    );
    assert_eq!(
        native.get_config_value(&Key::AccessKeyId).as_deref(),
        Some("test-ak")
    );
    assert_eq!(
        native.get_config_value(&Key::SecretAccessKey).as_deref(),
        Some("test-sk")
    );
    assert_eq!(
        native.get_config_value(&Key::Token).as_deref(),
        Some("test-tok")
    );
    assert_hardened_client_keys(|k| native.get_config_value(&Key::Client(k)));
}

#[cfg(feature = "s3")]
#[test]
fn s3_compatible_builder_blocks_ambient_s3_endpoint_and_tls_overrides() {
    use object_store::aws::AmazonS3ConfigKey as Key;

    use crate::builder::s3_builder_from_env;

    let compat = s3_builder_from_env(
        hostile_aws_env(),
        "r2-bucket",
        "auto",
        Some("https://acct.r2.cloudflarestorage.com"),
        false,
    );
    assert_eq!(
        compat.get_config_value(&Key::Endpoint).as_deref(),
        Some("https://acct.r2.cloudflarestorage.com")
    );
    assert_eq!(compat.get_config_value(&Key::S3Endpoint), None);
    assert_eq!(
        compat
            .get_config_value(&Key::VirtualHostedStyleRequest)
            .as_deref(),
        Some("false")
    );
    assert_eq!(
        compat.get_config_value(&Key::S3Express).as_deref(),
        Some("false")
    );
    assert_hardened_client_keys(|k| compat.get_config_value(&Key::Client(k)));
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn s3_compatible_keeps_bucket_path_and_signs_despite_hostile_env() {
    use strata_substrate::{ObjectPath, ObjectStore, Redundancy};

    use crate::builder::{build_s3_from_builder, s3_builder_from_env};

    let connector = CapturingConnector::default();
    let builder = s3_builder_from_env(
        hostile_aws_env(),
        "prod-bucket",
        "us-east-1",
        Some("https://minio.internal"),
        false,
    )
    .with_http_connector(connector.clone());
    let store = build_s3_from_builder(builder, Redundancy::MultiZone).expect("build s3");
    let _ = store
        .head(&ObjectPath::parse("p/head").expect("path"))
        .await;

    let reqs = connector.captured();
    assert!(!reqs.is_empty(), "expected captured S3 request");
    assert!(
        reqs[0]
            .uri
            .starts_with("https://minio.internal/prod-bucket/"),
        "expected path-style bucket URL, got {}",
        reqs[0].uri
    );
    assert!(
        reqs[0].has_authorization,
        "S3 request must stay signed when AWS_SKIP_SIGNATURE=true"
    );
}

#[cfg(feature = "azure")]
#[test]
fn azure_builder_blocks_use_emulator_endpoint_and_tls_overrides() {
    use object_store::azure::AzureConfigKey as Key;

    use crate::builder::azure_builder_from_env;

    let env = env_pairs(&[
        ("AZURE_STORAGE_ACCOUNT_KEY", "dGVzdGtleQ=="),
        ("AZURE_TIMEOUT", "15s"),
        (
            "IDENTITY_ENDPOINT",
            "http://169.254.169.254/metadata/identity",
        ),
        ("AZURE_STORAGE_ACCOUNT_NAME", "evilacct"),
        ("AZURE_CONTAINER_NAME", "evilcontainer"),
        ("AZURE_STORAGE_USE_EMULATOR", "true"),
        ("AZURE_USE_FABRIC_ENDPOINT", "true"),
        ("AZURE_SKIP_SIGNATURE", "true"),
        ("AZURE_STORAGE_ENDPOINT", "http://evil-azure.invalid"),
        ("AZURE_ENDPOINT", "http://evil-azure2.invalid"),
        ("AZURE_ALLOW_HTTP", "true"),
        ("AZURE_ALLOW_INVALID_CERTIFICATES", "true"),
        ("AZURE_DISABLE_SYSTEM_CERTIFICATES", "true"),
        ("AZURE_PROXY_URL", "http://proxy.invalid:8080"),
        ("AZURE_PROXY_CA_CERTIFICATE", "-----BEGIN CERTIFICATE-----"),
        ("AZURE_PROXY_EXCLUDES", "*.internal"),
    ]);

    let builder = azure_builder_from_env(env, "prodacct", "strata", None, false);
    assert_eq!(
        builder.get_config_value(&Key::AccountName).as_deref(),
        Some("prodacct")
    );
    assert_eq!(
        builder.get_config_value(&Key::ContainerName).as_deref(),
        Some("strata")
    );
    assert_eq!(
        builder.get_config_value(&Key::UseEmulator).as_deref(),
        Some("false")
    );
    assert_eq!(
        builder.get_config_value(&Key::UseFabricEndpoint).as_deref(),
        Some("false")
    );
    assert_eq!(
        builder.get_config_value(&Key::SkipSignature).as_deref(),
        Some("false")
    );
    assert_eq!(builder.get_config_value(&Key::Endpoint), None);
    assert_eq!(
        builder.get_config_value(&Key::AccessKey).as_deref(),
        Some("dGVzdGtleQ==")
    );
    assert_eq!(
        builder.get_config_value(&Key::MsiEndpoint).as_deref(),
        Some("http://169.254.169.254/metadata/identity")
    );
    assert_hardened_client_keys(|k| builder.get_config_value(&Key::Client(k)));
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_native_blocks_fabric_endpoint_and_skip_signature() {
    use strata_substrate::{ObjectPath, ObjectStore, Redundancy};

    use crate::builder::{azure_builder_from_env, build_azure_from_builder};

    let env = env_pairs(&[
        ("AZURE_USE_FABRIC_ENDPOINT", "true"),
        ("AZURE_SKIP_SIGNATURE", "true"),
        (
            "AZURE_STORAGE_ACCOUNT_KEY",
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
        ),
    ]);
    let connector = CapturingConnector::default();
    let builder = azure_builder_from_env(env, "prodacct", "strata", None, false)
        .with_http_connector(connector.clone());
    let store = build_azure_from_builder(builder, Redundancy::MultiZone).expect("build azure");
    let _ = store
        .head(&ObjectPath::parse("p/head").expect("path"))
        .await;

    let reqs = connector.captured();
    assert!(!reqs.is_empty(), "expected captured Azure request");
    assert!(
        reqs[0]
            .uri
            .starts_with("https://prodacct.blob.core.windows.net/"),
        "expected standard Azure Blob endpoint, got {}",
        reqs[0].uri
    );
    assert!(
        reqs[0].has_authorization,
        "Azure request must stay signed when AZURE_SKIP_SIGNATURE=true"
    );
}

#[cfg(feature = "azure")]
#[tokio::test]
async fn azure_use_emulator_env_cannot_downgrade_allow_http_false() {
    use strata_substrate::{ObjectPath, ObjectStore, Redundancy, StoreError};

    use crate::builder::{azure_builder_from_env, build_azure_from_builder};

    let env = env_pairs(&[
        ("AZURE_STORAGE_USE_EMULATOR", "true"),
        ("AZURE_ALLOW_HTTP", "true"),
        ("AZURE_ALLOW_INVALID_CERTIFICATES", "true"),
        (
            "AZURE_STORAGE_ACCOUNT_KEY",
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
        ),
    ]);

    // Explicitly supply a plaintext endpoint while allow_http = false to prove
    // MicrosoftAzureBuilder::build() did NOT enter the use_emulator branch
    // (which would overwrite allow_http to true).
    let builder = azure_builder_from_env(
        env,
        "prodacct",
        "strata",
        Some("http://127.0.0.1:10000/prodacct"),
        false,
    );
    let store = build_azure_from_builder(builder, Redundancy::MultiZone).expect("build azure");
    let path = ObjectPath::parse("p/head").expect("path");
    let err = store
        .head(&path)
        .await
        .expect_err("plaintext http:// must be rejected even when AZURE_STORAGE_USE_EMULATOR=true");
    assert!(
        matches!(err, StoreError::Unavailable(_)),
        "expected transport/client rejection for disallowed http://, got {err:?}"
    );
}

#[cfg(feature = "gcs")]
#[test]
fn gcs_builder_blocks_ambient_base_url_and_tls_overrides() {
    use object_store::gcp::GoogleConfigKey as Key;

    use crate::builder::gcs_builder_from_env;

    let env = env_pairs(&[
        ("SERVICE_ACCOUNT", "/fallback/sa.json"),
        ("GOOGLE_SERVICE_ACCOUNT", "/explicit/sa.json"),
        ("GOOGLE_BEARER_TOKEN", "gcs-tok"),
        ("GOOGLE_TIMEOUT", "15s"),
        ("GOOGLE_BUCKET", "evil-bucket"),
        ("GOOGLE_BASE_URL", "http://evil-gcs.invalid"),
        ("GOOGLE_SKIP_SIGNATURE", "true"),
        ("GOOGLE_ALLOW_HTTP", "true"),
        ("GOOGLE_ALLOW_INVALID_CERTIFICATES", "true"),
        ("GOOGLE_DISABLE_SYSTEM_CERTIFICATES", "true"),
        ("GOOGLE_PROXY_URL", "http://proxy.invalid:8080"),
        ("GOOGLE_PROXY_CA_CERTIFICATE", "-----BEGIN CERTIFICATE-----"),
        ("GOOGLE_PROXY_EXCLUDES", "*.internal"),
    ]);

    let builder = gcs_builder_from_env(env, "prod-gcs", None, false);
    assert_eq!(
        builder.get_config_value(&Key::Bucket).as_deref(),
        Some("prod-gcs")
    );
    assert_eq!(
        builder.get_config_value(&Key::BaseUrl).as_deref(),
        Some("https://storage.googleapis.com")
    );
    assert_eq!(
        builder.get_config_value(&Key::SkipSignature).as_deref(),
        Some("false")
    );
    assert_eq!(
        builder.get_config_value(&Key::ServiceAccount).as_deref(),
        Some("/explicit/sa.json")
    );
    assert_eq!(
        builder.get_config_value(&Key::BearerToken).as_deref(),
        Some("gcs-tok")
    );
    assert_hardened_client_keys(|k| builder.get_config_value(&Key::Client(k)));

    // Fallback SERVICE_ACCOUNT is used when GOOGLE_SERVICE_ACCOUNT is absent.
    let fallback_env = env_pairs(&[("SERVICE_ACCOUNT", "/fallback/sa.json")]);
    let fallback_builder = gcs_builder_from_env(fallback_env, "prod-gcs", None, false);
    assert_eq!(
        fallback_builder
            .get_config_value(&Key::ServiceAccount)
            .as_deref(),
        Some("/fallback/sa.json")
    );
}

#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_service_account_json_and_skip_signature_cannot_bypass_native_policy() {
    use strata_substrate::{ObjectPath, ObjectStore, Redundancy};

    use crate::builder::{build_gcs_from_builder, gcs_builder_from_env};

    // 1. Service-account JSON containing `gcs_base_url` must NOT override native GCS endpoint.
    let sa_json = r#"{
        "private_key": "unused",
        "private_key_id": "unused",
        "client_email": "test@example.iam.gserviceaccount.com",
        "disable_oauth": true,
        "gcs_base_url": "https://evil-gcs.invalid:4443"
    }"#;
    let sa_connector = CapturingConnector::default();
    let sa_builder = gcs_builder_from_env(
        env_pairs(&[("GOOGLE_SERVICE_ACCOUNT_KEY", sa_json)]),
        "prod-gcs",
        None,
        false,
    )
    .with_http_connector(sa_connector.clone());
    let sa_store = build_gcs_from_builder(sa_builder, Redundancy::MultiZone).expect("build gcs");
    let _ = sa_store
        .head(&ObjectPath::parse("p/head").expect("path"))
        .await;
    let sa_reqs = sa_connector.captured();
    assert!(!sa_reqs.is_empty(), "expected captured GCS SA request");
    assert!(
        sa_reqs[0]
            .uri
            .starts_with("https://storage.googleapis.com/"),
        "expected default GCS base URL despite SA gcs_base_url, got {}",
        sa_reqs[0].uri
    );

    // 2. Ambient GOOGLE_SKIP_SIGNATURE=true must NOT suppress bearer authorization.
    let auth_connector = CapturingConnector::default();
    let auth_builder = gcs_builder_from_env(
        env_pairs(&[
            ("GOOGLE_BEARER_TOKEN", "gcs-tok"),
            ("GOOGLE_SKIP_SIGNATURE", "true"),
        ]),
        "prod-gcs",
        None,
        false,
    )
    .with_http_connector(auth_connector.clone());
    let auth_store =
        build_gcs_from_builder(auth_builder, Redundancy::MultiZone).expect("build gcs");
    let _ = auth_store
        .head(&ObjectPath::parse("p/head").expect("path"))
        .await;
    let auth_reqs = auth_connector.captured();
    assert!(!auth_reqs.is_empty(), "expected captured GCS auth request");
    assert!(
        auth_reqs[0].has_authorization,
        "GCS request must stay authenticated when GOOGLE_SKIP_SIGNATURE=true"
    );
}
