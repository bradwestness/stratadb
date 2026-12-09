//! Integration tests for `CloudStoreConfig` validation, TOML strictness,
//! unambiguous `VersionToken` round-tripping, and mode-aware `put` error mapping.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as OsPath;
use object_store::{
    CopyOptions, Error as OsError, Extensions, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta as OsObjectMeta, ObjectStore as ArrowObjectStore, PutMode as ArrowPutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, VersionToken};

#[test]
fn toml_deserialization_rejects_unknown_fields_preventing_os12_bypass() {
    let valid_s3 = r#"
adapter = "s3"
bucket = "strata-prod"
region = "us-west-2"
"#;
    let parsed: CloudStoreConfig = toml::from_str(valid_s3).expect("valid s3 config");
    assert_eq!(
        parsed,
        CloudStoreConfig::S3 {
            bucket: "strata-prod".to_owned(),
            region: "us-west-2".to_owned(),
            redundancy: Redundancy::MultiZone,
        }
    );

    // Misspelled `redundancy` must fail deserialization instead of silently defaulting to MultiZone.
    let typo_redundancy = r#"
adapter = "s3"
bucket = "onezone-bucket"
region = "us-east-1"
redudancy = "single-zone"
"#;
    assert!(
        toml::from_str::<CloudStoreConfig>(typo_redundancy).is_err(),
        "misspelled redundancy must be rejected"
    );

    // `endpoint` / `allow_http` under `adapter = "s3"` must fail instead of being silently dropped.
    let wrong_s3_field = r#"
adapter = "s3"
bucket = "my-bucket"
region = "us-east-1"
endpoint = "http://127.0.0.1:9000"
"#;
    assert!(
        toml::from_str::<CloudStoreConfig>(wrong_s3_field).is_err(),
        "endpoint under adapter=s3 must be rejected"
    );

    // Misspelled field on Azure / GCS / S3Compatible must also fail.
    let typo_gcs = r#"
adapter = "gcs"
bucket = "gcs-bucket"
redudancy = "single-zone"
"#;
    assert!(toml::from_str::<CloudStoreConfig>(typo_gcs).is_err());

    let typo_azure = r#"
adapter = "azure-blob"
account = "acct"
container = "strata"
allow_htp = true
"#;
    assert!(toml::from_str::<CloudStoreConfig>(typo_azure).is_err());
}

#[test]
fn from_config_validates_identifiers_endpoints_and_tls_policy() {
    let invalid_configs = [
        CloudStoreConfig::S3 {
            bucket: String::new(),
            region: "us-east-1".to_owned(),
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::S3 {
            bucket: "bucket/prefix".to_owned(),
            region: "us-east-1".to_owned(),
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::S3 {
            bucket: "bucket".to_owned(),
            region: "us-east-1\r\n".to_owned(),
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::S3Compatible {
            bucket: "dev".to_owned(),
            endpoint: "http://127.0.0.1:9000".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
            redundancy: Redundancy::SingleZone,
        },
        CloudStoreConfig::S3Compatible {
            bucket: "dev".to_owned(),
            endpoint: "https://user:top-secret-cred@minio.internal".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::S3Compatible {
            bucket: "dev".to_owned(),
            endpoint: "https://minio.internal?foo=bar".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::AzureBlob {
            account: "acct".to_owned(),
            container: "strata".to_owned(),
            endpoint: None,
            allow_http: true,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::AzureBlob {
            account: "acct".to_owned(),
            container: "strata/prefix".to_owned(),
            endpoint: None,
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::Gcs {
            bucket: " my-bucket ".to_owned(),
            endpoint: None,
            allow_http: false,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::Gcs {
            bucket: "my-bucket".to_owned(),
            endpoint: None,
            allow_http: true,
            redundancy: Redundancy::MultiZone,
        },
        CloudStoreConfig::Gcs {
            bucket: "my-bucket".to_owned(),
            endpoint: Some("http://127.0.0.1:4443".to_owned()),
            allow_http: false,
            redundancy: Redundancy::SingleZone,
        },
    ];

    for cfg in invalid_configs {
        let err = CloudObjectStore::from_config(&cfg)
            .expect_err("from_config must reject invalid CloudStoreConfig");
        assert!(
            matches!(err, StoreError::Invalid(_)),
            "expected StoreError::Invalid for {cfg:?}, got {err:?}"
        );
        assert!(
            !err.to_string().contains("top-secret-cred"),
            "error must not echo embedded credentials: {err}"
        );
    }
}

#[tokio::test]
async fn put_update_rejects_empty_and_malformed_tokens_as_invalid_before_dispatch() {
    let store = CloudObjectStore::from_inner(Arc::new(InMemory::new()), Redundancy::MultiZone);
    let path = ObjectPath::parse("p/head").expect("path");
    store
        .put(&path, Bytes::from_static(b"v0"), PutMode::Create)
        .await
        .expect("create");

    for raw in ["", "not-a-valid-token", "0::", "99:abc:"] {
        let err = store
            .put(
                &path,
                Bytes::from_static(b"v1"),
                PutMode::Update(VersionToken::new(raw)),
            )
            .await
            .expect_err("invalid token must fail");
        assert!(
            matches!(err, StoreError::Invalid(_)),
            "expected StoreError::Invalid for token {raw:?}, got {err:?}"
        );
    }
}

#[derive(Debug)]
struct StubPutStore {
    next_result: Mutex<Option<OsResult<PutResult>>>,
    last_mode: Mutex<Option<ArrowPutMode>>,
}

impl StubPutStore {
    fn new() -> Self {
        Self {
            next_result: Mutex::new(None),
            last_mode: Mutex::new(None),
        }
    }

    fn set_next(&self, res: OsResult<PutResult>) {
        *self.next_result.lock().expect("lock") = Some(res);
    }

    fn take_last_mode(&self) -> Option<ArrowPutMode> {
        self.last_mode.lock().expect("lock").take()
    }
}

impl fmt::Display for StubPutStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StubPutStore")
    }
}

impl ArrowObjectStore for StubPutStore {
    fn put_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _location: &'life1 OsPath,
        _payload: PutPayload,
        opts: PutOptions,
    ) -> Pin<Box<dyn Future<Output = OsResult<PutResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        *self.last_mode.lock().expect("lock") = Some(opts.mode);
        let res = self
            .next_result
            .lock()
            .expect("lock")
            .take()
            .expect("stub result configured");
        Box::pin(async move { res })
    }

    fn put_multipart_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _location: &'life1 OsPath,
        _opts: PutMultipartOptions,
    ) -> Pin<Box<dyn Future<Output = OsResult<Box<dyn MultipartUpload>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        unimplemented!("unused in stub")
    }

    fn get_opts<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _location: &'life1 OsPath,
        _options: GetOptions,
    ) -> Pin<Box<dyn Future<Output = OsResult<GetResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        unimplemented!("unused in stub")
    }

    fn delete_stream(
        &self,
        _locations: BoxStream<'static, OsResult<OsPath>>,
    ) -> BoxStream<'static, OsResult<OsPath>> {
        unimplemented!("unused in stub")
    }

    fn list(&self, _prefix: Option<&OsPath>) -> BoxStream<'static, OsResult<OsObjectMeta>> {
        unimplemented!("unused in stub")
    }

    fn list_with_delimiter<'life0, 'life1, 'async_trait>(
        &'life0 self,
        _prefix: Option<&'life1 OsPath>,
    ) -> Pin<Box<dyn Future<Output = OsResult<ListResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        unimplemented!("unused in stub")
    }

    fn copy_opts<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        _from: &'life1 OsPath,
        _to: &'life2 OsPath,
        _options: CopyOptions,
    ) -> Pin<Box<dyn Future<Output = OsResult<()>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        unimplemented!("unused in stub")
    }
}

#[tokio::test]
async fn cloud_put_preserves_pipe_etags_and_maps_s3_409_on_update_to_precondition() {
    let stub = Arc::new(StubPutStore::new());
    let store = CloudObjectStore::from_inner(Arc::clone(&stub) as _, Redundancy::MultiZone);
    let path = ObjectPath::parse("p/head").expect("path");

    // 1. ETag containing '|' must round-trip intact into ArrowPutMode::Update.
    stub.set_next(Ok(PutResult {
        e_tag: Some("\"abc|def\"".to_owned()),
        version: Some("v|1".to_owned()),
        extensions: Extensions::default(),
    }));
    let created = store
        .put(&path, Bytes::from_static(b"v0"), PutMode::Create)
        .await
        .expect("create");

    stub.set_next(Ok(PutResult {
        e_tag: Some("\"next\"".to_owned()),
        version: None,
        extensions: Extensions::default(),
    }));
    store
        .put(
            &path,
            Bytes::from_static(b"v1"),
            PutMode::Update(created.token.clone()),
        )
        .await
        .expect("update with pipe etag");
    match stub.take_last_mode() {
        Some(ArrowPutMode::Update(uv)) => {
            assert_eq!(uv.e_tag.as_deref(), Some("\"abc|def\""));
            assert_eq!(uv.version.as_deref(), Some("v|1"));
        }
        other => panic!("expected ArrowPutMode::Update, got {other:?}"),
    }

    // 2. S3 409 Conflict (OsError::AlreadyExists) on Update -> StoreError::Precondition.
    stub.set_next(Err(OsError::AlreadyExists {
        path: "p/head".to_owned(),
        source: "409 ConditionalRequestConflict".into(),
    }));
    let err = store
        .put(
            &path,
            Bytes::from_static(b"v2"),
            PutMode::Update(created.token),
        )
        .await
        .expect_err("409 on update must fail");
    assert!(
        matches!(err, StoreError::Precondition(_)),
        "expected Precondition on S3 409 Update, got {err:?}"
    );

    // 3. Precondition / NotModified on Create -> StoreError::AlreadyExists.
    stub.set_next(Err(OsError::Precondition {
        path: "p/head".to_owned(),
        source: "412".into(),
    }));
    let err = store
        .put(&path, Bytes::from_static(b"dup"), PutMode::Create)
        .await
        .expect_err("412 on create must fail");
    assert!(matches!(err, StoreError::AlreadyExists(_)));

    stub.set_next(Err(OsError::NotModified {
        path: "p/head".to_owned(),
        source: "304".into(),
    }));
    let err = store
        .put(&path, Bytes::from_static(b"dup"), PutMode::Create)
        .await
        .expect_err("304 on create must fail");
    assert!(matches!(err, StoreError::AlreadyExists(_)));
}
