//! Multi-cloud PaaS object-store adapters over Apache Arrow's `object_store`.
//!
//! This is the **only** crate in the workspace permitted to depend on
//! `object_store` or cloud SDK types. Individual cloud backends are compiled
//! selectively via Cargo features (`s3`, `s3-compatible`, `azure`, `gcs`).

use std::sync::Arc;

mod url;

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::path::Path as OsPath;
use object_store::{
    Error as OsError, GetOptions, GetRange, ObjectStore as ArrowObjectStore, ObjectStoreExt,
    PutMode as ArrowPutMode, PutPayload, UpdateVersion,
};
use serde::{Deserialize, Serialize};
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored, VersionToken, WallTime,
};

/// Provider-neutral TOML configuration for any cloud PaaS object store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "adapter", rename_all = "kebab-case")]
pub enum CloudStoreConfig {
    /// AWS S3 or S3 Express One Zone (requires `s3` feature).
    S3 {
        bucket: String,
        region: String,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
    /// Cloudflare R2, MinIO, VersityGW, Ceph RGW, Backblaze B2, etc. (requires `s3-compatible` feature).
    S3Compatible {
        bucket: String,
        endpoint: String,
        region: String,
        #[serde(default)]
        allow_http: bool,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
    /// Azure Blob Storage (requires `azure` feature).
    AzureBlob {
        account: String,
        container: String,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
    /// Google Cloud Storage (requires `gcs` feature).
    Gcs {
        bucket: String,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
}

const fn default_multi_zone() -> Redundancy {
    Redundancy::MultiZone
}

/// Multi-cloud [`ObjectStore`] backed by any [`object_store::ObjectStore`].
#[derive(Clone, Debug)]
pub struct CloudObjectStore {
    inner: Arc<dyn ArrowObjectStore>,
    redundancy: Redundancy,
}

impl CloudObjectStore {
    /// Wraps an already-constructed `object_store::ObjectStore` instance.
    #[must_use]
    pub fn from_inner(inner: Arc<dyn ArrowObjectStore>, redundancy: Redundancy) -> Self {
        Self { inner, redundancy }
    }

    /// Builds a [`CloudObjectStore`] from a [`CloudStoreConfig`].
    pub fn from_config(cfg: &CloudStoreConfig) -> Result<Self, StoreError> {
        match cfg {
            CloudStoreConfig::S3 {
                bucket,
                region,
                redundancy,
            } => build_s3(bucket, region, None, false, *redundancy),
            CloudStoreConfig::S3Compatible {
                bucket,
                endpoint,
                region,
                allow_http,
                redundancy,
            } => build_s3(bucket, region, Some(endpoint), *allow_http, *redundancy),
            CloudStoreConfig::AzureBlob {
                account,
                container,
                endpoint,
                redundancy,
            } => build_azure(account, container, endpoint.as_deref(), *redundancy),
            CloudStoreConfig::Gcs { bucket, redundancy } => build_gcs(bucket, *redundancy),
        }
    }
}

#[cfg(feature = "s3")]
fn build_s3(
    bucket: &str,
    region: &str,
    endpoint: Option<&str>,
    allow_http: bool,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    use object_store::aws::{AmazonS3Builder, S3ConditionalPut};

    let mut builder = AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .with_region(region)
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .with_allow_http(allow_http);
    if let Some(ep) = endpoint {
        builder = builder.with_endpoint(ep);
    }
    let store = builder
        .build()
        .map_err(|e| StoreError::Invalid(format!("build s3 store: {e}")))?;
    Ok(CloudObjectStore::from_inner(Arc::new(store), redundancy))
}

#[cfg(not(feature = "s3"))]
fn build_s3(
    _bucket: &str,
    _region: &str,
    _endpoint: Option<&str>,
    _allow_http: bool,
    _redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "s3 adapter not compiled in; rebuild strata-cloud with `--features s3`".to_owned(),
    ))
}

#[cfg(feature = "azure")]
fn build_azure(
    account: &str,
    container: &str,
    endpoint: Option<&str>,
    redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    use object_store::azure::MicrosoftAzureBuilder;

    let mut builder = MicrosoftAzureBuilder::from_env()
        .with_account(account)
        .with_container_name(container);
    if let Some(ep) = endpoint {
        builder = builder.with_endpoint(ep.to_owned());
    }
    let store = builder
        .build()
        .map_err(|e| StoreError::Invalid(format!("build azure-blob store: {e}")))?;
    Ok(CloudObjectStore::from_inner(Arc::new(store), redundancy))
}

#[cfg(not(feature = "azure"))]
fn build_azure(
    _account: &str,
    _container: &str,
    _endpoint: Option<&str>,
    _redundancy: Redundancy,
) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "azure-blob adapter not compiled in; rebuild strata-cloud with `--features azure`"
            .to_owned(),
    ))
}

#[cfg(feature = "gcs")]
fn build_gcs(bucket: &str, redundancy: Redundancy) -> Result<CloudObjectStore, StoreError> {
    use object_store::gcp::GoogleCloudStorageBuilder;

    let store = GoogleCloudStorageBuilder::from_env()
        .with_bucket_name(bucket)
        .build()
        .map_err(|e| StoreError::Invalid(format!("build gcs store: {e}")))?;
    Ok(CloudObjectStore::from_inner(Arc::new(store), redundancy))
}

#[cfg(not(feature = "gcs"))]
fn build_gcs(_bucket: &str, _redundancy: Redundancy) -> Result<CloudObjectStore, StoreError> {
    Err(StoreError::Invalid(
        "gcs adapter not compiled in; rebuild strata-cloud with `--features gcs`".to_owned(),
    ))
}

fn to_os_path(path: &ObjectPath) -> Result<OsPath, StoreError> {
    OsPath::parse(path.as_str()).map_err(|e| StoreError::Invalid(e.to_string()))
}

fn encode_token(e_tag: Option<String>, version: Option<String>) -> VersionToken {
    let tag = e_tag.unwrap_or_default();
    let ver = version.unwrap_or_default();
    VersionToken::new(format!("{tag}|{ver}"))
}

fn decode_token(token: &VersionToken) -> UpdateVersion {
    let raw = token.as_str();
    let (e_tag, version) = raw.split_once('|').unwrap_or((raw, ""));
    UpdateVersion {
        e_tag: (!e_tag.is_empty()).then(|| e_tag.to_owned()),
        version: (!version.is_empty()).then(|| version.to_owned()),
    }
}

fn meta_wall_time(meta: &object_store::ObjectMeta) -> Option<WallTime> {
    u64::try_from(meta.last_modified.timestamp_micros())
        .ok()
        .map(WallTime)
}

fn map_error(path: &ObjectPath, err: OsError) -> StoreError {
    match err {
        OsError::AlreadyExists { .. } => StoreError::AlreadyExists(path.clone()),
        OsError::Precondition { .. } => StoreError::Precondition(path.clone()),
        OsError::NotFound { .. } => StoreError::NotFound(path.clone()),
        OsError::InvalidPath { source } => StoreError::Invalid(source.to_string()),
        other => StoreError::Unavailable(other.to_string()),
    }
}

impl ObjectStore for CloudObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.redundancy
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let os_path = to_os_path(path)?;
        let opts = GetOptions {
            range: range.map(GetRange::Bounded),
            ..GetOptions::default()
        };
        let res = self
            .inner
            .get_opts(&os_path, opts)
            .await
            .map_err(|e| map_error(path, e))?;
        let token = encode_token(res.meta.e_tag.clone(), res.meta.version.clone());
        let server_time = meta_wall_time(&res.meta);
        let bytes = res.bytes().await.map_err(|e| map_error(path, e))?;
        Ok(Object {
            bytes,
            token,
            server_time,
        })
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let os_path = to_os_path(path)?;
        let meta = self
            .inner
            .head(&os_path)
            .await
            .map_err(|e| map_error(path, e))?;
        Ok(ObjectMeta {
            path: path.clone(),
            size: meta.size,
            token: encode_token(meta.e_tag.clone(), meta.version.clone()),
            server_time: meta_wall_time(&meta),
        })
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let os_path = to_os_path(path)?;
        let arrow_mode = match mode {
            PutMode::Create => ArrowPutMode::Create,
            PutMode::Update(token) => ArrowPutMode::Update(decode_token(&token)),
        };
        let opts = object_store::PutOptions::from(arrow_mode);
        let res = self
            .inner
            .put_opts(&os_path, PutPayload::from(body), opts)
            .await
            .map_err(|e| map_error(path, e))?;
        Ok(Stored {
            token: encode_token(res.e_tag, res.version),
            server_time: None,
        })
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let os_prefix = prefix.map(to_os_path).transpose()?;
        let os_offset = start_after.map(to_os_path).transpose()?;
        let stream = match os_offset.as_ref() {
            Some(offset) => self.inner.list_with_offset(os_prefix.as_ref(), offset),
            None => self.inner.list(os_prefix.as_ref()),
        };
        let items: Vec<object_store::ObjectMeta> = stream
            .try_collect()
            .await
            .map_err(|e| StoreError::Unavailable(e.to_string()))?;

        let mut out = Vec::with_capacity(items.len());
        for meta in items {
            let parsed = ObjectPath::parse(meta.location.as_ref())
                .map_err(|e| StoreError::Invalid(e.to_string()))?;
            if let Some(after) = start_after
                && &parsed <= after
            {
                continue;
            }
            out.push(ObjectMeta {
                path: parsed,
                size: meta.size,
                token: encode_token(meta.e_tag.clone(), meta.version.clone()),
                server_time: meta_wall_time(&meta),
            });
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let os_path = to_os_path(path)?;
        match self.inner.delete(&os_path).await {
            Ok(()) | Err(OsError::NotFound { .. }) => Ok(()),
            Err(err) => Err(map_error(path, err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use strata_substrate::Redundancy;
    use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};

    use super::CloudObjectStore;

    #[tokio::test]
    async fn cloud_adapter_passes_conformance_over_arrow_in_memory() {
        let inner = Arc::new(InMemory::new());
        let store = Arc::new(CloudObjectStore::from_inner(inner, Redundancy::MultiZone));
        run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
            .await
            .expect("CloudObjectStore wrapper must pass OS1-OS11");
    }
}
