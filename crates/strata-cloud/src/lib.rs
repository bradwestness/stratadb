//! Multi-cloud PaaS object-store adapters over Apache Arrow's `object_store`.
//!
//! This is the **only** crate in the workspace permitted to depend on
//! `object_store` or cloud SDK types. Individual cloud backends are compiled
//! selectively via Cargo features (`s3`, `s3-compatible`, `azure`, `gcs`).

use std::num::NonZeroUsize;
use std::sync::Arc;

mod builder;
mod error;
#[cfg(feature = "gcs")]
mod gcs_range;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
mod object_listing;
mod put;
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
mod put_dispatch;
mod range_body;
#[cfg(feature = "s3")]
mod s3_read;
mod token;
mod url;

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::path::Path as OsPath;
use object_store::{
    Error as OsError, GetOptions, GetRange, ObjectStore as ArrowObjectStore, ObjectStoreExt,
};
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
use strata_substrate::PutAdmission;
use strata_substrate::{
    ByteRange, ChildObjectPage, ChildObjectPageBuilder, ChildPrefixPage, Object, ObjectMeta,
    ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored, WallTime,
};

use crate::builder::{build_azure, build_gcs, build_s3};
use crate::error::{map_error, map_list_error, map_put_error};
use crate::token::{TokenRequirement, encode_token};

/// Provider-neutral TOML configuration for any cloud PaaS object store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "adapter", rename_all = "kebab-case", deny_unknown_fields)]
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
        #[serde(default)]
        allow_http: bool,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
    /// Google Cloud Storage (requires `gcs` feature).
    Gcs {
        bucket: String,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        allow_http: bool,
        #[serde(default = "default_multi_zone")]
        redundancy: Redundancy,
    },
}

const fn default_multi_zone() -> Redundancy {
    Redundancy::MultiZone
}

trait CloudListStore: PaginatedListStore + std::fmt::Debug {}

impl<T: PaginatedListStore + std::fmt::Debug> CloudListStore for T {}

/// Multi-cloud [`ObjectStore`] backed by any [`object_store::ObjectStore`].
#[derive(Clone, Debug)]
pub struct CloudObjectStore {
    /// Retry-enabled store used for safe/idempotent reads and deletes (`get`, `head`, `list`, `delete`).
    inner: Arc<dyn ArrowObjectStore>,
    paginated: Option<Arc<dyn CloudListStore>>,
    /// Zero-retry store used for conditional `put` operations so an ambiguous 5xx/408/429
    /// response after a committed write is never retried into a false `AlreadyExists` or
    /// `Precondition` error (`OS1`, `OS2`, `OS10`).
    put_inner: Arc<dyn ArrowObjectStore>,
    #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
    guarded_put: bool,
    redundancy: Redundancy,
    token_req: TokenRequirement,
    put_error: fn(&ObjectPath, bool, OsError) -> StoreError,
}

impl CloudObjectStore {
    /// Wraps an already-constructed `object_store::ObjectStore` instance.
    ///
    /// Prefer [`CloudObjectStore::from_config`] for cloud backends, which configures a
    /// dedicated zero-retry client for conditional `put` operations while retaining retries
    /// for safe reads and deletes and enabling native shallow pagination.
    /// Use [`CloudObjectStore::from_gcs_inner`] for GCS clients behind Arrow wrappers
    /// such as `PrefixStore`.
    #[must_use]
    pub fn from_inner(inner: Arc<dyn ArrowObjectStore>, redundancy: Redundancy) -> Self {
        let token_req = TokenRequirement::for_wrapped_store(inner.as_ref());
        Self::with_token_req(Arc::clone(&inner), inner, redundancy, token_req)
    }

    /// Wraps an already-constructed GCS store, including a decorated Arrow client.
    ///
    /// Conditional updates require a positive GCS generation. The supplied store
    /// determines the retry behavior, as with [`Self::from_inner`].
    #[must_use]
    pub fn from_gcs_inner(inner: Arc<dyn ArrowObjectStore>, redundancy: Redundancy) -> Self {
        Self::with_token_req(
            Arc::clone(&inner),
            inner,
            redundancy,
            TokenRequirement::Version,
        )
    }

    pub(crate) fn with_token_req(
        inner: Arc<dyn ArrowObjectStore>,
        put_inner: Arc<dyn ArrowObjectStore>,
        redundancy: Redundancy,
        token_req: TokenRequirement,
    ) -> Self {
        Self {
            inner,
            paginated: None,
            put_inner,
            #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
            guarded_put: false,
            redundancy,
            token_req,
            put_error: map_put_error,
        }
    }

    #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
    fn with_paginated_inner<S: ArrowObjectStore + CloudListStore>(
        inner: S,
        put_inner: S,
        redundancy: Redundancy,
        token_req: TokenRequirement,
    ) -> Self {
        let inner = Arc::new(inner);
        let store = Self::with_token_req(inner.clone(), Arc::new(put_inner), redundancy, token_req);
        Self {
            paginated: Some(inner),
            ..store
        }
    }

    /// Builds a [`CloudObjectStore`] from a [`CloudStoreConfig`].
    pub fn from_config(cfg: &CloudStoreConfig) -> Result<Self, StoreError> {
        cfg.validate()?;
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
                allow_http,
                redundancy,
            } => build_azure(
                account,
                container,
                endpoint.as_deref(),
                *allow_http,
                *redundancy,
            ),
            CloudStoreConfig::Gcs {
                bucket,
                endpoint,
                allow_http,
                redundancy,
            } => build_gcs(bucket, endpoint.as_deref(), *allow_http, *redundancy),
        }
    }
}

fn to_os_path(path: &ObjectPath) -> Result<OsPath, StoreError> {
    OsPath::parse(path.as_str()).map_err(|e| StoreError::Invalid(e.to_string()))
}

fn meta_wall_time(meta: &object_store::ObjectMeta) -> Option<WallTime> {
    u64::try_from(meta.last_modified.timestamp_micros())
        .ok()
        .map(WallTime)
}

impl ObjectStore for CloudObjectStore {
    fn redundancy(&self) -> Redundancy {
        self.redundancy
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let os_path = to_os_path(path)?;
        if let Some(ref r) = range
            && r.start >= r.end
        {
            let meta = self.head(path).await?;
            return Ok(Object {
                bytes: Bytes::new(),
                token: meta.token,
                server_time: meta.server_time,
            });
        }
        let opts = GetOptions {
            range: range.clone().map(GetRange::Bounded),
            ..GetOptions::default()
        };
        let res = match self.inner.get_opts(&os_path, opts).await {
            Ok(res) => res,
            Err(err) => {
                let generic = matches!(err, OsError::Generic { .. });
                let error = map_error(path, err);
                if let Some(ref r) = range
                    && generic
                    && matches!(error, StoreError::Unavailable(_))
                {
                    match self.head(path).await {
                        Ok(meta) if r.start >= meta.size => {
                            return Ok(Object {
                                bytes: Bytes::new(),
                                token: meta.token,
                                server_time: meta.server_time,
                            });
                        }
                        Err(StoreError::NotFound(p)) => return Err(StoreError::NotFound(p)),
                        Ok(_) | Err(_) => {}
                    }
                }
                return Err(error);
            }
        };
        let token = encode_token(res.meta.e_tag.clone(), res.meta.version.clone());
        let server_time = meta_wall_time(&res.meta);
        let bytes = match range {
            Some(requested) => range_body::collect(path, requested, res).await?,
            None => res.bytes().await.map_err(|e| map_error(path, e))?,
        };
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
        // Some GCS-compatible endpoints omit the generation on upload. The
        // receipt can acknowledge the write even if it cannot authorize an update.
        let receipt_requirement =
            (self.token_req != TokenRequirement::Version).then_some(self.token_req);
        self.write(path, body, mode, receipt_requirement, |_| {})
            .await
    }

    #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        self.write_admitted(path, body, mode, admission).await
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
        let items: Vec<object_store::ObjectMeta> =
            stream.try_collect().await.map_err(map_list_error)?;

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

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        #[cfg(any(feature = "s3", feature = "azure", feature = "gcs"))]
        if let Some(store) = &self.paginated {
            return object_listing::list_page(store.as_ref(), prefix, continuation, limit).await;
        }

        let mut page = ChildObjectPageBuilder::new(prefix, continuation, limit)?;
        let cloud_prefix = to_os_path(prefix)?;
        let mut listing = self.inner.list(Some(&cloud_prefix));
        while let Some(object) = listing.try_next().await.map_err(map_list_error)? {
            if let Ok(path) = ObjectPath::parse(object.location.as_ref()) {
                page.push(path);
            }
        }
        Ok(page.finish())
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        let prefix = to_os_path(prefix)?;
        let listing = self
            .inner
            .list_with_delimiter(Some(&prefix))
            .await
            .map_err(map_list_error)?;
        listing
            .common_prefixes
            .into_iter()
            .map(|path| {
                ObjectPath::parse(path.as_ref()).map_err(|e| StoreError::Invalid(e.to_string()))
            })
            .collect()
    }

    async fn list_child_prefixes_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
    ) -> Result<ChildPrefixPage, StoreError> {
        let Some(store) = &self.paginated else {
            return match continuation {
                None => Ok(ChildPrefixPage {
                    prefixes: self.list_child_prefixes(prefix).await?,
                    continuation: None,
                }),
                Some(_) => Err(StoreError::Invalid(
                    "unexpected child prefix continuation".into(),
                )),
            };
        };
        let prefix = format!("{prefix}/");
        let options = PaginatedListOptions {
            delimiter: Some("/".into()),
            page_token: continuation.map(str::to_owned),
            ..PaginatedListOptions::default()
        };
        let page = store
            .list_paginated(Some(&prefix), options)
            .await
            .map_err(map_list_error)?;
        Ok(ChildPrefixPage {
            prefixes: page
                .result
                .common_prefixes
                .into_iter()
                .filter_map(|path| ObjectPath::parse(path.as_ref()).ok())
                .collect(),
            continuation: page.page_token,
        })
    }
}

#[cfg(all(test, feature = "gcs"))]
mod gcs_emulator_tests;
#[cfg(all(test, feature = "gcs"))]
mod gcs_wire_server;
#[cfg(test)]
mod retry_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::memory::InMemory;
    use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
    use strata_substrate::{ObjectPath, ObjectStore, PutMode, Redundancy};

    use super::CloudObjectStore;

    #[tokio::test]
    async fn cloud_adapter_passes_conformance_over_arrow_in_memory() {
        let inner = Arc::new(InMemory::new());
        let store = Arc::new(CloudObjectStore::from_inner(inner, Redundancy::MultiZone));
        run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
            .await
            .expect("CloudObjectStore wrapper must pass OS1-OS11");
    }

    #[tokio::test]
    async fn cloud_adapter_lists_only_immediate_child_prefixes() {
        let inner = Arc::new(InMemory::new());
        let store = CloudObjectStore::from_inner(inner, Redundancy::MultiZone);
        let prefix = ObjectPath::parse("partitions").unwrap();
        for key in [
            "p1/head",
            "p1/degraded/segment",
            "p2/degraded/segment",
            "root-object",
        ] {
            let path = prefix.child(key).unwrap();
            store
                .put(&path, Bytes::new(), PutMode::Create)
                .await
                .unwrap();
        }
        assert_eq!(
            store.list_child_prefixes(&prefix).await.unwrap(),
            [prefix.child("p1").unwrap(), prefix.child("p2").unwrap()]
        );
    }
}
