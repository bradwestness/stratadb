//! Low-level Iceberg object-store layout, immutable uploads, and `version-hint.text` healing.

use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use crate::error::LakehouseError;
use crate::iceberg::metadata::TableMetadata;

/// Encapsulates object-store path resolution, immutable UUID uploads with `Indeterminate`
/// recovery, metadata reads, and best-effort `version-hint.text` maintenance.
pub(crate) struct IcebergStoreOps<O: ObjectStore> {
    store: Arc<O>,
    table_prefix: String,
    table_location: String,
}

impl<O: ObjectStore> IcebergStoreOps<O> {
    pub(crate) fn new(
        store: Arc<O>,
        table_prefix: &str,
        table_location: &str,
    ) -> Result<Self, LakehouseError> {
        let prefix = table_prefix.trim_matches('/').to_owned();
        if prefix.is_empty() {
            return Err(LakehouseError::InvalidConfig(
                "table_prefix must be non-empty".into(),
            ));
        }
        let location = table_location.trim_end_matches('/').to_owned();
        if location.is_empty() {
            return Err(LakehouseError::InvalidConfig(
                "table_location must be non-empty".into(),
            ));
        }
        Ok(Self {
            store,
            table_prefix: prefix,
            table_location: location,
        })
    }

    pub(crate) fn store(&self) -> &O {
        &self.store
    }

    pub(crate) fn table_prefix(&self) -> &str {
        &self.table_prefix
    }

    pub(crate) fn table_location(&self) -> &str {
        &self.table_location
    }

    pub(crate) fn obj_path(&self, rel: &str) -> Result<ObjectPath, LakehouseError> {
        let full = format!("{}/{}", self.table_prefix, rel.trim_start_matches('/'));
        ObjectPath::parse(full).map_err(|e| LakehouseError::InvalidConfig(e.to_string()))
    }

    pub(crate) fn full_uri(&self, rel: &str) -> String {
        format!("{}/{}", self.table_location, rel.trim_start_matches('/'))
    }

    pub(crate) fn relative_from_uri(&self, uri: &str) -> Result<String, LakehouseError> {
        let prefix = format!("{}/", self.table_location);
        uri.strip_prefix(&prefix)
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                LakehouseError::InvalidConfig(format!(
                    "Iceberg path {uri:?} does not reside under table location {:?}",
                    self.table_location
                ))
            })
    }

    /// Writes an immutable UUID-named object using `PutMode::Create`, disambiguating
    /// `StoreError::Indeterminate` via `head()`.
    pub(crate) async fn put_immutable_create(
        &self,
        rel: &str,
        body: Bytes,
    ) -> Result<(), LakehouseError> {
        let path = self.obj_path(rel)?;
        match self.store.put(&path, body, PutMode::Create).await {
            Ok(_) => Ok(()),
            Err(StoreError::Indeterminate(msg)) => match self.store.head(&path).await {
                Ok(_) => Ok(()),
                Err(StoreError::NotFound(_)) => {
                    Err(LakehouseError::Store(StoreError::Indeterminate(msg)))
                }
                Err(err) => Err(err.into()),
            },
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) async fn read_version_hint(
        &self,
    ) -> Result<(u64, Option<VersionToken>), LakehouseError> {
        let hint_path = self.obj_path("metadata/version-hint.text")?;
        let hint_obj = match self.store.get(&hint_path, None).await {
            Ok(obj) => obj,
            Err(StoreError::NotFound(_)) => return Ok((0, None)),
            Err(err) => return Err(err.into()),
        };
        if hint_obj.bytes.len() > MAX_VERSION_HINT_BYTES {
            return Err(LakehouseError::InvalidConfig(format!(
                "version-hint.text exceeds {MAX_VERSION_HINT_BYTES} bytes"
            )));
        }
        let version_str = std::str::from_utf8(&hint_obj.bytes)
            .map_err(|e| {
                LakehouseError::InvalidConfig(format!("invalid UTF-8 in version-hint.text: {e}"))
            })?
            .trim();
        let version = version_str.parse::<u64>().map_err(|e| {
            LakehouseError::InvalidConfig(format!("invalid version-hint.text {version_str:?}: {e}"))
        })?;
        Ok((version, Some(hint_obj.token)))
    }

    pub(crate) async fn read_metadata_version(
        &self,
        version: u64,
    ) -> Result<TableMetadata, LakehouseError> {
        let meta_path = self.obj_path(&format!("metadata/v{version}.metadata.json"))?;
        let meta_obj = self.store.get(&meta_path, None).await?;
        parse_bounded_table_metadata(&meta_obj.bytes)
    }

    pub(crate) async fn try_read_metadata_version(
        &self,
        version: u64,
    ) -> Result<Option<TableMetadata>, LakehouseError> {
        let meta_path = self.obj_path(&format!("metadata/v{version}.metadata.json"))?;
        match self.store.get(&meta_path, None).await {
            Ok(obj) => Ok(Some(parse_bounded_table_metadata(&obj.bytes)?)),
            Err(StoreError::NotFound(_)) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) async fn metadata_version_exists(
        &self,
        version: u64,
    ) -> Result<bool, LakehouseError> {
        let meta_path = self.obj_path(&format!("metadata/v{version}.metadata.json"))?;
        match self.store.head(&meta_path).await {
            Ok(_) => Ok(true),
            Err(StoreError::NotFound(_)) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// Discovers the highest committed `metadata/v{N}.metadata.json` using lightweight `HEAD`
    /// probes (exponential + binary search in `O(log gap)` calls) with a `list` fallback when the
    /// hinted version is missing or metadata history has non-contiguous gaps.
    ///
    /// Returns `Some((version, metadata, should_heal_hint))` or `None` for an empty table.
    pub(crate) async fn discover_latest_metadata(
        &self,
        hint_version: u64,
    ) -> Result<Option<(u64, TableMetadata, bool)>, LakehouseError> {
        let next = hint_version.saturating_add(1);
        if next > hint_version && self.metadata_version_exists(next).await? {
            let max_ver = self.probe_latest_contiguous_version(next).await?;
            if let Some(meta) = self.try_read_metadata_version(max_ver).await? {
                return Ok(Some((max_ver, meta, true)));
            }
        } else if hint_version > 0
            && let Some(meta) = self.try_read_metadata_version(hint_version).await?
        {
            return Ok(Some((hint_version, meta, false)));
        }

        let Some(listed_ver) = self.discover_latest_version_via_list().await? else {
            return Ok(None);
        };
        let meta = self.read_metadata_version(listed_ver).await?;
        Ok(Some((listed_ver, meta, listed_ver != hint_version)))
    }

    async fn probe_latest_contiguous_version(
        &self,
        start_version: u64,
    ) -> Result<u64, LakehouseError> {
        let mut lo = start_version;
        let mut step = 1_u64;
        let mut hi = loop {
            let candidate = lo.saturating_add(step);
            if candidate == lo {
                return Ok(lo);
            }
            if self.metadata_version_exists(candidate).await? {
                lo = candidate;
                step = step.saturating_mul(2);
            } else {
                break candidate;
            }
        };

        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if self.metadata_version_exists(mid).await? {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    async fn discover_latest_version_via_list(&self) -> Result<Option<u64>, LakehouseError> {
        let meta_prefix = self.obj_path("metadata")?;
        let page_size = NonZeroUsize::MIN.saturating_add(999);
        let mut listing = self
            .store
            .child_object_listing(&meta_prefix, page_size, false);
        let mut max_ver: Option<u64> = None;
        loop {
            let page = listing.next_page().await?;
            for path in &page.paths {
                if let Some(ver) = parse_metadata_version_path(&meta_prefix, path) {
                    max_ver = Some(max_ver.map_or(ver, |cur| cur.max(ver)));
                }
            }
            if page.continuation.is_none() {
                break;
            }
        }
        Ok(max_ver)
    }

    pub(crate) async fn heal_version_hint(
        &self,
        version: u64,
        prev_etag: Option<VersionToken>,
    ) -> Option<VersionToken> {
        let Ok(hint_path) = self.obj_path("metadata/version-hint.text") else {
            return prev_etag;
        };
        let body = Bytes::from(version.to_string());
        let mode = prev_etag.clone().map_or(PutMode::Create, PutMode::Update);
        match self.store.put(&hint_path, body, mode).await {
            Ok(stored) => Some(stored.token),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                self.store.get(&hint_path, None).await.ok().map(|o| o.token)
            }
            Err(err) => {
                tracing::warn!(
                    table_prefix = %self.table_prefix,
                    version,
                    error = %err,
                    "best-effort version-hint.text heal failed; metadata file is already durable"
                );
                prev_etag
            }
        }
    }

    pub(crate) async fn advance_version_hint(
        &self,
        next_version: u64,
        prev_etag: Option<VersionToken>,
    ) {
        let Ok(hint_path) = self.obj_path("metadata/version-hint.text") else {
            return;
        };
        let body = Bytes::from(next_version.to_string());
        let mode = prev_etag.map_or(PutMode::Create, PutMode::Update);
        match self.store.put(&hint_path, body.clone(), mode).await {
            Ok(_) => {}
            Err(
                StoreError::AlreadyExists(_)
                | StoreError::Precondition(_)
                | StoreError::Indeterminate(_),
            ) => {
                if let Ok((cur_ver, cur_etag)) = self.read_version_hint().await
                    && cur_ver < next_version
                {
                    let retry_mode = cur_etag.map_or(PutMode::Create, PutMode::Update);
                    if let Err(err) = self.store.put(&hint_path, body, retry_mode).await {
                        tracing::warn!(
                            table_prefix = %self.table_prefix,
                            next_version,
                            error = %err,
                            "version-hint.text retry failed after metadata commit; will self-heal"
                        );
                    }
                }
            }
            Err(err) => {
                tracing::warn!(
                    table_prefix = %self.table_prefix,
                    next_version,
                    error = %err,
                    "version-hint.text update failed after metadata commit; will self-heal"
                );
            }
        }
    }
}

const MAX_VERSION_HINT_BYTES: usize = 1024;
const MAX_TABLE_METADATA_JSON_BYTES: usize = 16 * 1024 * 1024;

fn parse_bounded_table_metadata(bytes: &[u8]) -> Result<TableMetadata, LakehouseError> {
    if bytes.len() > MAX_TABLE_METADATA_JSON_BYTES {
        return Err(LakehouseError::InvalidConfig(format!(
            "Iceberg TableMetadata JSON exceeds {MAX_TABLE_METADATA_JSON_BYTES} bytes"
        )));
    }
    Ok(serde_json::from_slice(bytes)?)
}

fn parse_metadata_version_path(meta_prefix: &ObjectPath, path: &ObjectPath) -> Option<u64> {
    let prefix = format!("{meta_prefix}/");
    let file_name = path.as_str().strip_prefix(&prefix)?;
    let digits = file_name
        .strip_prefix('v')?
        .strip_suffix(".metadata.json")?;
    let ver = digits.parse::<u64>().ok()?;
    (ver > 0 && ver.to_string() == digits).then_some(ver)
}
