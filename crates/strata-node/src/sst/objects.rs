//! Immutable table upload and verified object reads through the substrate.

use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use sha2::{Digest, Sha256};
use strata_substrate::{Env, Epoch, LogPosition, ObjectPath, ObjectStore, PutMode, StoreError};
use thiserror::Error;

use crate::object_io::MetadataIo;

use super::{
    SstError, SstReader, file_id,
    manifest::{ManifestError, ManifestScope, ManifestSnapshot, SstRef, io},
};

#[derive(Debug, Error)]
pub enum SstStoreError {
    #[error(transparent)]
    Metadata(#[from] ManifestError),
    #[error(transparent)]
    Table(#[from] SstError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("wall time is outside the SST file ID timestamp range")]
    TimeOverflow,
    #[error("different table bytes already exist at {0}")]
    ImmutableConflict(ObjectPath),
    #[error("SST creation could not be confirmed at {0}")]
    Ambiguous(ObjectPath),
    #[error("SST length, key bounds, or record count does not match reference at {0}")]
    ReferenceMismatch(ObjectPath),
    #[error("SST content checksum does not match reference at {0}")]
    ContentMismatch(ObjectPath),
    #[error("SST record exceeds the manifest's applied prefix at {0}")]
    BeyondAppliedPrefix(ObjectPath),
    #[error("cached SST snapshots require a Tokio runtime")]
    CacheRuntimeRequired,
    #[error("cached SST point lookups require the Tokio runtime that loaded the snapshot")]
    CacheRuntimeMismatch,
    #[error("SST reader fill is busy; retry the lookup")]
    ReaderFillBusy,
    #[error("SST reader fill failed: {0}")]
    SharedFill(#[source] Arc<Self>),
}

impl SstStoreError {
    pub(super) fn from_shared_fill(error: Arc<Self>) -> Self {
        // Keep storage and reference errors directly matchable. Other
        // failures can contain non-cloneable codec or metadata sources.
        match error.as_ref() {
            Self::Store(source) => Self::Store(source.clone()),
            Self::ReferenceMismatch(path) => Self::ReferenceMismatch(path.clone()),
            Self::ContentMismatch(path) => Self::ContentMismatch(path.clone()),
            _ => Self::SharedFill(error),
        }
    }
}

/// Validated table bytes with a fixed object name for retries.
pub struct PreparedTable {
    reference: SstRef,
    bytes: Bytes,
}

impl PreparedTable {
    /// Stable object path used on every upload attempt.
    #[must_use]
    pub const fn path(&self) -> &ObjectPath {
        &self.reference.path
    }

    pub(crate) const fn reference(&self) -> &SstRef {
        &self.reference
    }
}

/// Reads and writes tables in one partition's canonical base-store namespace.
pub struct SstStore<'a, E: Env> {
    env: &'a E,
    scope: ManifestScope,
}

impl<'a, E: Env> SstStore<'a, E> {
    #[must_use]
    pub fn new(env: &'a E, scope: ManifestScope) -> Self {
        Self { env, scope }
    }

    /// Validates a complete table and allocates its immutable name without writing.
    pub fn prepare(&self, bytes: Bytes) -> Result<PreparedTable, SstStoreError> {
        let reader = SstReader::open(bytes.clone())?;
        let bounds = reader.key_bounds().ok_or(SstError::Format("empty table"))?;
        let Some(key_count) = NonZeroU64::new(reader.record_count() as u64) else {
            return Err(SstError::Format("empty table").into());
        };
        let file_id = file_id::allocate(self.env)?;
        let source_partition_id = self.scope.partition_id().to_owned();
        let reference = SstRef {
            path: self.scope.table_path(&source_partition_id, &file_id)?,
            file_id,
            size_bytes: bytes.len() as u64,
            content_sha256: Some(content_digest(&bytes)),
            min_key: Bytes::copy_from_slice(bounds.start()),
            max_key: Bytes::copy_from_slice(bounds.end()),
            key_count,
            min_expires_at_us: reader.min_expires_at_us(),
            source_partition_id,
        };
        Ok(PreparedTable { reference, bytes })
    }

    /// Creates a durable table or confirms an idempotent retry with exact byte readback.
    pub async fn upload(&self, table: &PreparedTable) -> Result<SstRef, SstStoreError> {
        self.upload_with_mode(table, MetadataIo::Direct).await
    }

    pub(super) async fn upload_with_mode(
        &self,
        table: &PreparedTable,
        mode: MetadataIo,
    ) -> Result<SstRef, SstStoreError> {
        let reference = &table.reference;
        reference.validate_local(&self.scope)?;
        let store = self.env.primary_store();
        match mode
            .put(store, &reference.path, table.bytes.clone(), PutMode::Create)
            .await
        {
            Ok(_) => {}
            Err(
                StoreError::AlreadyExists(_)
                | StoreError::Precondition(_)
                | StoreError::Indeterminate(_),
            ) => verify_create(store, table).await?,
            Err(err) => return Err(err.into()),
        }
        Ok(reference.clone())
    }

    /// Opens a bounded object read and verifies it against the manifest's reference.
    pub async fn open(&self, reference: &SstRef) -> Result<SstReader, SstStoreError> {
        reference.validate_local(&self.scope)?;
        self.reader().open(reference).await
    }

    pub(super) async fn load_manifest_snapshot(
        &self,
    ) -> Result<Option<ManifestSnapshot>, ManifestError> {
        io::load_snapshot(
            self.env.primary_store(),
            &self.scope,
            &self.scope.current_path()?,
            MetadataIo::Background,
        )
        .await
    }

    pub(super) fn reader(&self) -> TableReader<'_, E::PrimaryStore> {
        TableReader::new(self.env.primary_store(), &self.scope)
    }

    pub(super) fn readback_reader(&self) -> TableReader<'_, E::PrimaryStore> {
        TableReader::pinned(self.env.primary_store(), &self.scope)
    }
}

impl<S: ObjectStore> TableReader<'_, S> {
    /// Verifies a durable table against a proposed prefix and returns its content digest.
    pub(super) async fn verify_prefix(
        &self,
        reference: &SstRef,
        position: LogPosition,
        epoch: Epoch,
        prior_digest: Option<&str>,
    ) -> Result<String, SstStoreError> {
        let bytes = self.read_table(reference).await?;
        let digest = content_digest(&bytes);
        check_digest(reference, reference.content_sha256.as_deref(), &digest)?;
        check_digest(reference, prior_digest, &digest)?;
        let reader = checked_reader(reference, bytes)?;
        let is_local = reference.source_partition_id == self.scope.partition_id();
        if is_local && !reader.fits_prefix(position, epoch) {
            return Err(SstStoreError::BeyondAppliedPrefix(reference.path.clone()));
        }
        if !is_local && !reader.fits_prefix(LogPosition(u64::MAX), Epoch(epoch.0.saturating_sub(1)))
        {
            return Err(SstStoreError::BeyondAppliedPrefix(reference.path.clone()));
        }
        Ok(digest)
    }
}

/// Verified immutable reads need only the object store and its namespace.
pub(super) struct TableReader<'a, S> {
    store: &'a S,
    scope: &'a ManifestScope,
    readback: bool,
}

impl<'a, S: ObjectStore> TableReader<'a, S> {
    pub(super) const fn new(store: &'a S, scope: &'a ManifestScope) -> Self {
        Self {
            store,
            scope,
            readback: false,
        }
    }

    // Use the adapter's shutdown-safe read path for pinned payloads.
    pub(super) const fn pinned(store: &'a S, scope: &'a ManifestScope) -> Self {
        Self {
            store,
            scope,
            readback: true,
        }
    }

    pub(super) async fn open(&self, reference: &SstRef) -> Result<SstReader, SstStoreError> {
        checked_reader(reference, self.read_verified(reference).await?)
    }

    pub(super) async fn open_retained(
        &self,
        reference: &SstRef,
    ) -> Result<SstReader, SstStoreError> {
        let bytes = self.read_verified(reference).await?;
        // The returned object range may share a larger allocation with the adapter.
        checked_reader(reference, Bytes::copy_from_slice(&bytes))
    }

    async fn read_verified(&self, reference: &SstRef) -> Result<Bytes, SstStoreError> {
        let bytes = self.read_table(reference).await?;
        if let Some(digest) = &reference.content_sha256 {
            check_digest(reference, Some(digest), &content_digest(&bytes))?;
        }
        Ok(bytes)
    }

    async fn read_table(&self, reference: &SstRef) -> Result<Bytes, SstStoreError> {
        reference.validate_structure(self.scope)?;
        let range = Some(0..reference.size_bytes + 1);
        let object = if self.readback {
            self.store.get_for_readback(&reference.path, range).await?
        } else {
            self.store.get(&reference.path, range).await?
        };
        if object.bytes.len() as u64 != reference.size_bytes {
            return Err(SstStoreError::ReferenceMismatch(reference.path.clone()));
        }
        Ok(object.bytes)
    }
}

fn checked_reader(reference: &SstRef, bytes: Bytes) -> Result<SstReader, SstStoreError> {
    let reader = SstReader::open(bytes)?;
    let bounds = reader.key_bounds();
    if reader.record_count() as u64 != reference.key_count.get()
        || bounds != Some(reference.min_key.as_ref()..=reference.max_key.as_ref())
        || reader.min_expires_at_us() != reference.min_expires_at_us
    {
        return Err(SstStoreError::ReferenceMismatch(reference.path.clone()));
    }
    Ok(reader)
}

fn check_digest(
    reference: &SstRef,
    expected: Option<&str>,
    actual: &str,
) -> Result<(), SstStoreError> {
    if expected.is_some_and(|expected| expected != actual) {
        return Err(SstStoreError::ContentMismatch(reference.path.clone()));
    }
    Ok(())
}

async fn verify_create(
    store: &impl ObjectStore,
    table: &PreparedTable,
) -> Result<(), SstStoreError> {
    let path = &table.reference.path;
    let range = Some(0..table.reference.size_bytes + 1);
    match store.get_for_readback(path, range).await {
        Ok(object) if object.bytes == table.bytes => Ok(()),
        Ok(_) => Err(SstStoreError::ImmutableConflict(path.clone())),
        Err(
            StoreError::NotFound(_)
            | StoreError::Unreadable { .. }
            | StoreError::Unavailable(_)
            | StoreError::Indeterminate(_),
        ) => Err(SstStoreError::Ambiguous(path.clone())),
        Err(error) => Err(error.into()),
    }
}

fn content_digest(bytes: &[u8]) -> String {
    format!("{:x}", Bytes::copy_from_slice(&Sha256::digest(bytes)))
}
