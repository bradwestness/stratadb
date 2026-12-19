//! Publishes prepared replacement tables against their exact source manifest.

use std::num::NonZeroU64;

use strata_substrate::Env;
use thiserror::Error;

use crate::coord::PartitionHead;
use crate::sst::PreparedCompaction;

use super::{
    ManifestError, ManifestPrefix, ManifestScope, ManifestSnapshot, ManifestStore,
    ReservedManifest, SstStore, SstStoreError,
};

#[derive(Debug, Error)]
pub enum CompactionError {
    #[error("compaction requires a local journal bound to the manifest partition")]
    MissingJournal,
    #[error(transparent)]
    Manifest(ManifestError),
    #[error(transparent)]
    Tables(#[from] SstStoreError),
}

impl From<ManifestError> for CompactionError {
    fn from(error: ManifestError) -> Self {
        match error {
            ManifestError::MissingFoldJournal => Self::MissingJournal,
            error => Self::Manifest(error),
        }
    }
}

/// A compaction tied to its store, active owner, and immutable manifest version.
pub struct ReservedCompaction<'a, E: Env> {
    env: &'a E,
    scope: ManifestScope,
    head: PartitionHead,
    prefix: ManifestPrefix,
    reservation: ReservedManifest,
    prepared: PreparedCompaction,
    uploaded: usize,
}

impl<'a, E: Env> ManifestStore<'a, E> {
    /// Prepares a compaction of the visible base and reserves a replacement version.
    ///
    /// A newer visible base invalidates the plan. An idle or oversized range
    /// returns `None` before reserving a version or uploading tables.
    pub async fn reserve_compaction(
        &self,
        head: &PartitionHead,
    ) -> Result<Option<ReservedCompaction<'a, E>>, CompactionError> {
        let tables = SstStore::new(self.env, self.scope.clone());
        let Some(prepared) = tables.prepare_level_zero_compaction().await? else {
            return Ok(None);
        };
        let log = self.compaction_journal()?;
        let mut writer = self.fence(head).await?;
        writer.log = Some(log);
        let current = writer.read_fenced().await?;
        if !prepared.matches_source(&current.value) {
            return Err(ManifestError::Conflict.into());
        }
        let reservation = writer.reserve_current(current, true).await?;
        let prefix = reservation
            .base_manifest()
            .await?
            .ok_or(ManifestError::Conflict)?
            .prefix();
        reservation.preflight_fold(prefix, prepared.levels().to_vec())?;
        Ok(Some(ReservedCompaction {
            env: self.env,
            scope: self.scope.clone(),
            head: head.clone(),
            prefix,
            reservation: reservation.reserved(),
            prepared,
            uploaded: 0,
        }))
    }

    fn compaction_journal(&self) -> Result<&'a E::Log, CompactionError> {
        self.env
            .log_device_for_partition(self.scope.partition_id())
            .ok_or(CompactionError::MissingJournal)
    }
}

impl<E: Env> ReservedCompaction<'_, E> {
    /// Returns the immutable version reserved for this replacement.
    #[must_use]
    pub const fn version(&self) -> NonZeroU64 {
        self.reservation.version
    }

    /// Uploads replacements and publishes them without advancing the folded prefix.
    ///
    /// Retry on the same handle to reuse the table names and confirm any
    /// ambiguous publication. The CAS rejects a superseded reservation.
    pub async fn publish(&mut self) -> Result<ManifestSnapshot, CompactionError> {
        let metadata = ManifestStore::new(self.env, self.scope.clone())?;
        let mut writer = metadata.writer(&self.head);
        writer.log = Some(metadata.compaction_journal()?);
        let reservation = writer.resume_fold(self.reservation.clone());
        let pending = &self.prepared.tables()[self.uploaded..];
        if !pending.is_empty() {
            reservation.verify_fold_upload().await?;
            let tables = SstStore::new(self.env, self.scope.clone());
            for table in pending {
                tables.upload(table).await?;
                self.uploaded += 1;
            }
        }
        Ok(reservation
            .publish_fold(self.prefix, self.prepared.levels().to_vec())
            .await?)
    }
}
