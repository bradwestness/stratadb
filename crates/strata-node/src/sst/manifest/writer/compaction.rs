//! Publishes prepared replacement tables against their exact source manifest.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Env, ObjectPath};
use thiserror::Error;

use crate::coord::PartitionHead;
use crate::sst::{PreparedCompaction, compaction::CompactionPolicy};

use super::{
    ManifestError, ManifestScope, ManifestSnapshot, ManifestStore, MetadataIo, PublicationMode,
    ReservedManifest,
};
use crate::sst::{SstStore, SstStoreError};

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

/// A bounded replacement plan tied to its source store and partition.
pub struct CompactionPlan<'a, E: Env> {
    store: ManifestStore<'a, E>,
    prepared: PreparedCompaction,
}

/// A compaction tied to its store, active owner, and immutable manifest version.
pub struct ReservedCompaction<'a, E: Env> {
    env: &'a E,
    scope: ManifestScope,
    head: PartitionHead,
    reservation: ReservedManifest,
    prepared: PreparedCompaction,
    uploaded: usize,
    verified: BTreeSet<ObjectPath>,
}

impl<'a, E: Env> ManifestStore<'a, E> {
    /// Checks the active owner and prepares a compaction without reserving a version.
    ///
    /// Returns `None` if the visible base has no eligible range.
    pub async fn prepare_compaction(
        &self,
        head: &PartitionHead,
    ) -> Result<Option<CompactionPlan<'a, E>>, CompactionError> {
        self.prepare_with_policy(head, CompactionPolicy::AllowRewrites)
            .await
    }

    /// Prepares a promotion that reuses the oldest SST without writing replacements.
    pub async fn prepare_compaction_promotion(
        &self,
        head: &PartitionHead,
    ) -> Result<Option<CompactionPlan<'a, E>>, CompactionError> {
        self.prepare_with_policy(head, CompactionPolicy::PromoteOnly)
            .await
    }

    async fn prepare_with_policy(
        &self,
        head: &PartitionHead,
        policy: CompactionPolicy,
    ) -> Result<Option<CompactionPlan<'a, E>>, CompactionError> {
        let store = Self::for_compaction(self.env, self.scope.clone())?;
        store.writer(head).verify_owner().await?;
        let tables = SstStore::new(self.env, self.scope.clone());
        let Some(prepared) = tables.prepare_compaction(policy).await? else {
            return Ok(None);
        };
        Ok(Some(CompactionPlan { store, prepared }))
    }

    /// Prepares a compaction and reserves its replacement version.
    pub async fn reserve_compaction(
        &self,
        head: &PartitionHead,
    ) -> Result<Option<ReservedCompaction<'a, E>>, CompactionError> {
        match self.prepare_compaction(head).await? {
            Some(plan) => plan.reserve(head).await.map(Some),
            None => Ok(None),
        }
    }

    fn compaction_journal(&self) -> Result<&'a E::Log, CompactionError> {
        self.env
            .log_device_for_partition(self.scope.partition_id())
            .ok_or(CompactionError::MissingJournal)
    }

    fn for_compaction(env: &'a E, scope: ManifestScope) -> Result<Self, ManifestError> {
        let mut store = Self::new(env, scope)?;
        store.io_mode = MetadataIo::Background;
        Ok(store)
    }
}

impl<'a, E: Env> CompactionPlan<'a, E> {
    /// Reserves a replacement only if the exact source is still visible.
    pub async fn reserve(
        self,
        head: &PartitionHead,
    ) -> Result<ReservedCompaction<'a, E>, CompactionError> {
        let Self { store, prepared } = self;
        let log = store.compaction_journal()?;
        let mut writer = store.fence(head).await?;
        writer.log = Some(log);
        let current = writer.read_fenced().await?;
        if !prepared.matches_source(&current.value) {
            return Err(ManifestError::Conflict.into());
        }
        let reservation = writer.reserve_current(current, true).await?;
        let reserved = reservation
            .reserved()
            .with_lineage_parts(prepared.inherited_partitions(), prepared.key_range());
        let reservation = writer.resume_fold(reserved.clone());
        reservation.preflight_fold(prepared.prefix(), prepared.levels().to_vec())?;
        Ok(ReservedCompaction {
            env: store.env,
            scope: store.scope.clone(),
            head: head.clone(),
            reservation: reserved,
            prepared,
            uploaded: 0,
            verified: BTreeSet::new(),
        })
    }
}

impl<E: Env> ReservedCompaction<'_, E> {
    /// Returns the immutable version reserved for this replacement.
    #[must_use]
    pub const fn version(&self) -> NonZeroU64 {
        self.reservation.version
    }

    /// Checks whether the reserved version can still be published or confirmed.
    pub async fn reservation_superseded(&self) -> Result<bool, CompactionError> {
        let metadata = ManifestStore::for_compaction(self.env, self.scope.clone())?;
        Ok(metadata
            .writer(&self.head)
            .resume_fold(self.reservation.clone())
            .superseded_for_fold()
            .await?)
    }

    /// Uploads replacements and publishes them without advancing the folded prefix.
    ///
    /// Retry on the same handle to reuse the table names and confirm any
    /// ambiguous publication. The CAS rejects a superseded reservation.
    pub async fn publish(&mut self) -> Result<ManifestSnapshot, CompactionError> {
        let metadata = ManifestStore::for_compaction(self.env, self.scope.clone())?;
        let mut writer = metadata.writer(&self.head);
        writer.log = Some(metadata.compaction_journal()?);
        let reservation = writer.resume_fold(self.reservation.clone());
        let pending = &self.prepared.tables()[self.uploaded..];
        if !pending.is_empty() {
            reservation.verify_fold_upload().await?;
            let tables = SstStore::new(self.env, self.scope.clone());
            for table in pending {
                tables
                    .upload_with_mode(table, MetadataIo::Background)
                    .await?;
                self.uploaded += 1;
            }
        }
        Ok(reservation
            .publish_with(
                self.prepared.prefix(),
                self.prepared.levels().to_vec(),
                PublicationMode::Compaction(&mut self.verified),
            )
            .await?)
    }
}
