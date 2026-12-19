//! Binds a reserved compaction to the live replica that can adopt its result.

use std::sync::Arc;

use strata_substrate::SharedPrimaryStore;

use crate::coord::PartitionHead;
use crate::repl::ReplicaState;
use crate::sst::manifest::{CompactionPlan, ManifestScope, ManifestStore, ReservedCompaction};

use super::{CommittedFold, FoldError, PublishedFold};

/// A prepared compaction and the owner allowed to reserve its replacement.
pub struct PreparedDocumentCompaction<'a, E: SharedPrimaryStore> {
    env: &'a E,
    scope: ManifestScope,
    head: PartitionHead,
    replica: Arc<ReplicaState>,
    plan: CompactionPlan<'a, E>,
}

/// A reserved SST compaction and the owner that can adopt its exact receipt.
pub struct DocumentCompaction<'a, E: SharedPrimaryStore> {
    env: &'a E,
    scope: ManifestScope,
    head: PartitionHead,
    replica: Arc<ReplicaState>,
    reserved: ReservedCompaction<'a, E>,
}

impl CommittedFold {
    /// Prepares a compaction for the same owner and replica as the fold capture.
    pub async fn prepare_compaction<'a, E: SharedPrimaryStore>(
        &self,
        env: &'a E,
    ) -> Result<Option<PreparedDocumentCompaction<'a, E>>, FoldError> {
        let scope = self.scope()?;
        let metadata = ManifestStore::new(env, scope.clone())?;
        Ok(metadata
            .prepare_compaction(&self.head)
            .await?
            .map(|plan| self.bind_compaction(env, scope, plan)))
    }

    /// Prepares a background promotion without rewriting overlapping SSTs.
    pub async fn prepare_compaction_promotion<'a, E: SharedPrimaryStore>(
        &self,
        env: &'a E,
    ) -> Result<Option<PreparedDocumentCompaction<'a, E>>, FoldError> {
        let scope = self.scope()?;
        let metadata = ManifestStore::new(env, scope.clone())?;
        Ok(metadata
            .prepare_compaction_promotion(&self.head)
            .await?
            .map(|plan| self.bind_compaction(env, scope, plan)))
    }

    fn bind_compaction<'a, E: SharedPrimaryStore>(
        &self,
        env: &'a E,
        scope: ManifestScope,
        plan: CompactionPlan<'a, E>,
    ) -> PreparedDocumentCompaction<'a, E> {
        PreparedDocumentCompaction {
            env,
            scope,
            head: self.head.clone(),
            replica: Arc::clone(&self.replica),
            plan,
        }
    }
}

impl<'a, E: SharedPrimaryStore> PreparedDocumentCompaction<'a, E> {
    /// Reserves a replacement against the exact source manifest.
    pub async fn reserve(self) -> Result<DocumentCompaction<'a, E>, FoldError> {
        let reserved = self.plan.reserve(&self.head).await?;
        Ok(DocumentCompaction {
            env: self.env,
            scope: self.scope,
            head: self.head,
            replica: self.replica,
            reserved,
        })
    }
}

impl<E: SharedPrimaryStore> DocumentCompaction<'_, E> {
    /// Publishes and pins the exact replacement manifest for live adoption.
    pub async fn publish(&mut self) -> Result<PublishedFold<E::PrimaryStore>, FoldError> {
        let published = self.reserved.publish().await?;
        PublishedFold::pin(
            self.env,
            self.scope.clone(),
            &self.head,
            &self.replica,
            published,
        )
    }

    /// Checks whether a newer reservation or publication supersedes this attempt.
    pub async fn reservation_superseded(&self) -> Result<bool, FoldError> {
        Ok(self.reserved.reservation_superseded().await?)
    }
}
