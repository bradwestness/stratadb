//! Builds and publishes a bounded memtable from an owner's applied journal suffix.

mod attempt;
mod batch;

use std::num::NonZeroU64;
use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogPosition};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::coord::{CoordError, PartitionHead};
use crate::repl::{MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState};
use crate::sst::{
    SstError, SstStore, SstStoreError,
    manifest::{ManifestError, ManifestScope, ManifestSnapshot, ManifestStore},
};

use super::{DocError, PartitionDocumentStore};
use attempt::FoldAttempt;
use batch::FoldBatch;

#[derive(Debug, Error)]
pub enum FoldError {
    #[error("the partition generation is zero")]
    InvalidGeneration,
    #[error("folding the committed prefix requires the local journal")]
    MissingJournal,
    #[error("the committed journal does not cover the fold starting at {0:?}")]
    MissingCommit(LogPosition),
    #[error(transparent)]
    Document(#[from] DocError),
    #[error(transparent)]
    Replica(#[from] ReplError),
    #[error(transparent)]
    Manifest(#[from] ManifestError),
    #[error(transparent)]
    Objects(#[from] SstStoreError),
    #[error(transparent)]
    Encoding(#[from] SstError),
}

impl FoldError {
    fn ends_attempt(&self) -> bool {
        matches!(
            self,
            Self::Manifest(
                ManifestError::Conflict
                    | ManifestError::TooLarge(_)
                    | ManifestError::Fenced(_)
                    | ManifestError::ReplicaPromise(_)
                    | ManifestError::Coordination(
                        CoordError::HeadNotFound(_) | CoordError::SupersededBoot { .. }
                    )
            )
        )
    }

    fn with_replica_epoch(self, epoch: Epoch) -> Self {
        match self {
            Self::Manifest(ManifestError::MissingFoldJournal) => Self::MissingJournal,
            Self::Manifest(ManifestError::ReplicaPromise(promised_epoch))
                if promised_epoch < epoch =>
            {
                ReplError::EpochNotActivated { epoch }.into()
            }
            Self::Manifest(ManifestError::ReplicaPromise(promised_epoch)) => {
                ReplError::Fenced { promised_epoch }.into()
            }
            error => error,
        }
    }
}

/// An applied endpoint and its local replica, captured from an activated owner.
///
/// Publication can run after releasing the document store lock. The replica and
/// manifest store recheck epoch authority while reading and publishing the fold.
pub struct CommittedFold {
    head: PartitionHead,
    replica: Arc<ReplicaState>,
    through: LogPosition,
    attempt: Mutex<Option<FoldAttempt>>,
}

impl PartitionDocumentStore {
    /// Captures the applied committed prefix that a fold is allowed to publish.
    #[must_use]
    pub fn capture_fold(&self) -> Option<CommittedFold> {
        let owner = self.owner();
        owner.is_ready().then(|| CommittedFold {
            head: owner.head().clone(),
            replica: Arc::clone(owner.local_replica()),
            through: self.applied_position().min(owner.commit_index()),
            attempt: Mutex::new(None),
        })
    }
}

impl CommittedFold {
    /// Folds one bounded suffix and publishes it as level-zero SSTs.
    ///
    /// An already folded endpoint returns `None`. A backlog larger than the
    /// fold budget advances by one complete prefix of committed journal entries.
    /// Retry an interrupted publication on the same capture to reuse its reservation and tables.
    pub async fn publish<E: Env>(&self, env: &E) -> Result<Option<ManifestSnapshot>, FoldError> {
        let generation =
            NonZeroU64::new(self.head.generation).ok_or(FoldError::InvalidGeneration)?;
        let scope = ManifestScope::new(generation, &self.head.partition_id)?;
        let metadata = ManifestStore::new(env, scope.clone())?;
        let tables = SstStore::new(env, scope);
        let mut pending = self.attempt.lock().await;
        if pending.is_none() {
            *pending = self
                .prepare(&metadata, &tables, env)
                .await
                .map_err(|error| error.with_replica_epoch(self.head.epoch))?;
        }
        let Some(attempt) = pending.as_mut() else {
            return Ok(None);
        };

        let writer = metadata.writer(&self.head);
        match attempt.publish(&writer, &tables).await {
            Ok(published) => {
                *pending = None;
                Ok(Some(published))
            }
            Err(error) => {
                if error.ends_attempt() {
                    *pending = None;
                }
                Err(error.with_replica_epoch(self.head.epoch))
            }
        }
    }

    async fn prepare<E: Env>(
        &self,
        metadata: &ManifestStore<'_, E>,
        tables: &SstStore<'_, E>,
        env: &E,
    ) -> Result<Option<FoldAttempt>, FoldError> {
        let writer = metadata.fence(&self.head).await?;
        let Some(reservation) = writer.reserve_fold(self.through).await? else {
            return Ok(None);
        };
        let previous = reservation.base_manifest().await?;
        let mut batch = FoldBatch::new(previous.as_ref());
        let start = batch.applied();
        self.collect(env, &mut batch).await?;
        if batch.applied() == start {
            return Err(FoldError::MissingCommit(LogPosition(start.0 + 1)));
        }
        FoldAttempt::prepare(tables, reservation.reserved(), previous, batch).map(Some)
    }

    async fn collect<E: Env>(&self, env: &E, batch: &mut FoldBatch) -> Result<(), FoldError> {
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        while batch.applied() < self.through {
            // The strict comparison with the captured endpoint prevents overflow.
            let next = LogPosition(batch.applied().0 + 1);
            let page = self
                .replica
                .read_committed_slice(
                    log,
                    &self.head.partition_id,
                    self.head.epoch,
                    next,
                    MAX_ENTRIES_PER_RPC,
                    MAX_RPC_ENTRIES_WIRE_BYTES,
                )
                .await?;
            if page.promised_epoch != self.head.epoch {
                return Err(ReplError::Fenced {
                    promised_epoch: page.promised_epoch,
                }
                .into());
            }
            if page.commit_index < self.through || page.entries.is_empty() {
                return Err(FoldError::MissingCommit(next));
            }
            for entry in &page.entries {
                if entry.position > self.through || !batch.try_apply(entry)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}
