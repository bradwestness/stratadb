//! Builds and publishes a bounded memtable from an owner's applied journal suffix.

mod adoption;
mod attempt;
mod batch;
mod compaction;

use std::num::NonZeroU64;
use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogEntry, LogPosition};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::coord::{CoordError, PartitionHead};
use crate::repl::{MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState};
use crate::sst::{
    SstError, SstStore, SstStoreError,
    manifest::{CompactionError, ManifestError, ManifestScope, ManifestSnapshot, ManifestStore},
};

use super::{DocError, PartitionDocumentStore};
pub use adoption::{FoldAdoption, PublishedFold};
use attempt::FoldAttempt;
use batch::FoldBatch;
pub use compaction::{DocumentCompaction, PreparedDocumentCompaction};

#[derive(Debug, Error)]
pub enum FoldError {
    #[error("the partition generation is zero")]
    InvalidGeneration,
    #[error("folding the committed prefix requires the local journal")]
    MissingJournal,
    #[error("the committed journal does not cover the fold starting at {0:?}")]
    MissingCommit(LogPosition),
    #[error("fold against manifest {base_version} would exceed the {limit}-byte manifest limit")]
    ManifestPreflightTooLarge { base_version: u64, limit: usize },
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
    #[error(transparent)]
    Compaction(#[from] CompactionError),
}

impl FoldError {
    fn ends_attempt(&self) -> bool {
        matches!(
            self,
            Self::ManifestPreflightTooLarge { .. }
                | Self::Manifest(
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

/// Progress of one bounded read of an applied journal prefix.
#[derive(Clone, Copy)]
pub struct FoldMeasurement {
    pub through: LogPosition,
    pub journal_bytes: usize,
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
    /// Returns the scope of this captured applied prefix.
    pub fn scope(&self) -> Result<ManifestScope, FoldError> {
        let generation =
            NonZeroU64::new(self.head.generation).ok_or(FoldError::InvalidGeneration)?;
        Ok(ManifestScope::new(generation, &self.head.partition_id)?)
    }

    /// Returns the highest position available to this capture.
    #[must_use]
    pub const fn through(&self) -> LogPosition {
        self.through
    }

    /// Checks whether an ambiguous fold can still publish or confirm its version.
    /// A newer visible version supersedes the fold for scheduling purposes,
    /// even when the outcome of the earlier publication remains unknown.
    pub async fn reservation_superseded<E: Env>(&self, env: &E) -> Result<bool, FoldError> {
        let pending = self.attempt.lock().await;
        let Some(attempt) = pending.as_ref() else {
            return Ok(false);
        };
        let metadata = ManifestStore::new(env, self.scope()?)?;
        Ok(attempt.superseded(&metadata.writer(&self.head)).await?)
    }

    /// Measures one committed page without creating objects or reserving a manifest.
    pub async fn measure_next<E: Env>(
        &self,
        env: &E,
        after: LogPosition,
    ) -> Result<FoldMeasurement, FoldError> {
        let mut measured = FoldMeasurement {
            through: after,
            journal_bytes: 0,
        };
        if after < self.through {
            for entry in self.read_next(env, after).await? {
                measured.through = entry.position;
                measured.journal_bytes += entry.payload.len();
            }
        }
        Ok(measured)
    }

    /// Folds one bounded suffix and publishes it as level-zero SSTs.
    ///
    /// An already folded endpoint returns `None`. A backlog larger than the
    /// fold budget advances by one complete prefix of committed journal entries.
    /// Retry an interrupted publication on the same capture to reuse its reservation and tables.
    pub async fn publish<E: Env>(&self, env: &E) -> Result<Option<ManifestSnapshot>, FoldError> {
        let scope = self.scope()?;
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
        match attempt.publish(self, env, &writer, &tables).await {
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
        let mut batch = FoldBatch::new(previous.as_ref().filter(|base| base.is_content_bound()));
        self.collect_batch(env, &mut batch).await?;
        FoldAttempt::prepare(tables, reservation.reserved(), previous, batch).map(Some)
    }

    async fn collect_batch<E: Env>(&self, env: &E, batch: &mut FoldBatch) -> Result<(), FoldError> {
        let start = batch.applied();
        self.collect(env, batch).await?;
        if batch.applied() == start {
            return Err(FoldError::MissingCommit(LogPosition(start.0 + 1)));
        }
        Ok(())
    }

    async fn collect<E: Env>(&self, env: &E, batch: &mut FoldBatch) -> Result<(), FoldError> {
        while batch.applied() < self.through {
            for entry in self.read_next(env, batch.applied()).await? {
                if !batch.try_apply(&entry)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    async fn read_next<E: Env>(
        &self,
        env: &E,
        after: LogPosition,
    ) -> Result<Vec<LogEntry>, FoldError> {
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        // Both callers check that the cursor precedes the captured endpoint.
        let next = LogPosition(after.0 + 1);
        let mut page = self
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
        page.entries.truncate(
            page.entries
                .partition_point(|entry| entry.position <= self.through),
        );
        Ok(page.entries)
    }
}
