//! Builds and publishes a bounded memtable from an owner's applied journal suffix.

mod adoption;
mod attempt;
mod batch;
mod compaction;
mod cut_checkpoint;

use std::num::NonZeroU64;
use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogEntry, LogPoint, LogPosition};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::coord::{CoordError, PartitionHead};
use crate::repl::{MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ReplError, ReplicaState};
use crate::sst::{
    SstError, SstStore, SstStoreError,
    manifest::{
        CompactionError, ManifestError, ManifestPrefix, ManifestScope, ManifestSnapshot,
        ManifestStore,
    },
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
    #[error("the captured fold cannot reach the exact journal point {0:?}")]
    CutChanged(LogPoint),
    #[error("the live owner changed before the capped fold started publication")]
    CutOwnerChanged,
    #[error("applied commits kept advancing during journal cut preflight")]
    CutPreflightAdvanced,
    #[error("the captured fold cannot establish replay metadata at journal point {0:?}")]
    CutMissingReplay(LogPoint),
    #[error("folding to journal point {0:?} requires a multi-batch legacy rebuild")]
    CutRequiresLegacyRebuild(LogPoint),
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
                | Self::CutChanged(_)
                | Self::CutOwnerChanged
                | Self::CutPreflightAdvanced
                | Self::CutMissingReplay(_)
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
    applied_through: LogPosition,
    cut: Option<LogPoint>,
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
            applied_through: self.applied_position().min(owner.commit_index()),
            cut: None,
            attempt: Mutex::new(None),
        })
    }

    /// Returns the number of committed applied log entries not yet folded into an SST base.
    #[must_use]
    pub fn unfolded_entries(&self) -> u64 {
        let applied = self.applied_position().min(self.owner().commit_index()).0;
        applied.saturating_sub(self.state.base_applied_position().0)
    }
}

impl CommittedFold {
    /// Returns the owner head captured with this applied prefix.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    /// Returns the scope of this captured applied prefix.
    pub fn scope(&self) -> Result<ManifestScope, FoldError> {
        let generation =
            NonZeroU64::new(self.head.generation).ok_or(FoldError::InvalidGeneration)?;
        Ok(ManifestScope::new(generation, &self.head.partition_id)?)
    }

    /// Returns the highest position available to this capture.
    #[must_use]
    pub const fn through(&self) -> LogPosition {
        match self.cut {
            Some(cut) => cut.position,
            None => self.applied_through,
        }
    }

    /// Returns whether this capture was limited to a sealed journal cut.
    #[must_use]
    pub const fn is_cut_limited(&self) -> bool {
        self.cut.is_some()
    }

    /// Reads the confirmed journal point of this capture's applied endpoint.
    pub async fn applied_point<E: Env>(&self, env: &E) -> Result<LogPoint, FoldError> {
        let through = self.through();
        if through.0 == 0 {
            return Ok(LogPoint::default());
        }
        let page = self.read_page(env, through, through, 1).await?;
        let entry = page.first().ok_or(FoldError::MissingCommit(through))?;
        Ok(LogPoint {
            position: entry.position,
            epoch: entry.epoch,
        })
    }

    /// Caps an unused capture at an exact sealed journal point.
    /// The normal fold budget can still require publishing a shorter prefix first.
    /// A batch that reaches the cut without replay metadata returns [`FoldError::CutMissingReplay`].
    /// A legacy prefix that spans multiple batches requires an unrestricted capture.
    pub fn limit_to_cut(mut self, point: LogPoint) -> Result<Self, FoldError> {
        if point.position.0 == 0
            || point.position > self.through()
            || point.epoch.0 == 0
            || point.epoch > self.head.epoch
            || self.attempt.get_mut().is_some()
        {
            return Err(FoldError::CutChanged(point));
        }
        self.cut = Some(point);
        Ok(self)
    }

    /// Refreshes the applied committed bound for a queued publication.
    ///
    /// A fresh unrestricted capture can extend its endpoint. A capped capture
    /// keeps its endpoint and can extend its successor preflight bound until
    /// the first upload or publication attempt. Returns `None` if a capture
    /// eligible for refresh no longer matches the ready owner.
    pub fn refresh_bound(&mut self, documents: &PartitionDocumentStore) -> Option<LogPosition> {
        if let Some(attempt) = self.attempt.get_mut()
            && (self.cut.is_none() || attempt.publication_started())
        {
            return Some(self.applied_through);
        }
        let through = self.matching_bound(documents)?;
        self.applied_through = through;
        Some(through)
    }

    fn matching_bound(&self, documents: &PartitionDocumentStore) -> Option<LogPosition> {
        let owner = documents.owner();
        let head = owner.head();
        let through = documents.applied_position().min(owner.commit_index());
        if !owner.is_ready()
            || !Arc::ptr_eq(&self.replica, owner.local_replica())
            || head.epoch != self.head.epoch
            || head.owner != self.head.owner
            || head.owner_node_epoch != self.head.owner_node_epoch
            || head.generation != self.head.generation
            || head.partition_id != self.head.partition_id
            || through < self.applied_through
        {
            return None;
        }
        Some(through)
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
        let through = self.through();
        if after < through {
            for entry in self.read_next(env, after, through).await? {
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
        self.publish_inner(env, None).await
    }

    async fn publish_inner<E: Env>(
        &self,
        env: &E,
        live_owner: Option<&Mutex<PartitionDocumentStore>>,
    ) -> Result<Option<ManifestSnapshot>, FoldError> {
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
        match attempt
            .publish(self, env, &writer, &tables, live_owner)
            .await
        {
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
        let Some(reservation) = writer.reserve_fold(self.through()).await? else {
            return Ok(None);
        };
        let previous = reservation.base_manifest().await?;
        let mut batch = FoldBatch::new(previous.as_ref().filter(|base| base.is_content_bound()));
        self.collect_batch(env, &mut batch).await?;
        FoldAttempt::prepare(tables, reservation.reserved(), previous, batch, self.cut).map(Some)
    }

    async fn collect_batch<E: Env>(&self, env: &E, batch: &mut FoldBatch) -> Result<(), FoldError> {
        let start = batch.applied();
        self.collect(env, batch, self.through()).await?;
        if batch.applied() == start {
            return Err(FoldError::MissingCommit(LogPosition(start.0 + 1)));
        }
        if let Some(cut) = self.cut
            && batch.applied() == cut.position
            && batch.last_entry_epoch() != Some(cut.epoch)
        {
            return Err(FoldError::CutChanged(cut));
        }
        Ok(())
    }

    async fn successor_batch<E: Env>(
        &self,
        env: &E,
        prefix: ManifestPrefix,
        through: LogPosition,
    ) -> Result<Option<FoldBatch>, FoldError> {
        let Some(cut) = self
            .cut
            .filter(|cut| cut.position == prefix.applied_position)
        else {
            return Ok(None);
        };
        if prefix.folded_replay.is_none() {
            return Err(FoldError::CutMissingReplay(cut));
        }
        if cut.position == through {
            return Ok(None);
        }
        let mut batch = FoldBatch::after(prefix);
        self.collect(env, &mut batch, through).await?;
        Ok(Some(batch))
    }

    async fn collect<E: Env>(
        &self,
        env: &E,
        batch: &mut FoldBatch,
        through: LogPosition,
    ) -> Result<(), FoldError> {
        while batch.applied() < through {
            for entry in self.read_next(env, batch.applied(), through).await? {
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
        through: LogPosition,
    ) -> Result<Vec<LogEntry>, FoldError> {
        // Both callers check that the cursor precedes the captured endpoint.
        let next = LogPosition(after.0 + 1);
        self.read_page(env, next, through, MAX_ENTRIES_PER_RPC)
            .await
    }

    async fn read_page<E: Env>(
        &self,
        env: &E,
        from: LogPosition,
        through: LogPosition,
        max_entries: usize,
    ) -> Result<Vec<LogEntry>, FoldError> {
        let log = env.log_device().ok_or(FoldError::MissingJournal)?;
        let mut page = self
            .replica
            .read_committed_slice(
                log,
                &self.head.partition_id,
                self.head.epoch,
                from,
                max_entries,
                MAX_RPC_ENTRIES_WIRE_BYTES,
            )
            .await?;
        if page.promised_epoch != self.head.epoch {
            return Err(ReplError::Fenced {
                promised_epoch: page.promised_epoch,
            }
            .into());
        }
        if page.commit_index < through || page.entries.is_empty() {
            return Err(FoldError::MissingCommit(from));
        }
        page.entries.truncate(
            page.entries
                .partition_point(|entry| entry.position <= through),
        );
        Ok(page.entries)
    }
}
