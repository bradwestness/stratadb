//! Reads the full trusted journal prefix of a physically sealed stream.

use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition, ObjectStore, VersionToken};
use thiserror::Error;

use super::incarnations::previous_activation;
use super::slot::{PhysicalSlot, read_slot};
use super::stream_fence::SealedStream;
use super::{
    ArchiveError, ArchiveFenceCursor, ArchiveIncarnation, ArchivePartition, ArchiveReadError,
    ArchiveReader, CatalogError, CatalogReplay, ReplayError, ReplayStep, segment_path_in,
};
use crate::coord::head_store::cas_update_head_checked;
use crate::coord::storm_guard::{is_coord_outage, is_store_outage};
use crate::coord::{
    CoordError, HeadCasOutcome, OwnerHistoryEntry, PartitionHead, RetentionClass, load_head,
};
use crate::repl::ReplError;

/// One step through a sealed archive stream.
#[derive(Debug)]
pub enum FencedReplayStep {
    /// An activation-verified entry extending the supplied local anchor.
    Entry(LogEntry),
    /// A segment or checkpoint step completed and the caller can continue.
    Continue,
    /// All slots through the original fence have been checked against the pinned head.
    Complete { through: LogPoint },
}

/// Evidence is missing, inconsistent, or unreadable for a sealed replay.
#[derive(Debug, Error)]
pub enum FencedReplayError {
    #[error("archive stream has not been sealed")]
    Unsealed,
    #[error("archive fence belongs to a different object store than the takeover snapshot")]
    StoreMismatch,
    #[error("archive fence does not belong to the selected physical stream")]
    StreamMismatch,
    #[error("archive generation changed since the stream was sealed")]
    GenerationChanged,
    #[error("partition head changed since the replay streams were selected")]
    HeadChanged,
    #[error("sealed archive is missing slot {sequence}")]
    MissingSlot { sequence: u64 },
    #[error("archive fence at slot {sequence} differs from the recorded seal")]
    FenceMismatch { sequence: u64 },
    #[error(transparent)]
    Format(#[from] ArchiveError),
    #[error(transparent)]
    Read(#[from] ArchiveReadError),
    #[error(transparent)]
    Replay(#[from] ReplayError),
}

impl FencedReplayError {
    pub(crate) const fn is_store_outage(&self) -> bool {
        match self {
            Self::Read(err) | Self::Replay(ReplayError::Archive(err)) => err.is_store_outage(),
            Self::Replay(
                ReplayError::Catalog(CatalogError::Store(err))
                | ReplayError::Frame(ReplError::Store(err)),
            ) => is_store_outage(err),
            Self::Replay(ReplayError::Frame(ReplError::Coord(err))) => is_coord_outage(err),
            _ => false,
        }
    }
}

/// The authoritative head and store for one takeover attempt.
pub struct TakeoverSnapshot<'a, S> {
    store: &'a S,
    head: PartitionHead,
    token: VersionToken,
    allow_acknowledgement_advance: bool,
    pub(crate) checkpoint_plan: Option<Arc<super::CheckpointReadPlan>>,
    pub(crate) checkpoint_retention: Option<&'a super::CheckpointRetentionPolicy>,
}

impl<'a, S: ObjectStore> TakeoverSnapshot<'a, S> {
    /// Pins the head and its CAS token to the store the caller selected as authoritative.
    pub async fn load(store: &'a S, partition_id: &str) -> Result<Self, CoordError> {
        let (head, token) = load_head(store, partition_id).await?;
        Ok(Self::from_claim(store, head, token))
    }

    pub(crate) const fn from_claim(store: &'a S, head: PartitionHead, token: VersionToken) -> Self {
        Self {
            store,
            head,
            token,
            allow_acknowledgement_advance: false,
            checkpoint_plan: None,
            checkpoint_retention: None,
        }
    }

    /// Restricts checkpoint discovery and rereads to the configured archive protection.
    #[must_use]
    pub const fn with_checkpoint_retention(
        mut self,
        policy: Option<&'a super::CheckpointRetentionPolicy>,
    ) -> Self {
        self.checkpoint_retention = policy;
        self
    }

    pub(crate) const fn with_acknowledgement_advance(mut self, allowed: bool) -> Self {
        self.allow_acknowledgement_advance = allowed;
        self
    }

    pub(super) const fn follows_acknowledgements(&self) -> bool {
        self.allow_acknowledgement_advance
    }

    pub(crate) fn with_checkpoint_plan(&self, plan: Arc<super::CheckpointReadPlan>) -> Self {
        let mut snapshot = Self::from_claim(self.store, self.head.clone(), self.token.clone());
        snapshot.allow_acknowledgement_advance = self.allow_acknowledgement_advance;
        snapshot.checkpoint_plan = Some(plan);
        snapshot.checkpoint_retention = self.checkpoint_retention;
        snapshot
    }

    /// Select all streams and build the successor from this head.
    #[must_use]
    pub const fn head(&self) -> &PartitionHead {
        &self.head
    }

    pub(crate) const fn store(&self) -> &'a S {
        self.store
    }

    pub(crate) const fn token(&self) -> &VersionToken {
        &self.token
    }

    /// Attempts a takeover or activation CAS in the snapshot's store. Call only after every
    /// required stream has completed replay using this snapshot and the caller
    /// has established authority and durably fenced the local replica promise.
    pub async fn commit_takeover(
        &self,
        successor: &PartitionHead,
    ) -> Result<HeadCasOutcome, CoordError> {
        self.commit_takeover_checked(successor, async || Ok(()))
            .await
    }

    pub(crate) async fn commit_takeover_checked<R: From<CoordError>>(
        &self,
        successor: &PartitionHead,
        before_submit: impl AsyncFnOnce() -> Result<(), R>,
    ) -> Result<HeadCasOutcome, R> {
        if successor.partition_id != self.head.partition_id {
            return Err(CoordError::InvalidTransition(
                "takeover successor must belong to the selected partition".into(),
            )
            .into());
        }
        cas_update_head_checked(self.store, &self.token, successor, before_submit).await
    }

    fn verify_head(&self, generation: u64, token: &VersionToken) -> Result<(), FencedReplayError> {
        if generation != self.head.generation {
            return Err(FencedReplayError::GenerationChanged);
        }
        if *token != self.token {
            return Err(FencedReplayError::HeadChanged);
        }
        Ok(())
    }

    pub(crate) async fn verify_current(&self) -> Result<(), FencedReplayError> {
        self.observe_current().await.map(|_| ())
    }

    pub(crate) async fn observe_current(
        &self,
    ) -> Result<(PartitionHead, VersionToken), FencedReplayError> {
        let (head, token) = load_head(self.store, &self.head.partition_id)
            .await
            .map_err(ArchiveReadError::from)?;
        if !(self.allow_acknowledgement_advance && self.head.acknowledgement_precedes(&head)) {
            self.verify_head(head.generation, &token)?;
        }
        Ok((head, token))
    }

    pub(crate) async fn recovery_anchor_barrier(
        &self,
        point: LogPoint,
    ) -> Result<Option<LogPoint>, FencedReplayError> {
        use std::task::Poll;

        use super::history::{ActivationLookup, CheckpointHistory, HistoryBudget};

        let mut history = CheckpointHistory::new(&self.head).map_err(ArchiveReadError::from)?;
        let mut lookup = ActivationLookup::new(point.position, &self.head, &history);
        loop {
            let bounds = lookup
                .resolve(
                    self.store,
                    &self.head,
                    &mut history,
                    &mut HistoryBudget::default(),
                )
                .await
                .map_err(ArchiveReadError::from)?;
            if let Poll::Ready(bounds) = bounds {
                return Ok(bounds
                    .at_or_before
                    .filter(|barrier| barrier.epoch == point.epoch));
            }
            tokio::task::yield_now().await;
        }
    }

    /// Finds the last prior activation and proves every intervening epoch abandoned.
    pub(crate) async fn previous_activation(
        &self,
    ) -> Result<Option<OwnerHistoryEntry>, CoordError> {
        previous_activation(self.store, &self.head).await
    }
}

/// Replays a partition from a protected stream sealed by [`ArchiveFenceCursor`].
/// Read entries are recovery candidates until the original fence and pinned head
/// are verified. If the head changes, discard staged candidates and select the
/// streams again from the new head before reopening.
/// Catalog publication is independent of the physical end of the stream.
pub struct FencedReplay<'a, S> {
    stream: SealedStream<'a, S>,
    replay: CatalogReplay<'a, S>,
    snapshot: &'a TakeoverSnapshot<'a, S>,
    complete: bool,
}

impl<'a, S: ObjectStore> FencedReplay<'a, S> {
    /// Opens from a caller-verified journal point and the completed fence cursor.
    /// Partitions sharing the cursor's physical stream can use the same seal.
    /// Supply the selected retention class and incarnation. Use the same snapshot
    /// for every stream in the takeover attempt. The seal must use the same store
    /// instance as the snapshot.
    pub async fn open(
        cursor: &ArchiveFenceCursor<'a, S>,
        snapshot: &'a TakeoverSnapshot<'a, S>,
        retention_class: RetentionClass,
        incarnation: &ArchiveIncarnation,
        after: LogPoint,
    ) -> Result<Self, FencedReplayError> {
        Self::open_through(cursor, snapshot, retention_class, incarnation, after, None).await
    }

    /// Limits journal entries while still inspecting every physical slot through the seal.
    pub(crate) async fn open_through(
        cursor: &ArchiveFenceCursor<'a, S>,
        snapshot: &'a TakeoverSnapshot<'a, S>,
        retention_class: RetentionClass,
        incarnation: &ArchiveIncarnation,
        after: LogPoint,
        through: Option<LogPosition>,
    ) -> Result<Self, FencedReplayError> {
        let partition_id = &snapshot.head.partition_id;
        let stream = cursor.sealed_stream().ok_or(FencedReplayError::Unsealed)?;
        if !std::ptr::eq(snapshot.store, stream.store) {
            return Err(FencedReplayError::StoreMismatch);
        }
        let partition =
            ArchivePartition::parse(partition_id).ok_or(ArchiveReadError::PartitionId)?;
        let path = segment_path_in(
            Some(&partition),
            snapshot.head.generation,
            retention_class,
            &incarnation.node_id,
            incarnation.node_epoch,
            stream.fence.sequence,
        )?;
        if path != stream.path {
            return Err(FencedReplayError::StreamMismatch);
        }
        let (archive, head_token) = ArchiveReader::open_with_head_token(
            snapshot.store,
            partition_id,
            retention_class,
            &incarnation.node_id,
            incarnation.node_epoch,
        )
        .await?;
        if snapshot.allow_acknowledgement_advance
            && archive.generation() == snapshot.head.generation
        {
            snapshot.verify_current().await?;
        } else {
            snapshot.verify_head(archive.generation(), &head_token)?;
        }
        // The reserved terminal slot must contain the fence, so never pass its
        // bytes through the entry decoder even if it has been replaced by data.
        let replay = CatalogReplay::new(archive, after, stream.fence.sequence - 1, through)?;
        Ok(Self {
            stream,
            replay,
            snapshot,
            complete: false,
        })
    }

    /// Reads one entry or boundary. A missing slot leaves the reader there for
    /// retry. Completion includes the caller's anchor if there are no later entries.
    pub async fn next(&mut self) -> Result<FencedReplayStep, FencedReplayError> {
        self.next_checking_overlap(None, async |_| true).await
    }

    pub(crate) async fn next_checking_overlap(
        &mut self,
        upload_epoch: Option<Epoch>,
        matches_prefix: impl AsyncFn(&LogEntry) -> bool,
    ) -> Result<FencedReplayStep, FencedReplayError> {
        if !self.complete {
            match self
                .replay
                .next_checking_overlap(upload_epoch, matches_prefix)
                .await?
            {
                ReplayStep::Entry(mut entry) => {
                    // Staged candidates may outlive the current segment.
                    entry.payload = Bytes::copy_from_slice(&entry.payload);
                    return Ok(FencedReplayStep::Entry(entry));
                }
                ReplayStep::SegmentEnd { .. } | ReplayStep::HistoryPending { .. } => {
                    return Ok(FencedReplayStep::Continue);
                }
                ReplayStep::Gap { sequence } => {
                    return Err(FencedReplayError::MissingSlot { sequence });
                }
                ReplayStep::Fenced(fence) => {
                    return Err(FencedReplayError::FenceMismatch {
                        sequence: fence.sequence,
                    });
                }
                ReplayStep::CatalogEnd => {
                    self.verify_fence().await?;
                    self.snapshot.verify_current().await?;
                }
            }
            self.complete = true;
        }
        Ok(FencedReplayStep::Complete {
            through: self.replay.last_point(),
        })
    }

    async fn verify_fence(&self) -> Result<(), FencedReplayError> {
        let sequence = self.stream.fence.sequence;
        match read_slot(
            self.snapshot.store,
            &self.stream.path,
            self.stream.fence.fenced_node_epoch,
            sequence,
        )
        .await?
        {
            PhysicalSlot::Fence(fence) if fence == self.stream.fence => Ok(()),
            PhysicalSlot::Missing => Err(FencedReplayError::MissingSlot { sequence }),
            PhysicalSlot::Segment(_) | PhysicalSlot::Fence(_) => {
                Err(FencedReplayError::FenceMismatch { sequence })
            }
        }
    }
}
