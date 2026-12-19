//! Incremental discovery and replay across prior activated archive streams.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::Arc;

use strata_substrate::{LogEntry, LogPoint, ObjectStore};
use thiserror::Error;

use super::{
    ArchiveIncarnation, ArchiveReader, CatalogDiscovery, CatalogDiscoveryStep, CatalogError,
    CatalogReplay, NodeCatalog, ReplayError, ReplayStep, SegmentFence, prior_archive_incarnations,
};
use crate::coord::{CoordError, PartitionHead};

/// An activation-verified entry and its physical archive source.
#[derive(Clone, Debug)]
pub struct ArchiveCandidate {
    pub incarnation: Arc<ArchiveIncarnation>,
    pub sequence: NonZeroU64,
    pub entry: LogEntry,
}

/// One step of an advisory archive search.
#[derive(Debug)]
pub enum RecoveryStep {
    /// The entry remains pending until accepted or its stream is skipped.
    Candidate(ArchiveCandidate),
    /// An earlier slot is missing. The caller can retry or skip this stream.
    Gap { sequence: u64 },
    /// The stream has reached its immutable fence.
    Fenced(SegmentFence),
    /// Another bounded discovery or replay step can make progress.
    Continue,
    /// The selected catalogs are exhausted. There may be uncataloged segments.
    Complete,
}

/// Discovery, replay, or partition identity failure during archive search.
#[derive(Debug, Error)]
pub enum RecoveryError {
    #[error(transparent)]
    History(#[from] CoordError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Replay(#[from] ReplayError),
    #[error("archive generation changed during recovery")]
    GenerationChanged,
    #[error("archive replay returned an entry without a physical slot")]
    MissingSlot,
}

/// Walks prior activated incarnations in activation order and stitches their
/// cataloged journal suffixes together. The caller owns the accepted prefix.
/// Exhaustion supplies no commit or takeover evidence beyond that prefix.
pub struct ArchiveRecovery<'a, S> {
    store: &'a S,
    head: &'a PartitionHead,
    remaining: VecDeque<ArchiveIncarnation>,
    active: Option<DiscoveredStream<'a, S>>,
    accepted: LogPoint,
    pending: Option<ArchiveCandidate>,
}

impl<'a, S: ObjectStore> ArchiveRecovery<'a, S> {
    /// Includes the outgoing activated incarnation when verifying a restart prefix.
    /// The caller must still verify every candidate against its local durable journal.
    pub async fn open_for_restart(
        store: &'a S,
        head: &'a PartitionHead,
    ) -> Result<Self, RecoveryError> {
        Self::open_for_restart_after(store, head, LogPoint::default()).await
    }

    /// Searches restart archives after an independently verified journal point.
    /// Includes the outgoing activated incarnation and leaves each candidate
    /// pending for the caller to verify against the retained local journal.
    pub async fn open_for_restart_after(
        store: &'a S,
        head: &'a PartitionHead,
        after: LogPoint,
    ) -> Result<Self, RecoveryError> {
        if after.epoch > head.epoch {
            return Err(ReplayError::Anchor.into());
        }
        let mut recovery = Self::open(store, head, after).await?;
        if head.activated
            && head
                .owner_history
                .get(&head.epoch.0)
                .is_some_and(|entry| entry.authorizes_upload(&head.owner, head.owner_node_epoch))
        {
            recovery.remaining.push_back(ArchiveIncarnation {
                node_id: head.owner.clone(),
                node_epoch: head.owner_node_epoch,
            });
        }
        Ok(recovery)
    }

    /// Opens a bounded search starting at a caller-verified journal point.
    pub async fn open(
        store: &'a S,
        head: &'a PartitionHead,
        after: LogPoint,
    ) -> Result<Self, RecoveryError> {
        if (after.position.0 == 0) != (after.epoch.0 == 0) {
            return Err(ReplayError::Anchor.into());
        }
        let remaining = prior_archive_incarnations(store, head).await?.into();
        Ok(Self {
            store,
            head,
            remaining,
            active: None,
            accepted: after,
            pending: None,
        })
    }

    /// Returns the incarnation currently being searched, when present.
    #[must_use]
    pub fn incarnation(&self) -> Option<&ArchiveIncarnation> {
        self.active
            .as_ref()
            .map(|stream| stream.incarnation.as_ref())
    }

    /// Returns the supplied anchor or most recently accepted entry.
    #[must_use]
    pub const fn accepted_point(&self) -> LogPoint {
        self.accepted
    }

    /// Accepts the pending candidate after the caller has verified or applied it.
    pub fn accept(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.accepted = LogPoint {
                position: pending.entry.position,
                epoch: pending.entry.epoch,
            };
        }
    }

    /// Drops an unusable stream and resumes the search at the last accepted point.
    pub fn skip_incarnation(&mut self) {
        self.active = None;
        self.pending = None;
    }

    /// Processes one discovery or replay step. Retryable I/O errors leave the
    /// candidate or position available to retry.
    pub async fn next(&mut self) -> Result<RecoveryStep, RecoveryError> {
        if let Some(pending) = &self.pending {
            return Ok(RecoveryStep::Candidate(pending.clone()));
        }
        if self.active.is_none() {
            let Some(incarnation) = self.remaining.pop_front() else {
                return Ok(RecoveryStep::Complete);
            };
            let discovery = CatalogDiscovery::new(
                self.head.generation,
                &incarnation.node_id,
                incarnation.node_epoch,
            )?;
            self.active = Some(DiscoveredStream::new(incarnation, discovery));
        }
        let Some(stream) = &mut self.active else {
            return Ok(RecoveryStep::Complete);
        };
        let step = stream.next(self.store, self.head, self.accepted).await?;
        match &step {
            RecoveryStep::Candidate(candidate) => {
                self.pending = Some(candidate.clone());
            }
            RecoveryStep::Complete => {
                self.active = None;
                return Ok(RecoveryStep::Continue);
            }
            RecoveryStep::Gap { .. } | RecoveryStep::Fenced(_) | RecoveryStep::Continue => {}
        }
        Ok(step)
    }
}

struct DiscoveredStream<'a, S> {
    incarnation: Arc<ArchiveIncarnation>,
    discovery: CatalogDiscovery,
    replay: Option<CatalogReplay<'a, S>>,
    catalog: Option<NodeCatalog>,
    reading: bool,
}

impl<'a, S: ObjectStore> DiscoveredStream<'a, S> {
    fn new(incarnation: ArchiveIncarnation, discovery: CatalogDiscovery) -> Self {
        Self {
            incarnation: Arc::new(incarnation),
            discovery,
            replay: None,
            catalog: None,
            reading: false,
        }
    }

    async fn next(
        &mut self,
        store: &'a S,
        head: &PartitionHead,
        accepted: LogPoint,
    ) -> Result<RecoveryStep, RecoveryError> {
        if self.reading {
            return self.read_entry().await;
        }
        if self.catalog.is_none() {
            self.catalog = match self.discovery.next(store).await? {
                CatalogDiscoveryStep::Catalog(catalog) => Some(catalog),
                CatalogDiscoveryStep::Complete => return Ok(RecoveryStep::Complete),
                CatalogDiscoveryStep::Continue
                | CatalogDiscoveryStep::Invalid { .. }
                | CatalogDiscoveryStep::Missing(_) => return Ok(RecoveryStep::Continue),
            };
        }
        self.open_window(store, head, accepted).await?;
        Ok(RecoveryStep::Continue)
    }

    async fn open_window(
        &mut self,
        store: &'a S,
        head: &PartitionHead,
        accepted: LogPoint,
    ) -> Result<(), RecoveryError> {
        let Some(catalog) = &self.catalog else {
            return Ok(());
        };
        if let Some(replay) = &mut self.replay {
            replay.extend_window(catalog)?;
        } else {
            let archive = ArchiveReader::open(
                store,
                &head.partition_id,
                head.retention_class,
                &catalog.node_id,
                catalog.node_epoch,
            )
            .await
            .map_err(ReplayError::from)?;
            if archive.generation() != head.generation {
                return Err(RecoveryError::GenerationChanged);
            }
            self.replay = Some(CatalogReplay::from_reader(archive, catalog, accepted)?);
        }
        self.catalog = None;
        self.reading = true;
        Ok(())
    }

    async fn read_entry(&mut self) -> Result<RecoveryStep, RecoveryError> {
        let Some(replay) = &mut self.replay else {
            self.reading = false;
            return Ok(RecoveryStep::Continue);
        };
        match replay.next().await? {
            ReplayStep::Entry(entry) => Ok(RecoveryStep::Candidate(ArchiveCandidate {
                incarnation: Arc::clone(&self.incarnation),
                sequence: NonZeroU64::new(replay.slot_sequence())
                    .ok_or(RecoveryError::MissingSlot)?,
                entry,
            })),
            ReplayStep::Gap { sequence } => Ok(RecoveryStep::Gap { sequence }),
            ReplayStep::Fenced(fence) => Ok(RecoveryStep::Fenced(fence)),
            ReplayStep::CatalogEnd => {
                self.reading = false;
                Ok(RecoveryStep::Continue)
            }
            ReplayStep::SegmentEnd { .. } | ReplayStep::HistoryPending { .. } => {
                Ok(RecoveryStep::Continue)
            }
        }
    }
}
