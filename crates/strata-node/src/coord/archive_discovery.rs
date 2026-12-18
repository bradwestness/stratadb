//! Discovers archive-backed partitions whose owner incarnation may need takeover.

use std::collections::BTreeSet;

use strata_substrate::{Clock, ObjectStore};

use super::error::{CoordError, parse_coord_path, validate_segment_id};
use super::head::{HEADS_PREFIX, PartitionHead, load_head};
use super::liveness::{LivenessRecord, LivenessTracker};
use super::metadata::PartitionState;

/// Maximum number of authoritative partition heads inspected in one discovery batch.
pub const ARCHIVE_DISCOVERY_BATCH_SIZE: usize = 64;

/// A failed head read, identified by partition ID for targeted retry with [`load_head`].
#[derive(Debug)]
pub struct ArchiveDiscoveryIssue {
    pub partition_id: String,
    pub error: CoordError,
}

/// Candidates and head-read issues from one batch of checks.
#[derive(Debug, Default)]
pub struct ArchiveDiscoveryBatch {
    pub candidates: Vec<PartitionHead>,
    pub issues: Vec<ArchiveDiscoveryIssue>,
}

/// Resumable discovery of partitions that may need archive takeover.
///
/// The results are hints for the fenced takeover protocol. Ownership and liveness can
/// change during a scan, so takeover must independently check both before claiming a head.
pub struct ArchiveTakeoverScan<'a, S> {
    store: &'a S,
    owner_id: String,
    hints: BTreeSet<String>,
    partitions: Vec<String>,
    cursor: usize,
    listing: ListingCursor,
}

enum ListingCursor {
    Start,
    Next(String),
    Complete,
}

impl LivenessTracker {
    /// Opens a scan using the latest observed heartbeat for ownership hints.
    ///
    /// Checks advertised ownership hints first, then reconciles against a shallow
    /// partition listing. Each scan can find heads whose owner incarnation differs
    /// from the live heartbeat for the same node ID.
    pub async fn archive_takeover_scan<'a, S: ObjectStore, C: Clock>(
        &mut self,
        store: &'a S,
        owner_id: &str,
        clock: &C,
    ) -> Result<ArchiveTakeoverScan<'a, S>, CoordError> {
        self.poll_node(store, owner_id, clock).await?;
        let record = self.peer(owner_id).map(|peer| &peer.record);
        if let Some(record) = record {
            record.validate()?;
        }
        Ok(ArchiveTakeoverScan::open(store, owner_id, record))
    }
}

impl<'a, S: ObjectStore> ArchiveTakeoverScan<'a, S> {
    fn open(store: &'a S, owner_id: &str, record: Option<&LivenessRecord>) -> Self {
        let hints = record
            .into_iter()
            .flat_map(|record| record.degraded_owned.iter().chain(&record.oblog_owned))
            .cloned()
            .collect::<BTreeSet<_>>();
        Self {
            store,
            owner_id: owner_id.to_owned(),
            partitions: hints.iter().cloned().collect(),
            hints,
            cursor: 0,
            listing: ListingCursor::Start,
        }
    }

    /// Inspects at most [`ARCHIVE_DISCOVERY_BATCH_SIZE`] heads, in partition-ID order
    /// within the hints or a single listing page.
    ///
    /// Pass the tracker and monotonic clock that opened the scan. A batch with
    /// eligible heads refreshes liveness and skips heads covered by a live incarnation.
    ///
    /// Returns `None` when the scan is complete. An empty listing page may yield an
    /// empty batch while more pages remain. Missing heads are skipped and
    /// other head-read failures are reported as issues. A listing or liveness error
    /// leaves the batch available to retry. Cancelling also leaves its heads available.
    pub async fn next_batch<C: Clock>(
        &mut self,
        tracker: &mut LivenessTracker,
        clock: &C,
    ) -> Result<Option<ArchiveDiscoveryBatch>, CoordError> {
        if self.cursor == self.partitions.len() {
            self.reconcile_page().await?;
            if self.cursor == self.partitions.len()
                && matches!(self.listing, ListingCursor::Complete)
            {
                return Ok(None);
            }
        }
        let end = self
            .cursor
            .saturating_add(ARCHIVE_DISCOVERY_BATCH_SIZE)
            .min(self.partitions.len());
        let mut batch = self.read_batch(end).await;
        if !batch.candidates.is_empty()
            && let Some(live_incarnation) = tracker
                .poll_live_incarnation(self.store, &self.owner_id, clock)
                .await?
        {
            batch
                .candidates
                .retain(|head| !head.owner_is_live(live_incarnation));
        }
        self.cursor = end;
        Ok(Some(batch))
    }

    async fn reconcile_page(&mut self) -> Result<(), CoordError> {
        let continuation = match &self.listing {
            ListingCursor::Start => None,
            ListingCursor::Next(token) => Some(token.as_str()),
            ListingCursor::Complete => return Ok(()),
        };
        let prefix = parse_coord_path(HEADS_PREFIX.to_owned())?;
        let parent = format!("{prefix}/");
        let page = self
            .store
            .list_child_prefixes_page(&prefix, continuation)
            .await?;
        let unhinted: BTreeSet<_> = page
            .prefixes
            .iter()
            .filter_map(|child| child.as_str().strip_prefix(&parent))
            .filter(|id| !self.hints.contains(*id) && validate_segment_id(id).is_ok())
            .map(str::to_owned)
            .collect();
        self.partitions = unhinted.into_iter().collect();
        self.cursor = 0;
        self.listing = page
            .continuation
            .map_or(ListingCursor::Complete, ListingCursor::Next);
        Ok(())
    }

    async fn read_batch(&self, end: usize) -> ArchiveDiscoveryBatch {
        let mut batch = ArchiveDiscoveryBatch::default();
        for partition_id in &self.partitions[self.cursor..end] {
            match load_head(self.store, partition_id).await {
                Ok((head, _)) if self.is_candidate(&head) => batch.candidates.push(head),
                Ok(_) | Err(CoordError::HeadNotFound(_)) => {}
                Err(error) => batch.issues.push(ArchiveDiscoveryIssue {
                    partition_id: partition_id.clone(),
                    error,
                }),
            }
        }
        batch
    }

    fn is_candidate(&self, head: &PartitionHead) -> bool {
        head.state == PartitionState::Active
            && head.owner == self.owner_id
            && head.requires_archive_takeover()
    }
}
