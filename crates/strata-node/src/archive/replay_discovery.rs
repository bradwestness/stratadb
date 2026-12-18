//! Catalog hints for sealed replay, gated by pinned activation history.

use std::collections::{BTreeSet, VecDeque};
use std::task::Poll;

use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectPath, ObjectStore};
use thiserror::Error;

use crate::coord::RetentionClass;
use crate::coord::storm_guard::{is_coord_outage, is_store_outage};

use super::recovery_plan::Range;
use super::{
    ArchiveIncarnation, CatalogDiscovery, CatalogDiscoveryStep, CatalogError, CatalogSegment,
    CatalogSpan, FencedReplayError, NodeCatalog, SealedPlanError, SealedRecoveryPlanner,
    TakeoverSnapshot,
};

const CATALOG_ITEMS_PER_STEP: usize = 64;

/// An activated uploader and the portion of its journal that needs replay.
pub struct ReplayUploadRequirement<'a> {
    pub incarnation: &'a ArchiveIncarnation,
    pub epoch: Epoch,
    pub first: LogPosition,
    pub through: Option<LogPosition>,
    /// Only the final activation's class is determined by the current head.
    pub retention_class: Option<RetentionClass>,
}

/// An advisory location for journal data from an activated uploader.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayCatalogHint {
    pub incarnation: ArchiveIncarnation,
    pub retention_class: RetentionClass,
    pub path: ObjectPath,
    pub sequence: u64,
    pub upload_epoch: Epoch,
    /// Positions before this barrier in the span are copies of older entries.
    pub activation_barrier: LogPosition,
    pub first: LogPosition,
    pub last: LogPosition,
}

/// One bounded step of replay stream discovery.
#[derive(Debug)]
pub enum ReplayDiscoveryStep {
    Hint(ReplayCatalogHint),
    MissingCatalog(ObjectPath),
    InvalidCatalog {
        path: ObjectPath,
        error: CatalogError,
    },
    Continue,
    /// Catalogs are exhausted and the pinned head still matches.
    Complete,
}

/// Authoritative history, catalog discovery, or final head readback failed.
#[derive(Debug, Error)]
pub enum ReplayDiscoveryError {
    #[error(transparent)]
    Plan(#[from] SealedPlanError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Head(#[from] FencedReplayError),
}

impl ReplayDiscoveryError {
    pub(super) const fn is_store_outage(&self) -> bool {
        match self {
            Self::Catalog(CatalogError::Store(err)) => is_store_outage(err),
            Self::Plan(SealedPlanError::Coordination(err)) => is_coord_outage(err),
            Self::Head(FencedReplayError::Read(err))
            | Self::Plan(SealedPlanError::Replay(FencedReplayError::Read(err))) => {
                err.is_store_outage()
            }
            _ => false,
        }
    }
}

/// Searches the catalogs of uploader incarnations selected from pinned owner history.
///
/// Catalogs can suggest physical streams and recovered copies. They do not prove
/// that a slot is present, protected from deletion, or authorized for replay.
/// The final upload requirement is available even when its catalog is unpublished.
pub struct ReplayStreamDiscovery<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    anchor: LogPoint,
    planner: SealedRecoveryPlanner<'a, S>,
    remaining: Option<VecDeque<ArchiveIncarnation>>,
    active: Option<CatalogStream>,
    done: bool,
}

impl<'a, S: ObjectStore> ReplayStreamDiscovery<'a, S> {
    /// Pins the discovery to the head and the caller's verified journal anchor.
    pub async fn new(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        anchor: LogPoint,
    ) -> Result<Self, ReplayDiscoveryError> {
        Ok(Self {
            snapshot,
            anchor,
            planner: SealedRecoveryPlanner::new(snapshot, anchor).await?,
            remaining: None,
            active: None,
            done: false,
        })
    }

    /// Returns the requirements in activation order once history traversal has finished.
    #[must_use]
    pub fn required_uploads(
        &self,
    ) -> Option<impl ExactSizeIterator<Item = ReplayUploadRequirement<'_>> + DoubleEndedIterator>
    {
        self.remaining.as_ref()?;
        let first_needed = LogPosition(self.anchor.position.0 + 1);
        let final_class = self.snapshot.head().retention_class;
        Some(
            self.planner
                .ranges()
                .iter()
                .rev()
                .map(move |range| ReplayUploadRequirement {
                    incarnation: &range.incarnation,
                    epoch: range.epoch,
                    first: range.barrier.max(first_needed),
                    through: range.through,
                    retention_class: range.through.is_none().then_some(final_class),
                }),
        )
    }

    /// Reuses the history traversal when binding verified seals into a takeover plan.
    #[must_use]
    pub fn into_planner(self) -> SealedRecoveryPlanner<'a, S> {
        self.planner
    }

    pub(super) const fn planner(&self) -> &SealedRecoveryPlanner<'a, S> {
        &self.planner
    }

    /// Reads one bounded history step or catalog discovery step, or checks up to
    /// 64 catalog items in memory. A transient catalog error leaves that candidate
    /// pending. Completion checks the original head token again.
    pub async fn next(&mut self) -> Result<ReplayDiscoveryStep, ReplayDiscoveryError> {
        if self.done {
            return Ok(ReplayDiscoveryStep::Complete);
        }
        if self.remaining.is_none() {
            if !self.planner.advance_history().await? {
                return Ok(ReplayDiscoveryStep::Continue);
            }
            let mut seen = BTreeSet::new();
            let remaining = self
                .planner
                .ranges()
                .iter()
                .rev()
                .map(|range| &range.incarnation)
                .filter(|incarnation| seen.insert(*incarnation))
                .cloned();
            self.remaining = Some(remaining.collect());
            return Ok(ReplayDiscoveryStep::Continue);
        }
        if self.active.is_none() {
            let Some(incarnation) = self.remaining.as_mut().and_then(VecDeque::pop_front) else {
                self.snapshot.verify_current().await?;
                self.done = true;
                return Ok(ReplayDiscoveryStep::Complete);
            };
            self.active = Some(CatalogStream::new(
                self.snapshot.head().generation,
                incarnation,
            )?);
        }
        self.scan_catalog().await
    }

    async fn scan_catalog(&mut self) -> Result<ReplayDiscoveryStep, ReplayDiscoveryError> {
        let Some(stream) = &mut self.active else {
            return Ok(ReplayDiscoveryStep::Continue);
        };
        if let Some(spans) = &mut stream.spans {
            match spans.next_hint(
                &stream.incarnation,
                self.planner.ranges(),
                &self.snapshot.head().partition_id,
                self.anchor.position,
                self.snapshot.head().retention_class,
            ) {
                Poll::Ready(Some(hint)) => return Ok(ReplayDiscoveryStep::Hint(hint)),
                Poll::Ready(None) => stream.spans = None,
                Poll::Pending => {}
            }
            return Ok(ReplayDiscoveryStep::Continue);
        }
        match stream.discovery.next(self.snapshot.store()).await? {
            CatalogDiscoveryStep::Catalog(catalog) => {
                stream.spans = Some(CatalogSpans::new(catalog));
            }
            CatalogDiscoveryStep::Missing(path) => {
                return Ok(ReplayDiscoveryStep::MissingCatalog(path));
            }
            CatalogDiscoveryStep::Invalid { path, error } => {
                return Ok(ReplayDiscoveryStep::InvalidCatalog { path, error });
            }
            CatalogDiscoveryStep::Complete => self.active = None,
            CatalogDiscoveryStep::Continue => {}
        }
        Ok(ReplayDiscoveryStep::Continue)
    }
}

struct CatalogStream {
    incarnation: ArchiveIncarnation,
    discovery: CatalogDiscovery,
    spans: Option<CatalogSpans>,
}

impl CatalogStream {
    fn new(generation: u64, incarnation: ArchiveIncarnation) -> Result<Self, CatalogError> {
        let discovery =
            CatalogDiscovery::new(generation, &incarnation.node_id, incarnation.node_epoch)?;
        Ok(Self {
            incarnation,
            discovery,
            spans: None,
        })
    }
}

struct CatalogSpans {
    catalog: NodeCatalog,
    segment: usize,
    span: usize,
}

impl CatalogSpans {
    const fn new(catalog: NodeCatalog) -> Self {
        Self {
            catalog,
            segment: 0,
            span: 0,
        }
    }

    fn next_hint(
        &mut self,
        incarnation: &ArchiveIncarnation,
        ranges: &[Range],
        partition_id: &str,
        after: LogPosition,
        final_class: RetentionClass,
    ) -> Poll<Option<ReplayCatalogHint>> {
        for _ in 0..CATALOG_ITEMS_PER_STEP {
            let Some(segment) = self.catalog.segments.get(self.segment) else {
                return Poll::Ready(None);
            };
            let Some(span) = segment.partitions.get(self.span) else {
                self.segment += 1;
                self.span = 0;
                continue;
            };
            self.span += 1;
            if span.partition_id == partition_id
                && let Some(hint) = hint(incarnation, ranges, segment, span, after, final_class)
            {
                return Poll::Ready(Some(hint));
            }
        }
        Poll::Pending
    }
}

fn hint(
    incarnation: &ArchiveIncarnation,
    ranges: &[Range],
    segment: &CatalogSegment,
    span: &CatalogSpan,
    after: LogPosition,
    final_class: RetentionClass,
) -> Option<ReplayCatalogHint> {
    let index = ranges
        .binary_search_by(|range| span.upload_epoch.cmp(&range.epoch))
        .ok()?;
    let range = &ranges[index];
    let first = span.first_pos.max(LogPosition(after.0 + 1));
    let last = span
        .last_pos
        .min(range.through.unwrap_or(LogPosition(u64::MAX)));
    if range.incarnation != *incarnation
        || first > last
        || (range.through.is_none() && segment.retention_class != final_class)
    {
        return None;
    }
    Some(ReplayCatalogHint {
        incarnation: incarnation.clone(),
        retention_class: segment.retention_class,
        path: segment.path.clone(),
        sequence: segment.seq,
        upload_epoch: span.upload_epoch,
        activation_barrier: range.barrier,
        first,
        last,
    })
}
