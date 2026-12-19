//! Selects sealed replay ranges from one authoritative partition head.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use strata_substrate::{Epoch, LogPoint, LogPosition, ObjectStore};
use thiserror::Error;

use crate::TierProfile;
use crate::coord::{
    CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead, PartitionState,
    RetentionClass,
};
use crate::repl::{
    FencedRecoverySource, FencedTakeoverPlan, MAX_FENCED_RESTORE_ENTRIES,
    MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES, ReplicaState,
};

use super::history::PAGES_PER_STEP;
use super::{
    ArchiveFenceCursor, ArchiveIncarnation, ArchivePartition, ArchiveReadError, FencedReplayError,
    TakeoverSnapshot, segment_path_in,
};

/// Missing authoritative history or sealed streams needed to assemble a replay.
#[derive(Debug, Error)]
pub enum SealedPlanError {
    #[error("sealed recovery requires a degraded full-profile head with no pending prior quorum")]
    IneligibleHead,
    #[error("the verified anchor {0:?} disagrees with the activation history")]
    Anchor(LogPoint),
    #[error("missing activation or abandonment evidence for epoch {0:?}")]
    MissingHistory(Epoch),
    #[error("the last activation has no durable A5 watermark")]
    MissingA5Watermark,
    #[error("the required activation for epoch {0:?} has no uploader incarnation")]
    Unstamped(Epoch),
    #[error("at least {required} replay entries are required, exceeding the limit of {limit}")]
    ReplayLimit { required: u64, limit: usize },
    #[error(
        "planned restore needs at least {required} physical slot reads across both passes, exceeding the limit of {limit}"
    )]
    SlotLimit { required: u64, limit: u64 },
    #[error("missing seal for protected archive incarnation {0:?}")]
    MissingSeal(ArchiveIncarnation),
    #[error("conflicting seals for archive incarnation {0:?}")]
    ConflictingSeals(ArchiveIncarnation),
    #[error("multiple retention classes have seals for activation epoch {0:?}")]
    AmbiguousRetentionClass(Epoch),
    #[error(transparent)]
    Coordination(#[from] CoordError),
    #[error(transparent)]
    Replay(#[from] FencedReplayError),
}

/// Replay sources and the exact head from which they were selected.
pub struct SealedRecoveryPlan<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    anchor: LogPoint,
    sources: Vec<FencedRecoverySource<'a, S>>,
}

impl<'a, S> SealedRecoveryPlan<'a, S> {
    /// Returns the ordered sources for restoring the snapshot's existing claim.
    #[must_use]
    pub fn sources(&self) -> &[FencedRecoverySource<'a, S>] {
        &self.sources
    }

    /// Prepares a takeover bound to the original snapshot and verified anchor.
    #[must_use]
    pub fn for_takeover(&self, local_replica: Arc<ReplicaState>) -> FencedTakeoverPlan<'_, S> {
        FencedTakeoverPlan::new(self.snapshot, local_replica, &self.sources, self.anchor)
    }
}

/// Plans replay of each activated owner's archive stream after a caller-verified
/// journal point. Head history defines the range boundaries. A later activation's
/// stream can supply recovered copies of earlier entries.
/// The last stream stays unbounded so replay checks its tail through the seal.
///
/// Supply only streams whose retention and fencing authority have already
/// been established. Planning reads head history and checks seal identities.
/// The restore step verifies the physical slots and the complete journal chain.
pub async fn plan_sealed_recovery<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    after: LogPoint,
    seals: &[&'a ArchiveFenceCursor<'a, S>],
) -> Result<SealedRecoveryPlan<'a, S>, SealedPlanError> {
    plan_sealed_recovery_with_classes(snapshot, after, seals, &BTreeMap::new()).await
}

/// Plans sealed recovery with caller-verified retention classes for historical
/// activation epochs. Without an explicit class, a historical range requires
/// a unique physical stream. The final range always uses the head's class.
pub async fn plan_sealed_recovery_with_classes<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    after: LogPoint,
    seals: &[&'a ArchiveFenceCursor<'a, S>],
    historical_classes: &BTreeMap<Epoch, RetentionClass>,
) -> Result<SealedRecoveryPlan<'a, S>, SealedPlanError> {
    let mut planner = SealedRecoveryPlanner::new(snapshot, after).await?;
    loop {
        match planner.step(seals, historical_classes).await? {
            SealedPlanningStep::Pending(next) => planner = next,
            SealedPlanningStep::Ready(plan) => return Ok(plan),
        }
        tokio::task::yield_now().await;
    }
}

/// Read-only history traversal pinned to the exact takeover snapshot.
pub struct SealedRecoveryPlanner<'a, S> {
    snapshot: &'a TakeoverSnapshot<'a, S>,
    selection: Selection<'a>,
    history: OwnerHistoryCursor,
    selection_status: Result<bool, HistorySelectionError>,
}

/// Result of a bounded sealed recovery planning step.
pub enum SealedPlanningStep<'a, S> {
    /// More history is needed. Pass the continuation to the next step.
    Pending(SealedRecoveryPlanner<'a, S>),
    /// The required streams were selected and the exact head was read back.
    Ready(SealedRecoveryPlan<'a, S>),
}

impl<'a, S: ObjectStore> SealedRecoveryPlanner<'a, S> {
    /// Verifies the head and searches its inline activation history.
    pub async fn new(
        snapshot: &'a TakeoverSnapshot<'a, S>,
        after: LogPoint,
    ) -> Result<Self, SealedPlanError> {
        let head = snapshot.head();
        if head.tier_profile != TierProfile::Full
            || !(head.degraded || head.requires_protected_a5_recovery())
            || head.state != PartitionState::Active
            || head.prev_quorum.is_some()
        {
            return Err(SealedPlanError::IneligibleHead);
        }
        snapshot.verify_current().await?;
        let history = OwnerHistoryCursor::new(head)?;
        let mut selection = Selection::new(head, after)?;
        let selected = selection.visit(
            head.owner_history
                .range(..=selection.expected)
                .rev()
                .map(|(_, entry)| entry),
        )?;
        Ok(Self {
            snapshot,
            selection,
            history,
            selection_status: Ok(selected),
        })
    }

    /// Reads at most eight checkpoint pages. Seal selection and head readback
    /// occur in the step that reaches the verified anchor.
    pub async fn step(
        mut self,
        seals: &[&'a ArchiveFenceCursor<'a, S>],
        historical_classes: &BTreeMap<Epoch, RetentionClass>,
    ) -> Result<SealedPlanningStep<'a, S>, SealedPlanError> {
        if !self.advance_history().await? {
            return Ok(SealedPlanningStep::Pending(self));
        }
        Ok(SealedPlanningStep::Ready(
            self.bind(seals, |epoch| {
                historical_classes
                    .get(&epoch)
                    .map(|&class| BTreeSet::from([class]))
            })
            .await?,
        ))
    }

    pub(super) async fn bind<'b>(
        &self,
        seals: &[&'b ArchiveFenceCursor<'b, S>],
        historical_classes: impl Fn(Epoch) -> Option<BTreeSet<RetentionClass>>,
    ) -> Result<SealedRecoveryPlan<'b, S>, SealedPlanError>
    where
        'a: 'b,
    {
        let plan = self.bind_verified_seals(seals, historical_classes)?;
        self.snapshot.verify_current().await?;
        Ok(plan)
    }

    pub(super) fn bind_verified_seals<'b>(
        &self,
        seals: &[&'b ArchiveFenceCursor<'b, S>],
        historical_classes: impl Fn(Epoch) -> Option<BTreeSet<RetentionClass>>,
    ) -> Result<SealedRecoveryPlan<'b, S>, SealedPlanError>
    where
        'a: 'b,
    {
        let ranges = &self.selection.ranges;
        let bindings = bind_seals(self.snapshot, seals, ranges)?;
        let sources = select_sources(
            ranges,
            self.snapshot.head().retention_class,
            historical_classes,
            &bindings,
        )?;
        Ok(SealedRecoveryPlan {
            snapshot: self.snapshot,
            anchor: self.selection.after,
            sources,
        })
    }

    pub(super) async fn advance_history(&mut self) -> Result<bool, SealedPlanError> {
        for _ in 0..PAGES_PER_STEP {
            if self.selection_status? {
                return Ok(true);
            }
            let entries = self
                .history
                .read_through(self.snapshot.store(), self.snapshot.head(), Epoch(1))
                .await?;
            // Reading a page advances the cursor. Keep any selection failure
            // so a retry or seal binding cannot continue past a rejected page.
            self.selection_status = match entries {
                Some(entries) => self.selection.visit(entries.iter().rev()),
                None => Err(HistorySelectionError::MissingHistory(Epoch(
                    self.selection.expected.max(1),
                ))),
            };
        }
        Ok(self.selection_status?)
    }

    pub(super) fn ranges(&self) -> &[Range] {
        &self.selection.ranges
    }

    pub(super) fn authorized_upload(
        &self,
        epoch: Epoch,
        incarnation: &ArchiveIncarnation,
    ) -> Option<&'a TakeoverSnapshot<'a, S>> {
        if !matches!(self.selection_status, Ok(true)) {
            return None;
        }
        let ranges = self.ranges();
        let index = ranges
            .binary_search_by(|range| epoch.cmp(&range.epoch))
            .ok()?;
        (ranges[index].incarnation == *incarnation).then_some(self.snapshot)
    }
}

pub(super) struct Range {
    pub(super) incarnation: ArchiveIncarnation,
    pub(super) epoch: Epoch,
    pub(super) barrier: LogPosition,
    pub(super) through: Option<LogPosition>,
}

impl Range {
    fn classes<S>(
        &self,
        final_class: RetentionClass,
        historical_classes: Option<BTreeSet<RetentionClass>>,
        candidates: &BTreeMap<RetentionClass, SealBinding<'_, S>>,
    ) -> Result<BTreeSet<RetentionClass>, SealedPlanError> {
        if self.through.is_none() {
            return Ok(BTreeSet::from([final_class]));
        }
        if let Some(classes) = historical_classes {
            return Ok(classes);
        }
        if candidates.len() != 1 {
            return Err(SealedPlanError::AmbiguousRetentionClass(self.epoch));
        }
        Ok(candidates.keys().copied().collect())
    }
}

fn select_sources<'a, S: ObjectStore>(
    ranges: &[Range],
    final_class: RetentionClass,
    historical_classes: impl Fn(Epoch) -> Option<BTreeSet<RetentionClass>>,
    bindings: &SealBindings<'a, S>,
) -> Result<Vec<FencedRecoverySource<'a, S>>, SealedPlanError> {
    // A shared stream can contain uploads from different activations out of
    // journal order. Replay each activation separately through its seal.
    let mut slots = 0u64;
    let mut sources = Vec::with_capacity(ranges.len());
    for range in ranges.iter().rev() {
        let classes = historical_classes(range.epoch);
        if range.through.is_some() && classes.as_ref().is_some_and(BTreeSet::is_empty) {
            continue;
        }
        let missing = || SealedPlanError::MissingSeal(range.incarnation.clone());
        let candidates = bindings.get(&range.incarnation).ok_or_else(missing)?;
        for class in range.classes(final_class, classes, candidates)? {
            let binding = candidates.get(&class).ok_or_else(missing)?;
            if binding.conflicting {
                return Err(SealedPlanError::ConflictingSeals(range.incarnation.clone()));
            }
            slots = slots.saturating_add(binding.sequence.saturating_mul(PLANNED_RESTORE_PASSES));
            if slots > MAX_PLANNED_RESTORE_SLOTS {
                return Err(SealedPlanError::SlotLimit {
                    required: slots,
                    limit: MAX_PLANNED_RESTORE_SLOTS,
                });
            }
            sources.push(FencedRecoverySource {
                cursor: binding.cursor,
                retention_class: class,
                incarnation: range.incarnation.clone(),
                through: range.through,
                upload_epoch: Some(range.epoch),
            });
        }
    }
    Ok(sources)
}

#[derive(Clone, Copy)]
enum HistorySelectionError {
    Anchor(LogPoint),
    MissingHistory(Epoch),
    MissingA5Watermark,
    Unstamped(Epoch),
    ReplayLimit { required: u64, limit: usize },
}

impl From<HistorySelectionError> for SealedPlanError {
    fn from(error: HistorySelectionError) -> Self {
        match error {
            HistorySelectionError::Anchor(point) => Self::Anchor(point),
            HistorySelectionError::MissingHistory(epoch) => Self::MissingHistory(epoch),
            HistorySelectionError::MissingA5Watermark => Self::MissingA5Watermark,
            HistorySelectionError::Unstamped(epoch) => Self::Unstamped(epoch),
            HistorySelectionError::ReplayLimit { required, limit } => {
                Self::ReplayLimit { required, limit }
            }
        }
    }
}

struct Selection<'h> {
    head: &'h PartitionHead,
    after: LogPoint,
    expected: u64,
    next_barrier: Option<LogPosition>,
    ranges: Vec<Range>,
}

impl<'h> Selection<'h> {
    fn new(head: &'h PartitionHead, after: LogPoint) -> Result<Self, HistorySelectionError> {
        if (after.position.0 == 0) != (after.epoch.0 == 0) || after.position.0 == u64::MAX {
            return Err(HistorySelectionError::Anchor(after));
        }
        Ok(Self {
            head,
            after,
            expected: head.epoch.0 - u64::from(!head.activated),
            next_barrier: None,
            ranges: Vec::new(),
        })
    }
    fn visit<'a>(
        &mut self,
        entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
    ) -> Result<bool, HistorySelectionError> {
        for entry in entries {
            if entry.partition_epoch.0 != self.expected {
                return Err(HistorySelectionError::MissingHistory(Epoch(self.expected)));
            }
            self.expected -= 1;
            match entry.first_position {
                Some(barrier) if self.visit_activation(entry, barrier)? => return Ok(true),
                Some(_) => {}
                None if entry.is_abandoned() => {}
                None => return Err(HistorySelectionError::MissingHistory(entry.partition_epoch)),
            }
        }
        Ok(false)
    }

    fn visit_activation(
        &mut self,
        entry: &OwnerHistoryEntry,
        barrier: LogPosition,
    ) -> Result<bool, HistorySelectionError> {
        let through = self.next_barrier.map(|point| LogPosition(point.0 - 1));
        if through.is_none() {
            let watermark = self
                .head
                .archive_recovery_watermark(entry)
                .ok_or(HistorySelectionError::MissingA5Watermark)?;
            let required = watermark.0.saturating_sub(self.after.position.0);
            if required > MAX_FENCED_RESTORE_ENTRIES as u64 {
                return Err(HistorySelectionError::ReplayLimit {
                    required,
                    limit: MAX_FENCED_RESTORE_ENTRIES,
                });
            }
        }
        if through.is_none_or(|end| end > self.after.position) {
            self.record_range(entry, barrier, through)?;
        }
        if barrier <= self.after.position {
            if entry.partition_epoch != self.after.epoch {
                return Err(HistorySelectionError::Anchor(self.after));
            }
            return Ok(true);
        }
        self.next_barrier = Some(barrier);
        Ok(barrier == LogPosition(1))
    }

    fn record_range(
        &mut self,
        entry: &OwnerHistoryEntry,
        barrier: LogPosition,
        through: Option<LogPosition>,
    ) -> Result<(), HistorySelectionError> {
        if entry.node_epoch == 0 {
            return Err(HistorySelectionError::Unstamped(entry.partition_epoch));
        }
        self.ranges.push(Range {
            incarnation: ArchiveIncarnation {
                node_id: entry.node_id.clone(),
                node_epoch: entry.node_epoch,
            },
            epoch: entry.partition_epoch,
            barrier,
            through,
        });
        Ok(())
    }
}

struct SealBinding<'a, S> {
    cursor: &'a ArchiveFenceCursor<'a, S>,
    sequence: u64,
    conflicting: bool,
}

type SealBindings<'a, S> =
    BTreeMap<ArchiveIncarnation, BTreeMap<RetentionClass, SealBinding<'a, S>>>;

fn bind_seals<'a, S: ObjectStore>(
    snapshot: &TakeoverSnapshot<'a, S>,
    seals: &[&'a ArchiveFenceCursor<'a, S>],
    ranges: &[Range],
) -> Result<SealBindings<'a, S>, SealedPlanError> {
    let head = snapshot.head();
    let partition = ArchivePartition::parse(&head.partition_id)
        .ok_or(FencedReplayError::Read(ArchiveReadError::PartitionId))?;
    let required: BTreeSet<_> = ranges.iter().map(|range| &range.incarnation).collect();
    let mut bindings = SealBindings::new();
    for &cursor in seals {
        let incarnation = cursor.incarnation();
        if !required.contains(incarnation) {
            continue;
        }
        let Some(stream) = cursor.sealed_stream() else {
            continue;
        };
        if !std::ptr::eq(snapshot.store(), stream.store) {
            continue;
        }
        let class = cursor.retention_class();
        let expected = segment_path_in(
            Some(&partition),
            head.generation,
            class,
            &incarnation.node_id,
            incarnation.node_epoch,
            stream.fence.sequence,
        )
        .map_err(FencedReplayError::from)?;
        if expected == stream.path {
            bindings
                .entry(incarnation.clone())
                .or_default()
                .entry(class)
                .and_modify(|binding| {
                    binding.conflicting |= binding
                        .cursor
                        .sealed_stream()
                        .is_some_and(|prior| prior.fence != stream.fence);
                })
                .or_insert(SealBinding {
                    cursor,
                    sequence: stream.fence.sequence,
                    conflicting: false,
                });
        }
    }
    Ok(bindings)
}
