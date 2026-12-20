//! Checks sealed replay slot reads and retained suffix size before uploader retirement.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use bytes::Bytes;

use strata_substrate::{Clock, Epoch, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::archive::checkpoint_recovery::starts_checkpoint_scan;
use crate::archive::recovery_plan::Range;
use crate::archive::{
    ArchiveIncarnation, ArchiveReadError, ArchiveReader, CatalogReplay, FenceError, FenceStep,
    FencedReplayError, ReplayDiscoveryStep, ReplayError, ReplayStep, ReplayStreamDiscovery,
    SegmentFence, TakeoverSnapshot,
};
use crate::coord::{LivenessTracker, RetentionClass, StormGuard};
use crate::repl::{
    FencedRestoreError, MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES, ReplayBudget,
    ReplayBudgetExceeded,
};

use super::{
    ArchiveTakeoverPreparation, ArchiveTakeoverStep, PreparationPhase, RetentionSelection,
    SealedPlanError, TakeoverPreparationError, slot_budget,
};

#[derive(Clone, Copy)]
pub(super) struct ReclaimedBudget {
    pub(super) cut: LogPosition,
    pub(super) scan_reads: u64,
}

/// Charges the current stream lengths and overlap rereads without fencing the live uploader.
pub(crate) async fn verify_trim_replay_budget(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    anchor: LogPoint,
    cut: LogPosition,
    scan_reads: u64,
    reserved: u64,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<Vec<LogEntry>, FencedRestoreError> {
    let mut scan = SlotWalk {
        budget: ReclaimedBudget { cut, scan_reads },
        remaining: MAX_PLANNED_RESTORE_SLOTS - slot_budget(0, reserved)?,
        previous: None,
    };
    // Protected takeover cannot use a sealed stream plan while the head is in quorum mode.
    if !snapshot.head().degraded {
        return Ok(Vec::new());
    }
    let (discovery, classes) = discover_classes(snapshot, anchor, historical_classes).await?;
    let requirements = discovery
        .required_uploads()
        .ok_or(TakeoverPreparationError::Incomplete)?;
    let mut retained = SuffixBudget::default();
    let shared = snapshot.head().uses_shared_a5();
    let watermark = if shared {
        Some(
            snapshot
                .head()
                .acknowledged_a5_position()
                .ok_or(FencedRestoreError::MissingA5Watermark)?,
        )
    } else {
        None
    };
    let mut suffix = ClaimSuffix::default();
    for (range, requirement) in discovery.planner().ranges().iter().rev().zip(requirements) {
        for class in classes.select(&requirement, shared)? {
            if snapshot
                .checkpoint_retention
                .is_some_and(|policy| !policy.allows(requirement.epoch, class))
            {
                return Err(
                    TakeoverPreparationError::UnknownRetentionClass(requirement.epoch).into(),
                );
            }
            // A gap consumes the same slot as the terminal seal that would occupy it.
            scan.inspect(snapshot, anchor, range, class, |entry| {
                if let Some(through) = watermark {
                    suffix.record(anchor.position, through, entry)?;
                }
                retained
                    .charge(anchor, entry)
                    .map_err(FencedRestoreError::from)
            })
            .await?;
        }
    }
    suffix.finish_trim(anchor.position, watermark)
}

/// Reads already sealed streams through the pin, with no retirement or slot creation.
pub(crate) async fn read_claim_suffix(
    snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
    floor: LogPoint,
    through: LogPosition,
    reserved: u64,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<Vec<LogEntry>, FencedRestoreError> {
    let mut scan = SlotWalk {
        budget: ReclaimedBudget {
            cut: LogPosition(0),
            scan_reads: 0,
        },
        remaining: MAX_PLANNED_RESTORE_SLOTS - slot_budget(0, reserved)?,
        previous: None,
    };
    let (discovery, classes) = discover_classes(snapshot, floor, historical_classes).await?;
    let requirements = discovery
        .required_uploads()
        .ok_or(TakeoverPreparationError::Incomplete)?;
    let mut suffix = ClaimSuffix::default();
    for (range, requirement) in discovery.planner().ranges().iter().rev().zip(requirements) {
        for class in classes.select(&requirement, true)? {
            let terminal = scan
                .inspect(snapshot, floor, range, class, |entry| {
                    suffix.record(floor.position, through, entry)
                })
                .await?;
            if matches!(terminal, Terminal::Gap(_)) {
                return Err(FencedReplayError::Unsealed.into());
            }
        }
    }
    Ok(suffix.entries.into_values().collect())
}

async fn discover_classes<'a, S: ObjectStore>(
    snapshot: &'a TakeoverSnapshot<'a, S>,
    anchor: LogPoint,
    historical_classes: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
) -> Result<(ReplayStreamDiscovery<'a, S>, RetentionSelection), TakeoverPreparationError> {
    let mut discovery = ReplayStreamDiscovery::new(snapshot, anchor)
        .await
        .map_err(TakeoverPreparationError::from)?;
    let mut classes = RetentionSelection {
        explicit: historical_classes,
        hints: BTreeMap::new(),
        selected: BTreeMap::new(),
    };
    loop {
        let step = discovery
            .next()
            .await
            .map_err(TakeoverPreparationError::from)?;
        if matches!(step, ReplayDiscoveryStep::Complete) {
            break;
        }
        classes.record_hint(step);
        tokio::task::yield_now().await;
    }
    Ok((discovery, classes))
}

#[derive(Default)]
struct SuffixBudget {
    positions: BTreeSet<LogPosition>,
    budget: ReplayBudget,
}

impl SuffixBudget {
    fn charge(&mut self, anchor: LogPoint, entry: &LogEntry) -> Result<(), ReplayBudgetExceeded> {
        if entry.position > anchor.position && self.positions.insert(entry.position) {
            self.budget.add_entry(entry)?;
        }
        Ok(())
    }
}

impl<S: ObjectStore> ArchiveTakeoverPreparation<'_, S> {
    pub(super) async fn prepare_reclaimed_streams<C: Clock>(
        &mut self,
        budget: ReclaimedBudget,
        tracker: &mut LivenessTracker,
        guard: &mut StormGuard,
        clock: &C,
        check_authority: &impl AsyncFn() -> Result<(), FenceError>,
    ) -> Result<ArchiveTakeoverStep, TakeoverPreparationError> {
        let gap = self
            .inspect_reclaimed_streams(budget)
            .await
            .inspect_err(|err| {
                if is_store_outage(err) {
                    guard.record_store_failure(clock.now());
                }
            })?;
        let Some(gap) = gap else {
            check_authority().await?;
            self.phase = PreparationPhase::Complete;
            return Ok(ArchiveTakeoverStep::Complete);
        };
        if let Some(index) = gap.stream_to_seal {
            let planner = self
                .discovery
                .as_ref()
                .ok_or(TakeoverPreparationError::Incomplete)?
                .planner();
            let cursor = &mut self.fences.streams[index].cursor;
            cursor.prepare_budgeted_gap(gap.sequence);
            let step = cursor
                .next_for_plan(planner, gap.epoch, tracker, guard, clock, check_authority)
                .await?;
            if matches!(step, FenceStep::Sealed { .. }) {
                // Recheck both passes against the resulting immutable terminal slot.
                return Ok(ArchiveTakeoverStep::Continue);
            }
        }
        // A create already in flight may have occupied the gap. Rebuild the bounded
        // plan before attempting to seal any later slot.
        Ok(ArchiveTakeoverStep::Fence {
            upload_epoch: gap.epoch,
            step: FenceStep::Retry {
                sequence: gap.sequence,
            },
        })
    }

    async fn inspect_reclaimed_streams(
        &mut self,
        budget: ReclaimedBudget,
    ) -> Result<Option<ReclaimedGap>, TakeoverPreparationError> {
        let mut scan = self.slot_walk(budget);
        let mut suffix = SuffixBudget::default();
        let mut terminals = BTreeMap::new();
        let current_stream = self.sealable_stream();
        let mut gap = None;
        // Keep the same logical range/class order and suffix boundary as sealed replay.
        // One physical stream may be walked again for another activation.
        for (range, class, index) in self.selected_walks()? {
            scan.remaining += PLANNED_RESTORE_PASSES;
            let terminal = scan
                .inspect(self.snapshot, self.anchor, range, class, |entry| {
                    suffix
                        .charge(self.anchor, entry)
                        .map_err(TakeoverPreparationError::from)
                })
                .await?;
            if terminals
                .insert(index, terminal)
                .is_some_and(|previous| previous != terminal)
            {
                return Ok(Some(ReclaimedGap {
                    epoch: range.epoch,
                    sequence: terminal.sequence(),
                    stream_to_seal: None,
                }));
            }
            if let Terminal::Gap(sequence) = terminal {
                if Some(index) != current_stream {
                    return Ok(Some(ReclaimedGap {
                        epoch: range.epoch,
                        sequence,
                        stream_to_seal: None,
                    }));
                }
                // Every logical walk must agree on the physical gap and fit the
                // budget before the current activation can authorize its seal.
                gap = Some(ReclaimedGap {
                    epoch: self.snapshot.head().epoch,
                    sequence,
                    stream_to_seal: Some(index),
                });
            }
        }
        self.snapshot
            .verify_current()
            .await
            .map_err(SealedPlanError::from)?;
        for (index, terminal) in terminals {
            if let Terminal::Sealed(fence) = terminal {
                self.fences.streams[index]
                    .cursor
                    .bind_confirmed_seal(fence)?;
            }
        }
        Ok(gap)
    }

    fn sealable_stream(&self) -> Option<usize> {
        let head = self.snapshot.head();
        if !head.activated || !head.uses_shared_a5() {
            return None;
        }
        self.fences
            .indices
            .get(&(
                ArchiveIncarnation {
                    node_id: head.owner.clone(),
                    node_epoch: head.owner_node_epoch,
                },
                head.retention_class,
            ))
            .copied()
    }

    fn selected_walks(
        &self,
    ) -> Result<Vec<(&Range, RetentionClass, usize)>, TakeoverPreparationError> {
        let discovery = self
            .discovery
            .as_ref()
            .ok_or(TakeoverPreparationError::Incomplete)?;
        let mut walks = Vec::new();
        for range in discovery.planner().ranges().iter().rev() {
            let classes = self
                .classes
                .selected
                .get(&range.epoch)
                .ok_or(TakeoverPreparationError::Incomplete)?;
            for &class in classes {
                let index = *self
                    .fences
                    .indices
                    .get(&(range.incarnation.clone(), class))
                    .ok_or(TakeoverPreparationError::Incomplete)?;
                walks.push((range, class, index));
            }
        }
        Ok(walks)
    }

    fn slot_walk(&self, budget: ReclaimedBudget) -> SlotWalk {
        SlotWalk {
            budget,
            remaining: MAX_PLANNED_RESTORE_SLOTS - self.fences.replay_reads,
            previous: None,
        }
    }
}

struct ReclaimedGap {
    epoch: Epoch,
    sequence: u64,
    stream_to_seal: Option<usize>,
}

#[derive(Default)]
struct ClaimSuffix {
    entries: BTreeMap<LogPosition, LogEntry>,
    budget: ReplayBudget,
}

impl ClaimSuffix {
    fn finish_trim(
        self,
        floor: LogPosition,
        watermark: Option<LogPosition>,
    ) -> Result<Vec<LogEntry>, FencedRestoreError> {
        // Only unique positions in (floor, through] enter the map.
        if let Some(through) = watermark
            && self.entries.len() as u64 != through.0.saturating_sub(floor.0)
        {
            return Err(FencedRestoreError::ArchiveFenceCoverage(through));
        }
        Ok(self.entries.into_values().collect())
    }

    fn record(
        &mut self,
        floor: LogPosition,
        through: LogPosition,
        entry: &LogEntry,
    ) -> Result<(), FencedRestoreError> {
        if entry.position <= floor || entry.position > through {
            return Ok(());
        }
        match self.entries.entry(entry.position) {
            Entry::Vacant(slot) => {
                self.budget.add_entry(entry)?;
                slot.insert(LogEntry {
                    payload: Bytes::copy_from_slice(&entry.payload),
                    ..entry.clone()
                });
            }
            Entry::Occupied(slot) if slot.get() == entry => {}
            Entry::Occupied(_) => {
                return Err(
                    FencedReplayError::Replay(ReplayError::JournalChain(entry.position)).into(),
                );
            }
        }
        Ok(())
    }
}

struct SlotWalk {
    budget: ReclaimedBudget,
    remaining: u64,
    previous: Option<LogPosition>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Terminal {
    Gap(u64),
    Sealed(SegmentFence),
}

impl Terminal {
    const fn sequence(self) -> u64 {
        match self {
            Self::Gap(sequence) => sequence,
            Self::Sealed(fence) => fence.sequence,
        }
    }
}

impl SlotWalk {
    async fn inspect<E: From<SealedPlanError>>(
        &mut self,
        snapshot: &TakeoverSnapshot<'_, impl ObjectStore>,
        anchor: LogPoint,
        range: &Range,
        class: RetentionClass,
        mut visit: impl FnMut(&LogEntry) -> Result<(), E>,
    ) -> Result<Terminal, E> {
        let archive = ArchiveReader::open_pinned(
            snapshot.store(),
            snapshot.head(),
            class,
            &range.incarnation.node_id,
            range.incarnation.node_epoch,
        )
        .map_err(|error| SealedPlanError::from(FencedReplayError::from(error)))?;
        let mut replay = CatalogReplay::new(archive, anchor, u64::MAX, range.through)
            .map_err(|error| SealedPlanError::from(FencedReplayError::from(error)))?;
        loop {
            let allowance = self.remaining / PLANNED_RESTORE_PASSES;
            let mut remaining = allowance;
            let result = replay
                .next_bounded(Some(range.epoch), async |_| true, Some(&mut remaining))
                .await;
            self.remaining -= (allowance - remaining) * PLANNED_RESTORE_PASSES;
            match result.map_err(|err| slot_error(err, self.remaining))? {
                ReplayStep::Entry(entry) => {
                    self.charge_overlap(entry.position)?;
                    visit(&entry)?;
                }
                ReplayStep::Gap { sequence } => return Ok(Terminal::Gap(sequence)),
                ReplayStep::Fenced(fence) => return Ok(Terminal::Sealed(fence)),
                ReplayStep::CatalogEnd => {
                    return Err(SealedPlanError::from(FencedReplayError::Unsealed).into());
                }
                ReplayStep::SegmentEnd { .. } | ReplayStep::HistoryPending { .. } => {
                    tokio::task::yield_now().await;
                }
            }
        }
    }

    fn charge_overlap(&mut self, position: LogPosition) -> Result<(), SealedPlanError> {
        if position <= self.budget.cut {
            if starts_checkpoint_scan(self.previous, position) {
                let reads = self.budget.scan_reads * PLANNED_RESTORE_PASSES;
                self.remaining = self
                    .remaining
                    .checked_sub(reads)
                    .ok_or_else(|| slot_limit(reads - self.remaining))?;
            }
            self.previous = Some(position);
        }
        Ok(())
    }
}

fn slot_error(error: ReplayError, remaining: u64) -> SealedPlanError {
    match error {
        ReplayError::Archive(ArchiveReadError::SlotReadLimit) => {
            slot_limit(PLANNED_RESTORE_PASSES - remaining)
        }
        error => FencedReplayError::from(error).into(),
    }
}

const fn slot_limit(excess: u64) -> SealedPlanError {
    SealedPlanError::SlotLimit {
        required: MAX_PLANNED_RESTORE_SLOTS + excess,
        limit: MAX_PLANNED_RESTORE_SLOTS,
    }
}

const fn is_store_outage(error: &TakeoverPreparationError) -> bool {
    match error {
        TakeoverPreparationError::Plan(SealedPlanError::Replay(
            FencedReplayError::Read(error) | FencedReplayError::Replay(ReplayError::Archive(error)),
        )) => error.is_store_outage(),
        _ => false,
    }
}
