//! Plans replay bases at the end of the oldest sealed segment.

mod prefix;
mod suffix;

#[cfg(all(test, target_os = "linux"))]
mod tests;

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use strata_substrate::{LogError, LogPoint, LogPosition, ReplicaMeta};

use crate::journal::shared_format::ControlKind;

use super::bases::{JournalBase, JournalBases, MAX_BASE_PARTITIONS};
use super::{SealedSegment, SegmentRecord};
use prefix::{Prefix, ReplayBudget};
pub(super) use suffix::verify_surviving_suffix;

type SuffixVisitor<'a> = dyn FnMut(SegmentRecord) -> Result<(), LogError> + 'a;

#[derive(Clone, Copy)]
pub(super) enum PlanFrontiers<'a> {
    Retained(&'a BTreeMap<u64, LogPoint>),
    Applied(&'a BTreeMap<u64, LogPoint>),
}

impl PlanFrontiers<'_> {
    fn for_extent(self, slot: u64, position: LogPosition) -> Option<PartitionFrontier> {
        match self {
            Self::Retained(points) => points
                .get(&slot)
                .filter(|point| point.position > position && point.epoch.0 != 0)
                .copied()
                .map(PartitionFrontier::Retained),
            Self::Applied(points) => points
                .get(&slot)
                .filter(|point| (point.position.0 == 0) == (point.epoch.0 == 0))
                .copied()
                .map(PartitionFrontier::Applied),
        }
    }
}

#[derive(Clone, Copy)]
enum PartitionFrontier {
    Retained(LogPoint),
    Applied(LogPoint),
}

impl PartitionFrontier {
    const fn point(self) -> LogPoint {
        match self {
            Self::Retained(point) | Self::Applied(point) => point,
        }
    }

    fn covers(self, base: LogPoint) -> bool {
        match self {
            Self::Retained(point) => base.epoch <= point.epoch,
            Self::Applied(point) if base.position == point.position => base == point,
            Self::Applied(point) => base.position < point.position && base.epoch <= point.epoch,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum PlanError {
    #[error(transparent)]
    SealedPrefix(LogError),
    #[error(transparent)]
    Other(#[from] LogError),
}

pub(super) fn plan_oldest(
    sequence: NonZeroU64,
    segment: &SealedSegment,
    frontiers: PlanFrontiers<'_>,
    previous: Option<&JournalBases>,
    load_promise: impl FnMut(u64) -> Result<Option<ReplicaMeta>, LogError>,
    visit_suffix: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
    check: &dyn Fn() -> Result<(), LogError>,
) -> Result<Option<JournalBases>, PlanError> {
    let Some(mut partitions) = eligible_partitions(segment, frontiers, load_promise)? else {
        return Ok(None);
    };
    if let Some(previous) = previous {
        for (&slot, partition) in &mut partitions {
            if let Some(&base) = previous.partitions().get(&slot) {
                partition.state = Prefix::from_journal_base(base);
            }
        }
    }
    replay_prefix(segment, &mut partitions, ReplayBudget::default(), check)
        .map_err(PlanError::SealedPrefix)?;
    let plan = finish_plan(sequence, partitions, visit_suffix)?;
    match (plan, previous) {
        (Some(plan), Some(previous)) => Ok(Some(plan.carry_forward(previous)?)),
        (plan, _) => Ok(plan),
    }
}

fn finish_plan(
    sequence: NonZeroU64,
    mut partitions: BTreeMap<u64, PartitionPrefix>,
    visit_suffix: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
) -> Result<Option<JournalBases>, LogError> {
    if partitions.values().any(PartitionPrefix::has_logical_error) {
        verify_suffix_resets(&mut partitions, visit_suffix)?;
    }
    collect_bases(sequence, partitions)
}

fn replay_prefix(
    segment: &SealedSegment,
    partitions: &mut BTreeMap<u64, PartitionPrefix>,
    mut budget: ReplayBudget,
    check: &dyn Fn() -> Result<(), LogError>,
) -> Result<(), LogError> {
    segment.visit_records_with_offsets(|offset, record| {
        check()?;
        let slot = record.partition_id();
        let partition = partitions.get_mut(&slot).ok_or_else(|| {
            LogError::Corrupt("sealed record is missing from its trim index".into())
        })?;
        partition.apply(&record, &mut budget, |position| {
            segment.entry_point_before(slot, position, offset, check)
        })
    })
}

fn verify_suffix_resets(
    partitions: &mut BTreeMap<u64, PartitionPrefix>,
    visit_suffix: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
) -> Result<(), LogError> {
    // Recovery can ignore logical history before a later reset. An exact base
    // at this cut cannot describe such a prefix, so leave the segment in place.
    visit_suffix(&mut |record| {
        if let SegmentRecord::Control(control) = record
            && control.kind == ControlKind::Reset
            && let Some(partition) = partitions.get_mut(&control.partition_id)
        {
            partition.reset_in_suffix = true;
        }
        Ok(())
    })
}

fn collect_bases(
    sequence: NonZeroU64,
    partitions: BTreeMap<u64, PartitionPrefix>,
) -> Result<Option<JournalBases>, LogError> {
    let mut bases = BTreeMap::new();
    let mut blocked = false;
    let mut replay_error = None;
    for (slot, partition) in partitions {
        match partition.finish() {
            Ok(Some(base)) if !blocked && replay_error.is_none() => {
                bases.insert(slot, base);
            }
            Ok(Some(_)) => {}
            Ok(None) => blocked = true,
            Err(error @ LogError::Corrupt(_)) => return Err(error),
            Err(error) => {
                // Keep checking other partitions for corruption after suffix verification.
                replay_error.get_or_insert(error);
            }
        }
    }
    if let Some(error) = replay_error {
        return Err(error);
    }
    if blocked {
        return Ok(None);
    }
    JournalBases::new(sequence, bases).map(Some)
}

fn eligible_partitions(
    segment: &SealedSegment,
    frontiers: PlanFrontiers<'_>,
    mut load_promise: impl FnMut(u64) -> Result<Option<ReplicaMeta>, LogError>,
) -> Result<Option<BTreeMap<u64, PartitionPrefix>>, LogError> {
    let mut partitions = BTreeMap::new();
    for extent in segment.index().extents() {
        let slot = extent.partition_id;
        let Some(frontier) = frontiers.for_extent(slot, extent.max_position) else {
            return Ok(None);
        };
        if partitions.contains_key(&slot) {
            continue;
        }
        let Some(meta) = load_promise(slot)? else {
            return Ok(None);
        };
        if frontier.point().epoch > meta.promised_epoch || partitions.len() == MAX_BASE_PARTITIONS {
            return Ok(None);
        }
        partitions.insert(
            slot,
            PartitionPrefix {
                frontier,
                state: Prefix::default(),
                logical_error: None,
                reset_in_suffix: false,
            },
        );
    }
    Ok(Some(partitions))
}

struct PartitionPrefix {
    frontier: PartitionFrontier,
    state: Prefix,
    logical_error: Option<LogError>,
    reset_in_suffix: bool,
}

impl PartitionPrefix {
    fn apply(
        &mut self,
        record: &SegmentRecord,
        budget: &mut ReplayBudget,
        lookup: impl FnOnce(LogPosition) -> Result<Option<LogPoint>, LogError>,
    ) -> Result<(), LogError> {
        if matches!(record, SegmentRecord::Control(control) if control.kind == ControlKind::Reset) {
            self.logical_error = None;
        }
        if self.has_logical_error() {
            return Ok(());
        }
        // A live position above the reset base must have been appended after the
        // last reset or truncate that removed it. Find its latest entry in the prefix.
        let uncached_point = match self.state.uncached_position(record) {
            Some(position) => lookup(position)?,
            None => None,
        };
        match self.state.apply(record, budget, uncached_point) {
            Err(error @ LogError::Corrupt(_)) => {
                self.state.release(budget);
                self.logical_error = Some(error);
                Ok(())
            }
            result => result,
        }
    }

    fn has_logical_error(&self) -> bool {
        self.logical_error.is_some()
    }

    fn finish(self) -> Result<Option<JournalBase>, LogError> {
        if self.reset_in_suffix && self.has_logical_error() {
            return Ok(None);
        }
        if let Some(error) = self.logical_error {
            return Err(error);
        }
        let base = self.state.journal_base()?;
        Ok(self.frontier.covers(base.point).then_some(base))
    }
}
