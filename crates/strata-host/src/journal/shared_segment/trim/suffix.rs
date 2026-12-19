//! Checks that the remaining journal can replay from a proposed trim boundary.

use std::collections::BTreeMap;

use strata_substrate::{LogError, LogPoint};

use crate::journal::shared_format::ControlKind;

use super::super::{JournalBases, SegmentRecord};
use super::SuffixVisitor;
use super::prefix::{Prefix, ReplayBudget};

pub(in crate::journal::shared_segment) fn verify_surviving_suffix(
    table: &JournalBases,
    committed: Option<&JournalBases>,
    frontiers: &BTreeMap<u64, LogPoint>,
    scan_suffix: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
    scan_current: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
) -> Result<Option<Vec<u64>>, LogError> {
    let mut partitions: BTreeMap<_, _> = table
        .partitions()
        .iter()
        .map(|(&slot, &base)| {
            (
                slot,
                PartitionSuffix::new(Prefix::from_journal_base(base), true),
            )
        })
        .collect();
    replay_partitions(&mut partitions, scan_suffix)?;

    let mut crossing = BTreeMap::new();
    let mut uses_cut = Vec::new();
    let mut available = true;
    for (slot, suffix) in partitions {
        if matches!(suffix.blocked, Some(ReplayBlock::BeforeCut)) {
            let prefix = committed
                .and_then(|table| table.partitions().get(&slot))
                .map_or_else(Prefix::default, |&base| Prefix::from_journal_base(base));
            crossing.insert(slot, PartitionSuffix::new(prefix, false));
        }
        if suffix.uses_cut_base {
            uses_cut.push(slot);
        }
        available &= suffix.finish(frontiers.get(&slot).copied())?;
    }
    if !crossing.is_empty() {
        // A surviving truncate may only cross the proposed base. Replay from
        // the current base to distinguish that case from confirmed corruption.
        replay_partitions(&mut crossing, scan_current)?;
        for suffix in crossing.into_values() {
            suffix.finish(None)?;
        }
    }
    Ok(available.then_some(uses_cut))
}

fn replay_partitions(
    partitions: &mut BTreeMap<u64, PartitionSuffix>,
    scan: impl FnOnce(&mut SuffixVisitor<'_>) -> Result<(), LogError>,
) -> Result<(), LogError> {
    let mut budget = ReplayBudget::default();
    scan(&mut |record| {
        if let Some(partition) = partitions.get_mut(&record.partition_id()) {
            partition.apply(&record, &mut budget)?;
        }
        Ok(())
    })
}

enum ReplayBlock {
    BeforeCut,
    Corrupt(LogError),
}

struct PartitionSuffix {
    prefix: Prefix,
    blocked: Option<ReplayBlock>,
    uses_cut_base: bool,
}

impl PartitionSuffix {
    fn new(prefix: Prefix, uses_cut_base: bool) -> Self {
        Self {
            prefix,
            blocked: None,
            uses_cut_base,
        }
    }

    fn apply(&mut self, record: &SegmentRecord, budget: &mut ReplayBudget) -> Result<(), LogError> {
        // Recovery starts at the latest reset when one exists in the suffix.
        if matches!(record, SegmentRecord::Control(control) if control.kind == ControlKind::Reset) {
            self.blocked = None;
            self.uses_cut_base = false;
        }
        if self.blocked.is_some() {
            return Ok(());
        }
        let block = if self.uses_cut_base && self.prefix.truncates_before_base(record) {
            ReplayBlock::BeforeCut
        } else {
            match self.prefix.apply(record, budget, None) {
                Ok(()) => return self.prefix.take_workspace_error().map_or(Ok(()), Err),
                Err(error @ LogError::Corrupt(_)) => ReplayBlock::Corrupt(error),
                Err(error) => return Err(error),
            }
        };
        self.prefix.release(budget);
        self.blocked = Some(block);
        Ok(())
    }

    fn finish(self, frontier: Option<LogPoint>) -> Result<bool, LogError> {
        match self.blocked {
            Some(ReplayBlock::Corrupt(error)) => Err(error),
            Some(ReplayBlock::BeforeCut) => Ok(false),
            None => Ok(frontier
                .is_none_or(|frontier| self.prefix.point_at(frontier.position) == Some(frontier))),
        }
    }
}
