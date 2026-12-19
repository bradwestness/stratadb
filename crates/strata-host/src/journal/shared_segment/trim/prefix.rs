//! Replays the sealed prefix with a bounded cache of entry epoch runs.

use strata_substrate::{LogError, LogPoint, LogPosition, LogRecoveryCheckpoint};

use crate::journal::shared_format::ControlKind;
use crate::journal::state::validate_append;

use super::super::partition::replay::{require_predecessor, require_retained_point};
use super::super::{JournalBase, JournalEntry, SegmentRecord};

const MAX_EPOCH_RUN_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct ReplayBudget {
    remaining: usize,
}

impl Default for ReplayBudget {
    fn default() -> Self {
        Self::with_run_limit(MAX_EPOCH_RUN_BYTES / size_of::<LogPoint>())
    }
}

impl ReplayBudget {
    pub(super) const fn with_run_limit(remaining: usize) -> Self {
        Self { remaining }
    }

    fn grow(&mut self, runs: &mut Vec<LogPoint>) -> Result<(), LogError> {
        let capacity = runs.capacity();
        if runs.len() < capacity {
            return Ok(());
        }
        let additional = capacity.max(1).min(self.remaining);
        if additional == 0 {
            return Err(budget_exhausted());
        }
        runs.try_reserve_exact(additional).map_err(|error| {
            LogError::Io(format!("allocate shared journal trim replay: {error}"))
        })?;
        let Some(remaining) = self.remaining.checked_sub(runs.capacity() - capacity) else {
            *runs = Vec::new();
            self.remaining += capacity;
            return Err(budget_exhausted());
        };
        self.remaining = remaining;
        Ok(())
    }
}

fn budget_exhausted() -> LogError {
    LogError::Io("shared journal trim replay exceeded its epoch run budget".into())
}

#[derive(Default)]
pub(super) struct Prefix {
    base: LogPoint,
    tail: LogPoint,
    checkpoint: Option<LogRecoveryCheckpoint>,
    // The first position of each run, excluding the reset base. Entries are contiguous.
    runs: Vec<LogPoint>,
    workspace_error: Option<LogError>,
    last_truncate: Option<LogPoint>,
}

impl Prefix {
    fn from_base(base: LogPoint) -> Self {
        Self {
            base,
            tail: base,
            ..Self::default()
        }
    }

    pub(super) fn from_journal_base(base: JournalBase) -> Self {
        Self {
            checkpoint: base.checkpoint,
            ..Self::from_base(base.point)
        }
    }

    pub(super) fn release(&mut self, budget: &mut ReplayBudget) {
        budget.remaining += self.runs.capacity();
        self.runs = Vec::new();
    }

    pub(super) fn apply(
        &mut self,
        record: &SegmentRecord,
        budget: &mut ReplayBudget,
        uncached_point: Option<LogPoint>,
    ) -> Result<(), LogError> {
        match record {
            SegmentRecord::Control(control) => match control.kind {
                ControlKind::Truncate => self.truncate(control.point, uncached_point)?,
                ControlKind::Reset => {
                    self.release(budget);
                    *self = Self::from_base(control.point);
                }
            },
            SegmentRecord::Entry(entry) => self.append(entry, budget)?,
            SegmentRecord::Checkpoint(record) => self.checkpoint = Some(record.checkpoint),
        }
        Ok(())
    }

    fn append(&mut self, record: &JournalEntry, budget: &mut ReplayBudget) -> Result<(), LogError> {
        require_predecessor(Some(self.tail), record.prev_epoch)?;
        let entry = &record.entry;
        validate_append(
            self.base.position,
            self.tail.position,
            None,
            std::slice::from_ref(entry),
        )
        .map_err(|error| LogError::Corrupt(error.to_string()))?;
        let point = LogPoint {
            position: entry.position,
            epoch: entry.epoch,
        };
        self.cache_epoch(point, budget);
        self.tail = point;
        Ok(())
    }

    fn cache_epoch(&mut self, point: LogPoint, budget: &mut ReplayBudget) {
        if self.workspace_error.is_some()
            || self.runs.last().is_some_and(|run| run.epoch == point.epoch)
        {
            return;
        }
        match budget.grow(&mut self.runs) {
            Ok(()) => self.runs.push(point),
            Err(error) => {
                self.release(budget);
                self.workspace_error = Some(error);
            }
        }
    }

    pub(super) fn truncates_before_base(&self, record: &SegmentRecord) -> bool {
        matches!(record, SegmentRecord::Control(control)
            if control.kind == ControlKind::Truncate && control.point.position < self.base.position)
    }

    pub(super) fn uncached_position(&self, record: &SegmentRecord) -> Option<LogPosition> {
        match record {
            SegmentRecord::Control(control)
                if control.kind == ControlKind::Truncate
                    && self.workspace_error.is_some()
                    && self.base.position < control.point.position
                    && control.point.position < self.tail.position
                    && self.last_truncate_at(control.point.position).is_none() =>
            {
                Some(control.point.position)
            }
            _ => None,
        }
    }

    fn last_truncate_at(&self, position: LogPosition) -> Option<LogPoint> {
        self.last_truncate
            .filter(|point| point.position == position)
    }

    pub(super) fn point_at(&self, position: LogPosition) -> Option<LogPoint> {
        if position == self.base.position {
            return Some(self.base);
        }
        if position == self.tail.position {
            return Some(self.tail);
        }
        let keep = self.runs.partition_point(|run| run.position <= position);
        if keep > 0 && position < self.tail.position {
            return Some(LogPoint {
                position,
                epoch: self.runs[keep - 1].epoch,
            });
        }
        self.last_truncate_at(position)
    }

    pub(super) fn take_workspace_error(&mut self) -> Option<LogError> {
        self.workspace_error.take()
    }

    fn truncate(
        &mut self,
        point: LogPoint,
        uncached_point: Option<LogPoint>,
    ) -> Result<(), LogError> {
        let keep = self
            .runs
            .partition_point(|run| run.position <= point.position);
        let retained = self.point_at(point.position).or(uncached_point);
        require_retained_point(retained, point)?;
        validate_append(
            self.base.position,
            self.tail.position,
            Some(point.position),
            &[],
        )
        .map_err(|error| LogError::Corrupt(error.to_string()))?;
        self.runs.truncate(keep);
        // The retained point stays live until a reset or another truncate.
        self.last_truncate = Some(point);
        self.tail = point;
        Ok(())
    }

    pub(super) fn journal_base(self) -> Result<JournalBase, LogError> {
        if let Some(error) = self.workspace_error {
            return Err(error);
        }
        Ok(JournalBase {
            point: self.tail,
            checkpoint: self.checkpoint,
        })
    }
}
