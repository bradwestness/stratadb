//! Publishes confirmed partition state and stages updates against its log tail.

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{
    Epoch, LogEntry, LogError, LogPoint, LogPosition, LogRecoveryCheckpoint, LogReplayAnchor,
    LogReplayBase, LogReplayIncarnation,
};

use crate::journal::codec::JournalOp;
use crate::journal::shared_format::{CheckpointRecord, ControlKind, ControlRecord};
use crate::journal::state::{JournalState, validate_append};

use super::super::{JournalEntry, SegmentRecord};

#[derive(Default)]
pub(super) struct PublishedPartitions {
    pub(super) partitions: BTreeMap<u64, AttachedPartition>,
    pub(super) writing_meta: Option<u64>,
    pub(super) changing_replay: BTreeSet<u64>,
    pub(super) fault: Option<String>,
}

pub(super) struct AttachedPartition {
    pub(super) state: JournalState,
    pub(super) attachments: usize,
    reset_count: u64,
    history_revision: u64,
    incarnation: LogReplayIncarnation,
}

impl AttachedPartition {
    pub(super) fn new(state: JournalState) -> Self {
        Self {
            state,
            attachments: 1,
            reset_count: 0,
            history_revision: 0,
            incarnation: LogReplayIncarnation::default(),
        }
    }

    pub(super) fn replay_anchor(&self) -> LogReplayAnchor {
        LogReplayAnchor {
            base: LogReplayBase {
                point: self.state.base,
                context: self.state.replay_context.clone(),
            },
            incarnation: self.incarnation.clone(),
            reset_count: self.reset_count,
        }
    }

    pub(super) fn matches_replay_authority(&self, epoch: Epoch, anchor: &LogReplayAnchor) -> bool {
        self.has_promise(epoch) && self.replay_anchor() == *anchor
    }

    pub(super) fn has_promise(&self, epoch: Epoch) -> bool {
        self.state
            .meta
            .as_ref()
            .is_some_and(|meta| meta.promised_epoch == epoch)
    }

    pub(super) fn history_revision(&self) -> u64 {
        self.history_revision
    }

    pub(super) fn apply_confirmed(&mut self, op: &JournalOp) -> Result<(), LogError> {
        // Compare to the tail immediately before this operation, including any
        // preceding writes in the same durable group.
        let rewrites_suffix = matches!(op, JournalOp::Append { truncate_after: Some(keep), .. }
            if (*keep).max(self.state.base.position) < self.state.last_position);
        self.state.apply_op(op)?;
        if rewrites_suffix {
            self.history_revision = self.history_revision.checked_add(1).ok_or_else(|| {
                LogError::Io("shared partition history revision exhausted".into())
            })?;
        }
        if matches!(op, JournalOp::Reset(_)) {
            self.reset_count = self
                .reset_count
                .checked_add(1)
                .ok_or_else(|| LogError::Io("shared partition reset counter exhausted".into()))?;
        }
        Ok(())
    }
}

impl PublishedPartitions {
    pub(super) fn check_healthy(&self) -> Result<(), LogError> {
        if let Some(fault) = &self.fault {
            return Err(LogError::Io(format!(
                "node journal writer faulted: {fault}"
            )));
        }
        Ok(())
    }

    pub(super) fn attached_partition(
        &self,
        partition_id: u64,
    ) -> Result<&AttachedPartition, LogError> {
        self.check_healthy()?;
        self.partitions
            .get(&partition_id)
            .ok_or_else(|| missing_partition(partition_id))
    }

    pub(super) fn partition(&self, partition_id: u64) -> Result<&JournalState, LogError> {
        self.attached_partition(partition_id)
            .map(|partition| &partition.state)
    }

    pub(super) fn partition_mut(
        &mut self,
        partition_id: u64,
    ) -> Result<&mut JournalState, LogError> {
        self.partitions
            .get_mut(&partition_id)
            .map(|partition| &mut partition.state)
            .ok_or_else(|| missing_partition(partition_id))
    }
}

pub(super) enum StageError {
    Independent(LogError),
    TentativeSequence(LogError),
}

impl From<LogError> for StageError {
    fn from(error: LogError) -> Self {
        Self::Independent(error)
    }
}

/// Tentative tail state for one group commit. Only changed positions need an overlay.
pub(super) struct PartitionTail<'a> {
    confirmed: &'a JournalState,
    base: LogPoint,
    last: LogPosition,
    confirmed_through: Option<LogPosition>,
    suffix: BTreeMap<LogPosition, Epoch>,
    promise: Epoch,
    checkpoint: Option<LogRecoveryCheckpoint>,
}

impl<'a> PartitionTail<'a> {
    pub(super) fn new(state: &'a JournalState) -> Result<Self, LogError> {
        let promise = state
            .meta
            .as_ref()
            .ok_or_else(|| {
                LogError::Io(
                    "save a durable replica promise before changing the partition log".into(),
                )
            })?
            .promised_epoch;
        Ok(Self {
            confirmed: state,
            base: state.base,
            last: state.last_position,
            confirmed_through: Some(state.last_position),
            suffix: BTreeMap::new(),
            promise,
            checkpoint: state.checkpoint,
        })
    }

    pub(super) fn stage(
        &mut self,
        partition_id: u64,
        op: &JournalOp,
        records: &mut Vec<SegmentRecord>,
    ) -> Result<bool, StageError> {
        match op {
            JournalOp::Reset(base) => {
                if base.epoch > self.promise {
                    return Err(LogError::Io(format!(
                        "reset base epoch {} exceeds durable promise {}",
                        base.epoch.0, self.promise.0
                    ))
                    .into());
                }
                let reset = control(ControlKind::Reset, partition_id, self.promise, *base);
                reset.encode()?;
                records.push(reset);
                self.base = *base;
                self.last = base.position;
                self.confirmed_through = None;
                self.suffix.clear();
                self.checkpoint = None;
                Ok(true)
            }
            JournalOp::Append {
                truncate_after,
                entries,
            } => self.append(partition_id, *truncate_after, entries, records),
            JournalOp::RecoveryCheckpoint(checkpoint) => {
                if self.checkpoint == Some(*checkpoint) {
                    return Ok(false);
                }
                records.push(SegmentRecord::Checkpoint(CheckpointRecord {
                    partition_id,
                    checkpoint: *checkpoint,
                }));
                self.checkpoint = Some(*checkpoint);
                Ok(true)
            }
            _ => Err(LogError::Io("unsupported shared journal write operation".into()).into()),
        }
    }

    fn append(
        &mut self,
        partition_id: u64,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
        records: &mut Vec<SegmentRecord>,
    ) -> Result<bool, StageError> {
        let keep = validate_append(self.base.position, self.last, truncate_after, entries)
            .map_err(|error| self.classify_sequence_error(truncate_after, entries, error))?;
        let point = self.point(keep).ok_or_else(|| {
            LogError::Corrupt("shared journal append predecessor is missing".into())
        })?;
        let truncated = keep < self.last;
        let mut pending = Vec::new();
        if truncated {
            pending.push(control(
                ControlKind::Truncate,
                partition_id,
                self.promise,
                point,
            ));
        }

        let mut previous = point;
        for entry in entries {
            pending.push(SegmentRecord::Entry(JournalEntry {
                partition_id,
                prev_epoch: previous.epoch,
                entry: entry.clone(),
            }));
            previous = LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            };
        }
        // An encoding error rejects the entire request, including its truncate.
        for record in &pending {
            record.encode()?;
        }
        records.extend(pending);
        if truncated {
            self.confirmed_through = self.confirmed_through.map(|prior| prior.min(keep));
            self.suffix.retain(|position, _| *position <= keep);
        }
        self.suffix
            .extend(entries.iter().map(|entry| (entry.position, entry.epoch)));
        self.last = previous.position;
        Ok(truncated || !entries.is_empty())
    }

    fn classify_sequence_error(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
        error: LogError,
    ) -> StageError {
        if self.base.position == self.confirmed.base.position
            && self.last == self.confirmed.last_position
        {
            return StageError::Independent(error);
        }

        // An explicit truncate can give both views the same validation result.
        let confirmed = validate_append(
            self.confirmed.base.position,
            self.confirmed.last_position,
            truncate_after,
            entries,
        );
        if same_sequence_error(&error, confirmed) {
            StageError::Independent(error)
        } else {
            StageError::TentativeSequence(error)
        }
    }

    fn point(&self, position: LogPosition) -> Option<LogPoint> {
        if position == self.base.position {
            return Some(self.base);
        }
        self.suffix
            .get(&position)
            .map(|&epoch| LogPoint { position, epoch })
            .or_else(|| {
                self.confirmed_through
                    .filter(|&through| position <= through)
                    .and_then(|_| self.confirmed.point_at(position))
            })
    }
}

fn same_sequence_error(error: &LogError, confirmed: Result<LogPosition, LogError>) -> bool {
    match (error, confirmed) {
        (
            LogError::OutOfOrder { expected, actual },
            Err(LogError::OutOfOrder {
                expected: confirmed_expected,
                actual: confirmed_actual,
            }),
        ) => (*expected, *actual) == (confirmed_expected, confirmed_actual),
        (LogError::Io(reason), Err(LogError::Io(confirmed_reason))) => *reason == confirmed_reason,
        _ => false,
    }
}

pub(super) fn control(
    kind: ControlKind,
    partition_id: u64,
    epoch: Epoch,
    point: LogPoint,
) -> SegmentRecord {
    SegmentRecord::Control(ControlRecord {
        kind,
        partition_id,
        epoch: epoch.max(point.epoch),
        point,
    })
}

pub(super) fn poisoned() -> LogError {
    LogError::Io("node journal published state lock is poisoned".into())
}

pub(super) fn missing_partition(partition_id: u64) -> LogError {
    LogError::Io(format!(
        "partition {partition_id} is not open in the node journal"
    ))
}
