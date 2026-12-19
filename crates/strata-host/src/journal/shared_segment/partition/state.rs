//! Stages partition operations against the confirmed tail and replays durable records.

use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogEntry, LogError, LogPoint, LogPosition};

use crate::journal::codec::JournalOp;
use crate::journal::shared_format::{ControlKind, ControlRecord};
use crate::journal::state::{JournalState, validate_append};

use super::super::{JournalEntry, NodeJournal, SegmentRecord};

#[derive(Default)]
pub(super) struct PublishedPartitions {
    pub(super) partitions: BTreeMap<u64, AttachedPartition>,
    pub(super) writing_meta: Option<u64>,
    pub(super) fault: Option<String>,
}

pub(super) struct AttachedPartition {
    pub(super) state: JournalState,
    pub(super) attachments: usize,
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

    pub(super) fn partition(&self, partition_id: u64) -> Result<&JournalState, LogError> {
        self.check_healthy()?;
        self.partitions
            .get(&partition_id)
            .map(|partition| &partition.state)
            .ok_or_else(|| missing_partition(partition_id))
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

pub(super) fn recover(
    journal: &mut NodeJournal,
    partition_id: u64,
) -> Result<JournalState, LogError> {
    let mut state = JournalState {
        meta: journal.load_replica_meta(partition_id)?,
        ..JournalState::default()
    };
    if state.meta.is_some() {
        // The writer and directory lock keep the confirmed record stream stable across scans.
        replay_confirmed(&mut state, |visit| {
            journal.visit_partition(partition_id, visit)
        })?;
    }
    Ok(state)
}

type ReplayVisitor<'a> = dyn FnMut(SegmentRecord) -> Result<(), LogError> + 'a;

fn replay_confirmed(
    state: &mut JournalState,
    mut scan: impl FnMut(&mut ReplayVisitor<'_>) -> Result<(), LogError>,
) -> Result<(), LogError> {
    // Verify the full physical history before retaining any entries. Track the
    // reset by scan order since positions can repeat across incarnations.
    let mut records_seen = 0_u128;
    let mut skip = 0;
    let mut reset = None;
    scan(&mut |record| {
        records_seen += 1;
        if let SegmentRecord::Control(control) = record
            && control.kind == ControlKind::Reset
        {
            reset = Some(control);
            skip = records_seen;
        }
        Ok(())
    })?;

    if let Some(reset) = reset {
        replay(state, SegmentRecord::Control(reset))?;
    }
    if skip == records_seen {
        return Ok(());
    }
    scan(&mut |record| {
        if skip > 0 {
            skip -= 1;
            return Ok(());
        }
        replay(state, record)
    })
}

fn replay(state: &mut JournalState, record: SegmentRecord) -> Result<(), LogError> {
    let op = match record {
        SegmentRecord::Control(control) => match control.kind {
            ControlKind::Reset => JournalOp::Reset(control.point),
            ControlKind::Truncate => {
                if state_point(state, control.point.position) != Some(control.point) {
                    return Err(LogError::Corrupt(
                        "shared journal truncate does not match its retained point".into(),
                    ));
                }
                JournalOp::Append {
                    truncate_after: Some(control.point.position),
                    entries: Vec::new(),
                }
            }
        },
        SegmentRecord::Entry(entry) => {
            if state_point(state, state.last_position)
                .is_none_or(|point| point.epoch != entry.prev_epoch)
            {
                return Err(LogError::Corrupt(
                    "shared journal entry predecessor epoch does not match".into(),
                ));
            }
            JournalOp::Append {
                truncate_after: None,
                entries: vec![entry.entry],
            }
        }
    };
    state
        .apply_op(&op)
        .map_err(|error| LogError::Corrupt(error.to_string()))?;
    Ok(())
}

fn state_point(state: &JournalState, position: LogPosition) -> Option<LogPoint> {
    if position == state.base.position {
        return Some(state.base);
    }
    state.entries.get(&position).map(|entry| LogPoint {
        position,
        epoch: entry.epoch,
    })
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
                let reset = control(ControlKind::Reset, partition_id, self.promise, *base);
                reset.encode()?;
                records.push(reset);
                self.base = *base;
                self.last = base.position;
                self.confirmed_through = None;
                self.suffix.clear();
                Ok(true)
            }
            JournalOp::Append {
                truncate_after,
                entries,
            } => self.append(partition_id, *truncate_after, entries, records),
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
                    .and_then(|_| state_point(self.confirmed, position))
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;

    use super::*;

    fn entry(position: u64, prev_epoch: u64, payload: Bytes) -> SegmentRecord {
        SegmentRecord::Entry(JournalEntry {
            partition_id: 7,
            prev_epoch: Epoch(prev_epoch),
            entry: LogEntry {
                position: LogPosition(position),
                epoch: Epoch(4),
                payload,
            },
        })
    }

    #[test]
    fn replay_releases_discarded_payloads_before_reading_the_next_record() {
        let base = LogPoint {
            position: LogPosition(6),
            epoch: Epoch(4),
        };
        for has_suffix in [false, true] {
            let mut state = JournalState::default();
            replay_confirmed(&mut state, |visit| {
                visit(control(
                    ControlKind::Reset,
                    7,
                    Epoch(4),
                    LogPoint::default(),
                ))?;
                for position in 1..=4 {
                    let owner = Arc::<[u8]>::from(&b"x"[..]);
                    let payload = Bytes::from_owner(Arc::clone(&owner));
                    visit(entry(position, if position == 1 { 0 } else { 4 }, payload))?;
                    assert_eq!(Arc::strong_count(&owner), 1, "retained position {position}");
                }
                visit(control(ControlKind::Reset, 7, Epoch(4), base))?;
                if has_suffix {
                    visit(entry(7, 4, Bytes::from_static(b"live")))?;
                }
                Ok(())
            })
            .unwrap();

            assert_eq!(state.base, base);
            assert_eq!(state.entries.len(), usize::from(has_suffix));
            assert_eq!(
                state.last_position,
                LogPosition(if has_suffix { 7 } else { 6 })
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn replay_checks_extent_digests_before_a_confirmed_reset() {
        use std::fs::{self, OpenOptions};
        use std::num::NonZeroU64;
        use std::os::unix::fs::{FileExt, PermissionsExt};

        use strata_node::repl::LogRecord;
        use strata_substrate::ReplicaMeta;
        use tempfile::TempDir;

        use crate::journal::shared_segment::{
            header::HEADER_BYTES, segment_path, write_sealed_segment,
        };

        let dir = TempDir::new().unwrap();
        let sequence = NonZeroU64::MIN;
        let payload = LogRecord::Barrier { epoch: Epoch(4) }.encode().unwrap();
        let before_reset = entry(1, 0, payload.clone());
        write_sealed_segment(dir.path(), sequence, [before_reset], 1024).unwrap();
        let mut journal = NodeJournal::open(dir.path(), 1024).unwrap();
        journal
            .save_replica_meta(
                7,
                &ReplicaMeta {
                    promised_epoch: Epoch(4),
                    ..ReplicaMeta::default()
                },
            )
            .unwrap();
        journal
            .append(&[control(
                ControlKind::Reset,
                7,
                Epoch(4),
                LogPoint::default(),
            )])
            .unwrap();
        drop(journal);

        // Substitute a valid frame of the same size while leaving the sealed index in place.
        let replacement = entry(1, 2, payload).encode().unwrap();
        let path = segment_path(dir.path(), sequence);
        let permissions = fs::metadata(&path).unwrap().permissions();
        fs::set_permissions(
            &path,
            fs::Permissions::from_mode(permissions.mode() | 0o200),
        )
        .unwrap();
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&replacement, HEADER_BYTES as u64)
            .unwrap();
        fs::set_permissions(&path, permissions).unwrap();
        drop(file);

        let mut reopened = NodeJournal::open(dir.path(), 1024).unwrap();
        assert!(matches!(
            recover(&mut reopened, 7),
            Err(LogError::Corrupt(message)) if message.contains("extent digest mismatch")
        ));
    }
}
