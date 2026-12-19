//! Rebuilds a partition view from verified records after its most recent reset.

use strata_substrate::{Epoch, LogError, LogPoint};

use crate::journal::codec::JournalOp;
use crate::journal::shared_format::ControlKind;
use crate::journal::state::JournalState;

use super::super::{NodeJournal, SegmentRecord};

pub(super) fn recover(
    journal: &mut NodeJournal,
    partition_id: u64,
) -> Result<JournalState, LogError> {
    let saved = journal.load_trimmed_base(partition_id)?;
    let replay_context = saved.and_then(|(_, context)| context.cloned());
    let saved = saved.map(|(base, _)| base);
    let base = saved.map_or_else(LogPoint::default, |saved| saved.point);
    let mut state = JournalState {
        meta: journal.load_replica_meta(partition_id)?,
        base,
        last_position: base.position,
        checkpoint: saved.and_then(|saved| saved.checkpoint),
        replay_context,
        ..JournalState::default()
    };
    if state.meta.is_some() {
        // The writer and directory lock keep the confirmed record stream stable across scans.
        replay_confirmed(&mut state, |visit| {
            journal.visit_partition(partition_id, visit)
        })?;
    } else if saved.is_some() {
        return Err(LogError::Corrupt(format!(
            "missing replica promise for trimmed shared journal partition {partition_id}"
        )));
    } else if journal.has_partition_binding(partition_id)? {
        journal.visit_partition(partition_id, |record| {
            require_bootstrap_reset(partition_id, &record)
        })?;
    }
    Ok(state)
}

fn require_bootstrap_reset(partition_id: u64, record: &SegmentRecord) -> Result<(), LogError> {
    // First-promise publication can be interrupted after appending an empty
    // reset. No other records can be confirmed until the promise is durable.
    if matches!(record, SegmentRecord::Control(control)
        if control.kind == ControlKind::Reset && control.point == LogPoint::default())
    {
        return Ok(());
    }
    Err(LogError::Corrupt(format!(
        "missing replica promise for bound shared journal partition {partition_id} with confirmed history"
    )))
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
                require_retained_point(state.point_at(control.point.position), control.point)?;
                JournalOp::Append {
                    truncate_after: Some(control.point.position),
                    entries: Vec::new(),
                }
            }
        },
        SegmentRecord::Checkpoint(record) => JournalOp::RecoveryCheckpoint(record.checkpoint),
        SegmentRecord::Entry(entry) => {
            require_predecessor(state.point_at(state.last_position), entry.prev_epoch)?;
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

pub(in crate::journal::shared_segment) fn require_predecessor(
    point: Option<LogPoint>,
    prev_epoch: Epoch,
) -> Result<(), LogError> {
    if point.is_none_or(|point| point.epoch != prev_epoch) {
        return Err(LogError::Corrupt(
            "shared journal entry predecessor epoch does not match".into(),
        ));
    }
    Ok(())
}

pub(in crate::journal::shared_segment) fn require_retained_point(
    point: Option<LogPoint>,
    retained: LogPoint,
) -> Result<(), LogError> {
    if point != Some(retained) {
        return Err(LogError::Corrupt(
            "shared journal truncate does not match its retained point".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};

    use super::super::state::control;
    use crate::journal::shared_segment::JournalEntry;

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
    #[tokio::test]
    async fn bound_partition_retries_after_confirming_the_first_promise_reset() {
        use strata_substrate::{LogDevice, ReplicaMeta};
        use tempfile::TempDir;

        use crate::journal::JournalConfig;
        use crate::journal::shared_segment::PartitionJournal;

        let dir = TempDir::new().unwrap();
        let config = JournalConfig::default();
        drop(PartitionJournal::open_bound(dir.path(), config, 7, "p7").unwrap());
        let mut journal = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
        journal
            .append(&[control(
                ControlKind::Reset,
                7,
                Epoch(4),
                LogPoint::default(),
            )])
            .unwrap();
        drop(journal);

        let partition = PartitionJournal::open_bound(dir.path(), config, 7, "p7").unwrap();
        assert_eq!(partition.load_meta().await.unwrap(), None);
        let promise = ReplicaMeta {
            promised_epoch: Epoch(5),
            ..ReplicaMeta::default()
        };
        partition.save_meta(&promise).await.unwrap();
        drop(partition);
        let partition = PartitionJournal::open_bound(dir.path(), config, 7, "p7").unwrap();
        assert_eq!(partition.load_meta().await.unwrap(), Some(promise));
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
