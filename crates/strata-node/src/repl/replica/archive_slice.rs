//! Bounded, promise-checked journal reads for the archive uploader.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor};

use crate::coord::PartitionHead;

use super::{ReplError, ReplicaInner, ReplicaState, sync_meta_inner};
use crate::repl::replica_log::resync_from_log_with_anchor_error;
use crate::repl::replica_replay::resync_anchor;
use crate::repl::{LogRecord, MAX_RPC_ENTRIES_WIRE_BYTES};

const MAX_ARCHIVE_READ_ENTRIES: usize = 32;

#[derive(Clone, Copy)]
pub(crate) enum ArchiveReadLimit<'a> {
    Applied(LogPosition),
    Staged {
        target: LogPoint,
        head: &'a PartitionHead,
    },
}

impl ReplicaState {
    pub(in crate::repl) async fn protect_reclaimed_staged_barrier(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
        barrier: LogPosition,
        cut: LogPoint,
    ) -> Result<(), ReplError> {
        let mut state = self.inner.lock().await;
        let anchor = staged_startup_anchor(&state, head, barrier)
            .filter(|anchor| anchor.base.point == cut)
            .cloned()
            .ok_or(ReplError::ReplayAnchorChanged)?;
        resync_archive(log, &mut state, head.epoch, Some(&anchor)).await?;
        refresh_archive_promise(log, &mut state, head.epoch).await?;
        verify_staged_range(log, &mut state, head, barrier, cut).await?;
        state
            .pending_reclaimed_cuts
            .barrier
            .protect_staged(head.epoch)
    }

    pub(crate) async fn archive_entries<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
        barrier: LogPosition,
        after: LogPoint,
        limit: ArchiveReadLimit<'_>,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let mut guard = self.inner.lock().await;
        let expected = match limit {
            ArchiveReadLimit::Staged { head, .. } => {
                staged_startup_anchor(&guard, head, barrier).cloned()
            }
            ArchiveReadLimit::Applied(_) => None,
        };
        resync_archive(log, &mut guard, epoch, expected.as_ref()).await?;
        let promised_epoch = refresh_archive_promise(log, &mut guard, epoch).await?;
        if promised_epoch < epoch {
            return Err(ReplError::EpochNotActivated { epoch });
        }

        let through = match limit {
            ArchiveReadLimit::Applied(applied) => applied.min(guard.commit_index),
            ArchiveReadLimit::Staged { target, head } => {
                verify_staged_range(log, &mut guard, head, barrier, target).await?;
                target.position
            }
        };
        if guard.point_at(after.position) != Some(after) {
            return Err(ReplError::InvalidRequest(format!(
                "archive predecessor {after:?} does not match the local journal"
            )));
        }
        read_range(&guard, after.position, through)
    }
}

async fn resync_archive(
    log: &impl LogDevice,
    replica: &mut ReplicaInner,
    epoch: Epoch,
    expected: Option<&LogReplayAnchor>,
) -> Result<(), ReplError> {
    let mut same_attachment = None;
    let result = resync_from_log_with_anchor_error(log, replica, expected, |observed, error| {
        same_attachment = expected.map(|anchor| {
            observed.is_some_and(|current| current.incarnation == anchor.incarnation)
        });
        error
    })
    .await;
    if let (Err(error), Some(anchor)) = (&result, expected) {
        match same_attachment {
            Some(true) => {
                refresh_archive_promise(log, replica, epoch).await?;
                // A tail page can race a reset. Preserve a mismatch the first check confirmed.
                if !matches!(error, ReplError::ReplayAnchorChanged)
                    && resync_anchor(log, true)?.as_ref() != Some(anchor)
                {
                    return Err(ReplError::ReplayAnchorChanged);
                }
            }
            None if matches!(error, ReplError::ReplayAnchorUnavailable) => {
                check_unconfirmed_archive_promise(log, replica, epoch, anchor).await?;
            }
            _ => {}
        }
    }
    result
}

async fn check_unconfirmed_archive_promise(
    log: &impl LogDevice,
    replica: &mut ReplicaInner,
    epoch: Epoch,
    expected: &LogReplayAnchor,
) -> Result<(), ReplError> {
    // A busy initial guard could belong to a different attachment. Confirm the
    // attachment together with the higher durable promise before merging metadata.
    let Some((current, metadata)) = log.read_replay_metadata().await? else {
        return Ok(());
    };
    if current.incarnation != expected.incarnation {
        return Err(ReplError::ReplayAnchorChanged);
    }
    if let Some(metadata) = metadata.filter(|meta| meta.promised_epoch > epoch) {
        replica.observe_durable_meta(&metadata);
        return Err(ReplError::Fenced {
            promised_epoch: replica.promised_epoch(),
        });
    }
    if &current != expected {
        return Err(ReplError::ReplayAnchorChanged);
    }
    Ok(())
}

async fn verify_staged_range(
    log: &impl LogDevice,
    replica: &mut ReplicaInner,
    head: &PartitionHead,
    barrier: LogPosition,
    target: LogPoint,
) -> Result<(), ReplError> {
    if replica.point_at(target.position) != Some(target) {
        return Err(ReplError::InvalidRequest(format!(
            "staged archive target {target:?} does not match the local journal"
        )));
    }
    let epoch = head.epoch;
    let intact = replica.entries.get(&barrier).is_some_and(|entry| {
        entry.epoch == epoch
            && LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch })
    });
    if intact {
        return Ok(());
    }
    let Some(anchor) = staged_startup_anchor(replica, head, barrier) else {
        return Err(ReplError::InvalidRequest(format!(
            "staged archive is missing its barrier at position {} for epoch {}",
            barrier.0, epoch.0
        )));
    };

    let mut anchor_changed = false;
    let checked = log.with_promised_replay_anchor(epoch, |current| {
        anchor_changed = current.as_ref() != Some(anchor);
        !anchor_changed
    })?;
    if checked == Some(true) {
        return Ok(());
    }

    // Promise publication can race the first metadata read and the combined guard.
    refresh_archive_promise(log, replica, epoch).await?;
    Err(if anchor_changed {
        ReplError::ReplayAnchorChanged
    } else {
        ReplError::ReplayAnchorUnavailable
    })
}

fn staged_startup_anchor<'a>(
    replica: &'a ReplicaInner,
    head: &PartitionHead,
    barrier: LogPosition,
) -> Option<&'a LogReplayAnchor> {
    let point = LogPoint {
        position: barrier,
        epoch: head.epoch,
    };
    replica
        .reclaimed_owner_startup
        .as_ref()
        .and_then(|proof| proof.staged_read_anchor(replica, head, point))
}

async fn refresh_archive_promise(
    log: &impl LogDevice,
    replica: &mut ReplicaInner,
    epoch: Epoch,
) -> Result<Epoch, ReplError> {
    let promised_epoch = sync_meta_inner(log, replica).await?;
    if promised_epoch > epoch {
        return Err(ReplError::Fenced { promised_epoch });
    }
    Ok(promised_epoch)
}

fn read_range(
    replica: &ReplicaInner,
    after: LogPosition,
    through: LogPosition,
) -> Result<Vec<LogEntry>, ReplError> {
    if after >= through {
        return Ok(Vec::new());
    }
    // `after < through` leaves room to advance once.
    let next = LogPosition(after.0 + 1);
    let entries = replica.collect_bounded_range(
        next,
        Some(through),
        MAX_ARCHIVE_READ_ENTRIES,
        MAX_RPC_ENTRIES_WIRE_BYTES,
    )?;
    if entries.is_empty() {
        return Err(ReplError::Codec(format!(
            "archive is missing journal position {}",
            next.0
        )));
    }
    let mut expected = Some(next.0);
    for entry in &entries {
        if expected != Some(entry.position.0) {
            return Err(ReplError::Codec(format!(
                "archive journal is not contiguous at position {}",
                entry.position.0
            )));
        }
        expected = entry.position.0.checked_add(1);
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::memory::MemoryLogDevice;
    use strata_substrate::{Epoch, LogEntry, LogPoint, LogPosition};

    use crate::repl::{AppendRequest, LogRecord, ProbeRequest, ReplicaState};

    #[tokio::test]
    async fn read_all_slice_returns_uncommitted_entries_beyond_commit_index() {
        let log = MemoryLogDevice::new();
        let replica = ReplicaState::open("p0", &log).await.unwrap();
        let _ = replica
            .handle_probe(
                &log,
                &ProbeRequest {
                    partition_id: "p0".into(),
                    epoch: Epoch(1),
                    entries_after: LogPosition(0),
                    max_entries: 0,
                },
            )
            .await
            .unwrap();
        let entries = vec![
            LogEntry {
                position: LogPosition(1),
                epoch: Epoch(1),
                payload: LogRecord::Barrier { epoch: Epoch(1) }.encode().unwrap(),
            },
            LogEntry {
                position: LogPosition(2),
                epoch: Epoch(1),
                payload: LogRecord::Data {
                    payload: Bytes::from_static(b"e2"),
                }
                .encode()
                .unwrap(),
            },
        ];
        // Append 2 entries with leader_commit at position 1 so position 2 is uncommitted.
        let _ = replica
            .handle_append(
                &log,
                &AppendRequest {
                    partition_id: "p0".into(),
                    epoch: Epoch(1),
                    prev: LogPoint {
                        position: LogPosition(0),
                        epoch: Epoch(0),
                    },
                    entries,
                    leader_commit: LogPosition(1),
                    catchup_target: None,
                },
            )
            .await
            .unwrap();

        let committed = replica
            .read_committed_slice(&log, "p0", Epoch(1), LogPosition(1), 10, 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(committed.entries.len(), 1);
        assert_eq!(committed.entries[0].position, LogPosition(1));

        let all = replica
            .read_all_slice(&log, "p0", Epoch(1), LogPosition(1), 10, 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(all.entries.len(), 2);
        assert_eq!(all.entries[1].position, LogPosition(2));
        assert!(all.reached_tip);
    }
}
