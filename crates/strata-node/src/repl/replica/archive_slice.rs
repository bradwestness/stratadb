//! Bounded, promise-checked journal reads for the archive uploader.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition};

use super::{ReplError, ReplicaInner, ReplicaState, resync_from_log_inner, sync_meta_inner};
use crate::repl::{LogRecord, MAX_RPC_ENTRIES_WIRE_BYTES};

const MAX_ARCHIVE_READ_ENTRIES: usize = 32;

#[derive(Clone, Copy)]
pub(crate) enum ArchiveReadLimit {
    Applied(LogPosition),
    Staged(LogPoint),
}

impl ReplicaState {
    pub(crate) async fn archive_entries<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
        barrier: LogPosition,
        after: LogPoint,
        limit: ArchiveReadLimit,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        let promised_epoch = sync_meta_inner(log, &mut guard).await?;
        if promised_epoch > epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        if promised_epoch < epoch {
            return Err(ReplError::EpochNotActivated { epoch });
        }

        let through = match limit {
            ArchiveReadLimit::Applied(applied) => applied.min(guard.commit_index),
            ArchiveReadLimit::Staged(target) => {
                verify_staged_range(&guard, epoch, barrier, target)?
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

fn verify_staged_range(
    replica: &ReplicaInner,
    epoch: Epoch,
    barrier: LogPosition,
    target: LogPoint,
) -> Result<LogPosition, ReplError> {
    if replica.point_at(target.position) != Some(target) {
        return Err(ReplError::InvalidRequest(format!(
            "staged archive target {target:?} does not match the local journal"
        )));
    }
    let intact_barrier = replica.entries.get(&barrier).is_some_and(|entry| {
        entry.epoch == epoch
            && LogRecord::decode(&entry.payload)
                .is_ok_and(|record| record == LogRecord::Barrier { epoch })
    });
    if !intact_barrier {
        return Err(ReplError::InvalidRequest(format!(
            "staged archive is missing its barrier at position {} for epoch {}",
            barrier.0, epoch.0
        )));
    }
    Ok(target.position)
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
