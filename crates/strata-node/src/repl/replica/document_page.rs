//! Local snapshots for maintaining a replica's applied document view.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayBase};

use super::{ReplicaState, resync_from_log_inner, sync_meta_inner};
use crate::repl::ReplError;
use crate::repl::rpc::{MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES};

pub(crate) struct DocumentBoundary {
    pub(crate) base: Option<LogReplayBase>,
    pub(crate) committed: LogPosition,
    pub(crate) reset_count: u64,
}

impl ReplicaState {
    /// Installs a prepared base while its replay anchor and local commit are stable.
    pub(crate) async fn install_committed_document_base(
        &self,
        device: &impl LogDevice,
        expected: &DocumentBoundary,
        covered: LogPosition,
        covered_epoch: Option<Epoch>,
        install: impl FnOnce() -> bool,
    ) -> Result<bool, ReplError> {
        let guard = self.inner.lock().await;
        if guard.needs_resync()
            || guard.commit_index < covered
            || guard.replay_base != expected.base
            || guard.reset_count != expected.reset_count
        {
            return Ok(false);
        }
        if let Some(epoch) = covered_epoch
            && guard.point_at(covered)
                != Some(LogPoint {
                    position: covered,
                    epoch,
                })
        {
            return Ok(false);
        }
        Ok(device
            .with_replay_anchor(|anchor| {
                anchor
                    .as_ref()
                    .is_none_or(|anchor| guard.matches_replay_anchor(anchor))
                    && install()
            })?
            .unwrap_or(false))
    }

    pub(crate) async fn committed_document_entry<L: LogDevice>(
        &self,
        log: &L,
        owner_epoch: Epoch,
        point: LogPoint,
    ) -> Result<Option<LogEntry>, ReplError> {
        let mut guard = self.inner.lock().await;
        let resync = resync_from_log_inner(log, &mut guard).await;
        let promised_epoch = sync_meta_inner(log, &mut guard).await?;
        if promised_epoch > owner_epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        resync?;
        if point.position > guard.commit_index {
            return Ok(None);
        }
        Ok(guard
            .entries
            .get(&point.position)
            .filter(|entry| entry.epoch == point.epoch)
            .cloned())
    }

    pub(crate) async fn committed_document_page(
        &self,
        after: LogPosition,
        through: Option<LogPosition>,
        reset_count: u64,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let log = self.inner.lock().await;
        if log.reset_count != reset_count {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let end = through.map_or(log.commit_index, |target| target.min(log.commit_index));
        if log.needs_resync() || after >= end {
            return Ok(Vec::new());
        }
        if after < log.replay_point().position {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let from = LogPosition(after.0 + 1);
        let entries = log.collect_bounded_range(
            from,
            Some(end),
            MAX_ENTRIES_PER_RPC,
            MAX_RPC_ENTRIES_WIRE_BYTES,
        )?;
        if entries.first().is_none_or(|entry| entry.position != from) {
            return Err(ReplError::Codec(format!(
                "missing committed replica document entry at position {}",
                from.0
            )));
        }
        Ok(entries)
    }

    pub(crate) async fn document_boundary(
        &self,
        device: &impl LogDevice,
    ) -> Result<DocumentBoundary, ReplError> {
        let guard = self.inner.lock().await;
        device
            .with_replay_anchor(|anchor| {
                if anchor
                    .as_ref()
                    .is_some_and(|anchor| !guard.matches_replay_anchor(anchor))
                {
                    return Err(ReplError::ReplayAnchorChanged);
                }
                Ok(DocumentBoundary {
                    base: guard.replay_base.clone(),
                    committed: if guard.needs_resync() {
                        LogPosition(0)
                    } else {
                        guard.commit_index
                    },
                    reset_count: guard.reset_count,
                })
            })?
            .ok_or(ReplError::ReplayAnchorChanged)?
    }
}
