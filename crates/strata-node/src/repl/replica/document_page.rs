//! Local snapshots for maintaining a replica's applied document view.

#[cfg(test)]
mod tests;

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor, LogReplayBase,
};

use super::{ReplicaInner, ReplicaState, resync_from_log_inner, sync_meta_inner};
use crate::repl::ReplError;
use crate::repl::replica_log::resync_from_log_with_anchor_error;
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
        confirm_document_owner(log, &mut guard, owner_epoch).await?;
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

    pub(crate) async fn committed_entry_for_cut(
        &self,
        log: &impl LogDevice,
        owner_epoch: Epoch,
        cut: LogPoint,
        position: LogPosition,
    ) -> Result<Option<(DocumentBoundary, LogEntry)>, ReplError> {
        let mut guard = self.inner.lock().await;
        let resync = resync_from_log_with_anchor_error(log, &mut guard, None, |anchor, error| {
            resync_error(log, anchor, error)
        })
        .await;
        confirm_document_owner(log, &mut guard, owner_epoch).await?;
        resync?;
        if guard.promised_epoch() < owner_epoch {
            return Err(ReplError::EpochNotActivated { epoch: owner_epoch });
        }
        with_document_cut_anchor(log, &mut guard, owner_epoch, |state| {
            select_cut_entry(state, cut, position)
        })
        .await
    }

    /// Rechecks the attachment after replaying a candidate in bounded pages.
    pub(crate) async fn confirm_cut_replay(
        &self,
        log: &impl LogDevice,
        owner_epoch: Epoch,
        boundary: &DocumentBoundary,
    ) -> Result<(), ReplError> {
        let mut guard = self.inner.lock().await;
        with_document_cut_anchor(log, &mut guard, owner_epoch, |state| {
            if state.replay_base != boundary.base || state.reset_count != boundary.reset_count {
                return Err(ReplError::ReplayAnchorChanged);
            }
            Ok(())
        })
        .await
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
                Ok(document_boundary(&guard))
            })?
            .ok_or(ReplError::ReplayAnchorChanged)?
    }
}

fn document_boundary(state: &ReplicaInner) -> DocumentBoundary {
    DocumentBoundary {
        base: state.replay_base.clone(),
        committed: if state.needs_resync() {
            LogPosition(0)
        } else {
            state.commit_index
        },
        reset_count: state.reset_count,
    }
}

fn resync_error(
    log: &impl LogDevice,
    observed: Option<&LogReplayAnchor>,
    error: ReplError,
) -> ReplError {
    // Compare against the anchor used by this attempt. A failed reload can
    // leave the replica cache on an older, already superseded base.
    if matches!(
        log.with_replay_anchor(|anchor| anchor.as_ref() == observed),
        Ok(None | Some(false))
    ) {
        return ReplError::ReplayAnchorChanged;
    }
    error
}

async fn with_document_cut_anchor<T>(
    log: &impl LogDevice,
    state: &mut ReplicaInner,
    owner_epoch: Epoch,
    inspect: impl FnOnce(&ReplicaInner) -> Result<T, ReplError>,
) -> Result<T, ReplError> {
    // Journal trim and promise publication can run independently of the replica mutex.
    let mut selected = None;
    let checked = log.with_promised_replay_anchor(owner_epoch, |anchor| {
        if matches_cut_anchor(state, anchor.as_ref()) {
            selected = Some(inspect(state));
        }
        true
    })?;
    // An in-flight trim can hide a successor promise from the combined guard.
    if checked != Some(true) {
        confirm_document_owner(log, state, owner_epoch).await?;
    }
    selected.ok_or(ReplError::ReplayAnchorChanged)?
}

async fn confirm_document_owner(
    log: &impl LogDevice,
    state: &mut ReplicaInner,
    owner_epoch: Epoch,
) -> Result<(), ReplError> {
    let promised_epoch = sync_meta_inner(log, state).await?;
    if promised_epoch > owner_epoch {
        return Err(ReplError::Fenced { promised_epoch });
    }
    Ok(())
}

fn matches_cut_anchor(state: &ReplicaInner, anchor: Option<&LogReplayAnchor>) -> bool {
    state.replay_incarnation.as_ref() == anchor.map(|anchor| &anchor.incarnation)
        && anchor.is_none_or(|anchor| state.matches_replay_anchor(anchor))
}

fn select_cut_entry(
    state: &ReplicaInner,
    cut: LogPoint,
    position: LogPosition,
) -> Result<Option<(DocumentBoundary, LogEntry)>, ReplError> {
    if state.replay_point().position >= cut.position || position > state.commit_index {
        return Ok(None);
    }
    if state.point_at(cut.position) != Some(cut) {
        return Err(ReplError::ReplayAnchorChanged);
    }
    let entry = state
        .entries
        .get(&position)
        .ok_or(ReplError::ReplayAnchorChanged)?;
    Ok(Some((document_boundary(state), entry.clone())))
}
