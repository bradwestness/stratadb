//! Proves sealed replay overlap against confirmed journal bytes.

use strata_substrate::{LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor};

use super::{ReplicaInner, ReplicaState, sync_meta_inner};
use crate::repl::replica_replay::confirmed_anchor;
use crate::repl::{FencedRestoreError, ReplError};

const OVERLAP_PAGE_ENTRIES: usize = 32;

impl ReplicaState {
    /// Checks the staged barrier and the absence of a trailing entry in a confirmed view.
    pub(in crate::repl) async fn verify_sealed_replay_tip(
        &self,
        log: &impl LogDevice,
        barrier: &LogEntry,
        attachment: Option<&LogReplayAnchor>,
    ) -> Result<(), FencedRestoreError> {
        let mut state = self.inner.lock().await;
        if state.needs_resync() || state.last_point().position != barrier.position {
            return Err(FencedRestoreError::TipChanged);
        }
        let entries = read_confirmed_replay(log, &state, barrier.position, 2).await?;
        if entries.first() != Some(barrier) || state.entries.get(&barrier.position) != Some(barrier)
        {
            return Err(ReplError::ReplayEntryMismatch(barrier.position).into());
        }
        if entries.len() != 1 {
            return Err(FencedRestoreError::TipChanged);
        }
        verify_replay_attachment(log, &state)?;
        let promised_epoch = sync_meta_inner(log, &mut state).await?;
        if promised_epoch > barrier.epoch {
            return Err(ReplError::Fenced { promised_epoch }.into());
        }
        if let Some(expected) = attachment
            && confirmed_anchor(log)?.as_ref() != Some(expected)
        {
            return Err(ReplError::ReplayAnchorChanged.into());
        }
        Ok(())
    }

    /// The seal checks compare against the cache. Bind those comparisons to the
    /// confirmed retained prefix without retaining the sealed overlap in memory.
    pub(in crate::repl) async fn verify_retained_replay_prefix(
        &self,
        log: &impl LogDevice,
        anchor: LogPoint,
    ) -> Result<(), FencedRestoreError> {
        self.visit_retained_replay_prefix(log, anchor, |_| {}).await
    }

    /// Visits retained journal bytes after the replay base while verifying them
    /// against the replica cache and the attached durable replay view.
    pub(in crate::repl) async fn visit_retained_replay_prefix(
        &self,
        log: &impl LogDevice,
        anchor: LogPoint,
        visit: impl FnMut(&LogEntry) + Send,
    ) -> Result<(), FencedRestoreError> {
        let state = self.inner.lock().await;
        if state.needs_resync() || state.point_at(anchor.position) != Some(anchor) {
            return Err(FencedRestoreError::Anchor(anchor));
        }
        visit_durable_overlap(
            log,
            &state,
            state.replay_point().position,
            anchor.position,
            visit,
        )
        .await?;
        Ok(())
    }

    pub(in crate::repl) async fn verify_replay_committed_overlap(
        &self,
        log: &impl LogDevice,
        anchor: LogPoint,
        through: LogPoint,
        entries: &[LogEntry],
    ) -> Result<(), FencedRestoreError> {
        let state = self.inner.lock().await;
        if state.needs_resync() || state.point_at(anchor.position) != Some(anchor) {
            return Err(FencedRestoreError::Anchor(anchor));
        }
        let committed = state.commit_index;
        let start = anchor.position.0.saturating_add(1);
        let count = usize::try_from(committed.0.saturating_sub(anchor.position.0));
        let incomplete = || FencedRestoreError::IncompleteRange {
            required: committed,
            actual: through.position,
        };
        if committed > through.position {
            return Err(incomplete());
        }
        let overlap = entries
            .get(..count.map_err(|_| incomplete())?)
            .ok_or_else(incomplete)?;
        for (position, entry) in (start..=committed.0).map(LogPosition).zip(overlap) {
            if entry.position != position || state.entries.get(&position) != Some(entry) {
                return Err(FencedRestoreError::CommittedOverlap(position));
            }
        }
        match verify_durable_overlap(log, &state, anchor.position, committed).await {
            Ok(()) => Ok(()),
            Err(ReplError::ReplayEntryMismatch(position)) => {
                Err(FencedRestoreError::CommittedOverlap(position))
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// The caller holds the replica lock while comparing confirmed entries with the cache.
pub(super) async fn verify_durable_overlap(
    log: &impl LogDevice,
    state: &ReplicaInner,
    after: LogPosition,
    through: LogPosition,
) -> Result<(), ReplError> {
    visit_durable_overlap(log, state, after, through, |_| {}).await
}

async fn visit_durable_overlap(
    log: &impl LogDevice,
    state: &ReplicaInner,
    mut after: LogPosition,
    through: LogPosition,
    mut visit: impl FnMut(&LogEntry) + Send,
) -> Result<(), ReplError> {
    while after < through {
        let start = LogPosition(after.0 + 1);
        let count = usize::try_from(through.0 - after.0)
            .unwrap_or(OVERLAP_PAGE_ENTRIES)
            .min(OVERLAP_PAGE_ENTRIES);
        let entries = read_confirmed_replay(log, state, start, count).await?;
        if entries.is_empty() || entries.len() > count {
            return Err(ReplError::ReplayEntryMismatch(start));
        }
        for durable in entries {
            let expected = LogPosition(after.0 + 1);
            if durable.position != expected || state.entries.get(&expected) != Some(&durable) {
                return Err(ReplError::ReplayEntryMismatch(expected));
            }
            visit(&durable);
            after = expected;
        }
    }
    verify_replay_attachment(log, state)
}

/// Rejects confirmed entries beyond the cached tip before sealed replay truncates the tail.
pub(super) async fn verify_no_durable_suffix(
    log: &impl LogDevice,
    state: &ReplicaInner,
    tip: LogPosition,
) -> Result<(), ReplError> {
    if let Some(start) = tip.0.checked_add(1).map(LogPosition)
        && let Some(entry) = read_confirmed_replay(log, state, start, 1).await?.first()
    {
        return Err(ReplError::ReplayEntryMismatch(entry.position));
    }
    verify_replay_attachment(log, state)
}

async fn read_confirmed_replay(
    log: &impl LogDevice,
    state: &ReplicaInner,
    from: LogPosition,
    count: usize,
) -> Result<Vec<LogEntry>, ReplError> {
    let page = log.read_replay_view(from, count).await?;
    if page.base != state.replay_base {
        return Err(ReplError::ReplayAnchorChanged);
    }
    Ok(page.entries)
}

fn verify_replay_attachment(log: &impl LogDevice, state: &ReplicaInner) -> Result<(), ReplError> {
    let current = log.with_replay_anchor(|live| {
        state.replay_incarnation.as_ref() == live.as_ref().map(|anchor| &anchor.incarnation)
            && live
                .as_ref()
                .is_none_or(|anchor| state.matches_replay_anchor(anchor))
    })?;
    if current != Some(true) {
        return Err(ReplError::ReplayAnchorChanged);
    }
    Ok(())
}
