//! Reconstructs the replica index from confirmed journal pages.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayAnchor, LogReplayBase,
    MAX_LOG_REPLAY_CONTEXT_BYTES,
};

use super::error::ReplError;
use super::replica_log::{JournalResync, ReplicaInner, sync_meta_inner};

const PAGE_SIZE: usize = 1024;

pub(super) fn confirmed_anchor(log: &impl LogDevice) -> Result<Option<LogReplayAnchor>, ReplError> {
    resync_anchor(log, false)
}

pub(super) fn resync_anchor(
    log: &impl LogDevice,
    bound_to_startup: bool,
) -> Result<Option<LogReplayAnchor>, ReplError> {
    log.with_replay_anchor(std::convert::identity)?
        .ok_or(if bound_to_startup {
            ReplError::ReplayAnchorUnavailable
        } else {
            ReplError::ReplayAnchorChanged
        })
}

pub(crate) async fn resync_from_log_inner<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
) -> Result<(), ReplError> {
    resync_from_log_with_anchor_error(log, guard, None, |_, error| error).await
}

/// Returns false when the initial replay view is temporarily busy.
pub(super) async fn try_resync_from_log_inner(
    log: &impl LogDevice,
    guard: &mut ReplicaInner,
) -> Result<bool, ReplError> {
    let Some(anchor) = read_resync_anchor(log, guard).await? else {
        return Ok(false);
    };
    resync_replay(log, guard, anchor.as_ref()).await?;
    Ok(true)
}

pub(super) async fn resync_from_log_with_anchor_error(
    log: &impl LogDevice,
    guard: &mut ReplicaInner,
    expected: Option<&LogReplayAnchor>,
    map_error: impl FnOnce(Option<&LogReplayAnchor>, ReplError) -> ReplError,
) -> Result<(), ReplError> {
    let anchor = read_resync_anchor(log, guard)
        .await?
        .ok_or(if expected.is_some() {
            ReplError::ReplayAnchorUnavailable
        } else {
            ReplError::ReplayAnchorChanged
        })?;
    // Pass along the observed anchor so callers can distinguish a reset from reattachment.
    if expected.is_some()
        && anchor.as_ref() != expected
        && !anchor
            .as_ref()
            .is_some_and(|observed| guard.admits_staged_replacement(observed))
    {
        return Err(map_error(anchor.as_ref(), ReplError::ReplayAnchorChanged));
    }
    resync_replay(log, guard, anchor.as_ref())
        .await
        .map_err(|error| map_error(anchor.as_ref(), error))
}

async fn read_resync_anchor(
    log: &impl LogDevice,
    guard: &ReplicaInner,
) -> Result<Option<Option<LogReplayAnchor>>, ReplError> {
    if guard.needs_resync() {
        // Serialize behind any queued append or metadata write from the cancelled operation.
        log.append(None, &[]).await?;
    }
    Ok(log.with_replay_anchor(std::convert::identity)?)
}

async fn resync_replay(
    log: &impl LogDevice,
    guard: &mut ReplicaInner,
    anchor: Option<&LogReplayAnchor>,
) -> Result<(), ReplError> {
    reconcile_replay_anchor(log, guard, anchor).await?;
    if !guard.needs_resync() {
        return Ok(());
    }
    if let JournalResync::Tail(from) = guard.resync {
        reconcile_tail(log, guard, from).await?;
        guard.resync = JournalResync::Metadata;
    }
    sync_meta_inner(log, guard).await?;
    guard.resync = JournalResync::Clean;
    Ok(())
}

pub(super) async fn with_cutover_anchor<T>(
    log: &impl LogDevice,
    epoch: Epoch,
    inspect: impl FnOnce(Option<LogReplayAnchor>) -> Result<T, ReplError>,
) -> Result<T, ReplError> {
    let mut result = None;
    let checked = log.with_promised_replay_anchor(epoch, |anchor| {
        result = Some(inspect(anchor));
        true
    })?;
    if checked == Some(true)
        && let Some(result) = result
    {
        return result;
    }
    if let Some(meta) = log.load_meta().await?
        && meta.promised_epoch > epoch
    {
        return Err(ReplError::Fenced {
            promised_epoch: meta.promised_epoch,
        });
    }
    Err(ReplError::ReplayAnchorUnavailable)
}

pub(super) async fn reconcile_replay_anchor(
    log: &impl LogDevice,
    replica: &mut ReplicaInner,
    anchor: Option<&LogReplayAnchor>,
) -> Result<(), ReplError> {
    // A replacement attachment must open its own replica. It can share the cut
    // and reset count while having a different retained suffix.
    if replica.replay_incarnation.as_ref() != anchor.map(|anchor| &anchor.incarnation) {
        return Err(ReplError::ReplayAnchorChanged);
    }
    let Some(anchor) = anchor else {
        return Ok(());
    };
    if replica.matches_replay_anchor(anchor) {
        return Ok(());
    }
    if replica.reset_count != anchor.reset_count {
        // A reset can reuse the point and epoch. None of the old suffix or
        // commit evidence speaks for the new history.
        replica.commit_index = LogPosition(0);
        replica.entries.clear();
    } else if !replica.needs_resync()
        && replica.point_at(anchor.base.point.position) == Some(anchor.base.point)
    {
        // A live cut preserves the retained suffix and existing commit evidence.
        replica.adopt_reclaimed_proof(log, anchor).await?;
        replica.entries = successor(anchor.base.point.position)
            .map_or_else(BTreeMap::new, |from| replica.entries.split_off(&from));
        replica.replay_base = Some(anchor.base.clone());
        return Ok(());
    }
    sync_meta_inner(log, replica).await?;
    let recovered = RecoveredReplicaLog::open(log, replica.promised_epoch()).await?;
    require_same_base(Some(&anchor.base), recovered.base.as_ref())?;
    if confirmed_anchor(log)?.as_ref() != Some(anchor) {
        return Err(ReplError::ReplayAnchorChanged);
    }
    replica.adopt_reclaimed_proof(log, anchor).await?;
    replica.replay_base = recovered.base;
    replica.entries = recovered.entries;
    replica.reset_count = anchor.reset_count;
    replica.resync = JournalResync::Clean;
    Ok(())
}

impl ReplicaInner {
    pub(super) fn matches_replay_anchor(&self, anchor: &LogReplayAnchor) -> bool {
        self.reset_count == anchor.reset_count && self.replay_base.as_ref() == Some(&anchor.base)
    }
}

pub(super) struct RecoveredReplicaLog {
    pub(super) base: Option<LogReplayBase>,
    pub(super) entries: BTreeMap<LogPosition, LogEntry>,
}

impl RecoveredReplicaLog {
    pub(super) async fn open<L: LogDevice>(log: &L, promised: Epoch) -> Result<Self, ReplError> {
        let mut page = log.read_replay_view(LogPosition(1), PAGE_SIZE).await?;
        let point = validate_base(page.base.as_ref(), promised)?;
        let mut recovered = Self {
            base: page.base.take(),
            entries: BTreeMap::new(),
        };
        let mut next = successor(point.position);
        while !page.entries.is_empty() {
            next = recovered.insert_page(next, page.entries)?;
            let Some(from) = next else { break };
            page = log.read_replay_view(from, PAGE_SIZE).await?;
            require_same_base(recovered.base.as_ref(), page.base.as_ref())?;
        }
        Ok(recovered)
    }

    fn insert_page(
        &mut self,
        mut next: Option<LogPosition>,
        entries: Vec<LogEntry>,
    ) -> Result<Option<LogPosition>, ReplError> {
        for entry in entries {
            let expected = next.ok_or_else(|| {
                ReplError::Codec("journal entries follow the maximum log position".into())
            })?;
            if entry.position < expected || (self.base.is_some() && entry.position != expected) {
                return Err(unexpected_position(expected, entry.position));
            }
            next = successor(entry.position);
            self.entries.insert(entry.position, entry);
        }
        Ok(next)
    }
}

pub(super) async fn reconcile_tail<L: LogDevice>(
    log: &L,
    replica: &mut ReplicaInner,
    mut from: LogPosition,
) -> Result<(), ReplError> {
    let mut page = log.read_replay_view(from, PAGE_SIZE).await?;
    require_same_base(replica.replay_base.as_ref(), page.base.as_ref())?;
    // The uncertain append cannot have touched the committed prefix. Discard
    // only the affected index suffix before reconstructing it in place.
    drop(replica.entries.split_off(&from));
    while !page.entries.is_empty() {
        for entry in page.entries {
            if entry.position != from {
                return Err(unexpected_position(from, entry.position));
            }
            replica.entries.insert(from, entry);
            let Some(next) = successor(from) else {
                return Ok(());
            };
            from = next;
        }
        replica.resync = JournalResync::Tail(from);
        tokio::task::yield_now().await;
        page = log.read_replay_view(from, PAGE_SIZE).await?;
        require_same_base(replica.replay_base.as_ref(), page.base.as_ref())?;
    }
    Ok(())
}

fn validate_base(base: Option<&LogReplayBase>, promised: Epoch) -> Result<LogPoint, ReplError> {
    let point = base.map_or_else(LogPoint::default, |base| base.point);
    if (point.position.0 == 0) != (point.epoch.0 == 0) || point.epoch > promised {
        return Err(ReplError::Codec(format!(
            "invalid local journal base ({}, {}) for promised epoch {}",
            point.position.0, point.epoch.0, promised.0,
        )));
    }
    if let Some(context) = base.and_then(|base| base.context.as_ref())
        && (point.position.0 == 0
            || context.is_empty()
            || context.len() > MAX_LOG_REPLAY_CONTEXT_BYTES)
    {
        return Err(ReplError::Codec(
            "invalid local journal replay context".into(),
        ));
    }
    Ok(point)
}

fn require_same_base(
    expected: Option<&LogReplayBase>,
    observed: Option<&LogReplayBase>,
) -> Result<(), ReplError> {
    if expected != observed {
        return Err(ReplError::Codec(
            "local journal base changed during replica replay, including its context".into(),
        ));
    }
    Ok(())
}

fn successor(position: LogPosition) -> Option<LogPosition> {
    position.0.checked_add(1).map(LogPosition)
}

fn unexpected_position(expected: LogPosition, found: LogPosition) -> ReplError {
    ReplError::Codec(format!(
        "non-contiguous journal tail at position {} (found {})",
        expected.0, found.0,
    ))
}
