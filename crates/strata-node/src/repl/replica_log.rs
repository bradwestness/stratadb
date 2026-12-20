//! Pure replica log state, prev-point matching (`A2`), epoch-skipping conflict hints,
//! durable `promised_epoch` synchronization (`A1`), and `AppendRequest` validation.

use std::collections::BTreeMap;

use tokio::sync::watch;

use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, LogReplayAnchor, LogReplayBase,
    LogReplayIncarnation, ReplicaMeta,
};

use super::error::ReplError;
pub(super) use super::replica::promise::ensure_promised_epoch;
use super::replica::{PendingReclaimedCuts, ReclaimedCheckpoint, ReclaimedOwnerStartup};
use super::replica_replay::{reconcile_replay_anchor, reconcile_tail, resync_anchor};
use super::rpc::{
    AppendRequest, CommittedLogSlice, HeartbeatOutcome, LogRecord, MAX_ENTRIES_PER_RPC,
    estimated_entry_wire_bytes,
};

pub(crate) struct ReplicaInner {
    pub promise: watch::Sender<Epoch>,
    pub min_witness_point: LogPoint,
    pub replay_base: Option<LogReplayBase>,
    pub reset_count: u64,
    pub replay_incarnation: Option<LogReplayIncarnation>,
    pub reclaimed_checkpoint: Option<ReclaimedCheckpoint>,
    pub pending_reclaimed_cuts: PendingReclaimedCuts,
    pub reclaimed_owner_startup: Option<ReclaimedOwnerStartup>,
    pub commit_index: LogPosition,
    pub entries: BTreeMap<LogPosition, LogEntry>,
    pub resync: JournalResync,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum JournalResync {
    Clean,
    Metadata,
    Tail(LogPosition),
}

impl ReplicaInner {
    pub(crate) fn needs_resync(&self) -> bool {
        self.resync != JournalResync::Clean
    }

    pub(crate) fn promised_epoch(&self) -> Epoch {
        *self.promise.borrow()
    }

    pub(super) fn observe_durable_meta(&mut self, durable: &ReplicaMeta) {
        self.promise.send_if_modified(|epoch| {
            if durable.promised_epoch <= *epoch {
                return false;
            }
            *epoch = durable.promised_epoch;
            true
        });
        if ReplicaMeta::point_ge(durable.min_witness_point, self.min_witness_point) {
            self.min_witness_point = durable.min_witness_point;
        }
    }

    pub(crate) fn last_point(&self) -> LogPoint {
        self.entries.values().next_back().map_or_else(
            || self.replay_point(),
            |entry| LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            },
        )
    }

    pub(crate) fn replay_point(&self) -> LogPoint {
        self.replay_base
            .as_ref()
            .map_or_else(LogPoint::default, |base| base.point)
    }

    pub(crate) fn is_witness_complete(&self) -> bool {
        ReplicaMeta::point_ge(self.last_point(), self.min_witness_point)
    }

    pub(crate) fn barrier_position_for_epoch(&self, epoch: Epoch) -> Option<LogPosition> {
        self.entries.values().find_map(|entry| {
            (entry.epoch == epoch
                && LogRecord::decode(&entry.payload)
                    .is_ok_and(|rec| rec == LogRecord::Barrier { epoch }))
            .then_some(entry.position)
        })
    }

    pub(crate) fn has_intact_barrier_for_epoch(&self, epoch: Epoch) -> bool {
        self.is_witness_complete() && self.barrier_position_for_epoch(epoch).is_some()
    }

    pub(crate) fn has_intact_barrier_surviving(
        &self,
        epoch: Epoch,
        truncate_after: Option<LogPosition>,
    ) -> bool {
        self.is_witness_complete()
            && self
                .barrier_position_for_epoch(epoch)
                .is_some_and(|pos| truncate_after.is_none_or(|after| pos <= after))
    }

    pub(crate) fn matches_prev(&self, prev: LogPoint) -> bool {
        self.point_at(prev.position) == Some(prev)
    }

    pub(crate) fn point_at(&self, position: LogPosition) -> Option<LogPoint> {
        let base = self.replay_point();
        if position == base.position {
            return Some(base);
        }
        self.entries.get(&position).map(|e| LogPoint {
            position: e.position,
            epoch: e.epoch,
        })
    }

    pub(crate) fn conflict_hint(&self, prev: LogPoint) -> LogPosition {
        let last_point = self.last_point();
        if prev.position > last_point.position {
            return last_point.position;
        }
        if prev.position > self.commit_index
            && let Some(existing) = self.entries.get(&prev.position)
        {
            let target_epoch = existing.epoch;
            let floor = LogPosition(self.commit_index.0.saturating_add(1));
            if let Some((&first_in_epoch, _)) = self
                .entries
                .range(floor..=prev.position)
                .find(|(_, entry)| entry.epoch == target_epoch)
            {
                return LogPosition(first_in_epoch.0.saturating_sub(1));
            }
        }
        LogPosition(prev.position.0.saturating_sub(1))
    }

    pub(crate) fn collect_bounded_range(
        &self,
        from: LogPosition,
        to_inclusive: Option<LogPosition>,
        max_entries: usize,
        max_wire_bytes: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let mut used_bytes = 0usize;
        for (&pos, entry) in self.entries.range(from..) {
            if to_inclusive.is_some_and(|end| pos > end) || out.len() >= max_entries {
                break;
            }
            let entry_bytes = estimated_entry_wire_bytes(entry);
            if entry_bytes > max_wire_bytes {
                return Err(ReplError::Codec(format!(
                    "single log entry at pos {} ({entry_bytes} wire bytes) exceeds budget {max_wire_bytes}",
                    entry.position.0
                )));
            }
            if !out.is_empty() && used_bytes.saturating_add(entry_bytes) > max_wire_bytes {
                break;
            }
            used_bytes = used_bytes.saturating_add(entry_bytes);
            out.push(entry.clone());
        }
        Ok(out)
    }
}

pub(crate) async fn sync_meta_inner<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
) -> Result<Epoch, ReplError> {
    if let Some(durable) = log.load_meta().await? {
        guard.observe_durable_meta(&durable);
    }
    Ok(guard.promised_epoch())
}

/// Computes the minimum witness tip that must be durably recorded before appending `to_append`,
/// returning `Some(point)` when `to_append` is a partial multi-chunk catch-up or cross-epoch
/// historical suffix that does not yet reach `required`.
pub(crate) fn required_witness_point(
    req: &AppendRequest,
    to_append: &[LogEntry],
) -> Option<LogPoint> {
    let last = to_append.last()?;
    let last_point = LogPoint {
        position: last.position,
        epoch: last.epoch,
    };
    let mut required = req.catchup_target.unwrap_or_default();
    if last.epoch < req.epoch {
        let epoch_floor = LogPoint {
            position: LogPosition(1),
            epoch: req.epoch,
        };
        if ReplicaMeta::point_ge(epoch_floor, required) {
            required = epoch_floor;
        }
    }
    (!ReplicaMeta::point_ge(last_point, required)).then_some(required)
}

pub(crate) async fn ensure_min_witness_point<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    req_epoch: Epoch,
    required: LogPoint,
) -> Result<Result<(), Epoch>, ReplError> {
    let current = sync_meta_inner(log, guard).await?;
    if current > req_epoch {
        return Ok(Err(current));
    }
    if !ReplicaMeta::point_ge(guard.min_witness_point, required) {
        guard.resync = JournalResync::Metadata;
        log.save_meta(&ReplicaMeta {
            promised_epoch: guard.promised_epoch(),
            min_witness_point: required,
        })
        .await?;
        let after = sync_meta_inner(log, guard).await?;
        guard.resync = JournalResync::Clean;
        if after > req_epoch {
            return Ok(Err(after));
        }
        if !ReplicaMeta::point_ge(guard.min_witness_point, required) {
            guard.min_witness_point = required;
        }
    }
    Ok(Ok(()))
}

pub(crate) async fn resync_from_log_inner<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
) -> Result<(), ReplError> {
    resync_from_log_with_anchor_error(log, guard, None, |_, error| error).await
}

pub(super) async fn resync_from_log_with_anchor_error(
    log: &impl LogDevice,
    guard: &mut ReplicaInner,
    expected: Option<&LogReplayAnchor>,
    map_error: impl FnOnce(Option<&LogReplayAnchor>, ReplError) -> ReplError,
) -> Result<(), ReplError> {
    if guard.needs_resync() {
        // Serialize behind any queued append or metadata write from the cancelled operation.
        log.append(None, &[]).await?;
    }
    let anchor = resync_anchor(log, expected.is_some())?;
    // Pass along the observed anchor so callers can distinguish a reset from reattachment.
    if expected.is_some() && anchor.as_ref() != expected {
        return Err(map_error(anchor.as_ref(), ReplError::ReplayAnchorChanged));
    }
    resync_replay(log, guard, anchor.as_ref())
        .await
        .map_err(|error| map_error(anchor.as_ref(), error))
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

/// Persists any required witness floor and durably appends `to_append` (with conflict truncation
/// checks when `to_append[0].position` already exists), returning `Ok(Err(promised_epoch))` if
/// another task fenced the replica above `req.epoch`.
pub(crate) async fn apply_append_entries<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    req: &AppendRequest,
    to_append: &[LogEntry],
    recovery_generation: Option<u64>,
    replay_anchor: Option<&LogReplayAnchor>,
) -> Result<Result<(), Epoch>, ReplError> {
    let diff_pos = to_append[0].position;
    if diff_pos <= guard.commit_index {
        return Err(ReplError::InvalidRequest(format!(
            "refusing to truncate committed entry at pos {} (commit_index={})",
            diff_pos.0, guard.commit_index.0
        )));
    }
    let has_conflict = guard.entries.contains_key(&diff_pos);
    if has_conflict {
        validate_conflict_truncation(guard, req.epoch, diff_pos, to_append)?;
    }
    let truncate_after = has_conflict.then(|| LogPosition(diff_pos.0.saturating_sub(1)));
    let last = to_append.last().expect("non-empty to_append");
    if let Some(required) = required_witness_point(req, to_append)
        && !guard.has_intact_barrier_surviving(last.epoch, truncate_after)
        && !guard.preserves_covered_owner_barrier(log, recovery_generation, last)?
        && let Err(promised_epoch) =
            ensure_min_witness_point(log, guard, req.epoch, required).await?
    {
        return Ok(Err(promised_epoch));
    }
    guard.resync = JournalResync::Tail(diff_pos);
    append_with_guard(log, replay_anchor, req.epoch, truncate_after, to_append).await?;

    if has_conflict {
        drop(guard.entries.split_off(&diff_pos));
    }
    for entry in to_append {
        guard.entries.insert(entry.position, entry.clone());
    }
    guard.resync = JournalResync::Clean;

    let promised_after = sync_meta_inner(log, guard).await?;
    if promised_after > req.epoch {
        return Ok(Err(promised_after));
    }
    Ok(Ok(()))
}

pub(super) async fn append_with_guard(
    log: &impl LogDevice,
    anchor: Option<&LogReplayAnchor>,
    epoch: Epoch,
    truncate_after: Option<LogPosition>,
    entries: &[LogEntry],
) -> Result<(), ReplError> {
    let result = match anchor {
        Some(anchor) => {
            log.append_with_replay_anchor(anchor, epoch, truncate_after, entries)
                .await
        }
        None => log.append(truncate_after, entries).await,
    };
    result.map_err(|error| match error {
        LogError::ReplayAnchorChanged => ReplError::ReplayAnchorChanged,
        error => error.into(),
    })
}

fn validate_conflict_truncation(
    guard: &ReplicaInner,
    req_epoch: Epoch,
    diff_pos: LogPosition,
    to_append: &[LogEntry],
) -> Result<(), ReplError> {
    for (&pos, existing) in guard.entries.range(diff_pos..) {
        if existing.epoch >= req_epoch {
            return Err(ReplError::InvalidRequest(format!(
                "I4 violation: refusing to truncate entry at pos {} from epoch {} during epoch {}",
                pos.0, existing.epoch.0, req_epoch.0
            )));
        }
        // `validate_append_request` guarantees `to_append` is sorted non-decreasing by `epoch`.
        // Because histories diverge at `diff_pos`, any shared epoch between the truncated suffix
        // and `to_append` proves an `I4` dual-owner violation for that epoch, whereas any strictly
        // lower uncommitted epoch `< req_epoch` not present in `to_append` may be truncated by
        // the higher-epoch owner (including Raft Figure 8 / multi-chunk replacement with older
        // committed entries).
        if to_append
            .binary_search_by_key(&existing.epoch, |entry| entry.epoch)
            .is_ok()
        {
            return Err(ReplError::InvalidRequest(format!(
                "I4 violation: conflicting history for epoch {} at pos {} during epoch {}",
                existing.epoch.0, pos.0, req_epoch.0
            )));
        }
    }
    Ok(())
}

pub(crate) async fn handle_heartbeat_inner<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    epoch: Epoch,
    commit_point: LogPoint,
) -> Result<HeartbeatOutcome, ReplError> {
    if epoch.0 == 0 {
        return Err(ReplError::InvalidRequest(
            "heartbeat epoch must be >= 1".to_owned(),
        ));
    }
    if (commit_point.position.0 == 0) != (commit_point.epoch.0 == 0) || commit_point.epoch > epoch {
        return Err(ReplError::InvalidRequest(format!(
            "invalid heartbeat commit_point ({}, {}) for epoch {}",
            commit_point.position.0, commit_point.epoch.0, epoch.0
        )));
    }
    resync_from_log_inner(log, guard).await?;
    let promised_epoch = match ensure_promised_epoch(log, guard, epoch).await? {
        Ok(promised) => promised,
        Err(promised) => {
            return Ok(HeartbeatOutcome::Fenced {
                promised_epoch: promised,
            });
        }
    };
    log.with_replay_anchor(|anchor| {
        if anchor
            .as_ref()
            .is_some_and(|anchor| !guard.matches_replay_anchor(anchor))
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        if commit_point.position.0 > 0
            && guard.point_at(commit_point.position) == Some(commit_point)
        {
            guard.commit_index = guard.commit_index.max(commit_point.position);
        }
        Ok(HeartbeatOutcome::Ack {
            promised_epoch,
            durable_position: guard.last_point().position,
        })
    })?
    .ok_or(ReplError::ReplayAnchorChanged)?
}

pub(crate) async fn read_committed_slice_inner<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    min_epoch: Epoch,
    from_position: LogPosition,
    max_entries: usize,
    max_wire_bytes: usize,
) -> Result<CommittedLogSlice, ReplError> {
    if from_position.0 == 0 || max_entries == 0 {
        return Err(ReplError::InvalidRequest(
            "fetch_log requires from_position >= 1 and max_entries >= 1".to_owned(),
        ));
    }
    resync_from_log_inner(log, guard).await?;
    let promised_epoch = sync_meta_inner(log, guard).await?;
    if promised_epoch.0 == 0 || (min_epoch.0 > 0 && promised_epoch < min_epoch) {
        return Err(ReplError::EpochNotActivated {
            epoch: if min_epoch.0 > 0 {
                min_epoch
            } else {
                promised_epoch
            },
        });
    }
    let commit_index = guard.commit_index;
    if from_position > commit_index {
        return Ok(CommittedLogSlice {
            promised_epoch,
            commit_index,
            entries: Vec::new(),
            reached_tip: true,
        });
    }
    let entries = guard.collect_bounded_range(
        from_position,
        Some(commit_index),
        max_entries.min(MAX_ENTRIES_PER_RPC),
        max_wire_bytes,
    )?;
    if entries
        .first()
        .is_none_or(|first| first.position != from_position)
    {
        return Err(ReplError::InvalidRequest(format!(
            "committed entries at position {} are no longer available locally",
            from_position.0
        )));
    }
    let mut expected = Some(from_position.0);
    for entry in &entries {
        if expected != Some(entry.position.0) {
            return Err(ReplError::Codec(format!(
                "non-contiguous committed log entries starting at position {} (unexpected pos {})",
                from_position.0, entry.position.0
            )));
        }
        expected = entry.position.0.checked_add(1);
    }
    let reached_tip = entries.last().is_some_and(|e| e.position >= commit_index);
    Ok(CommittedLogSlice {
        promised_epoch,
        commit_index,
        entries,
        reached_tip,
    })
}
