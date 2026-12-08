//! Pure replica log state, prev-point matching (`A2`), epoch-skipping conflict hints,
//! durable `promised_epoch` synchronization (`A1`), and `AppendRequest` validation.

use std::collections::BTreeMap;

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ReplicaMeta};

use super::error::ReplError;
use super::rpc::{
    AppendRequest, LogRecord, MAX_ENTRIES_PER_RPC, estimated_entry_wire_bytes,
    validate_log_entry_record,
};

pub(crate) struct ReplicaInner {
    pub promised_epoch: Epoch,
    pub min_witness_point: LogPoint,
    pub base_point: LogPoint,
    pub commit_index: LogPosition,
    pub entries: BTreeMap<LogPosition, LogEntry>,
    pub needs_resync: bool,
}

impl ReplicaInner {
    pub(crate) fn last_point(&self) -> LogPoint {
        self.entries
            .values()
            .next_back()
            .map_or(self.base_point, |entry| LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            })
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
        if prev.position == LogPosition(0) {
            return prev.epoch == Epoch(0) && self.base_point.position == LogPosition(0);
        }
        if prev.position == self.base_point.position {
            return prev.epoch == self.base_point.epoch;
        }
        self.entries
            .get(&prev.position)
            .is_some_and(|entry| entry.epoch == prev.epoch)
    }

    pub(crate) fn point_at(&self, position: LogPosition) -> Option<LogPoint> {
        if position == LogPosition(0) && self.base_point.position == LogPosition(0) {
            return Some(LogPoint {
                position: LogPosition(0),
                epoch: Epoch(0),
            });
        }
        if position == self.base_point.position {
            return Some(self.base_point);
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
        if durable.promised_epoch > guard.promised_epoch {
            guard.promised_epoch = durable.promised_epoch;
        }
        if ReplicaMeta::point_ge(durable.min_witness_point, guard.min_witness_point) {
            guard.min_witness_point = durable.min_witness_point;
        }
    }
    Ok(guard.promised_epoch)
}

pub(crate) async fn ensure_promised_epoch<L: LogDevice>(
    log: &L,
    guard: &mut ReplicaInner,
    epoch: Epoch,
) -> Result<Result<Epoch, Epoch>, ReplError> {
    let current = sync_meta_inner(log, guard).await?;
    if epoch < current {
        return Ok(Err(current));
    }
    if epoch > current {
        log.save_meta(&ReplicaMeta {
            promised_epoch: epoch,
            min_witness_point: guard.min_witness_point,
        })
        .await?;
        let after = sync_meta_inner(log, guard).await?;
        if after > epoch {
            return Ok(Err(after));
        }
        if after < epoch {
            guard.promised_epoch = epoch;
        }
    }
    Ok(Ok(guard.promised_epoch))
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
        log.save_meta(&ReplicaMeta {
            promised_epoch: guard.promised_epoch,
            min_witness_point: required,
        })
        .await?;
        let after = sync_meta_inner(log, guard).await?;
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
    if !guard.needs_resync {
        return Ok(());
    }
    // Serialize behind any queued background append before reloading durable state.
    log.append(None, &[]).await?;

    let mut entries = BTreeMap::new();
    let mut cursor = LogPosition(guard.base_point.position.0.saturating_add(1));
    loop {
        let chunk = log.read(cursor, 1024).await?;
        if chunk.is_empty() {
            break;
        }
        for entry in chunk {
            cursor = LogPosition(entry.position.0.saturating_add(1));
            entries.insert(entry.position, entry);
        }
    }
    sync_meta_inner(log, guard).await?;
    guard.entries = entries;
    let tip = guard.last_point().position;
    if guard.commit_index > tip {
        guard.commit_index = tip;
    }
    guard.needs_resync = false;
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
) -> Result<Result<(), Epoch>, ReplError> {
    let diff_pos = to_append[0].position;
    let has_conflict = guard.entries.contains_key(&diff_pos);
    if has_conflict {
        validate_conflict_truncation(guard, req.epoch, diff_pos, to_append)?;
    }
    let truncate_after = has_conflict.then(|| LogPosition(diff_pos.0.saturating_sub(1)));
    if let Some(required) = required_witness_point(req, to_append)
        && !guard.has_intact_barrier_surviving(
            to_append.last().expect("non-empty to_append").epoch,
            truncate_after,
        )
        && let Err(promised_epoch) =
            ensure_min_witness_point(log, guard, req.epoch, required).await?
    {
        return Ok(Err(promised_epoch));
    }
    guard.needs_resync = true;
    log.append(truncate_after, to_append).await?;

    if let Some(after) = truncate_after {
        guard.entries.retain(|pos, _| *pos <= after);
    }
    for entry in to_append {
        guard.entries.insert(entry.position, entry.clone());
    }
    guard.needs_resync = false;

    let promised_after = sync_meta_inner(log, guard).await?;
    if promised_after > req.epoch {
        return Ok(Err(promised_after));
    }
    Ok(Ok(()))
}

pub(crate) fn validate_conflict_truncation(
    guard: &ReplicaInner,
    req_epoch: Epoch,
    diff_pos: LogPosition,
    to_append: &[LogEntry],
) -> Result<(), ReplError> {
    if diff_pos <= guard.commit_index {
        return Err(ReplError::InvalidRequest(format!(
            "refusing to truncate committed entry at pos {} (commit_index={})",
            diff_pos.0, guard.commit_index.0
        )));
    }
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

pub(crate) fn validate_append_request(req: &AppendRequest) -> Result<(), ReplError> {
    if req.epoch.0 == 0 {
        return Err(ReplError::InvalidRequest(
            "append epoch must be >= 1".to_owned(),
        ));
    }
    if (req.prev.position.0 == 0) != (req.prev.epoch.0 == 0) {
        return Err(ReplError::InvalidRequest(format!(
            "invalid prev log point ({}, {}): position and epoch must both be zero or both non-zero",
            req.prev.position.0, req.prev.epoch.0
        )));
    }
    if req.prev.epoch > req.epoch {
        return Err(ReplError::InvalidRequest(format!(
            "prev epoch {} exceeds request epoch {}",
            req.prev.epoch.0, req.epoch.0
        )));
    }
    if req.entries.len() > MAX_ENTRIES_PER_RPC {
        return Err(ReplError::InvalidRequest(format!(
            "append batch size {} exceeds max {MAX_ENTRIES_PER_RPC}",
            req.entries.len()
        )));
    }
    let mut expected_pos = req
        .prev
        .position
        .0
        .checked_add(1)
        .ok_or_else(|| ReplError::InvalidRequest("prev position overflow".to_owned()))?;
    let mut min_epoch = req.prev.epoch;
    for entry in &req.entries {
        if entry.position.0 != expected_pos {
            return Err(ReplError::InvalidRequest(format!(
                "non-consecutive entry position: expected {expected_pos}, got {}",
                entry.position.0
            )));
        }
        if entry.epoch.0 == 0 || entry.epoch > req.epoch || entry.epoch < min_epoch {
            return Err(ReplError::InvalidRequest(format!(
                "invalid entry epoch {} for request epoch {} (min {})",
                entry.epoch.0, req.epoch.0, min_epoch.0
            )));
        }
        validate_log_entry_record(entry)?;
        min_epoch = entry.epoch;
        expected_pos = expected_pos
            .checked_add(1)
            .ok_or_else(|| ReplError::InvalidRequest("entry position overflow".to_owned()))?;
    }
    if let Some(target) = req.catchup_target {
        if target.position.0 == 0 || target.epoch.0 == 0 || target.epoch > req.epoch {
            return Err(ReplError::InvalidRequest(format!(
                "invalid catchup_target ({}, {}) for request epoch {}",
                target.position.0, target.epoch.0, req.epoch.0
            )));
        }
        let batch_end = req.entries.last().map_or(req.prev, |e| LogPoint {
            position: e.position,
            epoch: e.epoch,
        });
        if !ReplicaMeta::point_ge(target, batch_end) {
            return Err(ReplError::InvalidRequest(format!(
                "catchup_target ({}, {}) precedes batch end ({}, {})",
                target.position.0, target.epoch.0, batch_end.position.0, batch_end.epoch.0
            )));
        }
    }
    Ok(())
}
