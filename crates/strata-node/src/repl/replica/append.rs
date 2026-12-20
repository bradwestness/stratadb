//! Replica append serialization, fencing, and conflict handling.

use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogReplayAnchor};

use crate::repl::replica_log::{
    ReplicaInner, append_with_guard, apply_append_entries, ensure_promised_epoch,
    resync_from_log_inner, sync_meta_inner,
};
use crate::repl::rpc::{AppendRequest, AppendResponse, validate_append_request};

use super::replay_overlap::{verify_durable_overlap, verify_no_durable_suffix};
use super::{ReplError, ReplicaState};

pub(super) enum AppendMode<'a> {
    Regular,
    Recovery(u64),
    SealedReplay(Option<&'a LogReplayAnchor>),
}

impl<'a> AppendMode<'a> {
    const fn recovery_generation(&self) -> Option<u64> {
        match self {
            Self::Recovery(generation) => Some(*generation),
            Self::Regular | Self::SealedReplay(_) => None,
        }
    }

    const fn replay_anchor(&self) -> Option<&'a LogReplayAnchor> {
        match self {
            Self::SealedReplay(anchor) => *anchor,
            Self::Regular | Self::Recovery(_) => None,
        }
    }
}

impl ReplicaState {
    /// Durably appends `entries` locally as the partition owner (matching `partition_id`,
    /// `prev`, and fencing `epoch`).
    pub async fn append_as_owner<L: LogDevice>(
        &self,
        log: &L,
        partition_id: &str,
        epoch: Epoch,
        prev: LogPoint,
        entries: &[LogEntry],
    ) -> Result<LogPoint, ReplError> {
        self.append_as_owner_with_target(log, partition_id, epoch, prev, entries, None)
            .await
    }

    pub(crate) async fn append_as_owner_with_target<L: LogDevice>(
        &self,
        log: &L,
        partition_id: &str,
        epoch: Epoch,
        prev: LogPoint,
        entries: &[LogEntry],
        catchup_target: Option<LogPoint>,
    ) -> Result<LogPoint, ReplError> {
        let req = AppendRequest {
            partition_id: partition_id.to_owned(),
            epoch,
            prev,
            entries: entries.to_vec(),
            leader_commit: self.commit_index().await,
            catchup_target,
        };
        self.append_locally(log, &req, None).await
    }

    pub(in crate::repl) async fn append_locally<L: LogDevice>(
        &self,
        log: &L,
        req: &AppendRequest,
        recovery_generation: Option<u64>,
    ) -> Result<LogPoint, ReplError> {
        let mode = recovery_generation.map_or(AppendMode::Regular, AppendMode::Recovery);
        self.append_local_with_mode(log, req, mode).await
    }

    pub(in crate::repl) async fn append_sealed_replay(
        &self,
        log: &impl LogDevice,
        req: &AppendRequest,
        anchor: Option<&LogReplayAnchor>,
    ) -> Result<LogPoint, ReplError> {
        self.append_local_with_mode(log, req, AppendMode::SealedReplay(anchor))
            .await
    }

    async fn append_local_with_mode(
        &self,
        log: &impl LogDevice,
        req: &AppendRequest,
        mode: AppendMode<'_>,
    ) -> Result<LogPoint, ReplError> {
        match self.handle_append_with_mode(log, req, mode).await? {
            AppendResponse::Accepted { .. } => {
                Ok(req.entries.last().map_or(req.prev, |entry| LogPoint {
                    position: entry.position,
                    epoch: entry.epoch,
                }))
            }
            AppendResponse::Fenced { promised_epoch } => Err(ReplError::Fenced { promised_epoch }),
            AppendResponse::LogMismatch { last_point, .. } => Err(ReplError::LogMismatch {
                prev: req.prev,
                replica_last: last_point,
            }),
        }
    }

    /// Processes an incoming [`AppendRequest`]: enforces `A1` fencing, `A2` prev-matching,
    /// duplicate-safe conflict truncation, `I4` same-epoch conflict rejection, durable
    /// `log.append`, and `commit_index` advancement.
    pub async fn handle_append<L: LogDevice>(
        &self,
        log: &L,
        req: &AppendRequest,
    ) -> Result<AppendResponse, ReplError> {
        self.handle_append_with_mode(log, req, AppendMode::Regular)
            .await
    }

    async fn handle_append_with_mode<L: LogDevice>(
        &self,
        log: &L,
        req: &AppendRequest,
        mode: AppendMode<'_>,
    ) -> Result<AppendResponse, ReplError> {
        validate_append_request(req)?;
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if let Some(anchor) = mode.replay_anchor()
            && !guard.matches_replay_anchor(anchor)
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        Self::append_locked(log, &mut guard, req, mode).await
    }

    pub(super) async fn append_locked<L: LogDevice>(
        log: &L,
        guard: &mut ReplicaInner,
        req: &AppendRequest,
        mode: AppendMode<'_>,
    ) -> Result<AppendResponse, ReplError> {
        if let Err(promised_epoch) = ensure_promised_epoch(log, guard, req.epoch).await? {
            return Ok(AppendResponse::Fenced { promised_epoch });
        }

        if !guard.matches_prev(req.prev) {
            return Ok(AppendResponse::LogMismatch {
                promised_epoch: guard.promised_epoch(),
                last_point: guard.last_point(),
                conflict_position: guard.conflict_hint(req.prev),
            });
        }

        let first_diff = req.entries.iter().position(|incoming| {
            guard
                .entries
                .get(&incoming.position)
                .is_none_or(|existing| {
                    existing.epoch != incoming.epoch || existing.payload != incoming.payload
                })
        });

        if let AppendMode::SealedReplay(anchor) = mode
            && let Err(promised_epoch) =
                verify_sealed_append(log, guard, req, first_diff, anchor).await?
        {
            return Ok(AppendResponse::Fenced { promised_epoch });
        }
        if let Some(idx) = first_diff
            && let Err(promised_epoch) = apply_append_entries(
                log,
                guard,
                req,
                &req.entries[idx..],
                mode.recovery_generation(),
                mode.replay_anchor(),
            )
            .await?
        {
            return Ok(AppendResponse::Fenced { promised_epoch });
        }

        let max_verified = req
            .entries
            .last()
            .map_or(req.prev.position, |entry| entry.position);
        let new_commit = req
            .leader_commit
            .min(max_verified)
            .min(guard.last_point().position);
        if new_commit > guard.commit_index {
            guard.commit_index = new_commit;
        }

        Ok(AppendResponse::Accepted {
            promised_epoch: guard.promised_epoch(),
            durable_position: max_verified,
        })
    }
}

async fn verify_sealed_append(
    log: &impl LogDevice,
    state: &mut ReplicaInner,
    req: &AppendRequest,
    first_diff: Option<usize>,
    anchor: Option<&LogReplayAnchor>,
) -> Result<Result<(), Epoch>, ReplError> {
    let duplicate_count = first_diff.unwrap_or(req.entries.len());
    let truncates = req
        .entries
        .get(duplicate_count)
        .is_some_and(|entry| state.entries.contains_key(&entry.position));
    if truncates {
        // Conflict validation uses the cache to decide which epochs may be discarded.
        let tip = state.last_point().position;
        verify_durable_overlap(log, state, req.prev.position, tip).await?;
        verify_no_durable_suffix(log, state, tip).await?;
    } else if let Some(last) = req.entries[..duplicate_count].last() {
        verify_durable_overlap(log, state, req.prev.position, last.position).await?;
    } else {
        return Ok(Ok(()));
    }

    let promised_epoch = sync_meta_inner(log, state).await?;
    if promised_epoch > req.epoch {
        return Ok(Err(promised_epoch));
    }
    if let (None, Some(anchor)) = (first_diff, anchor) {
        append_with_guard(log, Some(anchor), req.epoch, None, &[]).await?;
    }
    Ok(Ok(()))
}
