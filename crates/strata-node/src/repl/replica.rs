//! Durable partition replica state machine handling `Append`, `Probe`, and `ReadIndex` RPCs
//! with monotonic `promised_epoch` fencing (`A1`), prev-point log matching (`A2`),
//! duplicate-safe truncation, same-epoch conflict rejection (`I4`), and committed-prefix
//! protection (`I3`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogPoint, LogPosition, LogReplayBase, TransportError,
};
use tokio::sync::{Mutex, watch};

use crate::coord::error::validate_segment_id;

use super::error::ReplError;
use super::replica_log::{
    JournalResync, ReplicaInner, apply_append_entries, ensure_promised_epoch,
    handle_heartbeat_inner, read_committed_slice_inner, resync_from_log_inner, sync_meta_inner,
};
use super::replica_replay::{RecoveredReplicaLog, confirmed_anchor};
use super::rpc::{
    AppendRequest, AppendResponse, CommittedLogSlice, HeartbeatOutcome, LogRecord,
    ReadIndexRequest, ReadIndexResponse, validate_append_request,
};
use super::transport::dispatch_replica_rpc;

pub(super) mod archive_slice;
mod commit_proof;
pub use commit_proof::ArchiveCommitProof;
pub(crate) use commit_proof::CommitInstall;
mod document_page;
pub(crate) use document_page::DocumentBoundary;
mod epoch_barrier;
mod probe_reply;
mod promise;
mod reclaimed_checkpoint;
pub(super) use reclaimed_checkpoint::ReclaimedCheckpoint;
pub(crate) use reclaimed_checkpoint::ReclaimedStartupCommit;
mod reclaimed_owner;
pub(super) use reclaimed_owner::ReclaimedOwnerStartup;

/// Thread-safe, durable partition replica backed by a [`LogDevice`].
pub struct ReplicaState {
    partition_id: String,
    inner: Mutex<ReplicaInner>,
    promise: watch::Sender<Epoch>,
}

impl ReplicaState {
    /// Opens replica state from the durable promise, replay base, and entries.
    ///
    /// Open during exclusive recovery, before accepting operations on the log.
    pub async fn open<L: LogDevice>(
        partition_id: impl Into<String>,
        log: &L,
    ) -> Result<Self, ReplError> {
        let partition_id = partition_id.into();
        validate_segment_id(&partition_id)?;
        let anchor = confirmed_anchor(log)?;
        let meta = log.load_meta().await?.unwrap_or_default();

        let recovered = RecoveredReplicaLog::open(log, meta.promised_epoch).await?;
        if confirmed_anchor(log)? != anchor {
            return Err(ReplError::ReplayAnchorChanged);
        }
        let reset_count = anchor.as_ref().map_or(0, |anchor| anchor.reset_count);

        let promise = watch::Sender::new(meta.promised_epoch);
        Ok(Self {
            partition_id,
            inner: Mutex::new(ReplicaInner {
                promise: promise.clone(),
                min_witness_point: meta.min_witness_point,
                replay_base: recovered.base,
                reset_count,
                replay_incarnation: anchor.map(|anchor| anchor.incarnation),
                reclaimed_checkpoint: None,
                reclaimed_owner_startup: None,
                commit_index: LogPosition(0),
                entries: recovered.entries,
                resync: JournalResync::Clean,
            }),
            promise,
        })
    }

    /// Returns this replica's partition identifier.
    #[must_use]
    pub fn partition_id(&self) -> &str {
        &self.partition_id
    }

    /// Resynchronizes replica state from `log` after an interrupted append.
    pub async fn resync<L: LogDevice>(&self, log: &L) -> Result<(), ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await
    }

    /// Returns the replica's durable tip `(position, epoch)`.
    pub async fn last_point(&self) -> LogPoint {
        self.inner.lock().await.last_point()
    }

    /// Returns the durable replay boundary, or the zero point for a log with no removed prefix.
    pub async fn replay_base(&self) -> LogPoint {
        self.inner.lock().await.replay_point()
    }

    /// Returns the local replay base and any opaque context from the confirmed journal.
    /// Higher-level recovery must validate the context before using it.
    pub async fn replay_base_with_context(&self) -> Option<LogReplayBase> {
        self.inner.lock().await.replay_base.clone()
    }

    /// Returns the replica's last durable [`LogEntry`], if any.
    pub async fn last_entry(&self) -> Option<LogEntry> {
        self.inner
            .lock()
            .await
            .entries
            .values()
            .next_back()
            .cloned()
    }

    /// Returns `true` if this replica's durable log contains the activation `Barrier` for `epoch`.
    pub async fn contains_barrier_for_epoch(&self, epoch: Epoch) -> bool {
        self.barrier_position_for_epoch(epoch).await.is_some()
    }

    /// Returns the durable log position of the activation `Barrier` for `epoch`, if present.
    pub(crate) async fn barrier_position_for_epoch(&self, epoch: Epoch) -> Option<LogPosition> {
        self.inner.lock().await.barrier_position_for_epoch(epoch)
    }

    /// Returns `true` if this replica holds an intact (non-partial-catchup) `Barrier` for `epoch`.
    pub async fn has_intact_barrier_for_epoch(&self, epoch: Epoch) -> bool {
        self.inner.lock().await.has_intact_barrier_for_epoch(epoch)
    }

    /// Returns `true` if this replica's durable log contains an activation `Barrier`
    /// for any epoch `>= min_epoch`.
    pub(crate) async fn contains_barrier_at_or_after(&self, min_epoch: Epoch) -> bool {
        let guard = self.inner.lock().await;
        guard.entries.values().any(|entry| {
            entry.epoch >= min_epoch
                && LogRecord::decode(&entry.payload)
                    .is_ok_and(|rec| rec == LogRecord::Barrier { epoch: entry.epoch })
        })
    }

    /// Returns `true` if `entry` matches this replica's durable entry at `entry.position`
    /// in both `epoch` and `payload`.
    pub(crate) async fn matches_entry(&self, entry: &LogEntry) -> bool {
        self.inner
            .lock()
            .await
            .entries
            .get(&entry.position)
            .is_some_and(|existing| {
                existing.epoch == entry.epoch && existing.payload == entry.payload
            })
    }

    /// Returns the replica's current `commit_index`.
    pub async fn commit_index(&self) -> LogPosition {
        self.inner.lock().await.commit_index
    }

    /// Returns a snapshot of `(epoch, payload)` for every durable entry (useful for oracles/tests).
    pub async fn snapshot_entries(&self) -> BTreeMap<LogPosition, (Epoch, Bytes)> {
        self.inner
            .lock()
            .await
            .entries
            .iter()
            .map(|(&pos, entry)| (pos, (entry.epoch, entry.payload.clone())))
            .collect()
    }

    /// Returns the [`LogPoint`] at `position` if present in the local log (or `base_point`).
    pub async fn point_at(&self, position: LogPosition) -> Option<LogPoint> {
        self.inner.lock().await.point_at(position)
    }

    /// Reads up to `max` durable entries starting at or after `from`.
    pub async fn entries_from(&self, from: LogPosition, max: usize) -> Vec<LogEntry> {
        self.inner
            .lock()
            .await
            .entries
            .range(from..)
            .take(max)
            .map(|(_, entry)| entry.clone())
            .collect()
    }

    /// Atomically reads `(prev_point, entries, target_point)` for replicating
    /// `next_pos..=target_pos` under a single lock acquisition while enforcing
    /// `promised_epoch <= epoch` and byte/count limits.
    pub(crate) async fn read_append_slice<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
        next_pos: LogPosition,
        target_pos: LogPosition,
        max_entries: usize,
        max_wire_bytes: usize,
    ) -> Result<(LogPoint, Vec<LogEntry>, LogPoint), ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if guard.promised_epoch() > epoch {
            return Err(ReplError::Fenced {
                promised_epoch: guard.promised_epoch(),
            });
        }
        let prev_pos = LogPosition(next_pos.0.saturating_sub(1));
        let prev = guard.point_at(prev_pos).ok_or_else(|| {
            ReplError::InvalidRequest(format!(
                "missing local log point at prev pos {}",
                prev_pos.0
            ))
        })?;
        let target_point = guard
            .point_at(target_pos)
            .unwrap_or_else(|| guard.last_point());
        let entries =
            guard.collect_bounded_range(next_pos, Some(target_pos), max_entries, max_wire_bytes)?;
        Ok((prev, entries, target_point))
    }

    /// Atomically reads a bounded contiguous chunk of entries in `from_pos..=target_pos` for
    /// degraded RF-1 object-store upload while enforcing `promised_epoch <= epoch`.
    pub(crate) async fn read_degraded_slice<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
        from_pos: LogPosition,
        target_pos: LogPosition,
        max_entries: usize,
        max_wire_bytes: usize,
    ) -> Result<Vec<LogEntry>, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if guard.promised_epoch() > epoch {
            return Err(ReplError::Fenced {
                promised_epoch: guard.promised_epoch(),
            });
        }
        let entries =
            guard.collect_bounded_range(from_pos, Some(target_pos), max_entries, max_wire_bytes)?;
        if let Some(first) = entries.first()
            && first.position != from_pos
        {
            return Err(ReplError::InvalidRequest(format!(
                "missing local entry at pos {} for degraded upload (found {})",
                from_pos.0, first.position.0
            )));
        }
        Ok(entries)
    }

    /// Advances the local `commit_index` (clamped to the durable log tip).
    pub async fn advance_commit_index(&self, commit_index: LogPosition) {
        let mut guard = self.inner.lock().await;
        let capped = commit_index.min(guard.last_point().position);
        if capped > guard.commit_index {
            guard.commit_index = capped;
        }
    }

    pub(super) async fn commit_as_owner(
        &self,
        epoch: Epoch,
        index: LogPosition,
    ) -> Option<LogPoint> {
        let mut guard = self.inner.lock().await;
        if guard.promised_epoch() != epoch || guard.needs_resync() {
            return None;
        }
        let point = guard.point_at(index)?;
        guard.commit_index = guard.commit_index.max(index);
        Some(point)
    }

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

    pub(super) async fn append_locally<L: LogDevice>(
        &self,
        log: &L,
        req: &AppendRequest,
        recovery_generation: Option<u64>,
    ) -> Result<LogPoint, ReplError> {
        match self
            .handle_append_with_generation(log, req, recovery_generation)
            .await?
        {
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
        self.handle_append_with_generation(log, req, None).await
    }

    async fn handle_append_with_generation<L: LogDevice>(
        &self,
        log: &L,
        req: &AppendRequest,
        recovery_generation: Option<u64>,
    ) -> Result<AppendResponse, ReplError> {
        validate_append_request(req)?;
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        Self::append_locked(log, &mut guard, req, recovery_generation).await
    }

    async fn append_locked<L: LogDevice>(
        log: &L,
        guard: &mut ReplicaInner,
        req: &AppendRequest,
        recovery_generation: Option<u64>,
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

        if let Some(idx) = first_diff
            && let Err(promised_epoch) =
                apply_append_entries(log, guard, req, &req.entries[idx..], recovery_generation)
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

    /// Processes an incoming [`ReadIndexRequest`] confirming the caller's epoch is unfenced (`A1`, `I5`).
    pub async fn handle_read_index<L: LogDevice>(
        &self,
        log: &L,
        req: &ReadIndexRequest,
    ) -> Result<ReadIndexResponse, ReplError> {
        if req.epoch.0 == 0 {
            return Err(ReplError::InvalidRequest(
                "read_index epoch must be >= 1".to_owned(),
            ));
        }
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if let Err(promised_epoch) = ensure_promised_epoch(log, &mut guard, req.epoch).await? {
            return Ok(ReadIndexResponse::Fenced { promised_epoch });
        }
        Ok(ReadIndexResponse::Confirmed {
            promised_epoch: guard.promised_epoch(),
        })
    }

    /// Processes a peer `Heartbeat`, advancing `commit_index` only on an exact `commit_point` match (`I3`).
    pub async fn handle_heartbeat<L: LogDevice>(
        &self,
        log: &L,
        partition_id: &str,
        epoch: Epoch,
        commit_point: LogPoint,
    ) -> Result<HeartbeatOutcome, ReplError> {
        self.check_partition_id(partition_id)?;
        let mut guard = self.inner.lock().await;
        handle_heartbeat_inner(log, &mut guard, epoch, commit_point).await
    }

    /// Atomically reads a bounded slice of committed entries for `FetchLog`.
    pub async fn read_committed_slice<L: LogDevice>(
        &self,
        log: &L,
        partition_id: &str,
        min_epoch: Epoch,
        from_position: LogPosition,
        max_entries: usize,
        max_wire_bytes: usize,
    ) -> Result<CommittedLogSlice, ReplError> {
        self.check_partition_id(partition_id)?;
        let mut guard = self.inner.lock().await;
        read_committed_slice_inner(
            log,
            &mut guard,
            min_epoch,
            from_position,
            max_entries,
            max_wire_bytes,
        )
        .await
    }

    fn check_partition_id(&self, partition_id: &str) -> Result<(), ReplError> {
        if partition_id != self.partition_id {
            return Err(ReplError::InvalidRequest(format!(
                "partition mismatch: replica {:?}, request {partition_id:?}",
                self.partition_id
            )));
        }
        Ok(())
    }

    /// Dispatches a framed peer RPC (`METHOD_APPEND`, `METHOD_PROBE`, `METHOD_READ_INDEX`).
    pub async fn dispatch_rpc<L: LogDevice>(
        &self,
        log: &L,
        method: &str,
        payload: &[u8],
    ) -> Result<Bytes, TransportError> {
        dispatch_replica_rpc(self, log, method, payload).await
    }
}
