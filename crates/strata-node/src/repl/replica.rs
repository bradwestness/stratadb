//! Durable partition replica state machine handling `Append`, `Probe`, and `ReadIndex` RPCs
//! with monotonic `promised_epoch` fencing (`A1`), prev-point log matching (`A2`),
//! duplicate-safe truncation, same-epoch conflict rejection (`I4`), and committed-prefix
//! protection (`I3`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, LogEntry, LogPoint, LogPosition, TransportError};
use tokio::sync::Mutex;

use crate::coord::error::validate_segment_id;

use super::error::ReplError;
use super::replica_log::{
    ReplicaInner, apply_append_entries, ensure_promised_epoch, handle_heartbeat_inner,
    read_committed_slice_inner, resync_from_log_inner, sync_meta_inner,
};
use super::rpc::{
    AppendRequest, AppendResponse, CommittedLogSlice, HeartbeatOutcome, LogRecord,
    MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, ProbeRequest, ProbeResponse, ReadIndexRequest,
    ReadIndexResponse, validate_append_request,
};
use super::transport::dispatch_replica_rpc;

/// Thread-safe, durable partition replica backed by a [`LogDevice`].
pub struct ReplicaState {
    partition_id: String,
    inner: Mutex<ReplicaInner>,
}

impl ReplicaState {
    /// Opens and recovers replica state (`promised_epoch` and durable entries) from `log`.
    pub async fn open<L: LogDevice>(
        partition_id: impl Into<String>,
        log: &L,
    ) -> Result<Self, ReplError> {
        let partition_id = partition_id.into();
        validate_segment_id(&partition_id)?;
        let meta = log.load_meta().await?.unwrap_or_default();

        let mut entries = BTreeMap::new();
        let mut cursor = LogPosition(1);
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

        Ok(Self {
            partition_id,
            inner: Mutex::new(ReplicaInner {
                promised_epoch: meta.promised_epoch,
                min_witness_point: meta.min_witness_point,
                base_point: LogPoint::default(),
                commit_index: LogPosition(0),
                entries,
                needs_resync: false,
            }),
        })
    }

    /// Returns this replica's partition identifier.
    #[must_use]
    pub fn partition_id(&self) -> &str {
        &self.partition_id
    }

    /// Resynchronizes in-memory replica state from `log` if a previous `log.append` was
    /// interrupted or cancelled before completing.
    pub async fn resync<L: LogDevice>(&self, log: &L) -> Result<(), ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await
    }

    /// Returns the replica's cached `promised_epoch`.
    pub async fn promised_epoch(&self) -> Epoch {
        self.inner.lock().await.promised_epoch
    }

    /// Synchronizes cached `promised_epoch` (and any interrupted write state) with durable `log`.
    pub async fn sync_promised_epoch<L: LogDevice>(&self, log: &L) -> Result<Epoch, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        sync_meta_inner(log, &mut guard).await
    }

    /// Returns the replica's durable tip `(position, epoch)`.
    pub async fn last_point(&self) -> LogPoint {
        self.inner.lock().await.last_point()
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
    pub(crate) async fn has_intact_barrier_for_epoch(&self, epoch: Epoch) -> bool {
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

    /// Compares an archive entry to a cached committed entry without starting journal I/O.
    /// An interrupted write or changed promise makes the cached proof unavailable.
    pub async fn matches_cached_commit(&self, expected_epoch: Epoch, entry: &LogEntry) -> bool {
        let guard = self.inner.lock().await;
        !guard.needs_resync
            && guard.promised_epoch == expected_epoch
            && entry.position <= guard.commit_index
            && guard.entries.get(&entry.position) == Some(entry)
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
        if guard.promised_epoch > epoch {
            return Err(ReplError::Fenced {
                promised_epoch: guard.promised_epoch,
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
        if guard.promised_epoch > epoch {
            return Err(ReplError::Fenced {
                promised_epoch: guard.promised_epoch,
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

    /// Durably advances `promised_epoch` to at least `epoch` (`A1`), synchronizing against
    /// durable [`LogDevice::load_meta`] so external updates (e.g. `coord::attempt_takeover`)
    /// are never masked.
    pub async fn fence_epoch<L: LogDevice>(
        &self,
        log: &L,
        epoch: Epoch,
    ) -> Result<Epoch, ReplError> {
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        match ensure_promised_epoch(log, &mut guard, epoch).await? {
            Ok(promised) | Err(promised) => Ok(promised),
        }
    }

    /// Advances the local `commit_index` (clamped to the durable log tip).
    pub async fn advance_commit_index(&self, commit_index: LogPosition) {
        let mut guard = self.inner.lock().await;
        let capped = commit_index.min(guard.last_point().position);
        if capped > guard.commit_index {
            guard.commit_index = capped;
        }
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
        match self.handle_append(log, &req).await? {
            AppendResponse::Accepted { .. } => Ok(entries.last().map_or(prev, |entry| LogPoint {
                position: entry.position,
                epoch: entry.epoch,
            })),
            AppendResponse::Fenced { promised_epoch } => Err(ReplError::Fenced { promised_epoch }),
            AppendResponse::LogMismatch { last_point, .. } => Err(ReplError::LogMismatch {
                prev,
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
        validate_append_request(req)?;
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;

        if let Err(promised_epoch) = ensure_promised_epoch(log, &mut guard, req.epoch).await? {
            return Ok(AppendResponse::Fenced { promised_epoch });
        }

        if !guard.matches_prev(req.prev) {
            return Ok(AppendResponse::LogMismatch {
                promised_epoch: guard.promised_epoch,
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
                apply_append_entries(log, &mut guard, req, &req.entries[idx..]).await?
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
            promised_epoch: guard.promised_epoch,
            durable_position: max_verified,
        })
    }

    /// Processes an incoming [`ProbeRequest`] during epoch recovery (`A1`, `A4`).
    pub async fn handle_probe<L: LogDevice>(
        &self,
        log: &L,
        req: &ProbeRequest,
    ) -> Result<ProbeResponse, ReplError> {
        if req.epoch.0 == 0 {
            return Err(ReplError::InvalidRequest(
                "probe epoch must be >= 1".to_owned(),
            ));
        }
        self.check_partition_id(&req.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        if let Err(promised_epoch) = ensure_promised_epoch(log, &mut guard, req.epoch).await? {
            return Ok(ProbeResponse::Fenced { promised_epoch });
        }

        let max = req.max_entries.min(MAX_ENTRIES_PER_RPC);
        let start = LogPosition(req.entries_after.0.saturating_add(1));
        let entries = guard.collect_bounded_range(start, None, max, MAX_RPC_ENTRIES_WIRE_BYTES)?;

        Ok(ProbeResponse::Ok {
            promised_epoch: guard.promised_epoch,
            last_point: guard.last_point(),
            commit_index: guard.commit_index,
            min_witness_point: guard.min_witness_point,
            entries,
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
            promised_epoch: guard.promised_epoch,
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
