//! Degraded RF-1 segment recovery (`A5`, `A6`, `I1`).

mod archive;

use std::time::Duration;

use strata_substrate::{Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectStore};

use crate::coord::{PartitionHead, load_owner_history_entry};
use crate::object_io::ArchiveReadback;

use self::archive::Archive;
use super::degraded::StoreCheck;
use super::error::ReplError;
use super::replica::{ReplicaState, VerifiedOwnerReplayCut};
use super::rpc::{
    LogRecord, MAX_ENTRIES_PER_RPC, MAX_RPC_ENTRIES_WIRE_BYTES, estimated_entry_wire_bytes,
};

/// Result of recovering degraded RF-1 segments from object storage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DegradedRecoveryResult {
    /// Highest recovered position from object storage.
    pub recovered_pos: LogPosition,
    /// Longest contiguous prefix proven to match the local log in object storage.
    pub verified_uploaded_pos: LogPosition,
}

impl super::PartitionOwner {
    pub(super) async fn recover_reclaimed_upload_progress<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<(), ReplError> {
        let replica = &self.local_replica;
        let cut = replica
            .verified_owner_replay_cut(log, env.clock(), &self.head)
            .await?;
        if self.head.uses_shared_a5() || cut.point.position <= self.degraded_committed_uploaded_pos
        {
            return Ok(());
        }
        verify_legacy_archive_startup(
            env,
            &self.head,
            cut.point,
            None,
            cut.digest,
            Duration::from_secs(10),
        )
        .await?;
        if replica
            .verified_owner_replay_cut(log, env.clock(), &self.head)
            .await?
            != cut
        {
            return Err(ReplError::ReplayAnchorChanged);
        }
        self.degraded_committed_uploaded_pos = cut.point.position;
        self.degraded_uploaded_pos = cut.point.position;
        Ok(())
    }
}

/// Reconciles the selected archived log with the local journal in bounded chunks.
pub(super) async fn recover_degraded_segments<E: Env>(
    env: &E,
    log: &E::Log,
    head: &PartitionHead,
    local_replica: &ReplicaState,
    check: StoreCheck,
) -> Result<DegradedRecoveryResult, ReplError> {
    let store = env.primary_store();
    let cut = if head.degraded {
        local_replica
            .verified_owner_replay_cut(log, env.clock(), head)
            .await?
    } else {
        VerifiedOwnerReplayCut::default()
    };
    let archive = Archive::load(store, head, check, LogPosition(u64::MAX)).await?;
    if cut.point.position.0 != 0 {
        archive
            .verify_published_prefix(store, head, cut.point, None, cut.digest)
            .await?;
    }
    let summary = summarize_archive(store, head, local_replica, &archive, cut.point).await?;
    if cut.point.position.0 != 0
        && local_replica
            .verified_owner_replay_cut(log, env.clock(), head)
            .await?
            != cut
    {
        return Err(ReplError::ReplayAnchorChanged);
    }
    let decision = recovery_decision(head, local_replica, &archive, &summary).await?;
    if let RecoveryDecision::Reconcile = decision {
        reconcile_archive(store, log, head, local_replica, &archive, &summary).await?;
    }
    if let RecoveryDecision::Ignore = decision {
        return Ok(DegradedRecoveryResult {
            recovered_pos: cut.point.position,
            verified_uploaded_pos: cut.point.position,
        });
    }
    Ok(DegradedRecoveryResult {
        recovered_pos: summary.last.position,
        verified_uploaded_pos: summary.reusable_upload_prefix(&archive, head, cut.point, &decision),
    })
}

/// Verifies legacy coverage and any saved prefix digest before boot admission or liveness.
pub(crate) async fn verify_legacy_archive_startup<E: Env>(
    env: &E,
    head: &PartitionHead,
    cut: LogPoint,
    expiration: Option<&LogEntry>,
    expected_digest: Option<[u8; 32]>,
    io_timeout: Duration,
) -> Result<(), ReplError> {
    let store = ArchiveReadback::new(env.primary_store(), env.clock(), io_timeout);
    if let Some(entry) = expiration {
        require_acknowledged_expiration(&store, head, entry).await?;
    }
    let through = expiration.map_or(cut.position, |entry| entry.position);
    Archive::load(&store, head, StoreCheck::StagedRecovery, through)
        .await?
        .verify_published_prefix(&store, head, cut, expiration, expected_digest)
        .await
}

/// Checks a covered activation barrier in the same published archive view as the cut digest.
pub(crate) async fn verify_legacy_archive_barrier<E: Env>(
    env: &E,
    head: &PartitionHead,
    cut: LogPoint,
    barrier: LogPoint,
    expected_digest: [u8; 32],
    io_timeout: Duration,
) -> Result<(), ReplError> {
    let store = ArchiveReadback::new(env.primary_store(), env.clock(), io_timeout);
    let archive = Archive::load(&store, head, StoreCheck::StagedRecovery, cut.position).await?;
    archive
        .verify_published_prefix(&store, head, cut, None, Some(expected_digest))
        .await?;
    archive
        .verify_activation_barrier(&store, head, barrier)
        .await
}

async fn require_acknowledged_expiration(
    store: &impl ObjectStore,
    head: &PartitionHead,
    entry: &LogEntry,
) -> Result<(), ReplError> {
    let activation = load_owner_history_entry(store, head, entry.epoch).await?;
    if activation.is_some_and(|activation| {
        !activation.is_abandoned()
            && activation
                .first_position
                .is_some_and(|first| first <= entry.position)
            && activation
                .last_position
                .is_some_and(|last| last >= entry.position)
    }) {
        return Ok(());
    }
    Err(ReplError::InvalidRequest(format!(
        "legacy A5 owner history does not acknowledge expiration entry at {} in epoch {}",
        entry.position.0, entry.epoch.0
    )))
}

#[derive(Default)]
struct ArchiveSummary {
    last: LogPoint,
    last_barrier: Epoch,
    ends_with_barrier: bool,
    matched_prefix: LogPosition,
    first_diff: Option<LogPosition>,
    first_target_diff: Option<LogPosition>,
}

impl ArchiveSummary {
    fn reusable_upload_prefix(
        &self,
        archive: &Archive,
        head: &PartitionHead,
        cut: LogPoint,
        decision: &RecoveryDecision,
    ) -> LogPosition {
        let verified = if head.prev_quorum.is_some() {
            cut.position
        } else if matches!(decision, RecoveryDecision::Reconcile) {
            self.last.position
        } else {
            self.matched_prefix
        };
        // Activation must republish any recovered entries that would disappear
        // from the archive when a later head no longer carries the A5 floor.
        archive
            .first_copied_position()
            .map_or(verified, |first| verified.min(LogPosition(first.0 - 1)))
    }

    fn record(
        &mut self,
        entry: &LogEntry,
        local_matches: bool,
        upload_epoch: Epoch,
        recovery_epoch: Epoch,
    ) -> Result<(), ReplError> {
        if self.last.position.0.checked_add(1) != Some(entry.position.0) {
            return Err(ReplError::A5Gap {
                epoch: recovery_epoch,
                after: self.last.position,
                found: entry.position,
            });
        }
        if entry.epoch < self.last.epoch {
            return Err(ReplError::Codec(format!(
                "non-monotonic epoch in degraded segments at pos {}: {} < {}",
                entry.position.0, entry.epoch.0, self.last.epoch.0
            )));
        }
        self.last = LogPoint {
            position: entry.position,
            epoch: entry.epoch,
        };
        self.ends_with_barrier = LogRecord::decode(&entry.payload)
            .is_ok_and(|rec| rec == LogRecord::Barrier { epoch: entry.epoch });
        if self.ends_with_barrier {
            self.last_barrier = entry.epoch;
        }
        if !local_matches {
            self.first_diff.get_or_insert(entry.position);
            if upload_epoch == recovery_epoch {
                self.first_target_diff.get_or_insert(entry.position);
            }
        }
        if self.first_diff.is_none() {
            self.matched_prefix = entry.position;
        }
        Ok(())
    }
}

async fn summarize_archive<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    local: &ReplicaState,
    archive: &Archive,
    cut: LogPoint,
) -> Result<ArchiveSummary, ReplError> {
    let mut summary = ArchiveSummary {
        last: cut,
        matched_prefix: cut.position,
        ..ArchiveSummary::default()
    };
    for (start, span) in archive.spans().filter(|(_, span)| span.end > cut.position) {
        let start = start.max(LogPosition(cut.position.0 + 1));
        let (epoch, entries) = archive
            .read_span(store, &head.partition_id, start, span)
            .await?;
        for entry in &entries {
            summary.record(entry, local.matches_entry(entry).await, epoch, head.epoch)?;
        }
    }
    Ok(summary)
}

enum RecoveryDecision {
    Ignore,
    KeepLocal,
    Reconcile,
}

async fn recovery_decision(
    head: &PartitionHead,
    local: &ReplicaState,
    archive: &Archive,
    summary: &ArchiveSummary,
) -> Result<RecoveryDecision, ReplError> {
    let local_tip = local.last_point().await;
    if summary.last.position == LogPosition(0) {
        return Ok(RecoveryDecision::Ignore);
    }
    if !archive.has_epoch(head.epoch) {
        // Older degraded uploads may predate the activated quorum that still needs recovery.
        if head
            .prev_quorum
            .as_ref()
            .is_some_and(|prev| summary.last_barrier <= prev.epoch)
        {
            return Ok(RecoveryDecision::Ignore);
        }
        return if (summary.last.epoch, summary.last.position)
            > (local_tip.epoch, local_tip.position)
        {
            Ok(RecoveryDecision::Reconcile)
        } else {
            Ok(RecoveryDecision::KeepLocal)
        };
    }
    if summary.ends_with_barrier && summary.last.epoch == head.epoch {
        if local_tip.epoch != head.epoch {
            return Ok(RecoveryDecision::Reconcile);
        }
        if local_tip != summary.last || summary.first_diff.is_some() {
            return Err(ReplError::InvalidRequest(format!(
                "local log diverges from uploaded target_epoch {} degraded log",
                head.epoch.0
            )));
        }
        return Ok(RecoveryDecision::KeepLocal);
    }
    validate_partial_upload(head, local, summary).await?;
    Ok(RecoveryDecision::KeepLocal)
}

async fn validate_partial_upload(
    head: &PartitionHead,
    local: &ReplicaState,
    summary: &ArchiveSummary,
) -> Result<(), ReplError> {
    if !local.has_intact_barrier_for_epoch(head.epoch).await {
        return Err(ReplError::InvalidRequest(format!(
            "cannot resume partial target_epoch {} degraded upload without local activation barrier",
            head.epoch.0
        )));
    }
    if let Some(pos) = summary.first_target_diff {
        return Err(ReplError::InvalidRequest(format!(
            "local log diverges from uploaded target_epoch {} degraded entry at pos {}",
            head.epoch.0, pos.0
        )));
    }
    Ok(())
}

async fn reconcile_archive<S: ObjectStore, L: LogDevice>(
    store: &S,
    log: &L,
    head: &PartitionHead,
    local: &ReplicaState,
    archive: &Archive,
    summary: &ArchiveSummary,
) -> Result<(), ReplError> {
    if let Some(diff) = summary.first_diff {
        replay_archive_suffix(store, log, head, local, archive, diff, summary.last).await?;
    }
    let final_local = local.last_point().await;
    if final_local != summary.last {
        return Err(ReplError::Codec(format!(
            "reconciled degraded local tip ({}, {}) mismatches recovered ({}, {})",
            final_local.position.0,
            final_local.epoch.0,
            summary.last.position.0,
            summary.last.epoch.0
        )));
    }
    Ok(())
}

async fn replay_archive_suffix<S: ObjectStore, L: LogDevice>(
    store: &S,
    log: &L,
    head: &PartitionHead,
    local: &ReplicaState,
    archive: &Archive,
    diff: LogPosition,
    target: LogPoint,
) -> Result<(), ReplError> {
    let partition = &head.partition_id;
    let mut chunk = Vec::new();
    let mut chunk_bytes = 0_usize;
    for (start, span) in archive.spans().filter(|(_, span)| span.end >= diff) {
        let (_, entries) = archive
            .read_span(store, partition, start.max(diff), span)
            .await?;
        for entry in entries {
            let bytes = estimated_entry_wire_bytes(&entry);
            if !chunk.is_empty()
                && (chunk.len() >= MAX_ENTRIES_PER_RPC
                    || chunk_bytes.saturating_add(bytes) > MAX_RPC_ENTRIES_WIRE_BYTES)
            {
                append_recovered_chunk(log, partition, head.epoch, local, &chunk, target).await?;
                chunk.clear();
                chunk_bytes = 0;
            }
            chunk_bytes = chunk_bytes.saturating_add(bytes);
            chunk.push(entry);
        }
    }
    if !chunk.is_empty() {
        append_recovered_chunk(log, partition, head.epoch, local, &chunk, target).await?;
    }
    Ok(())
}

async fn append_recovered_chunk<L: LogDevice>(
    log: &L,
    partition_id: &str,
    target_epoch: Epoch,
    local_replica: &ReplicaState,
    chunk: &[LogEntry],
    recovered_last: LogPoint,
) -> Result<(), ReplError> {
    let prev_pos = LogPosition(chunk[0].position.0.saturating_sub(1));
    let prev = local_replica.point_at(prev_pos).await.ok_or_else(|| {
        ReplError::Codec(format!(
            "missing local prev point at pos {} during degraded recovery",
            prev_pos.0
        ))
    })?;
    let chunk_end = chunk.last().expect("non-empty chunk").position;
    let catchup_target = (chunk_end < recovered_last.position).then_some(recovered_last);
    local_replica
        .append_as_owner_with_target(log, partition_id, target_epoch, prev, chunk, catchup_target)
        .await?;
    Ok(())
}
