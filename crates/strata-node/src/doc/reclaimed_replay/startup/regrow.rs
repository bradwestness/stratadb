//! Proves the published RF1 predecessor of an interrupted dual-write or legacy regrow.

use strata_substrate::{LogPoint, LogPosition, SharedPrimaryStore, VersionToken};

use crate::archive::CheckpointRetentionPolicy;
use crate::coord::{A5ArchiveMode, PartitionHead, load_owner_history_entry_with_mode};
use crate::doc::DocError;
use crate::object_io::MetadataIo;
use crate::repl::{LogRecord, ReplError, ReplicaState, verify_legacy_archive_barrier};

use super::{
    DocumentReplayContext, METADATA_READ_TIMEOUT, ReclaimedJournalStartup, ReclaimedReplayError,
    StartupTarget, entry_at, startup_scope, with_metadata_deadline,
};

impl ReclaimedJournalStartup {
    /// Verifies the pending regrow's carried A5 watermark and predecessor barrier,
    /// then prepares the ordinary reclaimed owner proof against the same journal anchor.
    pub async fn prepare_legacy_regrow_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        watermark: LogPosition,
    ) -> Result<Option<Self>, DocError> {
        Self::prepare_regrow_at_head(env, replica, node_id, record, watermark, None).await
    }

    /// Verifies a pending staged regrow and its reclaimed prefix under protected retention.
    pub async fn prepare_staged_regrow_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        watermark: LogPosition,
        retention: &CheckpointRetentionPolicy,
    ) -> Result<Option<Self>, DocError> {
        if !retention.protects(record.0.retention_class) {
            return Err(ReclaimedReplayError::Invalid(
                "reclaimed staged regrow requires protected retention",
            )
            .into());
        }
        Self::prepare_regrow_at_head(env, replica, node_id, record, watermark, Some(retention))
            .await
    }

    async fn prepare_regrow_at_head<E: SharedPrimaryStore>(
        env: &E,
        replica: &ReplicaState,
        node_id: &str,
        record: (PartitionHead, VersionToken),
        watermark: LogPosition,
        retention: Option<&CheckpointRetentionPolicy>,
    ) -> Result<Option<Self>, DocError> {
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let Some(anchor) = replica.reclaimed_startup_anchor(log).await? else {
            return Ok(None);
        };
        let head = &record.0;
        let context = DocumentReplayContext::from_base(&anchor.base, &startup_scope(head)?)?;
        let barrier = predecessor_barrier(
            env,
            replica,
            head,
            context.base,
            watermark,
            retention.is_some(),
        )
        .await?;
        verify_regrow_barrier(env, replica, head, &context, barrier).await?;
        let proof = Self::prepare_with_anchor(
            env,
            replica,
            StartupTarget::ReplicaOrOwner(Some(node_id)),
            record,
            anchor,
        )
        .await?;
        if let Some(retention) = retention {
            let covered = (barrier.position <= context.base.position).then_some(barrier);
            proof
                .verify_staged_owner_prefix(env, replica, retention, covered)
                .await?;
        }
        Ok(Some(proof))
    }
}

async fn verify_regrow_barrier<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    context: &DocumentReplayContext,
    barrier: LogPoint,
) -> Result<(), DocError> {
    if barrier.position <= context.base.position {
        let digest = context.sealed_prefix_digest.ok_or(ReclaimedReplayError::Invalid(
                "reclaimed legacy regrow requires a saved digest for its archived activation barrier",
            ))?;
        verify_legacy_archive_barrier(
            env,
            head,
            context.base,
            barrier,
            digest,
            METADATA_READ_TIMEOUT,
        )
        .await?;
    } else if context.base.epoch >= barrier.epoch
        || !entry_at(replica, barrier).await.is_some_and(|entry| {
            LogRecord::decode(&entry.payload).is_ok_and(|record| {
                record
                    == LogRecord::Barrier {
                        epoch: barrier.epoch,
                    }
            })
        })
    {
        return Err(ReclaimedReplayError::Invalid(
            "reclaimed legacy regrow requires its retained degraded activation barrier",
        )
        .into());
    }
    Ok(())
}

async fn predecessor_barrier<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    head: &PartitionHead,
    base: LogPoint,
    watermark: LogPosition,
    stages_a5: bool,
) -> Result<LogPoint, DocError> {
    let missing = || {
        ReclaimedReplayError::Invalid(
            "reclaimed legacy regrow requires a retained watermark from its published degraded predecessor",
        )
    };
    let point = replica
        .point_at(watermark)
        .await
        .filter(|point| {
            base.position < point.position && base.epoch <= point.epoch && point.epoch < head.epoch
        })
        .ok_or_else(missing)?;
    let history = with_metadata_deadline(env, async {
        load_owner_history_entry_with_mode(
            env.primary_store(),
            head,
            point.epoch,
            MetadataIo::Background,
        )
        .await
        .map_err(ReplError::from)
        .map_err(DocError::from)
    })
    .await?;
    let position = history
        .filter(|entry| {
            entry.node_id == head.owner
                && (entry.a5_archive_mode == A5ArchiveMode::Legacy
                    || (stages_a5 && entry.a5_archive_mode == A5ArchiveMode::Staged))
                && entry.last_position == Some(watermark)
        })
        .and_then(|entry| entry.first_position)
        .filter(|position| *position <= watermark)
        .ok_or_else(missing)?;
    Ok(LogPoint {
        position,
        epoch: point.epoch,
    })
}
