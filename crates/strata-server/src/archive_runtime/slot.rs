//! Direct read locations for previously verified archive entries.

use std::num::NonZeroU64;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use strata_node::archive::{ArchiveIncarnation, CatalogReplay, ReplayStep};
use strata_node::coord::RetentionClass;
use strata_node::doc::DocumentVersion;
use strata_node::repl::ReplicaState;
use strata_substrate::{Env, LogDevice, LogPoint, LogPosition, ObjectStore};

use crate::grpc::ServerContext;

#[cfg(test)]
mod tests;

pub(crate) struct SlotStream {
    pub(crate) generation: u64,
    pub(crate) retention_class: RetentionClass,
    pub(crate) incarnation: ArchiveIncarnation,
}

#[derive(Clone)]
pub(super) struct VerifiedSlot {
    pub(super) stream: Arc<SlotStream>,
    pub(super) sequence: NonZeroU64,
    pub(super) after: LogPoint,
    pub(super) through: LogPosition,
}

impl VerifiedSlot {
    pub(super) async fn verify(
        &self,
        ctx: &ServerContext,
        version: DocumentVersion,
    ) -> Result<bool> {
        let replica = ctx
            .replica
            .as_ref()
            .context("archive owner has no replica")?;
        let log = ctx
            .env
            .log_device()
            .context("archive owner has no journal")?;
        self.verify_for_partition(ctx, &ctx.partition_id, replica, log, version)
            .await
    }

    pub(super) async fn verify_for_partition(
        &self,
        ctx: &ServerContext,
        partition_id: &str,
        replica: &ReplicaState,
        log: &impl LogDevice,
        version: DocumentVersion,
    ) -> Result<bool> {
        let store = ctx.env.primary_store();
        let advisory = super::advisory_filesystem_store(store);
        self.verify_in(
            advisory.as_ref().unwrap_or(store),
            partition_id,
            replica,
            log,
            version,
        )
        .await
    }

    async fn verify_in(
        &self,
        store: &impl ObjectStore,
        partition_id: &str,
        replica: &ReplicaState,
        log: &impl LogDevice,
        version: DocumentVersion,
    ) -> Result<bool> {
        let mut replay = CatalogReplay::open_verified_slot(
            store,
            partition_id,
            self.stream.retention_class,
            &self.stream.incarnation,
            self.sequence,
            self.after,
        )
        .await?;
        ensure!(
            replay.generation() == self.stream.generation,
            "archive generation changed since the slot was recorded"
        );
        let epoch = replay.partition_epoch();
        loop {
            match replay.next().await? {
                ReplayStep::Entry(entry) if entry.position == version.position => {
                    return Ok(entry.epoch == version.epoch
                        && replica.verify_committed_entry(log, epoch, &entry).await?);
                }
                ReplayStep::Entry(_) => {}
                ReplayStep::HistoryPending { .. } => tokio::task::yield_now().await,
                _ => return Ok(false),
            }
        }
    }
}
