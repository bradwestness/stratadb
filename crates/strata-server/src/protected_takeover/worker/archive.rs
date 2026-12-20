//! Selects or opens the uploader for protected recovery.

use std::sync::Arc;

use anyhow::{Context, Result};
use strata_node::archive::{ArchiveReadError, UploadError};
use strata_node::coord::PartitionHead;
use strata_node::repl::{ReplError, ReplicaState};
use strata_substrate::{Env, LogPoint, StoreError};
use tokio::task::JoinHandle as TaskHandle;

use crate::archive_runtime::BootstrapArchive;
use crate::grpc::ServerContext;

pub(super) enum ArchivePreparation<'a> {
    Ready(Option<&'a BootstrapArchive>),
    Deferred,
}

#[derive(Default)]
pub(super) struct RecoveryArchive {
    started: Option<StartedArchive>,
}

struct StartedArchive {
    bootstrap: BootstrapArchive,
    uploader: TakeoverUploader,
    start: LogPoint,
}

impl RecoveryArchive {
    pub(super) fn take_uploader(&mut self) -> Option<TakeoverUploader> {
        self.started.take().map(|session| session.uploader)
    }

    pub(super) async fn prepare<'a>(
        &'a mut self,
        ctx: &'a Arc<ServerContext>,
        head: &PartitionHead,
        replica: &ReplicaState,
    ) -> Result<ArchivePreparation<'a>> {
        if ctx.staged_a5.is_none() {
            return Ok(ArchivePreparation::Ready(None));
        }
        let startup = ctx.bootstrap_archive.as_ref();
        if let Some(startup) = startup.filter(|archive| !archive.is_retired()) {
            return Ok(ArchivePreparation::Ready(Some(startup)));
        }
        let Some(start) = verified_archive_start(ctx, head, replica).await? else {
            return Ok(ArchivePreparation::Deferred);
        };
        if self.started.is_none() {
            let verify =
                async { Ok(verified_archive_start(ctx, head, replica).await? == Some(start)) };
            let (bootstrap, worker) = match BootstrapArchive::for_takeover(
                ctx, head, start, startup, verify,
            )
            .await
            {
                Ok(Some(archive)) => archive,
                Ok(None) => return Ok(ArchivePreparation::Deferred),
                Err(err) if archive_store_unavailable(&err) => {
                    tracing::debug!(%err, partition = %ctx.partition_id, "retrying takeover archive preparation");
                    return Ok(ArchivePreparation::Deferred);
                }
                Err(err) => return Err(err),
            };
            self.started = Some(StartedArchive {
                bootstrap,
                uploader: TakeoverUploader(worker.spawn(ctx)),
                start,
            });
        }
        let session = self.started.as_ref().context("missing recovery archive")?;
        anyhow::ensure!(session.start == start, ReplError::ReplayAnchorChanged);
        Ok(ArchivePreparation::Ready(Some(&session.bootstrap)))
    }
}

fn archive_store_unavailable(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<UploadError>(),
        Some(
            UploadError::Store(StoreError::Unavailable(_))
                | UploadError::ResumeRead(ArchiveReadError::Store(StoreError::Unavailable(_)))
        )
    )
}

async fn verified_archive_start(
    ctx: &ServerContext,
    head: &PartitionHead,
    replica: &ReplicaState,
) -> Result<Option<LogPoint>, ReplError> {
    let base = replica.replay_base().await;
    if base == LogPoint::default() {
        return Ok(Some(base));
    }
    let log = ctx.env.log_device().ok_or(ReplError::MissingLogDevice)?;
    match replica.verified_reclaimed_checkpoint(log, head, base).await {
        Ok(checkpoint) => Ok(checkpoint.map(|checkpoint| checkpoint.point)),
        Err(ReplError::ReplayAnchorChanged) => Ok(None),
        Err(error) => Err(error),
    }
}

#[derive(Debug)]
pub(crate) struct TakeoverUploader(TaskHandle<Result<()>>);

impl TakeoverUploader {
    pub(crate) async fn join(mut self, ctx: &ServerContext) -> Result<()> {
        let result = (&mut self.0)
            .await
            .context("join recovery archive task")
            .and_then(|result| result);
        if result.is_err() {
            ctx.set_ready(false);
            ctx.trigger_shutdown();
        }
        result
    }
}

impl Drop for TakeoverUploader {
    fn drop(&mut self) {
        self.0.abort();
    }
}
