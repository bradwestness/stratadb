//! Hands the staged uploader from the first activation to the live journal source.

use std::sync::Arc;

use anyhow::{Context, Result};
use strata_node::coord::PartitionHead;
use strata_node::doc::{ArchivePrefix, JournalUploadQueue, PartitionDocumentStore};
use strata_substrate::Epoch;
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;

use super::{ArchiveSource, ArchiveWorker, resume, validate_staged_scope};

type AppliedPrefix = watch::Receiver<Option<ArchivePrefix>>;

pub(crate) struct BootstrapArchive {
    queue: Arc<Mutex<JournalUploadQueue>>,
    applied: Mutex<Option<oneshot::Sender<AppliedPrefix>>>,
}

impl BootstrapArchive {
    pub(crate) fn queue(&self) -> Arc<Mutex<JournalUploadQueue>> {
        Arc::clone(&self.queue)
    }

    async fn follow(&self, source: &ArchiveSource) -> Result<()> {
        let applied = self
            .applied
            .lock()
            .await
            .take()
            .context("bootstrap archive already has an applied journal source")?;
        applied
            .send(source.prefix.clone())
            .map_err(|_| anyhow::anyhow!("bootstrap archive stopped before owner installation"))
    }
}

pub(crate) struct BootstrapWorker {
    worker: ArchiveWorker,
    applied: oneshot::Receiver<AppliedPrefix>,
}

impl BootstrapWorker {
    pub(crate) fn spawn(self, ctx: &Arc<ServerContext>) -> JoinHandle<()> {
        let ctx = Arc::clone(ctx);
        tokio::spawn(async move {
            self.worker
                .run(&ctx, true, async { self.applied.await.ok() })
                .await;
        })
    }
}

pub(crate) fn prepare_bootstrap(
    ctx: &mut ServerContext,
    head: Option<&PartitionHead>,
) -> Result<Option<BootstrapWorker>> {
    let Some(head) = head.filter(|head| should_stage_initial_barrier(ctx, head)) else {
        return Ok(None);
    };
    validate_staged_scope(ctx, head)?;
    let worker = ArchiveWorker::open(ctx, head, resume::ResumePlan::default())?;
    let (tx, applied) = oneshot::channel();
    ctx.bootstrap_archive = Some(BootstrapArchive {
        queue: Arc::clone(&worker.queue),
        applied: Mutex::new(Some(tx)),
    });
    Ok(Some(BootstrapWorker { worker, applied }))
}

fn should_stage_initial_barrier(ctx: &ServerContext, head: &PartitionHead) -> bool {
    ctx.staged_a5.is_some()
        && head.owner == ctx.node_id
        && head.epoch == Epoch(1)
        && head.degraded
        && !head.activated
        && head.owner_node_epoch == 0
        && head.archive_fence.is_none()
}

pub(crate) async fn source_for_owner(
    ctx: &ServerContext,
    store: PartitionDocumentStore,
) -> Result<(PartitionDocumentStore, Option<ArchiveSource>)> {
    if let Some(bootstrap) = &ctx.bootstrap_archive {
        let source = ArchiveSource::new(&store)
            .context("bootstrap archive requires a full-profile owner")?;
        bootstrap.follow(&source).await?;
        return Ok((store, Some(source)));
    }
    if ctx.staged_a5.is_some() {
        let (store, source) = Box::pin(ArchiveSource::staged(ctx, store)).await?;
        return Ok((store, Some(source)));
    }
    let source = ArchiveSource::new(&store);
    Ok((store, source))
}
