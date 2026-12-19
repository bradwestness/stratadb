//! Hands the staged uploader from startup activation to the live journal source.

use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Context, Result, ensure};
use strata_node::coord::{PartitionHead, RetentionClass, load_head_for_readback};
use strata_node::doc::{ArchivePrefix, DocError, JournalUploadQueue, PartitionDocumentStore};
use strata_node::repl::ReplError;
use strata_substrate::{Env, Epoch, VersionToken};
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;

use super::{ArchiveDrive, ArchiveSource, ArchiveWorker, resume, validate_staged_scope};

type AppliedPrefix = watch::Receiver<Option<ArchivePrefix>>;

pub(crate) struct BootstrapArchive {
    generation: u64,
    retention_class: RetentionClass,
    queue: Arc<Mutex<JournalUploadQueue>>,
    applied: StdMutex<Option<oneshot::Sender<AppliedPrefix>>>,
}

impl BootstrapArchive {
    pub(crate) fn for_takeover(
        ctx: &Arc<ServerContext>,
        head: &PartitionHead,
    ) -> Result<(Self, JoinHandle<Result<()>>)> {
        validate_staged_scope(ctx, head)?;
        let (archive, worker) = Self::open(ctx, head, resume::ResumePlan::default())?;
        Ok((archive, worker.spawn(ctx)))
    }

    fn open(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
    ) -> Result<(Self, BootstrapWorker)> {
        let worker = ArchiveWorker::open(ctx, head, resumed)?;
        let (tx, applied) = oneshot::channel();
        let archive = Self {
            generation: head.generation,
            retention_class: head.retention_class,
            queue: Arc::clone(&worker.queue),
            applied: StdMutex::new(Some(tx)),
        };
        Ok((archive, BootstrapWorker { worker, applied }))
    }

    pub(crate) fn queue(&self, head: &PartitionHead) -> Result<Arc<Mutex<JournalUploadQueue>>> {
        self.verify_scope(head)?;
        Ok(Arc::clone(&self.queue))
    }

    fn verify_scope(&self, head: &PartitionHead) -> Result<()> {
        ensure!(
            self.generation == head.generation && self.retention_class == head.retention_class,
            "startup archive stream changed during owner recovery"
        );
        Ok(())
    }

    fn follow(&self, source: &ArchiveSource) -> Result<()> {
        let applied = self
            .applied
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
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
    pub(crate) fn spawn(self, ctx: &Arc<ServerContext>) -> JoinHandle<Result<()>> {
        let ctx = Arc::clone(ctx);
        tokio::spawn(async move {
            self.worker
                .run(&ctx, true, async { self.applied.await.ok() })
                .await
        })
    }
}

pub(crate) async fn prepare_bootstrap(
    ctx: &mut ServerContext,
    head: Option<&PartitionHead>,
) -> Result<Option<BootstrapWorker>> {
    let Some(head) =
        head.filter(|head| ctx.staged_a5.is_some() && head.owner == ctx.node_id && head.degraded)
    else {
        return Ok(None);
    };
    let restart = should_stage_restart(ctx, head).await;
    if !restart && !should_stage_startup(ctx, head) {
        return Ok(None);
    }
    validate_staged_scope(ctx, head)?;
    let resumed = if restart {
        let replica = ctx.replica.as_deref().context("missing restart replica")?;
        let resumed = resume::find_for_restart(ctx, head)
            .await
            .context("archive generation changed during startup search")?;
        // Every skipped entry matched the durable journal below the old head's
        // published boundary. Protect that prefix before accepting any peer RPCs.
        replica.advance_commit_index(resumed.point().position).await;
        resumed
    } else {
        resume::ResumePlan::default()
    };
    let (archive, worker) = BootstrapArchive::open(ctx, head, resumed)?;
    ctx.bootstrap_archive = Some(archive);
    Ok(Some(worker))
}

fn should_stage_startup(ctx: &ServerContext, head: &PartitionHead) -> bool {
    let recovering_shared_shrink =
        head.uses_shared_a5() && !head.activated && head.prev_quorum.is_some();
    let cutting_over = ctx.shared_only_a5 && !head.requires_protected_a5_recovery();
    recovering_shared_shrink || cutting_over || should_stage_initial_barrier(head)
}

fn should_stage_initial_barrier(head: &PartitionHead) -> bool {
    head.epoch == Epoch(1)
        && !head.activated
        && head.owner_node_epoch == 0
        && head.archive_fence.is_none()
}

async fn should_stage_restart(ctx: &ServerContext, head: &PartitionHead) -> bool {
    let Some(replica) = &ctx.replica else {
        return false;
    };
    head.activated
        && !head.requires_protected_a5_recovery()
        && head.owner_node_epoch > 0
        && ctx
            .env
            .local_node_epoch(&ctx.node_id)
            .is_some_and(|boot| boot.get() > head.owner_node_epoch)
        && replica.has_intact_barrier_for_epoch(head.epoch).await
}

pub(crate) struct PreparedOwnerArchive<'a>(OwnerArchive<'a>);

enum OwnerArchive<'a> {
    Deferred(Option<ArchiveSource>),
    Bootstrap(ArchiveSource, &'a BootstrapArchive),
    Staged(ArchiveSource, resume::CommittedResume),
}

impl<'a> PreparedOwnerArchive<'a> {
    pub(crate) async fn prepare(
        ctx: &ServerContext,
        store: &PartitionDocumentStore,
        running: Option<&'a BootstrapArchive>,
    ) -> Result<Self> {
        let source = ArchiveSource::new(store);
        if let Some(bootstrap) = running {
            bootstrap.verify_scope(store.owner().head())?;
            let source = source.context("bootstrap archive requires a full-profile owner")?;
            return Ok(Self(OwnerArchive::Bootstrap(source, bootstrap)));
        }
        if ctx.staged_a5.is_none() {
            return Ok(Self(OwnerArchive::Deferred(source)));
        }
        let source = source.context("staged A5 requires a full-profile owner")?;
        validate_staged_scope(ctx, &source.head)?;
        let plan = ArchiveWorker::resume(ctx, &source)
            .await?
            .context("staged A5 uploader did not start")?;
        Ok(Self(OwnerArchive::Staged(source, plan)))
    }

    pub(crate) async fn attach(
        self,
        ctx: &ServerContext,
        store: PartitionDocumentStore,
    ) -> Result<(PartitionDocumentStore, Option<ArchiveSource>)> {
        match self.0 {
            OwnerArchive::Deferred(source) => Ok((store, source)),
            OwnerArchive::Bootstrap(mut source, bootstrap) => {
                bootstrap.follow(&source)?;
                source.drive = ArchiveDrive::Attached;
                Ok((store, Some(source)))
            }
            OwnerArchive::Staged(mut source, plan) => {
                let token = store.owner().head_token();
                let worker = ArchiveWorker::open_committed(ctx, &source.head, plan, || {
                    verify_head(ctx, &source.head, token)
                })
                .await?
                .context("staged A5 archive resume proof no longer matches the journal")?;
                let queue = Arc::clone(&worker.queue);
                let store = if ctx.shared_only_a5 {
                    store.with_shared_a5_archive(queue)
                } else {
                    store.with_staged_archive(queue)
                };
                source.drive = ArchiveDrive::Prepared(Arc::new(Mutex::new(Some(worker))));
                Ok((store, Some(source)))
            }
        }
    }
}

async fn verify_head(
    ctx: &ServerContext,
    attempted: &PartitionHead,
    token: &VersionToken,
) -> Result<()> {
    // Each guarded proof attempt follows a fresh authority read. A busy proof or
    // journal resync must return here before it can publish coverage.
    let (head, current_token) =
        load_head_for_readback(ctx.env.primary_store(), &attempted.partition_id)
            .await
            .map_err(|err| DocError::from(ReplError::from(err)))?;
    if &head != attempted || &current_token != token {
        return Err(ReplError::Fenced {
            promised_epoch: head.epoch.max(attempted.epoch),
        }
        .into());
    }
    Ok(())
}
