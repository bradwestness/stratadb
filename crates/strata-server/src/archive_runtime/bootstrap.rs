//! Hands the staged uploader from startup activation to the live journal source.

use std::sync::{Arc, Mutex as StdMutex};

use anyhow::{Context, Result, ensure};
use strata_node::coord::{PartitionHead, RetentionClass, load_head_for_readback};
use strata_node::doc::{ArchivePrefix, DocError, JournalUploadQueue};
use strata_node::repl::{ReplError, ReplicaState};
use strata_substrate::{
    Env, Epoch, LogPoint, LogReplayAnchor, ObjectStore, SharedPrimaryStore, VersionToken,
};
use tokio::sync::{Mutex, oneshot, watch};
use tokio::task::JoinHandle;

use crate::grpc::ServerContext;
use crate::runtime::{ReclaimedStartupTarget, retry_reclaimed_proof};

use super::{ArchiveSource, ArchiveWorker, ProofCancelled, resume, validate_staged_scope};

use super::durability::PendingCoverage;

mod attachment;
pub(crate) use attachment::PreparedOwnerArchive;

type AppliedPrefix = watch::Receiver<Option<ArchivePrefix>>;

pub(crate) struct BootstrapArchive {
    generation: u64,
    retention_class: RetentionClass,
    queue: Arc<Mutex<JournalUploadQueue>>,
    applied: StdMutex<Option<oneshot::Sender<AppliedPrefix>>>,
    reclaimed: Option<ReclaimedCoverage>,
}

struct ReclaimedCoverage {
    pending: PendingCoverage,
    proof: resume::ResumeProof,
    startup_token: VersionToken,
    retired: watch::Sender<bool>,
    stopped: watch::Receiver<()>,
}

impl ReclaimedCoverage {
    fn check_available(&self) -> Result<()> {
        ensure!(
            !*self.retired.borrow(),
            "reclaimed startup archive was retired"
        );
        self.pending.check_available()
    }
}

impl BootstrapArchive {
    pub(crate) async fn for_takeover(
        ctx: &Arc<ServerContext>,
        head: &PartitionHead,
        verified_base: LogPoint,
        retired: Option<&Self>,
        verify_start: impl Future<Output = Result<bool, ReplError>>,
    ) -> Result<Option<(Self, BootstrapWorker)>> {
        validate_staged_scope(ctx, head)?;
        let plan = resume::ResumePlan::from_verified_base(verified_base);
        if let Some(coverage) = retired.and_then(|archive| archive.reclaimed.as_ref()) {
            // Wait for the old worker to reconcile in-flight creates before scanning slots.
            let mut stopped = coverage.stopped.clone();
            let _ = stopped.changed().await;
            let worker = ArchiveWorker::resume_takeover(ctx, head, plan, verify_start).await?;
            return Ok(worker.map(|worker| Self::from_worker(head, worker, None)));
        }
        Self::open(ctx, head, plan).map(Some)
    }

    fn open(
        ctx: &ServerContext,
        head: &PartitionHead,
        resumed: resume::ResumePlan,
    ) -> Result<(Self, BootstrapWorker)> {
        let worker = ArchiveWorker::open(ctx, head, resumed)?;
        Ok(Self::from_worker(head, worker, None))
    }

    fn from_worker(
        head: &PartitionHead,
        worker: ArchiveWorker,
        reclaimed: Option<(ReclaimedCoverage, watch::Sender<()>)>,
    ) -> (Self, BootstrapWorker) {
        let (tx, applied) = oneshot::channel();
        let (reclaimed, retirement) = reclaimed.map_or((None, None), |(coverage, stopped)| {
            let retired = coverage.retired.subscribe();
            (Some(coverage), Some((retired, stopped)))
        });
        let archive = Self {
            generation: head.generation,
            retention_class: head.retention_class,
            queue: Arc::clone(&worker.queue),
            applied: StdMutex::new(Some(tx)),
            reclaimed,
        };
        (
            archive,
            BootstrapWorker {
                worker,
                applied,
                retirement,
            },
        )
    }

    pub(crate) fn queue(&self, head: &PartitionHead) -> Result<Arc<Mutex<JournalUploadQueue>>> {
        self.verify_scope(head)?;
        if let Some(reclaimed) = &self.reclaimed {
            reclaimed.check_available()?;
        }
        Ok(Arc::clone(&self.queue))
    }

    fn verify_scope(&self, head: &PartitionHead) -> Result<()> {
        ensure!(
            self.generation == head.generation && self.retention_class == head.retention_class,
            "startup archive stream changed during owner recovery"
        );
        Ok(())
    }

    pub(crate) fn is_retired(&self) -> bool {
        self.reclaimed
            .as_ref()
            .is_some_and(|coverage| *coverage.retired.borrow())
    }

    pub(crate) fn retire_reclaimed(&self) {
        if let Some(reclaimed) = &self.reclaimed {
            reclaimed.pending.discard();
            reclaimed.retired.send_replace(true);
        }
    }

    pub(crate) async fn recover_passive(
        &self,
        ctx: &ServerContext,
        replica: &ReplicaState,
        peer_epoch: Epoch,
    ) -> Result<()> {
        if self.reclaimed.is_some() {
            self.retire_reclaimed();
            recover_passive_replica(
                ctx.env.as_ref(),
                replica,
                &ctx.node_id,
                ReplError::Fenced {
                    promised_epoch: peer_epoch,
                }
                .into(),
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) fn can_resume_reclaimed_owner(&self, token: &VersionToken) -> bool {
        self.reclaimed.as_ref().is_some_and(|reclaimed| {
            reclaimed.startup_token == *token && reclaimed.check_available().is_ok()
        })
    }

    async fn attach(
        &self,
        ctx: &ServerContext,
        source: &ArchiveSource,
        token: &VersionToken,
    ) -> Result<()> {
        let Some(reclaimed) = &self.reclaimed else {
            return self.follow(source);
        };
        reclaimed
            .proof
            .clone()
            .install(
                ctx,
                source.head.epoch,
                || verify_head(ctx.env.primary_store(), &source.head, token),
                || {
                    ctx.publish_before_shutdown(|| {
                        reclaimed.pending.publish(|| self.follow(source))
                    })
                    .ok_or(ProofCancelled)?
                },
            )
            .await?
            .context("reclaimed journal changed before publishing startup archive coverage")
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
    retirement: Option<(watch::Receiver<bool>, watch::Sender<()>)>,
}

impl BootstrapWorker {
    pub(crate) fn spawn(self, ctx: &Arc<ServerContext>) -> JoinHandle<Result<()>> {
        let ctx = Arc::clone(ctx);
        tokio::spawn(async move {
            let Self {
                worker,
                applied,
                retirement,
            } = self;
            let (retired, stopped) = retirement.unzip();
            let result = worker
                .run(&ctx, true, async { applied.await.ok() }, retired)
                .await;
            drop(stopped);
            result
        })
    }
}

pub(crate) async fn prepare_bootstrap(
    ctx: &mut ServerContext,
    head: Option<&mut (PartitionHead, VersionToken)>,
    reclaimed: Option<&LogReplayAnchor>,
) -> Result<Option<BootstrapWorker>> {
    let store = ctx.env.shared_primary_store();
    prepare_bootstrap_with_readback(ctx, head, reclaimed, store.as_ref()).await
}

pub(crate) async fn prepare_bootstrap_with_readback(
    ctx: &mut ServerContext,
    record: Option<&mut (PartitionHead, VersionToken)>,
    reclaimed: Option<&LogReplayAnchor>,
    readback: &impl ObjectStore,
) -> Result<Option<BootstrapWorker>> {
    let Some(record) =
        record.filter(|(head, _)| needs_startup_archive(ctx, head, reclaimed.is_some()))
    else {
        return Ok(None);
    };
    let (head, token) = &*record;
    let restart = reclaimed.is_some() || should_stage_restart(ctx, head).await;
    if !restart && !should_stage_startup(ctx, head) {
        return Ok(None);
    }
    validate_staged_scope(ctx, head)?;
    let (archive, worker) = if let Some(anchor) = reclaimed {
        match prepare_reclaimed_bootstrap(ctx, head, anchor, token, readback).await {
            Ok(prepared) => prepared,
            Err(err)
                if matches!(
                    err.downcast_ref::<ReplError>(),
                    Some(ReplError::Fenced { .. })
                ) =>
            {
                *record = recover_superseded_startup(ctx, err).await?;
                return Ok(None);
            }
            Err(err) => return Err(err),
        }
    } else {
        BootstrapArchive::open(ctx, head, complete_journal_plan(ctx, head, restart).await?)?
    };
    ctx.bootstrap_archive = Some(archive);
    Ok(Some(worker))
}

fn needs_startup_archive(ctx: &ServerContext, head: &PartitionHead, reclaimed: bool) -> bool {
    // Protected recovery opens its own uploader after verifying the pending claim.
    ctx.staged_a5.is_some()
        && head.owner == ctx.node_id
        && head.degraded
        && !(reclaimed && (head.sealed_recovery_required || head.requires_protected_a5_recovery()))
}

async fn recover_superseded_startup(
    ctx: &ServerContext,
    fenced: anyhow::Error,
) -> Result<(PartitionHead, VersionToken)> {
    let replica = ctx.replica.as_deref().context("missing startup replica")?;
    recover_passive_replica(ctx.env.as_ref(), replica, &ctx.node_id, fenced).await
}

pub(crate) async fn recover_passive_replica<E: SharedPrimaryStore>(
    env: &E,
    replica: &ReplicaState,
    node_id: &str,
    fenced: anyhow::Error,
) -> Result<(PartitionHead, VersionToken)> {
    // A previous owner's legacy coverage alone cannot establish a passive commit floor.
    Box::pin(retry_reclaimed_proof(env, replica, |head| {
        Ok((head.owner != node_id).then_some(ReclaimedStartupTarget::Replica))
    }))
    .await
    .context("verify reclaimed replica after startup archive was fenced")?
    .map(|(record, _)| record)
    .ok_or(fenced)
}

async fn prepare_reclaimed_bootstrap(
    ctx: &ServerContext,
    head: &PartitionHead,
    anchor: &LogReplayAnchor,
    token: &VersionToken,
    readback: &impl ObjectStore,
) -> Result<(BootstrapArchive, BootstrapWorker)> {
    let replica = ctx.replica.as_deref().context("missing startup replica")?;
    let promise = replica.promised_epoch().await;
    ensure!(
        promise <= head.epoch && (!head.activated || promise == head.epoch),
        "startup archive proof has an incompatible local promise"
    );
    // An interrupted claim can be published before its local promise is raised.
    let resumed = resume::find_for_reclaimed_restart(ctx, head, anchor, promise)
        .await?
        .context("startup archive proof no longer matches the reclaimed journal")?;
    let proof = resumed.proof.clone();
    resumed
        .install(
            ctx,
            promise,
            || verify_reclaimed_head(readback, head, token),
            |plan| {
                ctx.publish_before_shutdown(|| {
                    // Activation needs durable receipts before its CAS. Keep both
                    // the resumed prefix and new receipts private until installation.
                    let (reporter, pending) = ctx.archive_durability.stage_reporter();
                    let worker = ArchiveWorker::open_with_reporter(ctx, head, plan, || reporter)?;
                    let (stopped_tx, stopped) = watch::channel(());
                    let coverage = ReclaimedCoverage {
                        pending,
                        proof,
                        startup_token: token.clone(),
                        retired: watch::Sender::new(false),
                        stopped,
                    };
                    Ok(BootstrapArchive::from_worker(
                        head,
                        worker,
                        Some((coverage, stopped_tx)),
                    ))
                })
                .ok_or(ProofCancelled)?
            },
        )
        .await?
        .context("reclaimed journal changed before preparing the startup archive")
}

async fn complete_journal_plan(
    ctx: &ServerContext,
    head: &PartitionHead,
    restart: bool,
) -> Result<resume::ResumePlan> {
    let replica = ctx.replica.as_deref().context("missing startup replica")?;
    ensure!(
        replica.replay_base().await.position.0 == 0,
        "startup archive requires verified coverage through the reclaimed journal cut"
    );
    if !restart {
        return Ok(resume::ResumePlan::default());
    }
    let resumed = resume::find_for_restart(ctx, head)
        .await
        .context("archive generation changed during startup search")?;
    // Every skipped entry matched the durable journal below the old head's
    // published boundary. Protect that prefix before accepting any peer RPCs.
    replica.advance_commit_index(resumed.point().position).await;
    Ok(resumed)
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

async fn verify_reclaimed_head(
    store: &impl ObjectStore,
    attempted: &PartitionHead,
    token: &VersionToken,
) -> Result<()> {
    verify_head(store, attempted, token).await?;
    // Reject an observed successor early. These reads cannot fence activation.
    verify_head(store, attempted, token).await
}

async fn verify_head(
    store: &impl ObjectStore,
    attempted: &PartitionHead,
    token: &VersionToken,
) -> Result<()> {
    // Each guarded proof attempt follows a fresh authority read. A busy proof or
    // journal resync must return here before it can publish coverage.
    let (head, current_token) = load_head_for_readback(store, &attempted.partition_id)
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
