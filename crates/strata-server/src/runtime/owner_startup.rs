//! Activates a local owner and coordinates startup with archive recovery.

use std::time::Duration;
use std::{fmt, sync::Arc};

use anyhow::{Context, Result};
use strata_node::coord::{CoordError, PartitionHead, load_head};
use strata_node::repl::{PartitionOwner, ReplError, ReplicaState};
use strata_substrate::{Env, Epoch, StoreError, VersionToken};
use tokio::task::JoinHandle;

use super::oblog_runtime::roll_forward_primary_full_profile_seal_if_needed;
use crate::archive_runtime::{self, ProofCancelled, ProofUnavailable};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::protected_takeover::{self, TakeoverPolicy};

mod install;
#[cfg(all(test, unix))]
use install::with_install_fence;
pub(crate) use install::{owner_recovery_unavailable, try_install_activated_store};

const HEAD_RETRY_DELAY: Duration = Duration::from_millis(250);

type HeadRecord = (PartitionHead, VersionToken);

fn owner_head(owner: &PartitionOwner) -> HeadRecord {
    (owner.head().clone(), owner.head_token().clone())
}

fn can_reuse_owner(owner: &PartitionOwner, head: &PartitionHead, token: &VersionToken) -> bool {
    (owner.head_token() == token && owner.head() == head) || owner.attempted_staged_activation(head)
}

#[derive(Debug)]
struct InstallFence(HeadRecord);

impl fmt::Display for InstallFence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("owner fenced during document store installation")
    }
}

pub(super) enum Startup {
    Ready,
    Cancelled,
    RecoverProtected,
    WaitForArchive(PendingActivation),
}

impl Startup {
    pub(super) const fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

pub(crate) async fn attach_bootstrap(
    ctx: &ServerContext,
    owner: PartitionOwner,
) -> Result<PartitionOwner> {
    archive_runtime::validate_staged_scope(ctx, owner.head())?;
    if let Some(bootstrap) = &ctx.bootstrap_archive {
        let queue = bootstrap.queue(owner.head())?;
        Ok(with_cutover_retention(ctx, owner)
            .with_startup_archive(ctx.env.as_ref(), queue, ctx.shared_only_a5)
            .await?)
    } else {
        Ok(owner)
    }
}

fn with_cutover_retention(ctx: &ServerContext, owner: PartitionOwner) -> PartitionOwner {
    if let Some(streams) = &ctx.staged_a5 {
        owner.with_cutover_retention(Arc::clone(streams.retention()))
    } else {
        owner
    }
}

#[cfg(all(test, unix))]
pub(super) async fn install_owner_store(
    ctx: &ServerContext,
    owner: PartitionOwner,
    group_depth: Option<usize>,
) -> Result<()> {
    let mut owner = attach_bootstrap(ctx, owner).await?;
    owner
        .recover_and_activate(ctx.env.as_ref())
        .await
        .context("activate owner partition")?;
    try_install_activated_store(ctx, owner, group_depth, ctx.bootstrap_archive.as_ref())
        .await
        .map_err(|(err, _)| err)
}

pub(super) async fn activate_starting_owner(
    ctx: &ServerContext,
    head: Option<HeadRecord>,
    takeover: Option<&TakeoverPolicy>,
    group_depth: Option<usize>,
) -> Result<Startup> {
    let (Some(replica), Some((head, token))) = (&ctx.replica, head) else {
        return Ok(Startup::Ready);
    };
    if head.owner != ctx.node_id {
        return recover_starting_replica(ctx, replica, head.epoch).await;
    }
    if head.state != strata_node::coord::PartitionState::Active
        || Box::pin(roll_forward_primary_full_profile_seal_if_needed(
            ctx, replica, &head,
        ))
        .await?
    {
        return Ok(Startup::Ready);
    }
    if check_starting_owner_protected_takeover(ctx, &head, &token, replica, takeover).await? {
        return Ok(Startup::RecoverProtected);
    }
    let owner = PartitionOwner::new(ctx.node_id.clone(), head, token, Arc::clone(replica))
        .context("construct partition owner")?;
    let owner = attach_bootstrap(ctx, owner).await?;
    let mut owner = Box::new(owner);
    let activation = try_activate(ctx, &mut owner, takeover).await?;
    finish_activation(ctx, owner, group_depth, activation).await
}

async fn check_starting_owner_protected_takeover(
    ctx: &ServerContext,
    head: &PartitionHead,
    token: &VersionToken,
    replica: &ReplicaState,
    takeover: Option<&TakeoverPolicy>,
) -> Result<bool> {
    if head.shared_a5_since_epoch.is_some() {
        anyhow::ensure!(
            ctx.staged_a5.as_ref().is_some_and(|s| s.includes(head)),
            "shared A5 requires staged uploads and matching protected archive settings"
        );
    }
    if let Some(policy) = takeover
        && policy
            .recovers_on_startup(ctx, head, token, replica)
            .await?
    {
        if !head.uses_shared_a5() && (!head.sealed_recovery_required || ctx.shared_only_a5) {
            require_complete_recovery_journal(ctx).await?;
        }
        return Ok(true);
    }
    Ok(false)
}

async fn recover_starting_replica(
    ctx: &ServerContext,
    replica: &ReplicaState,
    peer_epoch: Epoch,
) -> Result<Startup> {
    let Some(bootstrap) = &ctx.bootstrap_archive else {
        return Ok(Startup::Ready);
    };
    match bootstrap.recover_passive(ctx, replica, peer_epoch).await {
        Ok(()) => Ok(Startup::Ready),
        Err(err)
            if err.chain().any(|cause| {
                matches!(
                    cause.downcast_ref::<StoreError>(),
                    Some(StoreError::Unavailable(_))
                )
            }) =>
        {
            Ok(Startup::WaitForArchive(PendingActivation {
                owner: None,
                retry: StagedRetry::ReloadAfterTemporaryError(err),
            }))
        }
        Err(err) => Err(err),
    }
}

enum Activation {
    Complete,
    RecoverProtected,
    Pending(StagedRetry),
}

pub(super) struct PendingActivation {
    owner: Option<Box<PartitionOwner>>,
    retry: StagedRetry,
}

enum StagedRetry {
    ReceiptTimeout,
    ReloadAfterTemporaryError(anyhow::Error),
    Fenced {
        attempted: Box<HeadRecord>,
        error: anyhow::Error,
    },
}

fn staged_retry(err: ReplError, owner: &PartitionOwner) -> Result<StagedRetry, ReplError> {
    match err {
        ReplError::StagedArchiveTimeout { .. } => Ok(StagedRetry::ReceiptTimeout),
        ReplError::ReplayAnchorUnavailable
        | ReplError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
        | ReplError::Coord(
            CoordError::Store(StoreError::Unavailable(_))
            | CoordError::AmbiguousWrite(_)
            | CoordError::EpochConflict { .. },
        ) => Ok(StagedRetry::ReloadAfterTemporaryError(err.into())),
        ReplError::Fenced { .. } => Ok(StagedRetry::Fenced {
            attempted: Box::new(owner_head(owner)),
            error: err.into(),
        }),
        err => Err(err),
    }
}

async fn try_activate(
    ctx: &ServerContext,
    owner: &mut PartitionOwner,
    takeover: Option<&TakeoverPolicy>,
) -> Result<Activation> {
    match owner.recover_and_activate(ctx.env.as_ref()).await {
        Ok(_) => Ok(Activation::Complete),
        Err(err) => activation_after_error(ctx, takeover, owner, err).await,
    }
}

async fn activation_after_error(
    ctx: &ServerContext,
    takeover: Option<&TakeoverPolicy>,
    owner: &PartitionOwner,
    err: ReplError,
) -> Result<Activation> {
    let staged = ctx.bootstrap_archive.is_some();
    if matches!(err, ReplError::Fenced { .. }) {
        retire_reclaimed_archive(ctx);
    }
    if let (
        Some(policy),
        ReplError::A5Gap { epoch, .. }
        | ReplError::Coord(CoordError::A5BarrierShortfall { epoch, .. }),
    ) = (takeover, &err)
    {
        match policy.admits_pending_claim(ctx, *epoch).await {
            Ok(true) => {
                require_complete_recovery_journal(ctx).await?;
                tracing::warn!(error = %err, partition = %ctx.partition_id, "ordinary A5 recovery fell short; trying protected archive recovery");
                return Ok(Activation::RecoverProtected);
            }
            Ok(false) => {}
            Err(err)
                if staged
                    && matches!(
                        err.downcast_ref::<CoordError>(),
                        Some(CoordError::Store(StoreError::Unavailable(_)))
                    ) =>
            {
                return Ok(Activation::Pending(StagedRetry::ReloadAfterTemporaryError(
                    err,
                )));
            }
            Err(err) => return Err(err),
        }
    }
    let retry_without_uploader = ctx.staged_a5.is_some()
        && matches!(
            err,
            ReplError::Fenced { .. } | ReplError::Store(StoreError::Unavailable(_))
        );
    if staged || retry_without_uploader {
        return staged_retry(err, owner)
            .map(Activation::Pending)
            .context("activate owner partition");
    }
    Err(err).context("activate owner partition")
}

async fn finish_activation(
    ctx: &ServerContext,
    owner: Box<PartitionOwner>,
    group_depth: Option<usize>,
    activation: Activation,
) -> Result<Startup> {
    match activation {
        Activation::Complete => {
            match try_install_activated_store(
                ctx,
                *owner,
                group_depth,
                ctx.bootstrap_archive.as_ref(),
            )
            .await
            {
                Ok(()) => Ok(Startup::Ready),
                Err((err, owner)) => installation_after_error(ctx, err, owner),
            }
        }
        Activation::RecoverProtected => Ok(Startup::RecoverProtected),
        Activation::Pending(retry) => Ok(Startup::WaitForArchive(PendingActivation {
            owner: Some(owner),
            retry,
        })),
    }
}

fn installation_after_error(
    ctx: &ServerContext,
    err: anyhow::Error,
    owner: Option<Box<PartitionOwner>>,
) -> Result<Startup> {
    if err.is::<ProofCancelled>() {
        return Ok(Startup::Cancelled);
    }
    if ctx.staged_a5.is_none() && ctx.bootstrap_archive.is_none() {
        return Err(err);
    }
    let (retry, owner) = if let Some(fence) = err.downcast_ref::<InstallFence>() {
        retire_reclaimed_archive(ctx);
        (
            StagedRetry::Fenced {
                attempted: Box::new(fence.0.clone()),
                error: err,
            },
            None,
        )
    } else if err.is::<ProofUnavailable>()
        || matches!(
            err.downcast_ref::<ReplError>(),
            Some(ReplError::ReplayAnchorUnavailable)
        )
        || owner_recovery_unavailable(&err)
    {
        (StagedRetry::ReloadAfterTemporaryError(err), owner)
    } else {
        return Err(err);
    };
    Ok(Startup::WaitForArchive(PendingActivation { owner, retry }))
}

fn retire_reclaimed_archive(ctx: &ServerContext) {
    if let Some(bootstrap) = &ctx.bootstrap_archive {
        bootstrap.retire_reclaimed();
    }
}

async fn require_complete_recovery_journal(ctx: &ServerContext) -> Result<()> {
    if let Some(replica) = &ctx.replica {
        anyhow::ensure!(
            replica.replay_base().await.position.0 == 0,
            "protected takeover requires a complete local journal prefix"
        );
    }
    Ok(())
}

pub(super) fn spawn_partition_task(
    ctx: &Arc<ServerContext>,
    takeover: Option<TakeoverPolicy>,
    group_depth: Option<usize>,
    startup: Startup,
) -> JoinHandle<Result<()>> {
    let ctx = Arc::clone(ctx);
    tokio::spawn(async move {
        tokio::try_join!(
            run_owner_tasks(&ctx, takeover, group_depth, startup),
            super::replica_reads::run(&ctx),
        )?;
        Ok(())
    })
}

async fn run_owner_tasks(
    ctx: &Arc<ServerContext>,
    takeover: Option<TakeoverPolicy>,
    group_depth: Option<usize>,
    startup: Startup,
) -> Result<()> {
    if matches!(startup, Startup::Cancelled) {
        return Ok(());
    }
    if let Startup::WaitForArchive(pending) = startup {
        let load = || load_head(ctx.env.primary_store(), &ctx.partition_id);
        match retry_staged_startup(ctx, takeover.as_ref(), group_depth, pending, load).await {
            Ok(Some(state)) => ctx.set_ready(state.is_ready()),
            Ok(None) => return Ok(()),
            Err(err) => {
                tracing::error!(%err, partition = %ctx.partition_id, "staged startup failed");
                ctx.trigger_shutdown();
                return Err(err);
            }
        }
    }
    let uploader = if let Some(policy) = takeover.as_ref()
        && ctx.owner_store().await.is_none()
    {
        protected_takeover::run_until_owner(ctx, policy.clone(), group_depth).await?
    } else {
        None
    };
    let archive = async {
        match uploader {
            Some(uploader) => uploader.join(ctx).await,
            None if ctx.is_shutting_down() => Ok(()),
            None => archive_runtime::run(ctx).await,
        }
    };
    if ctx.is_shutting_down() {
        return archive.await;
    }
    // Drain maintenance after archive failure so a dispatched cut can finish.
    Box::pin(run_maintenance_workers(ctx, takeover.as_ref(), archive)).await
}

async fn run_maintenance_workers(
    ctx: &Arc<ServerContext>,
    takeover: Option<&TakeoverPolicy>,
    archive: impl Future<Output = Result<()>>,
) -> Result<()> {
    let publication = tokio::sync::Mutex::new(());
    let (archive, fold, compaction, reclaim, gc, expiry) = tokio::join!(
        biased;
        archive,
        super::fold_runtime::run(ctx, &publication),
        super::compaction_runtime::run(ctx, &publication),
        super::journal_reclaim::run(ctx, takeover),
        super::gc_runtime::run(ctx),
        super::expiry_runtime::run(ctx),
    );
    archive?;
    fold?;
    compaction?;
    reclaim?;
    gc?;
    expiry
}

pub(super) async fn retry_staged_startup<F: Future<Output = Result<HeadRecord, CoordError>>>(
    ctx: &ServerContext,
    takeover: Option<&TakeoverPolicy>,
    group_depth: Option<usize>,
    mut pending: PendingActivation,
    mut load: impl FnMut() -> F,
) -> Result<Option<Startup>> {
    let mut shutdown = ctx.subscribe_shutdown();
    let retry = async {
        loop {
            if let StagedRetry::ReloadAfterTemporaryError(err) = &pending.retry {
                tracing::warn!(error = %err, partition = %ctx.partition_id, "retrying staged startup after a temporary error");
                tokio::time::sleep(HEAD_RETRY_DELAY).await;
            }
            let (head, token) = reload_staged_head(ctx, &mut load).await?;
            if let StagedRetry::Fenced { attempted, error } = pending.retry
                && attempted.0 == head
                && attempted.1 == token
            {
                // An unchanged head cannot override a local promise or an archive fence.
                return Err(error).context("reload fenced owner partition");
            }
            let state = if let Some(mut owner) = pending.owner
                && can_reuse_owner(&owner, &head, &token)
            {
                let activation = try_activate(ctx, &mut owner, takeover).await?;
                finish_activation(ctx, owner, group_depth, activation).await?
            } else {
                activate_starting_owner(ctx, Some((head, token)), takeover, group_depth).await?
            };
            match state {
                Startup::WaitForArchive(next) => pending = next,
                Startup::Cancelled => return Ok(None),
                state => return Ok(Some(state)),
            }
        }
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => Ok(None),
        result = retry => result,
    }
}

async fn reload_staged_head<F: Future<Output = Result<HeadRecord, CoordError>>>(
    ctx: &ServerContext,
    load: &mut impl FnMut() -> F,
) -> Result<HeadRecord> {
    loop {
        match load().await {
            Err(CoordError::Store(err @ StoreError::Unavailable(_))) => {
                tracing::warn!(error = %err, partition = %ctx.partition_id, "staged startup head unavailable");
                tokio::time::sleep(HEAD_RETRY_DELAY).await;
            }
            result => return result.context("reload pending staged activation head"),
        }
    }
}

#[cfg(all(test, unix))]
mod tests;

#[cfg(all(test, unix))]
mod recovery_tests;
