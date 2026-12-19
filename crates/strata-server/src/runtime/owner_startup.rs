//! Activates a local owner and coordinates startup with archive recovery.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_node::coord::{CoordError, PartitionHead, load_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReplError};
use strata_substrate::{Env, StoreError, VersionToken};
use tokio::task::JoinHandle;

use crate::archive_runtime::{self, BootstrapArchive};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::protected_takeover::{self, TakeoverPolicy};

const HEAD_RETRY_DELAY: Duration = Duration::from_millis(250);

type HeadRecord = (PartitionHead, VersionToken);

pub(super) enum Startup {
    Ready,
    RecoverProtected,
    WaitForArchive(PendingActivation),
}

impl Startup {
    pub(super) const fn is_ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

fn attach_bootstrap(ctx: &ServerContext, owner: PartitionOwner) -> Result<PartitionOwner> {
    archive_runtime::validate_staged_scope(ctx, owner.head())?;
    if let Some(bootstrap) = &ctx.bootstrap_archive {
        let queue = bootstrap.queue(owner.head())?;
        if ctx.shared_only_a5 {
            Ok(owner.with_shared_a5_archive(queue))
        } else {
            Ok(owner.with_staged_archive(queue))
        }
    } else {
        Ok(owner)
    }
}

#[cfg(all(test, unix))]
pub(super) async fn install_owner_store(
    ctx: &ServerContext,
    owner: PartitionOwner,
    group_depth: Option<usize>,
) -> Result<()> {
    let mut owner = attach_bootstrap(ctx, owner)?;
    owner
        .recover_and_activate(ctx.env.as_ref())
        .await
        .context("activate owner partition")?;
    install_activated_store(ctx, owner, group_depth, ctx.bootstrap_archive.as_ref()).await
}

pub(crate) async fn install_activated_store(
    ctx: &ServerContext,
    mut owner: PartitionOwner,
    group_depth: Option<usize>,
    archive: Option<&BootstrapArchive>,
) -> Result<()> {
    if ctx.shared_only_a5 && owner.head().degraded && !owner.head().uses_shared_a5() {
        let queue = archive
            .context("shared A5 cutover requires the running journal uploader")?
            .queue(owner.head())?;
        owner = owner.with_shared_a5_archive(queue);
        Box::pin(owner.recover_and_activate(ctx.env.as_ref()))
            .await
            .context("publish shared A5 cutover before installing recovered owner")?;
    }
    let doc_cfg = DocStoreConfig {
        group_depth,
        ..DocStoreConfig::default()
    };
    let store = PartitionDocumentStore::open_recovered(owner, doc_cfg)
        .await
        .context("replay activated owner partition document store")?;
    let (store, source) = Box::pin(archive_runtime::source_for_owner(ctx, store, archive)).await?;
    if ctx.require_degraded_archive {
        ctx.archive_durability
            .record_recovered_a5(store.owner().head(), store.last_mutation_position());
    }
    ctx.install_owner_store(store, source).await;
    Ok(())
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
        return Ok(Startup::Ready);
    }
    if head.shared_a5_since_epoch.is_some() {
        anyhow::ensure!(
            ctx.staged_a5
                .as_ref()
                .is_some_and(|streams| streams.includes(&head)),
            "shared A5 requires staged uploads and matching protected archive settings"
        );
    }
    if let Some(policy) = takeover
        && policy.recovers_on_startup(&head, replica).await
    {
        return Ok(Startup::RecoverProtected);
    }
    let owner = PartitionOwner::new(ctx.node_id.clone(), head, token, Arc::clone(replica))
        .context("construct partition owner")?;
    let owner = attach_bootstrap(ctx, owner)?;
    let mut owner = Box::new(owner);
    let activation = try_activate(ctx, &mut owner, takeover).await?;
    finish_activation(ctx, owner, group_depth, activation).await
}

enum Activation {
    Complete,
    RecoverProtected,
    Pending(StagedRetry),
}

pub(super) struct PendingActivation {
    owner: Box<PartitionOwner>,
    retry: StagedRetry,
}

enum StagedRetry {
    ReceiptTimeout,
    ReloadAfterStoreError(anyhow::Error),
    Fenced(ReplError),
}

fn staged_retry(err: ReplError) -> Result<StagedRetry, ReplError> {
    match err {
        ReplError::StagedArchiveTimeout { .. } => Ok(StagedRetry::ReceiptTimeout),
        ReplError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
        | ReplError::Coord(
            CoordError::Store(StoreError::Unavailable(_))
            | CoordError::AmbiguousWrite(_)
            | CoordError::EpochConflict { .. },
        ) => Ok(StagedRetry::ReloadAfterStoreError(err.into())),
        ReplError::Fenced { .. } => Ok(StagedRetry::Fenced(err)),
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
        Err(err) => activation_after_error(ctx, takeover, err).await,
    }
}

async fn activation_after_error(
    ctx: &ServerContext,
    takeover: Option<&TakeoverPolicy>,
    err: ReplError,
) -> Result<Activation> {
    let staged = ctx.bootstrap_archive.is_some();
    if let (
        Some(policy),
        ReplError::A5Gap { epoch, .. }
        | ReplError::Coord(CoordError::A5BarrierShortfall { epoch, .. }),
    ) = (takeover, &err)
    {
        match policy.admits_pending_claim(ctx, *epoch).await {
            Ok(true) => {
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
                return Ok(Activation::Pending(StagedRetry::ReloadAfterStoreError(err)));
            }
            Err(err) => return Err(err),
        }
    }
    if staged {
        return staged_retry(err)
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
            install_activated_store(ctx, *owner, group_depth, ctx.bootstrap_archive.as_ref())
                .await?;
            Ok(Startup::Ready)
        }
        Activation::RecoverProtected => Ok(Startup::RecoverProtected),
        Activation::Pending(retry) => {
            Ok(Startup::WaitForArchive(PendingActivation { owner, retry }))
        }
    }
}

pub(super) fn spawn_partition_task(
    ctx: &Arc<ServerContext>,
    takeover: Option<TakeoverPolicy>,
    group_depth: Option<usize>,
    startup: Startup,
) -> JoinHandle<Result<()>> {
    let ctx = Arc::clone(ctx);
    tokio::spawn(async move {
        if let Startup::WaitForArchive(pending) = startup {
            let load = || load_head(ctx.env.primary_store(), &ctx.partition_id);
            match retry_staged_startup(&ctx, takeover.as_ref(), group_depth, pending, load).await {
                Ok(Some(state)) => ctx.set_ready(state.is_ready()),
                Ok(None) => return Ok(()),
                Err(err) => {
                    tracing::error!(%err, partition = %ctx.partition_id, "staged startup failed");
                    ctx.trigger_shutdown();
                    return Err(err);
                }
            }
        }
        if let Some(policy) = takeover
            && ctx.owner_store().await.is_none()
        {
            protected_takeover::run_until_owner(&ctx, policy, group_depth).await?;
        }
        if !ctx.is_shutting_down() {
            tokio::try_join!(archive_runtime::run(&ctx), super::fold_runtime::run(&ctx))?;
        }
        Ok(())
    })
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
            if let StagedRetry::ReloadAfterStoreError(err) = &pending.retry {
                tracing::warn!(error = %err, partition = %ctx.partition_id, "retrying staged startup after store error");
                tokio::time::sleep(HEAD_RETRY_DELAY).await;
            }
            let (head, token) = reload_staged_head(ctx, &mut load).await?;
            let state = if pending.owner.head_token() == &token && pending.owner.head() == &head {
                // The durable local promise or an archive fence can supersede an unchanged head.
                if let StagedRetry::Fenced(err) = pending.retry {
                    return Err(err).context("activate owner partition");
                }
                let activation = try_activate(ctx, &mut pending.owner, takeover).await?;
                finish_activation(ctx, pending.owner, group_depth, activation).await?
            } else {
                activate_starting_owner(ctx, Some((head, token)), takeover, group_depth).await?
            };
            match state {
                Startup::WaitForArchive(next) => pending = next,
                state => return Ok(state),
            }
        }
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => Ok(None),
        result = retry => result.map(Some),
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
