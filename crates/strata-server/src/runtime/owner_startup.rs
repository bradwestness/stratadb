//! Activates a local owner and coordinates startup with archive recovery.

use std::time::Duration;
use std::{fmt, sync::Arc};

use anyhow::{Context, Result};
use strata_node::TierProfile;
use strata_node::coord::{CoordError, PartitionHead, load_head};
use strata_node::doc::{DocError, DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReplError};
use strata_node::sst::{SstStoreError, manifest::ManifestError};
use strata_substrate::{Env, StoreError, VersionToken};
use tokio::task::JoinHandle;

use crate::archive_runtime::{
    self, BootstrapArchive, PreparedOwnerArchive, ProofCancelled, ProofUnavailable,
};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::protected_takeover::{self, TakeoverPolicy};

const HEAD_RETRY_DELAY: Duration = Duration::from_millis(250);

type HeadRecord = (PartitionHead, VersionToken);

fn owner_head(owner: &PartitionOwner) -> HeadRecord {
    (owner.head().clone(), owner.head_token().clone())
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
            .context("publish shared A5 cutover before installing recovered owner")
            .map_err(|err| with_install_fence(err, || owner_head(&owner)))?;
    }
    let doc_cfg = DocStoreConfig {
        group_depth,
        ..DocStoreConfig::default()
    };
    let attempted = owner_head(&owner);
    Box::pin(recover_and_publish_store(ctx, owner, doc_cfg, archive))
        .await
        .map_err(|err| with_install_fence(err, || attempted))
}

fn with_install_fence(err: anyhow::Error, attempted: impl FnOnce() -> HeadRecord) -> anyhow::Error {
    if matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Fenced { .. }))
    ) || matches!(
        err.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced { .. })
    ) {
        err.context(InstallFence(attempted()))
    } else {
        err
    }
}

async fn recover_and_publish_store(
    ctx: &ServerContext,
    owner: PartitionOwner,
    doc_cfg: DocStoreConfig,
    archive: Option<&BootstrapArchive>,
) -> Result<()> {
    let store = match owner.head().tier_profile {
        TierProfile::Full => {
            PartitionDocumentStore::open_recovered_with_overlay(owner, ctx.env.as_ref(), doc_cfg)
                .await
        }
        _ => PartitionDocumentStore::open_recovered(owner, doc_cfg).await,
    }
    .context("replay activated owner partition document store")?;
    prepare_and_install_store(ctx, store, archive).await
}

async fn prepare_and_install_store(
    ctx: &ServerContext,
    store: PartitionDocumentStore,
    archive: Option<&BootstrapArchive>,
) -> Result<()> {
    let prepared = Box::pin(PreparedOwnerArchive::prepare(ctx, &store, archive)).await?;
    ctx.install_recovered_store(store, prepared).await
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
        ReplError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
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
    if matches!(err, ReplError::Fenced { .. })
        && let Some(bootstrap) = &ctx.bootstrap_archive
    {
        bootstrap.discard_reclaimed_coverage();
    }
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
            match install_activated_store(ctx, *owner, group_depth, ctx.bootstrap_archive.as_ref())
                .await
            {
                Ok(()) => Ok(Startup::Ready),
                Err(err) => installation_after_error(ctx, err),
            }
        }
        Activation::RecoverProtected => Ok(Startup::RecoverProtected),
        Activation::Pending(retry) => Ok(Startup::WaitForArchive(PendingActivation {
            owner: Some(owner),
            retry,
        })),
    }
}

fn installation_after_error(ctx: &ServerContext, err: anyhow::Error) -> Result<Startup> {
    if err.is::<ProofCancelled>() {
        return Ok(Startup::Cancelled);
    }
    if ctx.staged_a5.is_none() && ctx.bootstrap_archive.is_none() {
        return Err(err);
    }
    let retry = if let Some(fence) = err.downcast_ref::<InstallFence>() {
        if let Some(bootstrap) = &ctx.bootstrap_archive {
            bootstrap.discard_reclaimed_coverage();
        }
        StagedRetry::Fenced {
            attempted: Box::new(fence.0.clone()),
            error: err,
        }
    } else if err.is::<ProofUnavailable>() || owner_recovery_unavailable(&err) {
        StagedRetry::ReloadAfterTemporaryError(err)
    } else {
        return Err(err);
    };
    // Reconstruct from the durable head. A ready owner skips activation checks.
    Ok(Startup::WaitForArchive(PendingActivation {
        owner: None,
        retry,
    }))
}

pub(crate) fn owner_recovery_unavailable(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<DocError>(),
        Some(
            DocError::BaseStore(
                SstStoreError::Store(StoreError::Unavailable(_))
                    | SstStoreError::Metadata(ManifestError::Store(StoreError::Unavailable(_)))
            ) | DocError::Repl(ReplError::Coord(CoordError::Store(
                StoreError::Unavailable(_)
            )))
        )
    )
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
    if let Some(policy) = takeover
        && ctx.owner_store().await.is_none()
    {
        protected_takeover::run_until_owner(ctx, policy, group_depth).await?;
    }
    if !ctx.is_shutting_down() {
        // Poll fold first. The FIFO permit gives queued publications their turn.
        let publication = tokio::sync::Mutex::new(());
        tokio::try_join!(
            biased;
            archive_runtime::run(ctx),
            super::fold_runtime::run(ctx, &publication),
            super::compaction_runtime::run(ctx, &publication),
        )?;
    }
    Ok(())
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
                && owner.head_token() == &token
                && owner.head() == &head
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
