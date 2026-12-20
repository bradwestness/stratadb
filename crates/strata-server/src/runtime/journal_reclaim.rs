//! Retires the oldest sealed journal after validating the archive and fold.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_host::filesystem::FilesystemWriteReservation;
use strata_host::journal::shared_segment::{JournalTrimGuard, JournalTrimPlan};
use strata_host::{FilesystemObjectStore, PartitionJournal};
use strata_node::TierProfile;
use strata_node::coord::{A5ArchiveMode, PartitionHead, PartitionState};
use strata_node::doc::{CommittedFold, DocumentReplayContext};
use strata_node::repl::JournalCutOwner;
use strata_substrate::{Clock, Env, LogError, LogPoint, SharedPrimaryStore};
use tokio::sync::{OwnedMutexGuard, OwnedRwLockReadGuard, watch};

use crate::env::{ConfiguredLogDevice, ConfiguredObjectStore};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::protected_takeover::TakeoverPolicy;

use super::base_adoption::OwnerStore;

const RECLAIM_INTERVAL: Duration = Duration::from_secs(10);
const AUTHORITY_TIMEOUT: Duration = Duration::from_secs(2);

const RECLAIM_BATCH: usize = 8;

pub(super) async fn run(ctx: &Arc<ServerContext>, policy: Option<&TakeoverPolicy>) -> Result<()> {
    let Some(ConfiguredLogDevice::Shared(log)) = ctx.env.log_device() else {
        return Ok(());
    };
    let ConfiguredObjectStore::Filesystem(primary) = ctx.env.primary_store() else {
        return Ok(());
    };
    let mut shutdown = ctx.subscribe_shutdown();
    loop {
        let drained_batch = reclaim_batch(ctx, log, primary, policy, &mut shutdown).await;
        let delay = if drained_batch {
            Duration::ZERO
        } else {
            RECLAIM_INTERVAL
        };
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => return Ok(()),
            () = ctx.env.clock().sleep(delay) => {}
        }
    }
}

async fn reclaim_batch(
    ctx: &Arc<ServerContext>,
    log: &PartitionJournal,
    primary: &FilesystemObjectStore,
    policy: Option<&TakeoverPolicy>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    for _ in 0..RECLAIM_BATCH {
        if *shutdown.borrow() {
            return false;
        }
        match reclaim_current_owner(ctx, log, primary, policy, shutdown).await {
            Ok(Some(sequence)) => {
                tracing::info!(%sequence, partition = %ctx.partition_id, "reclaimed sealed journal segment");
            }
            Ok(None) => return false,
            Err(error) => {
                tracing::warn!(%error, partition = %ctx.partition_id, "journal reclamation deferred");
                return false;
            }
        }
    }
    tokio::task::yield_now().await;
    true
}

pub(super) async fn reclaim_current_owner(
    ctx: &Arc<ServerContext>,
    log: &PartitionJournal,
    primary: &FilesystemObjectStore,
    policy: Option<&TakeoverPolicy>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<NonZeroU64>> {
    let Some((store, owner, fold)) = (tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => None,
        captured = capture_owner(ctx) => captured,
    }) else {
        return Ok(None);
    };
    let runtime = tokio::runtime::Handle::current();
    let ctx = Arc::clone(ctx);
    let log = log.clone();
    let primary = primary.clone();
    let policy = policy.cloned();
    let cancel = shutdown.clone();
    run_isolated(move || {
        runtime.block_on(reclaim_one(
            ctx.env.as_ref(),
            &log,
            &owner,
            &fold,
            policy.as_ref(),
            cancel,
            |cut| reserve_authority(&ctx, store, &owner, &primary, cut),
        ))
    })
    .await
}

async fn run_isolated<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    // Journal proof work has no dependency on a free Tokio blocking worker.
    // The caller keeps waiting on shutdown so an admitted cut can finish.
    let (completed, result) = tokio::sync::oneshot::channel();
    let worker = std::thread::Builder::new()
        .name("strata-journal-reclaim".into())
        .spawn(move || {
            let outcome = work();
            let _ = completed.send(outcome);
        })
        .context("start journal reclamation")?;
    let result = result.await;
    worker
        .join()
        .map_err(|_| anyhow::anyhow!("journal reclamation worker panicked"))?;
    result.context("join journal reclamation")?
}

async fn capture_owner(
    ctx: &ServerContext,
) -> Option<(OwnerStore, JournalCutOwner, CommittedFold)> {
    let store = ctx.owner_store().await?;
    let documents = store.lock().await;
    if !ctx.is_ready() || !supports_archived_trim(ctx, documents.owner().head()) {
        return None;
    }
    let fold = documents.capture_fold()?;
    let owner = documents.owner().capture_live_journal_cut_owner();
    drop(documents);
    Some((store, owner, fold))
}

struct CutAuthority {
    _documents: OwnedMutexGuard<strata_node::doc::PartitionDocumentStore>,
    _active: OwnedRwLockReadGuard<Option<OwnerStore>>,
    _primary: FilesystemWriteReservation,
}

async fn reserve_authority(
    ctx: &ServerContext,
    store: OwnerStore,
    owner: &JournalCutOwner,
    primary: &FilesystemObjectStore,
    cut: LogPoint,
) -> Result<Option<CutAuthority>, LogError> {
    let documents = Arc::clone(&store).lock_owned().await;
    let active = Arc::clone(&ctx.store).read_owned().await;
    if !ctx.is_ready()
        || !active
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &store))
        || !owner.matches(documents.owner())
        || !ctx.archive_durability.permits_reclamation(cut.position)
    {
        return Ok(None);
    }
    let primary = primary.reserve_writes().await.map_err(authority_error)?;
    owner
        .verify_archive_authority(ctx.env.as_ref(), &primary)
        .await
        .map_err(authority_error)?;
    Ok(Some(CutAuthority {
        _documents: documents,
        _active: active,
        _primary: primary,
    }))
}

fn authority_error(error: impl std::fmt::Display) -> LogError {
    LogError::Io(format!("reserve owner authority for journal cut: {error}"))
}

pub(super) fn supports_archived_trim(ctx: &ServerContext, head: &PartitionHead) -> bool {
    supports_legacy_boundary(ctx, head)
        && legacy_degraded_head(head)
        && head.partition_id == ctx.partition_id
        && head.owner == ctx.node_id
}

pub(super) fn supports_legacy_boundary(ctx: &ServerContext, head: &PartitionHead) -> bool {
    legacy_archive_head(head)
        && ctx.staged_a5.is_none()
        && !ctx.shared_only_a5
        && ctx.bootstrap_archive.is_none()
}

fn legacy_degraded_head(head: &PartitionHead) -> bool {
    legacy_archive_head(head)
        && head.state == PartitionState::Active
        && head.tier_profile == TierProfile::Full
        && head.owner_node_epoch != 0
}

fn legacy_archive_head(head: &PartitionHead) -> bool {
    head.degraded
        && head.a5_archive_mode() == A5ArchiveMode::Legacy
        && head.shared_a5_since_epoch.is_none()
        && !head.sealed_recovery_required
}

pub(super) async fn reclaim_one<E, A, Authority>(
    env: &E,
    log: &PartitionJournal,
    owner: &JournalCutOwner,
    fold: &CommittedFold,
    policy: Option<&TakeoverPolicy>,
    mut shutdown: watch::Receiver<bool>,
    authorize: impl FnOnce(LogPoint) -> Authority + Send,
) -> Result<Option<NonZeroU64>>
where
    E: SharedPrimaryStore,
    A: Send + 'static,
    Authority: Future<Output = Result<Option<A>, LogError>> + Send,
{
    let head = owner.head();
    if !legacy_degraded_head(head)
        || fold.head() != head
        || policy.is_some_and(|policy| !policy.streams().includes(head))
    {
        return Ok(None);
    }
    let Some(verified) = (tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => return Ok(None),
        result = prepare_reclamation(env, log, owner, fold, policy) => result?,
    }) else {
        return Ok(None);
    };
    verified.publish(log, owner, shutdown, authorize).await
}

struct VerifiedReclamation {
    cut: LogPoint,
    frontier: LogPoint,
    plan: JournalTrimPlan,
    guard: JournalTrimGuard,
}

impl VerifiedReclamation {
    async fn publish<A, Authority>(
        self,
        log: &PartitionJournal,
        owner: &JournalCutOwner,
        shutdown: watch::Receiver<bool>,
        authorize: impl FnOnce(LogPoint) -> Authority + Send,
    ) -> Result<Option<NonZeroU64>>
    where
        A: Send + 'static,
        Authority: Future<Output = Result<Option<A>, LogError>> + Send,
    {
        let mut cancel_authority = shutdown.clone();
        let mut admitted = false;
        let authority = async {
            let result = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut cancel_authority) => Ok(None),
                result = tokio::time::timeout(AUTHORITY_TIMEOUT, authorize(self.cut)) => {
                    result.unwrap_or_else(|_| Err(LogError::Io("journal cut authority check timed out".into())))
                }
            };
            admitted = matches!(result, Ok(Some(_)));
            result
        };
        let result = log
            .reclaim_oldest_reserved(
                self.frontier,
                self.plan,
                &self.guard,
                authority,
                Some(shutdown),
            )
            .await;
        if !admitted || matches!(result, Ok(None)) {
            owner.discard_unpublished_cut();
        }
        Ok(result?)
    }
}

async fn prepare_reclamation<E: SharedPrimaryStore>(
    env: &E,
    log: &PartitionJournal,
    owner: &JournalCutOwner,
    fold: &CommittedFold,
    policy: Option<&TakeoverPolicy>,
) -> Result<Option<VerifiedReclamation>> {
    let Some(guard) = log.capture_trim_guard(owner.head().epoch)? else {
        return Ok(None);
    };
    let applied = fold.applied_point(env).await?;
    let slot = log.partition_id();
    let Some(mut plan) = log
        .trimmer()
        .for_live_maintenance()
        .plan_oldest_trim(BTreeMap::from([(slot, applied)]))
        .await?
    else {
        return Ok(None);
    };
    let Some(cut) = plan.bases().partitions().get(&slot).map(|base| base.point) else {
        return Ok(None);
    };
    if cut.position <= guard.replay_anchor().base.point.position {
        return Ok(None);
    }
    let Some(context) = select_fold_cut(owner, env, fold, cut, &guard).await? else {
        return Ok(None);
    };
    let frontier = context.expiration_point();
    let classes = policy.map_or_else(BTreeMap::new, |policy| policy.historical_classes().clone());
    let replay = context
        .capture_archived_cut(owner, env, classes)
        .await?
        .into_live_context(owner, guard.replay_anchor())?;
    let context = replay.encode();
    if let Err(error) = plan.set_replay_context(slot, cut, &context) {
        owner.discard_unpublished_cut();
        return Err(error.into());
    }

    Ok(Some(VerifiedReclamation {
        cut,
        frontier,
        plan,
        guard,
    }))
}

async fn select_fold_cut(
    owner: &JournalCutOwner,
    env: &impl SharedPrimaryStore,
    fold: &CommittedFold,
    cut: LogPoint,
    guard: &JournalTrimGuard,
) -> Result<Option<DocumentReplayContext>> {
    let context = owner.select_fold_cut(env, cut).await?;
    if context.is_none()
        && fold
            .rebuild_cut_checkpoint(env, cut, guard.replay_anchor())
            .await?
    {
        return Ok(owner.select_fold_cut(env, cut).await?);
    }
    Ok(context)
}
