//! Retires the oldest sealed journal after validating the archive and fold.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use strata_host::PartitionJournal;
use strata_host::journal::shared_segment::{JournalTrimGuard, JournalTrimPlan, SegmentRollWatch};
use strata_node::coord::PartitionHead;
use strata_node::doc::{CommittedFold, DocumentReplayContext};
use strata_node::repl::JournalCutOwner;
use strata_substrate::{Clock, Env, LogError, LogPoint, LogPosition, SharedPrimaryStore};
use tokio::sync::watch;

use crate::env::ConfiguredLogDevice;
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::protected_takeover::TakeoverPolicy;

use super::base_adoption::OwnerStore;

mod authority;
mod boundary;
mod evidence;
pub(super) use authority::ReclaimMode;
#[cfg(test)]
pub(super) use authority::reserve_filesystem;
use boundary::active_full_owner;
pub(super) use boundary::{ReclaimBoundary, reclaim_boundary};
pub(super) use evidence::ProofEnv;

const RECLAIM_INTERVAL: Duration = Duration::from_secs(10);

const RECLAIM_BATCH: usize = 8;

pub(super) async fn run(ctx: &Arc<ServerContext>, policy: Option<&TakeoverPolicy>) -> Result<()> {
    let Some(ConfiguredLogDevice::Shared(log)) = ctx.env.log_device() else {
        return Ok(());
    };
    let Some(mode) = ReclaimMode::for_context(ctx) else {
        return Ok(());
    };
    let mut shutdown = ctx.subscribe_shutdown();
    let mut rolls = log.trimmer().watch_segment_rolls();
    loop {
        let drained_batch = reclaim_batch(ctx, log, &mode, policy, &mut shutdown).await;
        let delay = if drained_batch {
            Duration::ZERO
        } else {
            RECLAIM_INTERVAL
        };
        if !wait_for_reclaim_tick(ctx.env.clock(), delay, &mut shutdown, &mut rolls).await {
            return Ok(());
        }
    }
}

async fn wait_for_reclaim_tick(
    clock: &impl Clock,
    delay: Duration,
    shutdown: &mut watch::Receiver<bool>,
    rolls: &mut SegmentRollWatch,
) -> bool {
    let rolled = async {
        if rolls.changed().await.is_none() {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => false,
        () = rolled => true,
        () = clock.sleep(delay) => true,
    }
}

async fn reclaim_batch(
    ctx: &Arc<ServerContext>,
    log: &PartitionJournal,
    mode: &ReclaimMode,
    policy: Option<&TakeoverPolicy>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    for _ in 0..RECLAIM_BATCH {
        if *shutdown.borrow() {
            return false;
        }
        match reclaim_current_owner(ctx, log, mode, policy, shutdown).await {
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
    mode: &ReclaimMode,
    policy: Option<&TakeoverPolicy>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<Option<NonZeroU64>> {
    if !ctx.archive_durability.permits_reclamation(LogPosition(0)) {
        return Ok(None);
    }
    let Some((store, owner, fold)) = (tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => None,
        captured = capture_owner(ctx, mode) => captured?,
    }) else {
        return Ok(None);
    };
    let runtime = tokio::runtime::Handle::current();
    let ctx = Arc::clone(ctx);
    let log = log.clone();
    let mode = mode.clone();
    let policy = policy.cloned();
    let cancel = shutdown.clone();
    run_isolated(move || {
        let proof = owner
            .head()
            .uses_shared_a5()
            .then(|| ProofEnv::new(Arc::clone(&ctx.env)));
        runtime.block_on(reclaim_one(
            ReclaimEnv {
                env: ctx.env.as_ref(),
                proof: proof.as_ref(),
            },
            &log,
            &owner,
            &fold,
            policy.as_ref(),
            cancel,
            |replay| async {
                let evidence = proof
                    .as_ref()
                    .map(ProofEnv::take_evidence)
                    .transpose()
                    .map_err(|error| LogError::Io(error.to_string()))?;
                mode.reserve(&ctx, store, &owner, replay, evidence).await
            },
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
    mode: &ReclaimMode,
) -> Result<Option<(OwnerStore, JournalCutOwner, CommittedFold)>> {
    let Some(store) = ctx.owner_store().await else {
        return Ok(None);
    };
    let mut documents = store.lock().await;
    if !ctx.is_ready() || !supports_archived_trim(ctx, documents.owner().head()) {
        return Ok(None);
    }
    if let ReclaimMode::Pinned = mode
        && !tokio::time::timeout(
            ctx.cloud_journal_reclaim_authority_timeout,
            documents
                .owner_mut()
                .refresh_live_journal_cut_head(ctx.env.as_ref()),
        )
        .await
        .context("refresh durable journal cut head")??
    {
        return Ok(None);
    }
    let Some(fold) = documents.capture_fold() else {
        return Ok(None);
    };
    let owner = documents.owner().capture_live_journal_cut_owner();
    drop(documents);
    Ok(Some((store, owner, fold)))
}

pub(super) fn supports_archived_trim(ctx: &ServerContext, head: &PartitionHead) -> bool {
    reclaim_boundary(ctx, head).is_some()
        && active_full_owner(head)
        && head.partition_id == ctx.partition_id
        && head.owner == ctx.node_id
}

#[derive(Clone, Copy)]
pub(super) struct ReclaimEnv<'a, E: SharedPrimaryStore> {
    pub(super) env: &'a E,
    pub(super) proof: Option<&'a ProofEnv<E>>,
}

impl<'a, E: SharedPrimaryStore> From<&'a E> for ReclaimEnv<'a, E> {
    fn from(env: &'a E) -> Self {
        Self { env, proof: None }
    }
}

pub(super) async fn reclaim_one<'a, E, A, Authority>(
    env: impl Into<ReclaimEnv<'a, E>> + Send,
    log: &PartitionJournal,
    owner: &JournalCutOwner,
    fold: &CommittedFold,
    policy: Option<&TakeoverPolicy>,
    mut shutdown: watch::Receiver<bool>,
    authorize: impl FnOnce(DocumentReplayContext) -> Authority + Send,
) -> Result<Option<NonZeroU64>>
where
    E: SharedPrimaryStore,
    A: Send + 'static,
    Authority: Future<Output = Result<Option<A>, LogError>> + Send,
{
    let env = env.into();
    let head = owner.head();
    let Some(boundary) = head.local_journal_cut_boundary() else {
        return Ok(None);
    };
    if !active_full_owner(head)
        || fold.head() != head
        || matches!(boundary, ReclaimBoundary::BeforeBarrier(_)) && policy.is_none()
        || policy.is_some_and(|policy| !policy.streams().includes(head))
    {
        return Ok(None);
    }
    let Some(verified) = (tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown) => return Ok(None),
        result = prepare_reclamation(env, log, owner, fold, policy, boundary) => result?,
    }) else {
        return Ok(None);
    };
    verified.publish(log, owner, shutdown, authorize).await
}

struct VerifiedReclamation {
    replay: DocumentReplayContext,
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
        authorize: impl FnOnce(DocumentReplayContext) -> Authority + Send,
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
                result = authorize(self.replay) => result,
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
    env: ReclaimEnv<'_, E>,
    log: &PartitionJournal,
    owner: &JournalCutOwner,
    fold: &CommittedFold,
    policy: Option<&TakeoverPolicy>,
    boundary: ReclaimBoundary,
) -> Result<Option<VerifiedReclamation>> {
    let Some(guard) = log.capture_trim_guard(owner.head().epoch)? else {
        return Ok(None);
    };
    let applied = fold.applied_point(env.env).await?;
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
    if cut.position <= guard.replay_anchor().base.point.position || !boundary.permits(cut.position)
    {
        return Ok(None);
    }
    let Some(context) = select_fold_cut(owner, env.env, fold, cut, &guard).await? else {
        return Ok(None);
    };
    let frontier = context.expiration_point();
    let replay = capture_live_replay(context, owner, env, policy, &guard).await?;
    let context = replay.encode();
    if let Err(error) = plan.set_replay_context(slot, cut, &context) {
        owner.discard_unpublished_cut();
        return Err(error.into());
    }

    Ok(Some(VerifiedReclamation {
        replay,
        frontier,
        plan,
        guard,
    }))
}

async fn capture_live_replay(
    context: DocumentReplayContext,
    owner: &JournalCutOwner,
    env: ReclaimEnv<'_, impl SharedPrimaryStore>,
    policy: Option<&TakeoverPolicy>,
    guard: &JournalTrimGuard,
) -> Result<DocumentReplayContext> {
    let captured = if owner.head().uses_shared_a5() {
        let policy = policy.context("shared A5 reclamation requires a protected archive policy")?;
        let proof = env
            .proof
            .context("shared A5 reclamation requires filesystem evidence")?;
        context
            .capture_shared_archived_cut(owner, proof, policy.streams().retention())
            .await?
    } else {
        let classes =
            policy.map_or_else(BTreeMap::new, |policy| policy.historical_classes().clone());
        context
            .capture_archived_cut(owner, env.env, classes)
            .await?
    };
    Ok(captured.into_live_context(owner, guard.replay_anchor())?)
}

async fn select_fold_cut(
    owner: &JournalCutOwner,
    env: &impl SharedPrimaryStore,
    fold: &CommittedFold,
    cut: LogPoint,
    guard: &JournalTrimGuard,
) -> Result<Option<DocumentReplayContext>> {
    if let Some(pinned) = owner.pinned_replay_for_cut(env, cut).await? {
        return Ok(Some(pinned));
    }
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::pin::pin;
    use std::task::Poll;

    use strata_host::SystemClock;
    use strata_host::journal::{JournalConfig, PartitionJournals};
    use strata_substrate::{Epoch, LogDevice, ReplicaMeta};

    use super::*;

    fn open_journal(dir: &tempfile::TempDir) -> PartitionJournals {
        PartitionJournals::open(
            dir.path(),
            JournalConfig {
                max_segment_bytes: 48, // One reset record per segment.
                ..JournalConfig::default()
            },
        )
        .unwrap()
    }

    async fn save_first_promise(journal: &PartitionJournals, partition_id: u64) {
        let journal = journal.clone();
        let runtime = tokio::runtime::Handle::current();
        // Keep simulated time paused while the journal's writer thread runs.
        tokio::task::spawn_blocking(move || {
            runtime.block_on(async {
                journal
                    .partition(partition_id)
                    .await
                    .unwrap()
                    .save_meta(&ReplicaMeta {
                        promised_epoch: Epoch(1),
                        ..ReplicaMeta::default()
                    })
                    .await
                    .unwrap();
            });
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn segment_roll_wakes_reclamation_before_periodic_check() {
        let (_shutdown, mut shutdown) = watch::channel(false);
        let dir = tempfile::tempdir().unwrap();
        let journal = open_journal(&dir);
        let mut rolls = journal.trimmer().watch_segment_rolls();
        let clock = SystemClock::new();
        let mut tick = pin!(wait_for_reclaim_tick(
            &clock,
            RECLAIM_INTERVAL,
            &mut shutdown,
            &mut rolls,
        ));
        assert!(futures::poll!(&mut tick).is_pending());
        save_first_promise(&journal, 7).await;
        assert!(futures::poll!(&mut tick).is_pending());
        save_first_promise(&journal, 19).await;
        assert_eq!(futures::poll!(&mut tick), Poll::Ready(true));
    }

    #[tokio::test(start_paused = true)]
    async fn closed_roll_watch_preserves_periodic_checks() {
        let (_shutdown, mut shutdown) = watch::channel(false);
        let dir = tempfile::tempdir().unwrap();
        let journal = open_journal(&dir);
        let mut rolls = journal.trimmer().watch_segment_rolls();
        drop(journal);
        let clock = SystemClock::new();
        let start = tokio::time::Instant::now();
        assert!(wait_for_reclaim_tick(&clock, RECLAIM_INTERVAL, &mut shutdown, &mut rolls).await);
        assert!(start.elapsed() >= RECLAIM_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_wins_over_a_pending_roll_notification() {
        let (_shutdown, mut shutdown) = watch::channel(true);
        let dir = tempfile::tempdir().unwrap();
        let journal = open_journal(&dir);
        let mut rolls = journal.trimmer().watch_segment_rolls();
        save_first_promise(&journal, 7).await;
        save_first_promise(&journal, 19).await;
        let clock = SystemClock::new();
        assert!(!wait_for_reclaim_tick(&clock, Duration::ZERO, &mut shutdown, &mut rolls).await);
    }
}
