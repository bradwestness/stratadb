//! Observes admission, runs one protected recovery job at a time, and installs the recovered owner.

use std::io;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use strata_node::archive::{
    FenceError, FenceRetention, FencedReplayError, TakeoverPreparationError, TakeoverSnapshot,
};
use strata_node::coord::{
    CoordError, DEFAULT_BASE_STAGGER, LivenessTracker, PartitionHead, StormGuard, load_head,
};
use strata_node::doc::JournalUploadQueue;
use strata_node::repl::{
    FailoverOutcome, FencedRestoreError, PartitionOwner, ProtectedArchiveTakeover,
    ProtectedTakeoverError, ReplError, ReplicaState, takeover_and_activate_protected,
    takeover_and_activate_protected_staged,
};
use strata_substrate::{Clock, Env, StoreError};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle as TaskHandle;
use tokio::time::MissedTickBehavior;

use crate::archive_runtime::BootstrapArchive;
use crate::grpc::{ServerContext, wait_for_shutdown};

use super::TakeoverPolicy;

mod installation;
use installation::{DocumentRecoveryFailed, install_recovered_owner};

const RECOVERY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn run_until_owner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
) -> Result<Option<TakeoverUploader>> {
    run_until_owner_with_spawner(ctx, policy, group_depth, spawn_recovery_thread).await
}

pub(super) async fn run_until_owner_with_spawner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
    mut spawn: impl FnMut(RecoveryJob) -> io::Result<JoinHandle<()>>,
) -> Result<Option<TakeoverUploader>> {
    let mut archive = RecoveryArchive::default();
    let recovered = recover_owner(ctx, policy, group_depth, &mut archive, &mut spawn).await;
    let result = match recovered {
        Ok(()) if !ctx.is_shutting_down() => {
            return Ok(archive.started.take().map(|(_, uploader)| uploader));
        }
        Err(err) if ctx.staged_a5.is_some() || err.is::<DocumentRecoveryFailed>() => {
            tracing::error!(error = %format_args!("{err:#}"), partition = %ctx.partition_id, "protected recovery failed");
            ctx.set_ready(false);
            ctx.trigger_shutdown();
            Err(err)
        }
        Err(err) => {
            tracing::warn!(%err, partition = %ctx.partition_id, "protected recovery could not continue");
            Ok(())
        }
        Ok(()) => Ok(()),
    };
    let joined = match archive.started {
        Some((_bootstrap, uploader)) => uploader.join(ctx).await,
        None => Ok(()),
    };
    result.and(joined).map(|()| None)
}

async fn recover_owner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
    archive: &mut RecoveryArchive,
    spawn: &mut impl FnMut(RecoveryJob) -> io::Result<JoinHandle<()>>,
) -> Result<()> {
    let Some(replica) = &ctx.replica else {
        return Ok(());
    };
    if needs_complete_journal(ctx, ctx.staged_a5.is_some()).await {
        return Ok(());
    }
    let mut shutdown = ctx.subscribe_shutdown();
    let mut interval = tokio::time::interval(RECOVERY_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut recovery = RecoveryWorker {
        policy,
        tracker: LivenessTracker::default(),
        guard: StormGuard::default(),
    };
    let mut installation_pending = false;
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => return Ok(()),
            _ = interval.tick() => {}
        }
        let candidate = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => return Ok(()),
            result = recovery.observe(ctx, installation_pending) => result?,
        };
        let Some(head) = candidate else {
            continue;
        };
        let active = archive.ensure(ctx, &head)?;
        let queue = active.map(|session| session.queue(&head)).transpose()?;
        let (next, outcome) = run_attempt(
            ctx,
            Arc::clone(replica),
            recovery,
            head,
            queue.clone(),
            spawn,
        )
        .await?;
        let owner = owner_after_attempt(ctx, queue, outcome).await?;
        recovery = next;
        if let Some(owner) = owner {
            if install_recovered_owner(ctx, owner, group_depth, active, &mut shutdown).await? {
                return Ok(());
            }
            installation_pending = true;
        }
    }
}

async fn owner_after_attempt(
    ctx: &ServerContext,
    queue: Option<Arc<Mutex<JournalUploadQueue>>>,
    outcome: Result<Option<PartitionOwner>, ProtectedTakeoverError>,
) -> Result<Option<PartitionOwner>> {
    if let Some(queue) = queue
        && !queue.lock().await.admission().is_open()
        && !ctx.is_shutting_down()
    {
        outcome.context("staged recovery archive stopped")?;
        anyhow::bail!("staged recovery archive stopped");
    }
    Ok(report_attempt(outcome, &ctx.partition_id))
}

fn report_attempt<T>(
    attempt: Result<Option<T>, ProtectedTakeoverError>,
    partition: &str,
) -> Option<T> {
    match attempt {
        Ok(result) => result,
        Err(err) => {
            if retryable(&err) {
                tracing::debug!(%err, %partition, "protected takeover deferred");
            } else {
                tracing::warn!(%err, %partition, "protected takeover failed");
            }
            None
        }
    }
}

type AttemptResult = (
    RecoveryWorker,
    Result<Option<PartitionOwner>, ProtectedTakeoverError>,
);

pub(super) type RecoveryJob = Box<dyn FnOnce() + Send>;

pub(super) fn spawn_recovery_thread(job: RecoveryJob) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("strata-protected-takeover".to_owned())
        .spawn(job)
}

async fn run_attempt(
    ctx: &Arc<ServerContext>,
    replica: Arc<ReplicaState>,
    recovery: RecoveryWorker,
    head: PartitionHead,
    queue: Option<Arc<Mutex<JournalUploadQueue>>>,
    spawn: &mut impl FnMut(RecoveryJob) -> io::Result<JoinHandle<()>>,
) -> Result<AttemptResult> {
    // The recovery future is not Send. Run it on a dedicated thread so filesystem
    // operations can use Tokio's blocking pool while the attempt is in flight.
    let runtime = tokio::runtime::Handle::current();
    let (start, worker) = oneshot::channel::<RecoveryWorker>();
    let (complete, result) = oneshot::channel();
    let recovery_ctx = Arc::clone(ctx);
    let thread = match spawn(Box::new(move || {
        let Ok(mut recovery) = worker.blocking_recv() else {
            return;
        };
        let outcome = runtime.block_on(async move {
            let mut shutdown = recovery_ctx.subscribe_shutdown();
            let result = tokio::select! {
                biased;
                () = wait_for_shutdown(&mut shutdown) => Ok(None),
                result = recovery.attempt(&recovery_ctx, replica, &head, queue) => result,
            };
            (recovery, result)
        });
        let _ = complete.send(outcome);
    })) {
        Ok(thread) => thread,
        Err(err) => {
            tracing::warn!(%err, partition = %ctx.partition_id, "could not start protected takeover thread; retrying");
            return Ok((recovery, Ok(None)));
        }
    };
    // Transfer the tracker and storm guard only after spawning succeeds. If the
    // receiver has closed, collect the thread's failure below.
    let _ = start.send(recovery);
    let outcome = result.await;
    // The attempt has dropped its future before sending, so joining only waits
    // for the thread to exit.
    thread
        .join()
        .map_err(|_| anyhow!("protected takeover thread panicked"))?;
    outcome.context("receive protected takeover result")
}

struct RecoveryWorker {
    policy: TakeoverPolicy,
    tracker: LivenessTracker,
    guard: StormGuard,
}

impl RecoveryWorker {
    async fn observe(
        &mut self,
        ctx: &ServerContext,
        installation_pending: bool,
    ) -> Result<Option<PartitionHead>> {
        if let Err(err) = self.guard.check_allowed(ctx.env.clock().now()) {
            return Ok(report_attempt(Err(err.into()), &ctx.partition_id));
        }
        let head = match load_head(ctx.env.primary_store(), &ctx.partition_id).await {
            Ok((head, _)) => head,
            Err(err) => {
                record_outage(&err, ctx.env.clock(), &mut self.guard);
                if installation_pending
                    && !matches!(err, CoordError::Store(StoreError::Unavailable(_)))
                {
                    return Err(err).context(DocumentRecoveryFailed);
                }
                return Ok(report_attempt(Err(err.into()), &ctx.partition_id));
            }
        };
        let candidate = self.observe_head(ctx, head).await.map_err(Into::into);
        Ok(report_attempt(candidate, &ctx.partition_id))
    }

    async fn observe_head(
        &mut self,
        ctx: &ServerContext,
        head: PartitionHead,
    ) -> Result<Option<PartitionHead>, CoordError> {
        let clock = ctx.env.clock();
        let store = ctx.env.primary_store();
        let requires_complete = ctx.staged_a5.is_some() || head.shared_a5_since_epoch.is_some();
        if !self.policy.allows_head(&head)
            || head.owner_node_epoch == 0
            || needs_complete_journal(ctx, requires_complete).await
        {
            self.guard.record_store_success(clock.now());
            return Ok(None);
        }
        let live = self
            .tracker
            .poll_node(store, &head.owner, clock)
            .await
            .inspect_err(|err| record_outage(err, clock, &mut self.guard))?;
        if head.owner != ctx.node_id
            && live
            && self
                .tracker
                .peer(&head.owner)
                .is_some_and(|peer| peer.record.incarnation == head.owner_node_epoch)
        {
            self.guard.record_store_success(clock.now());
            return Ok(None);
        }
        self.tracker
            .poll_all(store, clock)
            .await
            .inspect_err(|err| record_outage(err, clock, &mut self.guard))?;
        Ok(Some(head))
    }

    async fn attempt(
        &mut self,
        ctx: &ServerContext,
        replica: Arc<ReplicaState>,
        head: &PartitionHead,
        queue: Option<Arc<Mutex<JournalUploadQueue>>>,
    ) -> Result<Option<PartitionOwner>, ProtectedTakeoverError> {
        let clock = ctx.env.clock();
        let store = ctx.env.primary_store();
        let snapshot = TakeoverSnapshot::load(store, &ctx.partition_id)
            .await
            .inspect_err(|err| record_outage(err, clock, &mut self.guard))?;
        if snapshot.head() != head {
            return Ok(None);
        }
        let request = ProtectedArchiveTakeover {
            snapshot: &snapshot,
            local_replica: replica,
            historical_classes: self.policy.historical.clone(),
            base_stagger: DEFAULT_BASE_STAGGER,
        };
        let protect = |_: &strata_node::archive::ArchiveIncarnation, class| {
            if self.policy.streams.classes.contains(&class) {
                FenceRetention::Protected(store)
            } else {
                FenceRetention::Unverified
            }
        };
        let env = ctx.env.as_ref();
        let outcome = if let Some(queue) = queue {
            takeover_and_activate_protected_staged(
                env,
                &ctx.node_id,
                &mut self.tracker,
                &mut self.guard,
                request,
                protect,
                queue,
            )
            .await?
        } else {
            takeover_and_activate_protected(
                env,
                &ctx.node_id,
                &mut self.tracker,
                &mut self.guard,
                request,
                protect,
            )
            .await?
        };
        match outcome {
            FailoverOutcome::BecameOwner { owner, .. }
            | FailoverOutcome::AlreadyOwner { owner, .. } => Ok(Some(owner)),
            FailoverOutcome::AlreadyTakenOver { .. } | FailoverOutcome::LostRace { .. } => Ok(None),
        }
    }
}

async fn needs_complete_journal(ctx: &ServerContext, protected_uploads: bool) -> bool {
    if let Some(replica) = &ctx.replica
        && protected_uploads
    {
        return replica.replay_base().await.position.0 != 0;
    }
    false
}

fn record_outage(error: &CoordError, clock: &impl Clock, guard: &mut StormGuard) {
    if matches!(
        error,
        CoordError::Store(StoreError::Unavailable(_) | StoreError::Indeterminate(_))
            | CoordError::AmbiguousWrite(_)
    ) {
        guard.record_store_failure(clock.now());
    }
}

fn retryable(error: &ProtectedTakeoverError) -> bool {
    matches!(
        error,
        ProtectedTakeoverError::RetryFence { .. }
            | ProtectedTakeoverError::Restore(
                FencedRestoreError::Replica(
                    ReplError::Coord(
                        CoordError::OwnerStillLive { .. }
                            | CoordError::StormGuardOpen { .. }
                            | CoordError::AmbiguousWrite(_),
                    ) | ReplError::StagedArchiveTimeout { .. }
                        | ReplError::Store(
                            StoreError::Unavailable(_) | StoreError::Indeterminate(_),
                        )
                ) | FencedRestoreError::Replay(
                    FencedReplayError::HeadChanged | FencedReplayError::GenerationChanged,
                )
            )
            | ProtectedTakeoverError::Preparation(TakeoverPreparationError::Fence(
                FenceError::UploaderStillLive { .. }
                    | FenceError::Coordination(CoordError::StormGuardOpen { .. }),
            ))
    )
}

#[derive(Default)]
struct RecoveryArchive {
    started: Option<(BootstrapArchive, TakeoverUploader)>,
}

impl RecoveryArchive {
    fn ensure<'a>(
        &'a mut self,
        ctx: &'a Arc<ServerContext>,
        head: &PartitionHead,
    ) -> Result<Option<&'a BootstrapArchive>> {
        if ctx.staged_a5.is_none() {
            return Ok(None);
        }
        if let Some(startup) = &ctx.bootstrap_archive {
            return Ok(Some(startup));
        }
        if self.started.is_none() {
            let (archive, task) = BootstrapArchive::for_takeover(ctx, head)?;
            self.started = Some((archive, TakeoverUploader(task)));
        }
        Ok(self.started.as_ref().map(|(archive, _)| archive))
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
