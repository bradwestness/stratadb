//! Observes admission, runs one protected recovery job at a time, and installs the recovered owner.

use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::{fmt, io};

use anyhow::{Context, Result, anyhow};
use strata_node::archive::{
    FenceError, FenceRetention, FencedReplayError, TakeoverPreparationError, TakeoverSnapshot,
};
use strata_node::coord::{
    CoordError, DEFAULT_BASE_STAGGER, LivenessTracker, PartitionHead, StormGuard, load_head,
};
use strata_node::doc::{DocError, JournalUploadQueue};
use strata_node::repl::{
    FailoverOutcome, FencedRestoreError, PartitionOwner, ProtectedArchiveTakeover,
    ProtectedTakeoverError, ReplError, ReplicaState, takeover_and_activate_protected,
    takeover_and_activate_protected_staged,
};
use strata_substrate::{Clock, Env, StoreError};
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle as TaskHandle;
use tokio::time::MissedTickBehavior;

use crate::archive_runtime::{BootstrapArchive, ProofCancelled};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::runtime::{install_activated_store, owner_recovery_unavailable};

use super::TakeoverPolicy;

const RECOVERY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) async fn run_until_owner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
) -> Result<()> {
    run_until_owner_with_spawner(ctx, policy, group_depth, spawn_recovery_thread).await
}

pub(super) async fn run_until_owner_with_spawner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
    mut spawn: impl FnMut(RecoveryJob) -> io::Result<JoinHandle<()>>,
) -> Result<()> {
    let mut archive = RecoveryArchive::default();
    let recovered = recover_owner(ctx, policy, group_depth, &mut archive, &mut spawn).await;
    let result = match recovered {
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
    let joined = archive.join().await;
    result.and(joined)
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
    // A reclaimed journal can serve passive reads. Sealed replay needs the local prefix.
    if replica.replay_base().await.position.0 != 0 {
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

#[derive(Debug)]
struct DocumentRecoveryFailed;

impl fmt::Display for DocumentRecoveryFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("recover owner documents")
    }
}

async fn install_recovered_owner(
    ctx: &ServerContext,
    owner: PartitionOwner,
    group_depth: Option<usize>,
    archive: Option<&BootstrapArchive>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<bool> {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => Ok(true),
        installed = Box::pin(install_activated_store(ctx, owner, group_depth, archive)) => {
            match installed {
                Ok(()) => {
                    ctx.set_ready(true);
                    Ok(true)
                }
                Err(err) if err.is::<ProofCancelled>() => Ok(true),
                Err(err) if fatal_document_recovery(&err) => {
                    Err(err.context(DocumentRecoveryFailed))
                }
                Err(err) => {
                    tracing::warn!(%err, partition = %ctx.partition_id, "reloading head after owner installation deferred");
                    Ok(false)
                }
            }
        }
    }
}

fn fatal_document_recovery(err: &anyhow::Error) -> bool {
    err.downcast_ref::<DocError>()
        .is_some_and(|err| !matches!(err, DocError::Repl(ReplError::Fenced { .. })))
        && !owner_recovery_unavailable(err)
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
        if !self.policy.allows_head(&head) || head.owner_node_epoch == 0 {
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
    started: Option<(BootstrapArchive, TaskHandle<Result<()>>)>,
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
            self.started = Some(BootstrapArchive::for_takeover(ctx, head)?);
        }
        Ok(self.started.as_ref().map(|(archive, _)| archive))
    }

    async fn join(&mut self) -> Result<()> {
        let result = match &mut self.started {
            Some((_, worker)) => worker
                .await
                .context("join recovery archive task")
                .and_then(|result| result),
            None => Ok(()),
        };
        self.started = None;
        result
    }
}

impl Drop for RecoveryArchive {
    fn drop(&mut self) {
        if let Some((_, worker)) = &self.started {
            worker.abort();
        }
    }
}
