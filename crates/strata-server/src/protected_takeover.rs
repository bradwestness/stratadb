//! Automatic protected recovery for the partition hosted by this server.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use strata_node::TierProfile;
use strata_node::archive::{
    FenceError, FenceRetention, FencedReplayError, TakeoverPreparationError, TakeoverSnapshot,
};
use strata_node::coord::{
    CoordError, DEFAULT_BASE_STAGGER, LivenessTracker, PartitionHead, PartitionState,
    RetentionClass, StormGuard, load_head,
};
use strata_node::repl::{
    FailoverOutcome, FencedRestoreError, PartitionOwner, ProtectedArchiveTakeover,
    ProtectedTakeoverError, ReplError, ReplicaState, takeover_and_activate_protected,
};
use strata_substrate::{Clock, Env, Epoch, StoreError};
use tokio::sync::oneshot;
use tokio::time::MissedTickBehavior;

use crate::config::{ProtectedArchiveConfig, ServerConfig};
use crate::grpc::{ServerContext, wait_for_shutdown};
use crate::runtime::install_owner_store;

const RECOVERY_INTERVAL: Duration = Duration::from_secs(1);

pub(crate) struct TakeoverPolicy {
    streams: ProtectedStreams,
    historical: BTreeMap<Epoch, BTreeSet<RetentionClass>>,
}

#[derive(Clone)]
pub(crate) struct ProtectedStreams {
    generation: NonZeroU64,
    classes: BTreeSet<RetentionClass>,
}

impl ProtectedStreams {
    pub(crate) fn includes(&self, head: &PartitionHead) -> bool {
        head.generation == self.generation.get()
            && head.state == PartitionState::Active
            && head.tier_profile == TierProfile::Full
            && self.classes.contains(&head.retention_class)
    }
}

impl TryFrom<&ProtectedArchiveConfig> for TakeoverPolicy {
    type Error = anyhow::Error;

    fn try_from(config: &ProtectedArchiveConfig) -> Result<Self> {
        ensure!(
            !config.retention_classes.is_empty(),
            "network.protected_archive.retention_classes must contain a protected class"
        );
        let mut historical = BTreeMap::new();
        for assignment in &config.historical {
            ensure!(
                !assignment.retention_classes.is_empty()
                    && assignment
                        .retention_classes
                        .is_subset(&config.retention_classes),
                "historical retention classes for epoch {} require protection",
                assignment.epoch
            );
            ensure!(
                historical
                    .insert(
                        Epoch(assignment.epoch.get()),
                        assignment.retention_classes.clone()
                    )
                    .is_none(),
                "historical retention classes for epoch {} are configured twice",
                assignment.epoch
            );
        }
        Ok(Self {
            streams: ProtectedStreams {
                generation: config.generation,
                classes: config.retention_classes.clone(),
            },
            historical,
        })
    }
}

impl TakeoverPolicy {
    pub(crate) fn configured(config: &ServerConfig) -> Result<Option<Self>> {
        let Some(protected) = &config.network.protected_archive else {
            ensure!(
                !config.network.staged_a5,
                "network.staged_a5 requires network.protected_archive"
            );
            return Ok(None);
        };
        ensure!(
            config.node.default_profile == TierProfile::Full,
            "network.protected_archive requires the full storage profile"
        );
        Ok(Some(Self::try_from(protected)?))
    }

    pub(crate) fn streams(&self) -> &ProtectedStreams {
        &self.streams
    }

    pub(crate) async fn recovers_on_startup(
        &self,
        head: &PartitionHead,
        replica: &ReplicaState,
    ) -> bool {
        if !self.allows_head(head) || head.owner_node_epoch == 0 {
            return false;
        }
        if head.activated {
            !replica.has_intact_barrier_for_epoch(head.epoch).await
        } else {
            head.sealed_recovery_required
        }
    }

    /// Admits a pending claim after ordinary startup recovery has restamped it.
    pub(crate) async fn admits_pending_claim(
        &self,
        ctx: &ServerContext,
        epoch: Epoch,
    ) -> Result<bool> {
        let (head, _) = load_head(ctx.env.primary_store(), &ctx.partition_id)
            .await
            .context("reload partition head after incomplete A5 recovery")?;
        Ok(self.allows_head(&head)
            && !head.activated
            && head.archive_fence.is_some()
            && head.epoch == epoch
            && head.owner == ctx.node_id
            && ctx
                .env
                .local_node_epoch(&ctx.node_id)
                .is_some_and(|boot| boot.get() == head.owner_node_epoch))
    }

    fn allows_head(&self, head: &PartitionHead) -> bool {
        self.streams.includes(head) && head.degraded && head.prev_quorum.is_none()
    }
}

pub(crate) async fn run_until_owner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
) {
    run_until_owner_with_spawner(ctx, policy, group_depth, spawn_recovery_thread).await;
}

async fn run_until_owner_with_spawner(
    ctx: &Arc<ServerContext>,
    policy: TakeoverPolicy,
    group_depth: Option<usize>,
    mut spawn: impl FnMut(RecoveryJob) -> io::Result<JoinHandle<()>>,
) {
    let Some(replica) = &ctx.replica else {
        return;
    };
    let mut shutdown = ctx.subscribe_shutdown();
    let mut interval = tokio::time::interval(RECOVERY_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut recovery = RecoveryWorker {
        policy,
        tracker: LivenessTracker::default(),
        guard: StormGuard::default(),
    };
    loop {
        tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => return,
            _ = interval.tick() => {}
        }
        let candidate = tokio::select! {
            biased;
            () = wait_for_shutdown(&mut shutdown) => return,
            result = recovery.observe(ctx) => result,
        };
        let Some(head) = report_attempt(candidate, &ctx.partition_id) else {
            continue;
        };
        let (next, outcome) = match run_attempt(
            ctx,
            Arc::clone(replica),
            recovery,
            head,
            &mut spawn,
        )
        .await
        {
            Ok(result) => result,
            Err(err) => {
                tracing::warn!(%err, partition = %ctx.partition_id, "protected takeover thread stopped");
                return;
            }
        };
        recovery = next;
        if let Some(owner) = report_attempt(outcome, &ctx.partition_id)
            && install_recovered_owner(ctx, owner, group_depth, &mut shutdown).await
        {
            return;
        }
    }
}

async fn install_recovered_owner(
    ctx: &ServerContext,
    owner: PartitionOwner,
    group_depth: Option<usize>,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown) => true,
        installed = Box::pin(install_owner_store(ctx, owner, group_depth)) => {
            if let Err(err) = installed {
                tracing::warn!(%err, partition = %ctx.partition_id, "recovered owner store could not open");
                return false;
            }
            ctx.set_ready(true);
            true
        }
    }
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

type RecoveryJob = Box<dyn FnOnce() + Send>;

fn spawn_recovery_thread(job: RecoveryJob) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("strata-protected-takeover".to_owned())
        .spawn(job)
}

async fn run_attempt(
    ctx: &Arc<ServerContext>,
    replica: Arc<ReplicaState>,
    recovery: RecoveryWorker,
    head: PartitionHead,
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
                result = recovery.attempt(&recovery_ctx, replica, &head) => result,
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
    ) -> Result<Option<PartitionHead>, ProtectedTakeoverError> {
        let clock = ctx.env.clock();
        self.guard.check_allowed(clock.now())?;
        let store = ctx.env.primary_store();
        let (head, _) = load_head(store, &ctx.partition_id)
            .await
            .inspect_err(|err| record_outage(err, clock, &mut self.guard))?;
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
        let outcome = takeover_and_activate_protected(
            ctx.env.as_ref(),
            &ctx.node_id,
            &mut self.tracker,
            &mut self.guard,
            request,
            |_, class| {
                if self.policy.streams.classes.contains(&class) {
                    FenceRetention::Protected(store)
                } else {
                    FenceRetention::Unverified
                }
            },
        )
        .await?;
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
                FencedRestoreError::Replica(ReplError::Coord(
                    CoordError::OwnerStillLive { .. } | CoordError::StormGuardOpen { .. },
                )) | FencedRestoreError::Replay(
                    FencedReplayError::HeadChanged | FencedReplayError::GenerationChanged,
                )
            )
            | ProtectedTakeoverError::Preparation(TakeoverPreparationError::Fence(
                FenceError::UploaderStillLive { .. }
                    | FenceError::Coordination(CoordError::StormGuardOpen { .. }),
            ))
    )
}

#[cfg(all(test, unix))]
mod live_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NetworkConfig;

    #[test]
    fn protection_matches_only_the_configured_generation_and_classes() {
        let network: NetworkConfig = toml::from_str(
            r#"
            [protected_archive]
            generation = 1
            retention_classes = ["standard", "archive"]

            [[protected_archive.historical]]
            epoch = 1
            retention_classes = ["archive"]
            "#,
        )
        .unwrap();
        let policy = TakeoverPolicy::try_from(network.protected_archive.as_ref().unwrap()).unwrap();
        assert_eq!(
            policy.historical[&Epoch(1)],
            BTreeSet::from([RetentionClass::Archive])
        );
        let mut head =
            PartitionHead::initial("p0", "owner", BTreeSet::from(["owner".to_owned()]), 1).unwrap();
        assert!(policy.allows_head(&head));
        head.retention_class = RetentionClass::Hot;
        assert!(!policy.allows_head(&head));
        head.retention_class = RetentionClass::Standard;
        head.generation = 2;
        assert!(!policy.allows_head(&head));
    }
}
