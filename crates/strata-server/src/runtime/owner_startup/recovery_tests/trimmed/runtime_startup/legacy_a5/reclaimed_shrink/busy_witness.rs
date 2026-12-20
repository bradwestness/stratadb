use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use strata_substrate::memory::ManualClock;
use strata_substrate::{LogRecoveryCheckpoint, LogReplayPage, LogReplayView, MonoTime, WallTime};
use tokio::sync::Notify;

use crate::env::ServerEnv;

use super::*;

pub(super) struct GuardEnv {
    env: Arc<ServerEnv>,
    log: BusyWitnessLog,
    clock: Arc<GuardClock>,
}

impl GuardEnv {
    pub(super) fn new(
        env: Arc<ServerEnv>,
        log: PartitionJournal,
        epoch: Epoch,
        busy_at: &'static [usize],
        pause: Option<GuardPause>,
    ) -> Self {
        let clock = Arc::new(GuardClock::new(env.clock().wall()));
        Self {
            env,
            log: BusyWitnessLog {
                log,
                epoch,
                checks: AtomicUsize::new(0),
                busy_at,
                pause,
                clock: Arc::clone(&clock),
            },
            clock,
        }
    }

    pub(super) fn guard_checks(&self) -> usize {
        self.log.checks.load(Ordering::Relaxed)
    }
}

impl Env for GuardEnv {
    type PrimaryStore = <ServerEnv as Env>::PrimaryStore;
    type Log = BusyWitnessLog;
    type PeerTransport = <ServerEnv as Env>::PeerTransport;
    type EnvClock = GuardClock;
    type Rng = <ServerEnv as Env>::Rng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.env.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        self.env
            .log_device_for_partition(partition_id)
            .map(|_| &self.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }

    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        self.env.local_node_epoch(node)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}

impl SharedPrimaryStore for GuardEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        self.env.shared_primary_store()
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::clone(&self.clock)
    }
}

pub(super) struct GuardClock {
    inner: ManualClock,
    advance_next_sleep: AtomicBool,
    last_sleep: AtomicU64,
}

impl GuardClock {
    fn new(wall: WallTime) -> Self {
        Self {
            inner: ManualClock::new(0, wall.0),
            advance_next_sleep: AtomicBool::new(false),
            last_sleep: AtomicU64::new(0),
        }
    }

    fn advance_to(&self, deadline: MonoTime) {
        self.inner.advance(Duration::from_nanos(
            deadline.0.saturating_sub(self.now().0),
        ));
    }

    fn retry_after_busy_guard(&self) {
        // The retry budget is already waiting. Advance only to the next backoff deadline.
        self.advance_next_sleep.store(true, Ordering::Relaxed);
    }

    fn resume_paused_guard(&self) {
        self.advance_to(MonoTime(self.last_sleep.load(Ordering::Relaxed)));
    }
}

impl Clock for GuardClock {
    fn now(&self) -> MonoTime {
        self.inner.now()
    }

    fn wall(&self) -> WallTime {
        self.inner.wall()
    }

    async fn sleep_until(&self, deadline: MonoTime) {
        self.last_sleep.store(deadline.0, Ordering::Relaxed);
        if self.advance_next_sleep.swap(false, Ordering::Relaxed) {
            self.advance_to(deadline);
        }
        self.inner.sleep_until(deadline).await;
    }
}

#[derive(Clone, Default)]
pub(super) struct GuardPause {
    reached: Arc<Notify>,
    released: Arc<AtomicBool>,
}

impl GuardPause {
    pub(super) async fn advance_promise(
        &self,
        log: &PartitionJournal,
        epoch: Epoch,
        clock: &GuardClock,
    ) {
        self.reached.notified().await;
        let mut meta = log.load_meta().await.unwrap().unwrap();
        assert!(epoch > meta.promised_epoch);
        meta.promised_epoch = epoch;
        log.save_meta(&meta).await.unwrap();
        self.released.store(true, Ordering::Release);
        clock.resume_paused_guard();
    }
}

pub(super) struct BusyWitnessLog {
    log: PartitionJournal,
    epoch: Epoch,
    checks: AtomicUsize,
    busy_at: &'static [usize],
    pause: Option<GuardPause>,
    clock: Arc<GuardClock>,
}

impl LogDevice for BusyWitnessLog {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(after, entries).await
    }

    async fn append_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log
            .append_with_replay_anchor(anchor, epoch, after, entries)
            .await
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.log.read(from, max).await
    }

    async fn read_for_replay(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayPage, LogError> {
        self.log.read_for_replay(from, max).await
    }

    async fn read_replay_view(
        &self,
        from: LogPosition,
        max: usize,
    ) -> Result<LogReplayView, LogError> {
        self.log.read_replay_view(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await
    }

    async fn save_meta_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        meta: &ReplicaMeta,
    ) -> Result<(), LogError> {
        self.log.save_meta_with_replay_anchor(anchor, meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.log.load_meta().await
    }

    async fn read_replay_metadata(
        &self,
    ) -> Result<Option<(LogReplayAnchor, Option<ReplicaMeta>)>, LogError> {
        self.log.read_replay_metadata().await
    }

    fn with_replay_anchor<T>(
        &self,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> T,
    ) -> Result<Option<T>, LogError> {
        let result = self.log.with_replay_anchor(inspect)?;
        if result.is_none() {
            self.clock.retry_after_busy_guard();
        }
        Ok(result)
    }

    fn with_promised_epoch(
        &self,
        epoch: Epoch,
        install: impl FnOnce() -> bool,
    ) -> Result<Option<bool>, LogError> {
        self.log.with_promised_epoch(epoch, install)
    }

    fn with_promised_replay_anchor(
        &self,
        epoch: Epoch,
        inspect: impl FnOnce(Option<LogReplayAnchor>) -> bool,
    ) -> Result<Option<bool>, LogError> {
        if epoch != self.epoch {
            return self.log.with_promised_replay_anchor(epoch, inspect);
        }
        let check = self.checks.load(Ordering::Relaxed);
        if self.busy_at.contains(&check) {
            self.checks.fetch_add(1, Ordering::Relaxed);
            if let Some(pause) = &self.pause {
                pause.reached.notify_one();
            } else {
                self.clock.retry_after_busy_guard();
            }
            return Ok(None);
        }
        if self.pause.as_ref().is_some_and(|pause| {
            self.busy_at.iter().any(|&at| at < check) && !pause.released.load(Ordering::Acquire)
        }) {
            return Ok(None);
        }
        let result = self.log.with_promised_replay_anchor(epoch, inspect)?;
        if result.is_some() {
            self.checks.fetch_add(1, Ordering::Relaxed);
        } else {
            self.clock.retry_after_busy_guard();
        }
        Ok(result)
    }

    async fn save_recovery_checkpoint(
        &self,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        self.log.save_recovery_checkpoint(checkpoint).await
    }

    async fn save_recovery_checkpoint_with_replay_anchor(
        &self,
        anchor: &LogReplayAnchor,
        epoch: Epoch,
        checkpoint: LogRecoveryCheckpoint,
    ) -> Result<(), LogError> {
        self.log
            .save_recovery_checkpoint_with_replay_anchor(anchor, epoch, checkpoint)
            .await
    }

    async fn load_recovery_checkpoint(&self) -> Result<Option<LogRecoveryCheckpoint>, LogError> {
        self.log.load_recovery_checkpoint().await
    }
}
