use std::future::pending;
use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::repl::{AppendRequest, FencedTakeoverPlan, takeover_and_activate_from_archive};
use strata_substrate::{DurabilityClass, LogError};
use tokio::sync::Notify;

use super::*;

#[tokio::test]
async fn caller_selected_claim_retries_after_an_interrupted_predecessor_append() {
    retry_after_interruption(InterruptAt::Append).await;
}

#[tokio::test]
async fn caller_selected_claim_retries_after_an_interrupted_promise_write() {
    retry_after_interruption(InterruptAt::SuccessorPromise).await;
}

async fn retry_after_interruption(at: InterruptAt) {
    let mut env = RecoveryEnv::with_log(MemoryObjectStore::default(), InterruptibleLog::new(at));
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&env.store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let entries = log_entries(&frames);
    let sealed = write_and_seal(&env.store, &head, &frames).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let sources = [FencedRecoverySource::new(
        &sealed,
        CLASS,
        ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
        None,
    )];
    let local = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let anchor = LogPoint::default();
    let plan = || FencedTakeoverPlan::new(&snapshot, Arc::clone(&local), &sources, anchor);
    let (mut tracker, mut guard) = (LivenessTracker::default(), StormGuard::default());

    match at {
        InterruptAt::Append => {
            let append = AppendRequest {
                partition_id: PARTITION.into(),
                epoch: Epoch(1),
                prev: anchor,
                entries: entries.clone(),
                leader_commit: LogPosition(2),
                catchup_target: None,
            };
            env.log.cancel(local.handle_append(&env.log, &append)).await;
            assert_eq!(env.log.read(LogPosition(1), 2).await.unwrap(), entries);
            assert_eq!(local.last_point().await, anchor);
        }
        InterruptAt::SuccessorPromise => {
            env.log
                .cancel(Box::pin(takeover_and_activate_from_archive(
                    &env,
                    SECOND,
                    PARTITION,
                    &mut tracker,
                    &mut guard,
                    Duration::ZERO,
                    plan(),
                )))
                .await;
            assert_eq!(
                env.log.load_meta().await.unwrap().unwrap().promised_epoch,
                Epoch(2)
            );
        }
    }
    assert_eq!(local.commit_index().await, LogPosition(0));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );

    let outcome = Box::pin(takeover_and_activate_from_archive(
        &env,
        SECOND,
        PARTITION,
        &mut tracker,
        &mut guard,
        Duration::ZERO,
        plan(),
    ))
    .await
    .unwrap();
    assert!(matches!(
        outcome,
        FailoverOutcome::BecameOwner {
            barrier_pos: LogPosition(3),
            ..
        }
    ));
    assert!(load_head(&env.store, PARTITION).await.unwrap().0.activated);
    assert_eq!(env.log.read(LogPosition(1), 2).await.unwrap(), entries);
}

#[tokio::test]
async fn standalone_restore_reconciles_an_interrupted_append_before_using_a_nonzero_anchor() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(2));
    let token = create_head(&store, &head).await.unwrap();
    let frames = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let entries = log_entries(&frames);
    let seal = write_and_seal(&store, &head, &frames).await;
    claim(&store, &head, &token, SECOND, SECOND_STAMP).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let anchor = point(2);
    let planned = plan_sealed_recovery(&snapshot, anchor, &[&seal])
        .await
        .unwrap();

    for sources in [&super::super::first_source(&seal)[..], planned.sources()] {
        let log = InterruptibleLog::new(InterruptAt::Append);
        log.log.append(None, &entries[..1]).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let append = AppendRequest {
            partition_id: PARTITION.into(),
            epoch: Epoch(1),
            prev: point(1),
            entries: entries[1..].to_vec(),
            leader_commit: LogPosition(2),
            catchup_target: None,
        };
        log.cancel(replica.handle_append(&log, &append)).await;
        assert_eq!(replica.last_point().await, point(1));
        assert_eq!(log.read(LogPosition(1), 2).await.unwrap(), entries);

        let restored = restore_fenced_journal(&snapshot, sources, &replica, &log, anchor)
            .await
            .unwrap();
        assert_eq!(restored.archived_through, anchor);
        assert_eq!(restored.barrier, LogPosition(3));
        assert_eq!(log.read(LogPosition(1), 2).await.unwrap(), entries);
    }
}

#[tokio::test]
async fn caller_selected_claim_cannot_pin_a_divergent_checkpoint_prefix() {
    let mut env = RecoveryEnv::with_store(MemoryObjectStore::default());
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(3));
    let token = create_head(&env.store, &head).await.unwrap();
    let seal = write_and_seal(&env.store, &head, &[write_frame(3, 1, 1)]).await;
    let snapshot = TakeoverSnapshot::load(&env.store, PARTITION).await.unwrap();
    let sources = super::super::first_source(&seal);
    let mut entries = log_entries(&[barrier_frame(1, 1, 0), write_frame(2, 1, 1)]);
    env.log.append(None, &entries).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let anchor = point(2);
    replica.advance_commit_index(anchor.position).await;
    let conflicting = super::super::activation::retired::conflicting_write();
    entries[1] = stle_to_log_entry(&conflicting).unwrap().1;
    env.log
        .append(Some(LogPosition(1)), &entries[1..])
        .await
        .unwrap();

    let plan = FencedTakeoverPlan::new(&snapshot, replica, &sources, anchor);
    let outcome = Box::pin(takeover_and_activate_from_archive(
        &env,
        SECOND,
        PARTITION,
        &mut LivenessTracker::default(),
        &mut StormGuard::default(),
        Duration::ZERO,
        plan,
    ))
    .await;
    assert!(matches!(outcome, Err(FencedRestoreError::Anchor(found)) if found == anchor));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (head, token)
    );
    assert_eq!(env.log.read(LogPosition(1), 8).await.unwrap(), entries);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InterruptAt {
    Append,
    SuccessorPromise,
}

struct InterruptibleLog {
    log: MemoryLogDevice,
    stop_at: InterruptAt,
    stopped: AtomicBool,
    durable: Notify,
}

impl InterruptibleLog {
    fn new(stop_at: InterruptAt) -> Self {
        Self {
            log: MemoryLogDevice::default(),
            stop_at,
            stopped: AtomicBool::new(false),
            durable: Notify::new(),
        }
    }

    async fn cancel(&self, operation: impl Future) {
        tokio::select! {
            biased;
            () = self.durable.notified() => {}
            _ = operation => panic!("operation finished before the journal interruption"),
        }
    }

    async fn pause_once(&self, at: InterruptAt) {
        if self.stop_at == at && !self.stopped.swap(true, Ordering::Relaxed) {
            self.durable.notify_one();
            pending::<()>().await;
        }
    }
}

impl LogDevice for InterruptibleLog {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(truncate_after, entries).await?;
        self.pause_once(InterruptAt::Append).await;
        Ok(())
    }

    async fn reset(&self, base: LogPoint) -> Result<(), LogError> {
        self.log.reset(base).await
    }

    async fn read(&self, from: LogPosition, max: usize) -> Result<Vec<LogEntry>, LogError> {
        self.log.read(from, max).await
    }

    async fn trim_before(&self, position: LogPosition) -> Result<(), LogError> {
        self.log.trim_before(position).await
    }

    async fn save_meta(&self, meta: &ReplicaMeta) -> Result<(), LogError> {
        self.log.save_meta(meta).await?;
        if meta.promised_epoch == Epoch(2) {
            self.pause_once(InterruptAt::SuccessorPromise).await;
        }
        Ok(())
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.log.load_meta().await
    }
}
