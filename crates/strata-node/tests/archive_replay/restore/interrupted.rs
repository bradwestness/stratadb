use std::sync::atomic::{AtomicBool, Ordering};

use strata_node::coord::{load_head, load_owner_history_entry};
use strata_substrate::{DurabilityClass, LogError};
use tokio::sync::Notify;

use super::*;

struct InterruptedAppend {
    log: MemoryLogDevice,
    stop_at: LogPosition,
    stopped: AtomicBool,
    durable: Notify,
}

impl LogDevice for InterruptedAppend {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        truncate_after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(truncate_after, entries).await?;
        if entries
            .last()
            .is_some_and(|last| last.position == self.stop_at)
            && !self.stopped.swap(true, Ordering::Relaxed)
        {
            self.durable.notify_one();
            std::future::pending().await
        } else {
            Ok(())
        }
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
        self.log.save_meta(meta).await
    }

    async fn load_meta(&self) -> Result<Option<ReplicaMeta>, LogError> {
        self.log.load_meta().await
    }
}

impl InterruptedAppend {
    fn new(stop_at: LogPosition) -> Self {
        Self {
            log: MemoryLogDevice::default(),
            stop_at,
            stopped: AtomicBool::new(false),
            durable: Notify::new(),
        }
    }

    async fn cancel_restore(&self, plan: &Fixture<'_>, replica: &ReplicaState) {
        let sources = plan.sources();
        let restore =
            restore_fenced_journal(&plan.snapshot, &sources, replica, self, LogPoint::default());
        tokio::pin!(restore);
        tokio::select! {
            biased;
            () = self.durable.notified() => {},
            result = &mut restore => panic!("restore finished before cancellation: {result:?}"),
        }
    }
}

#[tokio::test]
async fn retry_after_cancelling_a_durable_archive_chunk_or_barrier() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    for (stop_at, reopen) in [
        (LogPosition(2), false),
        (LogPosition(2), true),
        (LogPosition(5), false),
        (LogPosition(5), true),
    ] {
        let log = InterruptedAppend::new(stop_at);
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        log.cancel_restore(&plan, &replica).await;
        let replica = if reopen {
            ReplicaState::open(PARTITION, &log).await.unwrap()
        } else {
            replica
        };
        let result = restore_fenced_journal(
            &plan.snapshot,
            &plan.sources(),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await
        .unwrap();
        assert_eq!(result.barrier, LogPosition(5));
        let entries = log.read(LogPosition(1), 10).await.unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(&entries[..4], plan.entries.as_slice());
        assert_eq!(
            LogRecord::decode(&entries[4].payload).unwrap(),
            LogRecord::Barrier { epoch: Epoch(3) }
        );
    }
}

#[tokio::test]
async fn later_claim_restores_after_an_abandoned_restore_on_the_same_journal() {
    for (stop_at, later_epoch) in [(LogPosition(2), Epoch(5)), (LogPosition(5), Epoch(67))] {
        let store = MemoryObjectStore::default();
        let plan = fixture(&store).await;
        let log = InterruptedAppend::new(stop_at);
        let interrupted_epoch = plan.snapshot.head().epoch;
        {
            let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
            log.cancel_restore(&plan, &replica).await;
        }
        assert_eq!(
            log.load_meta().await.unwrap().unwrap().min_witness_point,
            LogPoint {
                position: LogPosition(1),
                epoch: interrupted_epoch,
            }
        );

        let (mut head, mut token) = load_head(&store, PARTITION).await.unwrap();
        while head.epoch < later_epoch {
            let owner = if head.epoch.0 + 1 == later_epoch.0 {
                &plan.snapshot.head().owner
            } else {
                "node-d"
            };
            (head, token) = claim(&store, &head, &token, owner, head.owner_node_epoch + 1).await;
        }
        assert_eq!(
            head.owner_history.contains_key(&interrupted_epoch.0),
            later_epoch == Epoch(5)
        );
        assert!(
            load_owner_history_entry(&store, &head, interrupted_epoch)
                .await
                .unwrap()
                .unwrap()
                .is_abandoned()
        );

        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let outcome = restore_fenced_journal(
            &snapshot,
            &plan.sources(),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await
        .unwrap();
        assert_eq!(outcome.archived_through.position, LogPosition(4));
        assert_eq!(outcome.archived_through.epoch, Epoch(2));
        assert_eq!(outcome.barrier, LogPosition(5));
        let entries = log.read(LogPosition(1), 10).await.unwrap();
        assert_eq!(entries.len(), 5);
        assert_eq!(&entries[..4], plan.entries.as_slice());
        assert_eq!(
            LogRecord::decode(&entries[4].payload).unwrap(),
            LogRecord::Barrier { epoch: later_epoch }
        );
        assert_eq!(replica.commit_index().await, LogPosition(0));
    }
}

#[tokio::test]
async fn later_claim_preserves_a_higher_witness_from_an_abandoned_epoch() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let required = LogPoint {
        position: LogPosition(2),
        epoch: head.epoch,
    };
    let (head, _) = claim(&store, &head, &token, "node-d", head.owner_node_epoch + 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    log.save_meta(&ReplicaMeta {
        promised_epoch: required.epoch,
        min_witness_point: required,
    })
    .await
    .unwrap();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &plan.sources(),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Witness(point)) if point == required));
    assert_eq!(
        log.load_meta().await.unwrap(),
        Some(ReplicaMeta {
            promised_epoch: head.epoch,
            min_witness_point: required,
        })
    );
    assert_eq!(log.read(LogPosition(1), 1).await.unwrap(), []);
}
