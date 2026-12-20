//! Checks I2 against the shared archive at every acknowledged A5 watermark.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_node::archive::{
    ArchivePartition, ArchiveReader, ArchiveStep, FenceRetention, SegmentRun, SegmentUploader,
    TakeoverSnapshot, UploaderConfig,
};
use strata_node::coord::{
    A5ArchiveMode, DEFAULT_LIVENESS_EXPIRY, LivenessRenewer, LivenessTracker, PartitionHead,
    RetentionClass, StormGuard, create_head, load_head,
};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind, JournalUploadQueue};
use strata_node::repl::{
    FailoverOutcome, LogRecord, PartitionOwner, ProtectedArchiveTakeover, ReplicaState,
    stle_to_log_entry, takeover_and_activate_protected_staged,
};
use strata_sim::{SimEnv, SimObjectStore, SimWorldClock};
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, ObjectPath, ObjectStore, Redundancy,
};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

const PARTITION: &str = "p0";
const CLASS: RetentionClass = RetentionClass::Standard;
const TICK: Duration = Duration::from_millis(25);

#[tokio::test]
async fn acknowledged_shared_prefix_survives_two_wiped_owner_journals() {
    for seed in [101, 202, 303] {
        run_failovers(seed).await;
    }
}

async fn run_failovers(seed: u64) {
    let store = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let first = SimOwner::open(&store, "n1", "az-a", seed, NonZeroU64::MIN);
    let mut current = first.bootstrap(store.world_clock()).await;
    let mut acknowledged = Vec::new();
    current
        .commit_and_verify(&store, &mut acknowledged, seed)
        .await;
    // This path has a legacy bootstrap copy. Remove it so the only recoverable
    // journal is the exact prefix previously read through ArchiveReader.
    delete_bootstrap_copy(&store).await;

    for (offset, (node, zone)) in (1..).zip([("n2", "az-b"), ("n3", "az-c")]) {
        let successor = SimOwner::open(&store, node, zone, seed + offset, NonZeroU64::MIN);
        let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
        assert!(
            tracker
                .poll_node(
                    successor.env.primary_store(),
                    &current.owner.head().owner,
                    successor.env.clock()
                )
                .await
                .unwrap()
        );
        current.crash(&store).await;
        store.world_clock().advance(DEFAULT_LIVENESS_EXPIRY + TICK);
        current = successor.take_over(store.world_clock(), &mut tracker).await;
        current.assert_recovered(&acknowledged).await;
        current
            .commit_and_verify(&store, &mut acknowledged, seed + offset)
            .await;
    }

    assert_eq!(current.owner.head().epoch, Epoch(3));
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    assert_eq!(store.list(Some(&prefix), None).await.unwrap(), []);
    current.crash(&store).await;
}

async fn delete_bootstrap_copy(store: &SimObjectStore) {
    let prefix = ObjectPath::parse("partitions/p0/degraded").unwrap();
    let [copy] = store
        .list(Some(&prefix), None)
        .await
        .unwrap()
        .try_into()
        .unwrap();
    store.delete(&copy.path).await.unwrap();
}

struct SimOwner {
    env: Arc<SimEnv>,
    node_id: String,
    renewer: LivenessRenewer,
    queue: Arc<Mutex<JournalUploadQueue>>,
    uploader: JoinHandle<()>,
    receipts: JoinHandle<()>,
}

impl SimOwner {
    fn open(
        store: &Arc<SimObjectStore>,
        node_id: &str,
        zone: &str,
        seed: u64,
        boot: NonZeroU64,
    ) -> Self {
        let env = Arc::new(
            SimEnv::for_node(node_id, zone, seed, store, true).with_boot_incarnation(boot),
        );
        let renewer = LivenessRenewer::new(node_id, zone, "127.0.0.1:7000", boot.get()).unwrap();
        let partition = ArchivePartition::parse(PARTITION).unwrap();
        let config = UploaderConfig {
            generation: 1,
            retention_class: CLASS,
            node_id: node_id.into(),
            node_epoch: boot.get(),
            flush_tick: TICK,
            max_in_flight: 1,
        };
        let (handle, uploader) =
            SegmentUploader::new_for_partition(Arc::clone(&env), config, partition.clone())
                .unwrap();
        let (queue, mut receipts) = JournalUploadQueue::new(
            handle,
            partition,
            LogPoint::default(),
            NonZeroUsize::new(8).unwrap(),
        )
        .unwrap();
        Self {
            env,
            node_id: node_id.into(),
            renewer,
            queue: Arc::new(Mutex::new(queue)),
            uploader: tokio::spawn(async move {
                uploader.run_until(std::future::pending()).await.unwrap();
            }),
            receipts: tokio::spawn(
                async move { while receipts.next().await.unwrap().is_some() {} },
            ),
        }
    }

    async fn replica(&self) -> Arc<ReplicaState> {
        Arc::new(
            ReplicaState::open(PARTITION, self.env.log_device().unwrap())
                .await
                .unwrap(),
        )
    }

    async fn bootstrap(mut self, clock: &SimWorldClock) -> ActiveOwner {
        self.renewer.renew(self.env.as_ref()).await.unwrap();
        let head = PartitionHead::initial(
            PARTITION,
            &self.node_id,
            BTreeSet::from([self.node_id.clone()]),
            1,
        )
        .unwrap();
        let token = create_head(self.env.primary_store(), &head).await.unwrap();
        let mut owner = PartitionOwner::new(&self.node_id, head, token, self.replica().await)
            .unwrap()
            .with_shared_a5_archive(Arc::clone(&self.queue))
            .await
            .unwrap();
        drive(clock, owner.recover_and_activate(self.env.as_ref()))
            .await
            .unwrap();
        ActiveOwner { node: self, owner }
    }

    async fn take_over(
        mut self,
        clock: &SimWorldClock,
        tracker: &mut LivenessTracker,
    ) -> ActiveOwner {
        self.renewer.renew(self.env.as_ref()).await.unwrap();
        let store = self.env.primary_store();
        let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
        let local_replica = self.replica().await;
        assert_eq!(local_replica.last_point().await, LogPoint::default());
        let mut guard = StormGuard::default();
        let attempt = Box::pin(takeover_and_activate_protected_staged(
            self.env.as_ref(),
            &self.node_id,
            tracker,
            &mut guard,
            ProtectedArchiveTakeover {
                snapshot: &snapshot,
                local_replica,
                historical_classes: BTreeMap::new(),
                base_stagger: Duration::ZERO,
            },
            |_, _| FenceRetention::Protected(store),
            Arc::clone(&self.queue),
        ));
        let FailoverOutcome::BecameOwner { owner, .. } = drive(clock, attempt).await.unwrap()
        else {
            panic!("the standby must recover and activate with its own boot");
        };
        ActiveOwner { node: self, owner }
    }
}

struct ActiveOwner {
    node: SimOwner,
    owner: PartitionOwner,
}

impl ActiveOwner {
    async fn commit_and_verify(
        &mut self,
        store: &SimObjectStore,
        expected: &mut Vec<LogEntry>,
        seed: u64,
    ) {
        let env = self.node.env.as_ref();
        let head = self.owner.head();
        assert!(head.uses_shared_a5());
        assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Shared);
        let epoch = head.epoch;
        expected.push(LogEntry {
            position: self.owner.commit_index(),
            epoch,
            payload: LogRecord::Barrier { epoch }.encode().unwrap(),
        });
        verify_published_archive(env, expected).await;
        for sequence in 0..3 {
            let payload = mutation(seed, sequence);
            let positions = drive(
                store.world_clock(),
                self.owner.commit_batch(env, vec![payload.clone()]),
            )
            .await
            .unwrap();
            let [position] = positions.as_slice() else {
                panic!("expected acknowledgement of one mutation");
            };
            expected.push(LogEntry {
                position: *position,
                epoch,
                payload: LogRecord::Data { payload }.encode().unwrap(),
            });
            verify_published_archive(env, expected).await;
        }
    }

    async fn assert_recovered(&self, expected: &[LogEntry]) {
        let journal = self.node.env.log_device().unwrap();
        assert_eq!(
            journal.read(LogPosition(1), expected.len()).await.unwrap(),
            expected
        );
    }

    async fn crash(self, store: &SimObjectStore) {
        assert!(!self.node.uploader.is_finished());
        assert!(!self.node.receipts.is_finished());
        store.set_node_online(&self.node.node_id, false);
        self.node.env.sim_log().unwrap().crash_offline(true);
        self.node.uploader.abort();
        self.node.receipts.abort();
        assert!(self.node.uploader.await.unwrap_err().is_cancelled());
        assert!(self.node.receipts.await.unwrap_err().is_cancelled());
    }
}

fn mutation(seed: u64, sequence: u64) -> Bytes {
    DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: i64::try_from(seed + sequence).unwrap(),
        request_fingerprint: seed + sequence,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from(format!("k-{seed}-{sequence}")),
        }],
    }
    .encode()
    .unwrap()
}

async fn verify_published_archive(env: &SimEnv, expected: &[LogEntry]) {
    let store = env.primary_store();
    let (head, _) = load_head(store, PARTITION).await.unwrap();
    let boundary = head.owner_history[&head.epoch.0].last_position.unwrap();
    assert_eq!(boundary, expected.last().unwrap().position);
    let mut reader =
        ArchiveReader::open(store, PARTITION, CLASS, &head.owner, head.owner_node_epoch)
            .await
            .unwrap();
    let mut actual = Vec::new();
    for _ in 0..expected.len() {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("I2: a position below the published A5 watermark is unavailable");
        };
        actual.extend(
            segment
                .runs()
                .iter()
                .flat_map(SegmentRun::frames)
                .map(|frame| stle_to_log_entry(&frame).unwrap().1),
        );
        if actual.len() >= expected.len() {
            break;
        }
    }
    assert_eq!(
        actual, expected,
        "I2: the archive must reproduce every committed byte"
    );
}

async fn drive<F: Future>(clock: &SimWorldClock, future: F) -> F::Output {
    tokio::pin!(future);
    for _ in 0..160 {
        tokio::select! {
            biased;
            result = &mut future => return result,
            () = tokio::task::yield_now() => clock.advance(TICK),
        }
    }
    panic!("simulated archive operation did not finish within four virtual seconds");
}
