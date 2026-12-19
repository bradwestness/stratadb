mod archive_resume;
mod fold_checkpoint;
mod replica_base;

use std::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use rand::{SeedableRng, rngs::SmallRng};
use strata_host::journal::shared_segment::{JournalEntry, SegmentRecord, write_sealed_segment};
use strata_host::journal::{JournalConfig, NodeJournal, PartitionJournal, PartitionJournals};
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{PartitionHead, create_head, load_head};
use strata_node::doc::{
    DocError, DocStoreConfig, DocumentReplayContext, PartitionDocumentStore, PutRequest,
    ReclaimedReplayError,
};
use strata_node::repl::{LogRecord, PartitionOwner, ReplError, ReplicaState};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore};
use strata_substrate::{
    DurabilityClass, Env, Epoch, LogDevice, LogEntry, LogError, LogPoint, LogPosition, ObjectStore,
    ReplicaMeta, SharedPrimaryStore, Transport, TransportError,
};

const PARTITION: &str = "p0";
const OWNER: &str = "node-a";
const PEER: &str = "node-b";
const SEGMENT_LIMIT: u64 = 16 * 1024;

#[tokio::test]
async fn restores_folded_documents_and_retains_only_live_retry_responses() {
    for fold_through_expiration in [false, true] {
        let fixture = Fixture::new(Duration::from_secs(301), fold_through_expiration).await;
        let dir = tempfile::tempdir().unwrap();
        let (env, owner) = fixture.reopen(dir.path()).await;
        let mut documents = PartitionDocumentStore::open_recovered_with_overlay(
            owner,
            &env,
            DocStoreConfig::default(),
        )
        .await
        .unwrap();
        assert_eq!(documents.applied_position(), LogPosition(4));
        assert_eq!(documents.last_mutation_position(), LogPosition(3));
        assert_eq!(documents.idempotency_count(), 1);
        let old = documents
            .get(&env, &fixture.expired.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old.json, fixture.expired.json);
        assert!(
            documents
                .put(&env, fixture.live.clone())
                .await
                .unwrap()
                .deduplicated
        );
        assert!(
            !documents
                .put(&env, fixture.expired.clone())
                .await
                .unwrap()
                .deduplicated
        );
    }
}

#[tokio::test]
async fn expiration_entry_at_the_retry_window_boundary_cannot_authorize_a_cut() {
    for fold_through_expiration in [false, true] {
        let fixture = Fixture::new(Duration::from_mins(5), fold_through_expiration).await;
        let dir = tempfile::tempdir().unwrap();
        let (env, owner) = fixture.reopen(dir.path()).await;
        assert!(matches!(
            PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default()).await,
            Err(DocError::ReclaimedReplay(ReclaimedReplayError::ExpiryProof(point))) if point == fixture.expiration
        ));
    }
}

#[tokio::test]
async fn later_fold_cannot_hide_an_understated_cut_hlc() {
    let fixture = Fixture::new(Duration::from_mins(5), true).await;
    let mut context = fixture.context.encode().to_vec();
    let dir = tempfile::tempdir().unwrap();
    let cut_hlc = i64::from_le_bytes(context[40..48].try_into().unwrap());
    context[40..48].copy_from_slice(&(cut_hlc - 1).to_le_bytes());
    let (env, owner) = fixture.reopen_with_context(dir.path(), &context).await;
    assert!(matches!(
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default()).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::BaseCoverage(point))) if point == fixture.cut
    ));
}

#[tokio::test]
async fn later_fold_cannot_hide_an_understated_cut_mutation_watermark() {
    let fixture = Fixture::new(Duration::from_secs(301), true).await;
    let dir = tempfile::tempdir().unwrap();
    let mut context = fixture.context.encode().to_vec();
    context[32..40].copy_from_slice(&(fixture.cut.position.0 - 1).to_le_bytes());
    let (env, owner) = fixture.reopen_with_context(dir.path(), &context).await;
    assert!(matches!(
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default()).await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::BaseCoverage(point))) if point == fixture.cut
    ));
}

#[tokio::test]
async fn proof_survives_an_interrupted_append_in_the_same_epoch() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    interrupt_replica_append(&env.log, &owner, owner.head().epoch).await;
    let documents =
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    assert_eq!(documents.applied_position(), LogPosition(4));
    assert_eq!(documents.idempotency_count(), 1);
}

#[tokio::test]
async fn successor_fence_wins_over_expiry_proof_after_interrupted_append() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let (env, owner) = fixture.reopen(dir.path()).await;
    let successor = Epoch(owner.head().epoch.0 + 1);
    interrupt_replica_append(&env.log, &owner, successor).await;
    assert!(matches!(
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default()).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor
    ));
}

async fn interrupt_replica_append(log: &PartitionJournal, owner: &PartitionOwner, epoch: Epoch) {
    with_pending_replica_append(log, owner.local_replica(), epoch, std::future::ready(())).await;
}

async fn with_pending_replica_append<T>(
    log: &PartitionJournal,
    replica: &ReplicaState,
    epoch: Epoch,
    while_pending: impl Future<Output = T>,
) -> T {
    let prev = replica.last_point().await;
    let entry = LogEntry {
        position: LogPosition(prev.position.0 + 1),
        epoch,
        payload: if epoch == prev.epoch {
            log.read(LogPosition(3), 1).await.unwrap().remove(0).payload
        } else {
            LogRecord::Barrier { epoch }.encode().unwrap()
        },
    };
    let entries = [entry];
    let (confirmed, written) = tokio::sync::oneshot::channel();
    let delayed = InterruptedAppend {
        log,
        confirmed: Mutex::new(Some(confirmed)),
    };
    let mut append =
        std::pin::pin!(replica.append_as_owner(&delayed, PARTITION, epoch, prev, &entries));
    tokio::select! {
        biased;
        result = &mut append => {
            panic!("append completed before cancellation: {result:?}");
        }
        result = written => result.unwrap(),
    }
    while_pending.await
}

struct InterruptedAppend<'a> {
    log: &'a PartitionJournal,
    confirmed: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl LogDevice for InterruptedAppend<'_> {
    fn durability(&self) -> DurabilityClass {
        self.log.durability()
    }

    async fn append(
        &self,
        after: Option<LogPosition>,
        entries: &[LogEntry],
    ) -> Result<(), LogError> {
        self.log.append(after, entries).await?;
        self.confirmed
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(())
            .unwrap();
        std::future::pending().await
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

struct Fixture {
    env: TestEnv<MemoryLogDevice>,
    context: DocumentReplayContext,
    cut: LogPoint,
    expiration: LogPoint,
    expired: PutRequest,
    live: PutRequest,
}

impl Fixture {
    async fn new(elapsed: Duration, fold_through_expiration: bool) -> Self {
        let mut env = TestEnv::new(MemoryLogDevice::new()).await;
        let head = PartitionHead::initial(
            PARTITION,
            OWNER,
            [OWNER.to_owned(), PEER.to_owned()].into(),
            1,
        )
        .unwrap();
        create_head(env.primary_store(), &head).await.unwrap();
        let owner = activate(&env).await;
        let mut documents = PartitionDocumentStore::open_recovered_with_overlay(
            owner,
            &env,
            DocStoreConfig::default(),
        )
        .await
        .unwrap();
        let expired = put_request("old");
        let live = put_request("recent");
        let cut = put_point(documents.put(&env, expired.clone()).await.unwrap().version);
        let fold = documents.capture_fold().unwrap();
        let scope = fold.scope().unwrap();
        let snapshot = fold.publish(&env).await.unwrap().unwrap();
        env.clock.advance(elapsed);
        let expiration = put_point(documents.put(&env, live.clone()).await.unwrap().version);
        let context = DocumentReplayContext::new(scope, cut, expiration, &snapshot).unwrap();
        if fold_through_expiration {
            documents
                .capture_fold()
                .unwrap()
                .publish(&env)
                .await
                .unwrap()
                .unwrap();
        }
        drop(documents);
        // Start a new epoch while the original barrier still exists. Its barrier
        // remains in the suffix when the reclaimed journal is reopened.
        env.boot = NonZeroU64::MIN.saturating_add(1);
        let _ = activate(&env).await;
        Self {
            env,
            context,
            cut,
            expiration,
            expired,
            live,
        }
    }

    async fn reopen(&self, path: &Path) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        self.reopen_with_context(path, &self.context.encode()).await
    }

    async fn reopen_with_context(
        &self,
        path: &Path,
        context: &[u8],
    ) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        self.write_journal(path).await;
        let mut journal = NodeJournal::open(path, SEGMENT_LIMIT).unwrap();
        let frontier = [(0, self.expiration)].into();
        let mut plan = journal
            .plan_oldest_trim_with_context(&frontier)
            .unwrap()
            .unwrap();
        plan.set_replay_context(0, self.cut, context).unwrap();
        assert_eq!(
            journal
                .reclaim_oldest_with_context(&frontier, &plan)
                .unwrap(),
            Some(NonZeroU64::MIN)
        );
        drop(journal);
        self.open_trimmed(path).await
    }

    async fn write_journal(&self, path: &Path) {
        let records = records(self.env.log.read(LogPosition(1), 10).await.unwrap());
        write_sealed_segment(
            path,
            NonZeroU64::MIN,
            records[..2].iter().cloned(),
            SEGMENT_LIMIT,
        )
        .unwrap();
        write_sealed_segment(
            path,
            NonZeroU64::MIN.saturating_add(1),
            records[2..].iter().cloned(),
            SEGMENT_LIMIT,
        )
        .unwrap();
        let mut journal = NodeJournal::open(path, SEGMENT_LIMIT).unwrap();
        journal
            .save_replica_meta(0, &self.env.log.load_meta().await.unwrap().unwrap())
            .unwrap();
    }

    async fn open_trimmed(&self, path: &Path) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        let config = JournalConfig {
            max_segment_bytes: SEGMENT_LIMIT,
            ..JournalConfig::default()
        };
        let journals = PartitionJournals::open(path, config).unwrap();
        let log = journals.partition(0).await.unwrap();
        let env = self.env.replace_log(log);
        let owner = activate(&env).await;
        (env, owner)
    }
}

async fn activate<L: LogDevice + 'static, P: LogDevice + 'static>(
    env: &TestEnv<L, P>,
) -> PartitionOwner {
    let (head, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    let replica = ReplicaState::open(PARTITION, &env.log).await.unwrap();
    let mut owner = PartitionOwner::new(env.node, head, token, Arc::new(replica)).unwrap();
    owner.recover_and_activate(env).await.unwrap();
    owner
}

fn records(entries: Vec<strata_substrate::LogEntry>) -> Vec<SegmentRecord> {
    let mut previous = Epoch(0);
    entries
        .into_iter()
        .map(|entry| {
            let prev_epoch = previous;
            previous = entry.epoch;
            SegmentRecord::Entry(JournalEntry {
                partition_id: 0,
                prev_epoch,
                entry,
            })
        })
        .collect()
}

const fn put_point(version: strata_node::doc::DocumentVersion) -> LogPoint {
    LogPoint {
        position: version.position,
        epoch: version.epoch,
    }
}

fn put_request(name: &str) -> PutRequest {
    PutRequest {
        key: encode_tuple(&[KeyElement::str(name)]).unwrap(),
        json: Bytes::from_static(br#"{"value":1}"#),
        if_version: None,
        if_not_exists: false,
        idempotency_key: Some(name.into()),
    }
}

struct TestEnv<L, P = MemoryLogDevice, S = MemoryObjectStore> {
    store: Arc<S>,
    clock: Arc<ManualClock>,
    rng: Mutex<SmallRng>,
    log: L,
    node: &'static str,
    boot: NonZeroU64,
    peer: Arc<TestPeer<P>>,
}

impl<L> TestEnv<L> {
    async fn new(log: L) -> Self {
        let peer_log = MemoryLogDevice::new();
        let peer = ReplicaState::open(PARTITION, &peer_log).await.unwrap();
        Self {
            store: Arc::default(),
            clock: Arc::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(41)),
            log,
            node: OWNER,
            boot: NonZeroU64::MIN,
            peer: Arc::new(TestPeer {
                node: PEER,
                replica: peer,
                log: peer_log,
            }),
        }
    }

    fn replace_log<R>(&self, log: R) -> TestEnv<R> {
        TestEnv {
            store: Arc::clone(&self.store),
            clock: Arc::clone(&self.clock),
            rng: Mutex::new(SmallRng::seed_from_u64(42)),
            log,
            node: self.node,
            boot: self.boot,
            peer: Arc::clone(&self.peer),
        }
    }
}

impl<L: LogDevice + 'static, P: LogDevice + 'static, S: ObjectStore + 'static> Env
    for TestEnv<L, P, S>
{
    type PrimaryStore = S;
    type Log = L;
    type EnvClock = ManualClock;
    type PeerTransport = TestPeer<P>;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&L> {
        Some(&self.log)
    }
    fn clock(&self) -> &ManualClock {
        &self.clock
    }
    fn transport(&self) -> &TestPeer<P> {
        &self.peer
    }
    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        (node == self.node).then_some(self.boot)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut SmallRng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
}

struct TestPeer<L> {
    node: &'static str,
    replica: ReplicaState,
    log: L,
}

impl<L: LogDevice> Transport for TestPeer<L> {
    async fn call(
        &self,
        peer: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        assert_eq!(peer, self.node);
        self.replica.dispatch_rpc(&self.log, method, &payload).await
    }
}

impl<L: LogDevice + 'static, P: LogDevice + 'static, S: ObjectStore + 'static> SharedPrimaryStore
    for TestEnv<L, P, S>
{
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::clone(&self.store)
    }
    fn shared_clock(&self) -> Arc<ManualClock> {
        Arc::clone(&self.clock)
    }
}
