use std::sync::atomic::{AtomicUsize, Ordering};

use strata_host::journal::shared_segment::seal_active_segment;
use strata_node::coord::head_path;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::Notify;

use crate::ServerEnv;

use super::*;

impl Fixture {
    pub(super) async fn new(elapsed: Duration, fold_through_expiration: bool) -> Self {
        Self::with_epoch_restart(elapsed, fold_through_expiration, true).await
    }

    pub(super) async fn with_epoch_restart(
        elapsed: Duration,
        fold_through_expiration: bool,
        restart: bool,
    ) -> Self {
        Self::with_replicas(
            [OWNER.to_owned(), PEER.to_owned()].into(),
            elapsed,
            fold_through_expiration,
            restart,
        )
        .await
    }

    pub(super) async fn legacy_a5() -> Self {
        Self::legacy_a5_with_fold(false).await
    }

    pub(super) async fn legacy_a5_with_fold(fold_through_expiration: bool) -> Self {
        Self::with_replicas(
            [OWNER.to_owned()].into(),
            Duration::from_secs(301),
            fold_through_expiration,
            false,
        )
        .await
    }

    async fn with_replicas(
        replicas: std::collections::BTreeSet<String>,
        elapsed: Duration,
        fold_through_expiration: bool,
        restart: bool,
    ) -> Self {
        let mut env = TestEnv::new(MemoryLogDevice::new()).await;
        let head = PartitionHead::initial(PARTITION, OWNER, replicas, 1).unwrap();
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
        if restart {
            env.boot = NonZeroU64::MIN.saturating_add(1);
            let _ = activate(&env).await;
        }
        Self {
            env,
            context,
            cut,
            expiration,
            expired,
            live,
        }
    }

    pub(super) async fn reopen(&self, path: &Path) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        self.reopen_with_context(path, &self.context.encode()).await
    }

    pub(super) async fn reopen_with_context(
        &self,
        path: &Path,
        context: &[u8],
    ) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        let env = self.reopen_without_activation(path, context).await;
        let owner = activate(&env).await;
        (env, owner)
    }

    pub(super) async fn reopen_without_activation(
        &self,
        path: &Path,
        context: &[u8],
    ) -> TestEnv<PartitionJournal> {
        self.reclaim(path, context).await;
        self.open_trimmed_log(path).await
    }

    pub(super) async fn reclaim(&self, path: &Path, context: &[u8]) {
        self.write_journal(path).await;
        self.reclaim_existing(path, context);
    }

    pub(super) async fn reclaim_bound_journal(&self, path: &Path) {
        self.write_bound_journal(path).await;
        self.reclaim_existing(path, &self.context.encode());
    }

    fn reclaim_existing(&self, path: &Path, context: &[u8]) {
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
    }

    pub(super) async fn write_bound_journal(&self, path: &Path) {
        let config = JournalConfig {
            max_segment_bytes: SEGMENT_LIMIT,
            ..JournalConfig::default()
        };
        let entries = self.env.log.read(LogPosition(1), 10).await.unwrap();
        let meta = self.env.log.load_meta().await.unwrap().unwrap();
        let first = PartitionJournal::open_bound(path, config, 0, PARTITION).unwrap();
        first
            .save_meta(&ReplicaMeta {
                promised_epoch: meta.promised_epoch,
                ..ReplicaMeta::default()
            })
            .await
            .unwrap();
        first.append(None, &entries[..2]).await.unwrap();
        drop(first);
        seal_active_segment(path, NonZeroU64::MIN, SEGMENT_LIMIT).unwrap();
        let second = PartitionJournal::open_bound(path, config, 0, PARTITION).unwrap();
        second.append(None, &entries[2..]).await.unwrap();
        second.save_meta(&meta).await.unwrap();
    }

    pub(super) async fn write_journal(&self, path: &Path) {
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

    pub(super) async fn open_trimmed(
        &self,
        path: &Path,
    ) -> (TestEnv<PartitionJournal>, PartitionOwner) {
        let env = self.open_trimmed_log(path).await;
        let owner = activate(&env).await;
        (env, owner)
    }

    pub(super) async fn open_trimmed_log(&self, path: &Path) -> TestEnv<PartitionJournal> {
        let config = JournalConfig {
            max_segment_bytes: SEGMENT_LIMIT,
            ..JournalConfig::default()
        };
        let journals = PartitionJournals::open(path, config).unwrap();
        let log = journals.partition(0).await.unwrap();
        self.env.replace_log(log)
    }
}

impl<S: ObjectStore + 'static> TestEnv<PartitionJournal, MemoryLogDevice, S> {
    pub(super) fn pause_head_readback(
        self,
        read_number: usize,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        self.pause_readback(head_path(PARTITION).unwrap(), read_number)
    }

    pub(super) fn pause_readback(
        self,
        path: ObjectPath,
        read_number: usize,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        self.control_readback(path, read_number, None)
    }

    pub(super) fn busy_readback(
        self,
        path: ObjectPath,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        self.fail_readback(path, StoreError::Unavailable("object readback busy".into()))
    }

    pub(super) fn always_busy_readback(
        self,
        path: ObjectPath,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        let mut store = PausedReadbackStore::new(self.shared_primary_store(), path, 1);
        store.trigger.read_number = None;
        store.trigger.error = Some(StoreError::Unavailable("object readback busy".into()));
        self.with_store(store)
    }

    pub(super) fn fail_readback(
        self,
        path: ObjectPath,
        error: StoreError,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        self.control_readback(path, 1, Some(error))
    }

    pub(super) fn busy_listing(
        self,
        prefix: ObjectPath,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        let mut store = PausedReadbackStore::new(self.shared_primary_store(), prefix, 1);
        store.trigger.listing = true;
        store.trigger.error = Some(StoreError::Unavailable("catalog listing busy".into()));
        self.with_store(store)
    }

    fn control_readback(
        self,
        path: ObjectPath,
        read_number: usize,
        error: Option<StoreError>,
    ) -> TestEnv<PartitionJournal, MemoryLogDevice, PausedReadbackStore<S>> {
        let mut store = PausedReadbackStore::new(self.shared_primary_store(), path, read_number);
        store.trigger.error = error;
        self.with_store(store)
    }

    pub(super) fn with_store<T>(self, store: T) -> TestEnv<PartitionJournal, MemoryLogDevice, T> {
        TestEnv {
            store: Arc::new(store),
            clock: self.clock,
            rng: self.rng,
            log: self.log,
            node: self.node,
            boot: self.boot,
            peer: self.peer,
        }
    }
}

pub(super) struct PausedReadbackStore<S = MemoryObjectStore> {
    inner: Arc<S>,
    trigger: Box<ReadbackTrigger>,
    pub(super) captured: Notify,
    pub(super) resume: Notify,
}

struct ReadbackTrigger {
    path: ObjectPath,
    listing: bool,
    reads: AtomicUsize,
    read_number: Option<usize>,
    error: Option<StoreError>,
}

impl ReadbackTrigger {
    fn matches(&self, path: &ObjectPath) -> bool {
        *path == self.path
            && self
                .read_number
                .is_none_or(|number| self.reads.fetch_add(1, Ordering::Relaxed) + 1 == number)
    }
}

impl<S> PausedReadbackStore<S> {
    pub(super) fn new(inner: Arc<S>, path: ObjectPath, read_number: usize) -> Self {
        Self {
            inner,
            trigger: Box::new(ReadbackTrigger {
                path,
                listing: false,
                reads: AtomicUsize::new(0),
                read_number: Some(read_number),
                error: None,
            }),
            captured: Notify::new(),
            resume: Notify::new(),
        }
    }

    pub(super) fn with_error(mut self, error: StoreError) -> Self {
        self.trigger.error = Some(error);
        self
    }

    async fn intercept(&self, path: &ObjectPath, listing: bool) -> Result<(), StoreError> {
        if self.trigger.listing == listing && self.trigger.matches(path) {
            self.captured.notify_one();
            if let Some(error) = &self.trigger.error {
                return Err(error.clone());
            }
            self.resume.notified().await;
        }
        Ok(())
    }
}

impl<S: ObjectStore> ObjectStore for PausedReadbackStore<S> {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let object = self.inner.get_for_readback(path, range).await?;
        self.intercept(path, false).await?;
        Ok(object)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if let Some(prefix) = prefix {
            self.intercept(prefix, true).await?;
        }
        self.inner.list(prefix, start_after).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, body, mode).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

pub(super) struct ServerEnvWithStore<S> {
    pub(super) env: Arc<ServerEnv>,
    pub(super) store: Arc<S>,
}

impl<S: ObjectStore + 'static> Env for ServerEnvWithStore<S> {
    type PrimaryStore = S;
    type Log = <ServerEnv as Env>::Log;
    type PeerTransport = <ServerEnv as Env>::PeerTransport;
    type EnvClock = <ServerEnv as Env>::EnvClock;
    type Rng = <ServerEnv as Env>::Rng;

    fn primary_store(&self) -> &S {
        &self.store
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.env.log_device()
    }

    fn log_device_for_partition(&self, partition: &str) -> Option<&Self::Log> {
        self.env.log_device_for_partition(partition)
    }

    fn clock(&self) -> &Self::EnvClock {
        self.env.clock()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        self.env.local_node_epoch(node)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}

impl<S: ObjectStore + 'static> SharedPrimaryStore for ServerEnvWithStore<S> {
    fn shared_primary_store(&self) -> Arc<S> {
        Arc::clone(&self.store)
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        self.env.shared_clock()
    }
}

pub(super) struct ScopedJournalEnv<S = MemoryObjectStore> {
    pub(super) env: TestEnv<PartitionJournal, MemoryLogDevice, S>,
    pub(super) partition: &'static str,
}

impl<S: ObjectStore + 'static> Env for ScopedJournalEnv<S> {
    type PrimaryStore = S;
    type Log = PartitionJournal;
    type PeerTransport = TestPeer<MemoryLogDevice>;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &S {
        self.env.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.env.log_device()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (partition_id == self.partition).then_some(&self.env.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.env.clock()
    }

    fn local_node_epoch(&self, node: &str) -> Option<NonZeroU64> {
        self.env.local_node_epoch(node)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}

impl<S: ObjectStore + 'static> SharedPrimaryStore for ScopedJournalEnv<S> {
    fn shared_primary_store(&self) -> Arc<S> {
        self.env.shared_primary_store()
    }

    fn shared_clock(&self) -> Arc<ManualClock> {
        self.env.shared_clock()
    }
}
