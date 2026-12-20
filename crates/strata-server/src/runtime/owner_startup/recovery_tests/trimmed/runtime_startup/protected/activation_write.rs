use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use strata_node::archive::TakeoverSnapshot;
use strata_node::coord::{A5ArchiveMode, LivenessTracker, StormGuard};
use strata_node::repl::{
    FailoverOutcome, ProtectedArchiveTakeover, ProtectedTakeoverError,
    takeover_and_activate_protected, takeover_and_activate_protected_staged,
};
use strata_substrate::{ByteRange, Object, ObjectMeta, Redundancy, Stored};

use crate::ConfiguredObjectStore;
use crate::runtime::try_install_activated_store;

use super::super::super::fixture::ServerEnvWithStore;
use super::*;

#[tokio::test]
async fn reclaimed_legacy_takeover_installs_after_losing_its_activation_receipt() {
    let fixture = Fixture::legacy_a5_with_fold(true).await;
    let dir = tempfile::tempdir().unwrap();
    let (store, before) = prepare_protected_takeover(&fixture, dir.path()).await;
    let candidate = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let ctx = candidate.context();
    let replica = ctx.replica.as_ref().unwrap();
    assert_eq!(replica.replay_base().await, fixture.cut);
    assert!(ctx.owner_store().await.is_none());
    let env = activation_env(
        Arc::clone(&ctx.env),
        ActivationFault::LostReceipt(Epoch(before.epoch.0 + 1)),
    );
    let outcome = attempt_takeover(replica, &env, &before).await.unwrap();
    let FailoverOutcome::BecameOwner {
        owner, barrier_pos, ..
    } = outcome
    else {
        panic!("expected the passive boot to take over");
    };
    let published = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(env.store.failed_reads.load(Ordering::Relaxed), 2);
    assert_eq!(owner.head(), &published.0);
    assert_eq!(owner.head_token(), &published.1);
    assert_eq!(published.0.epoch, Epoch(before.epoch.0 + 1));
    assert_eq!(
        published.0.owner_node_epoch,
        env.local_node_epoch(PEER).unwrap().get()
    );
    assert_eq!(published.0.a5_archive_mode(), A5ArchiveMode::Legacy);
    assert_eq!(owner.commit_index(), barrier_pos);

    try_install_activated_store(ctx, owner, None, None)
        .await
        .map_err(|(err, _)| err)
        .unwrap();
    let documents = ctx.owner_store().await.unwrap();
    read_recovered_documents(&candidate, &fixture).await;
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), published);
    let written = documents
        .lock()
        .await
        .put(ctx.env.as_ref(), put_request("after-takeover"))
        .await
        .unwrap();
    let point = put_point(written.version);
    assert_eq!(point.epoch, published.0.epoch);
    assert!(point.position > barrier_pos);
    let (current, _) = load_head(&store, PARTITION).await.unwrap();
    assert_eq!(
        current.owner_history[&point.epoch.0].last_position,
        Some(point.position)
    );
    candidate.shutdown().await.unwrap();
}

pub(super) enum ActivationFault {
    None,
    LostReceipt(Epoch),
    Reject,
    RejectClaim,
    AfterClaim,
}

pub(super) fn activation_env(
    env: Arc<crate::env::ServerEnv>,
    fault: ActivationFault,
) -> ServerEnvWithStore<ActivationWriteStore> {
    ServerEnvWithStore {
        store: Arc::new(ActivationWriteStore {
            inner: env.shared_primary_store(),
            head: head_path(PARTITION).unwrap(),
            fault,
            unavailable_reads: AtomicUsize::new(0),
            failed_reads: AtomicUsize::new(0),
        }),
        env,
    }
}

pub(super) async fn attempt_takeover(
    replica: &Arc<ReplicaState>,
    env: &ServerEnvWithStore<ActivationWriteStore>,
    before: &PartitionHead,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let request = ProtectedArchiveTakeover {
        snapshot: &snapshot,
        local_replica: Arc::clone(replica),
        historical_classes: BTreeMap::new(),
        base_stagger: Duration::ZERO,
    };
    tokio::time::timeout(
        Duration::from_secs(10),
        Box::pin(takeover_and_activate_protected(
            env,
            PEER,
            &mut LivenessTracker::default(),
            &mut StormGuard::default(),
            request,
            |_, class| {
                assert_eq!(class, before.retention_class);
                FenceRetention::Protected(env.primary_store())
            },
        )),
    )
    .await
    .unwrap()
}

pub(super) async fn interrupt_staged_claim(
    replica: &Arc<ReplicaState>,
    env: Arc<ServerEnvWithStore<ActivationWriteStore>>,
    node_id: &str,
    before: &PartitionHead,
    base: LogPoint,
) {
    let err = attempt_staged_claim(replica, env, node_id, before, base)
        .await
        .err()
        .expect("the staged claim should be interrupted after publication");
    assert!(
        format!("{err:#}").contains("claim receipt interrupted"),
        "{err:#}"
    );
}

pub(super) async fn attempt_staged_claim(
    replica: &Arc<ReplicaState>,
    env: Arc<ServerEnvWithStore<ActivationWriteStore>>,
    node_id: &str,
    before: &PartitionHead,
    base: LogPoint,
) -> Result<FailoverOutcome, ProtectedTakeoverError> {
    let snapshot = TakeoverSnapshot::load(env.primary_store(), PARTITION)
        .await
        .unwrap();
    let (handle, uploader) = SegmentUploader::new_for_partition(
        Arc::clone(&env),
        UploaderConfig {
            generation: before.generation,
            retention_class: before.retention_class,
            node_id: node_id.into(),
            node_epoch: env.local_node_epoch(node_id).unwrap().get(),
            flush_tick: Duration::from_millis(100),
            max_in_flight: 1,
        },
        ArchivePartition::P0,
    )
    .unwrap();
    let (queue, mut receipts) = strata_node::doc::JournalUploadQueue::new(
        handle,
        ArchivePartition::P0,
        base,
        std::num::NonZeroUsize::MIN,
    )
    .unwrap();
    let request = ProtectedArchiveTakeover {
        snapshot: &snapshot,
        local_replica: Arc::clone(replica),
        historical_classes: BTreeMap::new(),
        base_stagger: Duration::ZERO,
    };
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let uploader = tokio::spawn(uploader.run_until(async {
        let _ = stopped.await;
    }));
    let (stop_collector, collector_stopped) = tokio::sync::oneshot::channel();
    let collector = tokio::spawn(async move {
        tokio::select! {
            biased;
            _ = collector_stopped => {}
            () = async { while receipts.next().await.unwrap().is_some() {} } => {}
        }
    });
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        Box::pin(takeover_and_activate_protected_staged(
            env.as_ref(),
            node_id,
            &mut LivenessTracker::default(),
            &mut StormGuard::default(),
            request,
            |_, _| FenceRetention::Protected(env.primary_store()),
            Arc::new(tokio::sync::Mutex::new(queue)),
        )),
    )
    .await;
    let _ = stop.send(());
    uploader.await.unwrap().unwrap();
    let _ = stop_collector.send(());
    collector.await.unwrap();
    outcome.unwrap()
}

pub(super) struct ActivationWriteStore {
    inner: Arc<ConfiguredObjectStore>,
    head: ObjectPath,
    fault: ActivationFault,
    unavailable_reads: AtomicUsize,
    failed_reads: AtomicUsize,
}

impl ActivationWriteStore {
    pub(super) fn failed_reads(&self) -> usize {
        self.failed_reads.load(Ordering::Relaxed)
    }
}

impl ObjectStore for ActivationWriteStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path == &self.head
            && self
                .unavailable_reads
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                    count.checked_sub(1)
                })
                .is_ok()
        {
            self.failed_reads.fetch_add(1, Ordering::Relaxed);
            return Err(StoreError::Unavailable(
                "activation readback unavailable".into(),
            ));
        }
        self.inner.get(path, range).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let mut lose_receipt = false;
        let mut interrupt_claim = false;
        if path == &self.head && matches!(mode, PutMode::Update(_)) {
            let head = PartitionHead::from_json_bytes(&body).unwrap();
            match (&self.fault, head.activated) {
                (ActivationFault::Reject, true) => {
                    return Err(StoreError::Unavailable(
                        "activation write interrupted".into(),
                    ));
                }
                (ActivationFault::RejectClaim, false) => {
                    return Err(StoreError::Unavailable("claim write interrupted".into()));
                }
                (ActivationFault::LostReceipt(epoch), true) if head.epoch == *epoch => {
                    lose_receipt = true;
                }
                (ActivationFault::AfterClaim, false) => interrupt_claim = true,
                _ => {}
            }
        }
        let stored = self.inner.put(path, body, mode).await?;
        if interrupt_claim {
            return Err(StoreError::Unavailable("claim receipt interrupted".into()));
        }
        if lose_receipt {
            self.unavailable_reads.store(2, Ordering::Relaxed);
            return Err(StoreError::Indeterminate("activation receipt lost".into()));
        }
        Ok(stored)
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
