use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use rand::rngs::SmallRng;
use strata_node::coord::head_path;
use strata_node::repl::{METHOD_APPEND, METHOD_PROBE, PartitionOwner, ReconfigPolicy};
use strata_substrate::memory::ManualClock;
use strata_substrate::{
    ByteRange, Env, Object, ObjectMeta, ObjectPath, Redundancy, StoreError, Stored, Transport,
    TransportError,
};

use super::*;

#[tokio::test]
async fn ordinary_restart_supersedes_its_unactivated_claim_without_losing_a5_data() {
    let mut env = stamped_env();
    env.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let entries = log_entries(&prefix);
    put_upload(&env.store, Epoch(1), entries.clone()).await;
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner =
        PartitionOwner::new(SECOND, claimed.clone(), token.clone(), Arc::clone(&replica)).unwrap();

    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        LogPosition(3)
    );
    assert_eq!(owner.head().epoch, Epoch(3));
    assert_eq!(owner.head().owner_node_epoch, SECOND_STAMP + 1);
    assert_eq!(owner.head().owner_history[&2].first_position, None);
    assert_eq!(replica.commit_index().await, LogPosition(3));
    assert_eq!(env.log.read(LogPosition(1), 2).await.unwrap(), entries);
    assert_eq!(
        env.log.load_meta().await.unwrap().unwrap().promised_epoch,
        Epoch(3)
    );

    env.boot = NonZeroU64::new(SECOND_STAMP);
    let reopened = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut stale = PartitionOwner::new(SECOND, claimed, token, Arc::clone(&reopened)).unwrap();
    assert!(matches!(
        stale.recover_and_activate(&env).await,
        Err(ReplError::Fenced {
            promised_epoch: Epoch(3)
        })
    ));
    let mut stale = PartitionOwner::new(
        SECOND,
        owner.head().clone(),
        owner.head_token().clone(),
        reopened,
    )
    .unwrap();
    assert!(matches!(
        stale.recover_and_activate(&env).await,
        Err(ReplError::Coord(CoordError::InvalidTransition(reason)))
            if reason.contains("newer boot incarnation")
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap().0,
        *owner.head()
    );
}

#[tokio::test]
async fn ordinary_restart_replaces_the_abandoned_barrier_on_an_intact_journal() {
    let (mut env, claimed, token, entries) = interrupted_activation(false, false).await;
    env.base.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let mut owner = open_owner(&env, claimed, token).await;
    assert_recovered_prefix(&env, &mut owner, entries).await;
}

#[tokio::test]
async fn ordinary_restart_republishes_an_intact_prefix_after_archive_expiry() {
    let (mut env, claimed, token, entries) = interrupted_activation(false, true).await;
    let original =
        degraded_segment_path(PARTITION, Epoch(1), LogPosition(1), LogPosition(1)).unwrap();
    env.store.delete(&original).await.unwrap();
    env.base.boot = NonZeroU64::new(SECOND_STAMP + 1);
    let mut owner = open_owner(&env, claimed, token).await;
    assert_recovered_prefix(&env, &mut owner, entries.clone()).await;

    let republished =
        degraded_segment_path(PARTITION, Epoch(3), LogPosition(1), LogPosition(3)).unwrap();
    let upload: DegradedSegment =
        decode_rpc(&env.store.get(&republished, None).await.unwrap().bytes).unwrap();
    assert_eq!(upload.entries, entries);
}

#[tokio::test]
async fn ordinary_restart_republishes_abandoned_copies_before_quorum_regrowth() {
    let (mut env, claimed, token, entries) = interrupted_activation(true, false).await;
    env.base.boot = NonZeroU64::new(SECOND_STAMP + 1);
    env.base.log = MemoryLogDevice::default();
    let mut owner = open_owner(&env, claimed, token).await;
    assert_recovered_prefix(&env, &mut owner, entries.clone()).await;

    assert!(owner.add_learner(&env, NODE).await.unwrap());
    assert_eq!(
        owner.promote_learner(&env, NODE).await.unwrap(),
        LogPosition(4)
    );
    assert!(!owner.head().degraded);
    env.base.boot = NonZeroU64::new(SECOND_STAMP + 2);
    let mut owner = open_owner(&env, owner.head().clone(), owner.head_token().clone()).await;
    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        LogPosition(5)
    );
    assert!(owner.head().activated);
    assert_eq!(owner.head().epoch, Epoch(5));
    assert!(!owner.head().degraded);
    assert_eq!(env.base.log.read(LogPosition(1), 3).await.unwrap(), entries);
}

#[tokio::test]
async fn ordinary_recovery_rejects_unrecorded_barriers_inside_the_a5_floor() {
    for invalid in [barrier_frame(2, 2, 1), barrier_frame(2, 1, 1)] {
        let mut env = RestartEnv::new(&[]).await;
        let head = acknowledged_head();
        let token = create_head(&env.store, &head).await.unwrap();
        let (second, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
        let (third, token) = claim(&env.store, &second, &token, SECOND, SECOND_STAMP + 1).await;
        let (fourth, token) = claim(&env.store, &third, &token, SECOND, SECOND_STAMP + 2).await;
        assert!(fourth.owner_history[&2].is_abandoned());
        assert!(fourth.owner_history[&3].is_abandoned());
        assert_eq!(fourth.archive_fence.as_ref().unwrap().next_seq, 3);
        put_upload(
            &env.store.inner,
            Epoch(3),
            log_entries(&[barrier_frame(1, 1, 0), invalid]),
        )
        .await;

        env.base.boot = NonZeroU64::new(SECOND_STAMP + 2);
        let mut owner = open_owner(&env, fourth.clone(), token.clone()).await;
        assert!(matches!(
            owner.recover_and_activate(&env).await,
            Err(ReplError::Coord(CoordError::A5BarrierShortfall {
                barrier,
                required: LogPosition(3),
                ..
            })) if barrier < LogPosition(3)
        ));
        assert_eq!(
            load_head(&env.store, PARTITION).await.unwrap(),
            (fourth, token)
        );
        assert_eq!(env.base.log.read(LogPosition(2), 1).await.unwrap(), []);
    }
}

async fn interrupted_activation(
    older_tail: bool,
    archived_prefix: bool,
) -> (RestartEnv, PartitionHead, VersionToken, Vec<LogEntry>) {
    let mut env = RestartEnv::new(&[]).await;
    env.base.boot = NonZeroU64::new(SECOND_STAMP);
    let head = acknowledged_head();
    let token = create_head(&env.store, &head).await.unwrap();
    let (claimed, token) = claim(&env.store, &head, &token, SECOND, SECOND_STAMP).await;
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    if archived_prefix {
        put_upload(&env.store.inner, Epoch(1), log_entries(&prefix[..1])).await;
    }
    let mut local = log_entries(&prefix);
    if older_tail {
        local.extend(log_entries(&[write_frame(3, 1, 1)]));
    }
    env.base.log.append(None, &local).await.unwrap();
    let mut owner = open_owner(&env, claimed.clone(), token.clone()).await;
    *env.store.next_update.lock().unwrap() = Some(Err(StoreError::Unavailable(
        "interrupted activation".into(),
    )));
    assert!(matches!(
        owner.recover_and_activate(&env).await,
        Err(ReplError::Coord(CoordError::Store(
            StoreError::Unavailable(_)
        )))
    ));
    assert_eq!(
        load_head(&env.store, PARTITION).await.unwrap(),
        (claimed.clone(), token.clone())
    );
    let staged = if older_tail {
        LogPosition(4)
    } else {
        LogPosition(3)
    };
    let start = LogPosition(1 + u64::from(archived_prefix));
    let uploaded = degraded_segment_path(PARTITION, Epoch(2), start, staged).unwrap();
    assert!(env.store.head(&uploaded).await.is_ok());
    let entries = log_entries(&[prefix[0].clone(), prefix[1].clone(), barrier_frame(3, 3, 1)]);
    (env, claimed, token, entries)
}

async fn assert_recovered_prefix(
    env: &RestartEnv,
    owner: &mut PartitionOwner,
    entries: Vec<LogEntry>,
) {
    assert_eq!(
        owner.recover_and_activate(env).await.unwrap(),
        LogPosition(3)
    );
    assert!(owner.head().owner_history[&2].is_abandoned());
    assert_eq!(env.base.log.read(LogPosition(1), 4).await.unwrap(), entries);
}

#[tokio::test]
async fn restart_rechecks_activation_barrier_after_losing_its_head_cas() {
    for intact in [true, false] {
        let env = RestartEnv::new(&[]).await;
        let store = &env.store.inner;
        let head = acknowledged_head();
        let token = create_head(store, &head).await.unwrap();
        let (claimed, token) = claim(store, &head, &token, SECOND, SECOND_STAMP).await;
        let activated = activate_a5(&claimed, claimed.write_nonce + 1, LogPosition(3));
        let entries = log_entries(&[
            barrier_frame(1, 1, 0),
            write_frame(2, 1, 1),
            barrier_frame(3, 2, 1),
        ]);
        put_upload(store, claimed.epoch, entries.clone()).await;
        if intact {
            env.base.log.append(None, &entries).await.unwrap();
        }
        let mut owner = open_owner(&env, claimed, token).await;
        *env.store.next_update.lock().unwrap() = Some(Ok(activated.to_json_bytes().unwrap()));

        let result = owner.recover_and_activate(&env).await;
        if intact {
            assert_eq!(result.unwrap(), LogPosition(4));
            assert!(owner.is_ready());
            assert_eq!(owner.head().owner_history[&2], activated.owner_history[&2]);
            assert_eq!(owner.head().owner_node_epoch, SECOND_STAMP + 1);
            assert_eq!(owner.head().archive_fence.as_ref().unwrap().next_seq, 4);
            assert_eq!(env.base.log.read(LogPosition(1), 3).await.unwrap(), entries);
            assert_eq!(
                env.base
                    .log
                    .load_meta()
                    .await
                    .unwrap()
                    .unwrap()
                    .promised_epoch,
                Epoch(3)
            );
        } else {
            assert!(matches!(
                result, Err(ReplError::InvalidRequest(reason)) if reason.contains("activation barrier")
            ));
            assert_eq!(load_head(store, PARTITION).await.unwrap().0, activated);
            assert_eq!(
                env.base
                    .log
                    .load_meta()
                    .await
                    .unwrap()
                    .unwrap()
                    .promised_epoch,
                Epoch(2)
            );
        }
    }
}

#[tokio::test]
async fn restart_head_store_failure_does_not_shrink_a_healthy_quorum() {
    let entries = log_entries(&[barrier_frame(1, 1, 0), write_frame(2, 1, 1)]);
    let env = RestartEnv::new(&entries).await;
    let store = &env.store.inner;
    let mut head = initial_head();
    head.degraded = false;
    head.replicas.insert(SECOND.into());
    let token = create_head(store, &head).await.unwrap();
    let mut claimed = next_claim(&head, SECOND, SECOND_STAMP);
    claimed.degraded = false;
    claimed.replicas.clone_from(&head.replicas);
    claimed.standby.remove(NODE);
    claimed.archive_fence.as_mut().unwrap().next_seq = 3;
    let HeadCasOutcome::Committed { token, .. } =
        cas_update_head(store, &token, &claimed).await.unwrap()
    else {
        panic!("expected RF2 claim");
    };
    env.base.log.append(None, &entries).await.unwrap();
    let mut owner = open_owner(&env, claimed.clone(), token.clone()).await;
    let policy = ReconfigPolicy::default();
    *env.store.next_update.lock().unwrap() =
        Some(Err(StoreError::Unavailable("one-shot head update".into())));

    assert!(matches!(
        owner.resume_reconfig_if_needed(&env, Some(&policy)).await,
        Err(ReplError::Coord(CoordError::Store(
            StoreError::Unavailable(_)
        )))
    ));
    assert_eq!(
        load_head(store, PARTITION).await.unwrap(),
        (claimed.clone(), token)
    );
    assert_eq!(env.peer.calls.load(Ordering::Relaxed), 0);

    owner
        .resume_reconfig_if_needed(&env, Some(&policy))
        .await
        .unwrap();
    assert!(owner.is_ready());
    assert_eq!(owner.head().epoch, Epoch(3));
    assert_eq!(owner.head().replicas, claimed.replicas);
    assert!(!owner.head().degraded);
    let successor = env.store.successor.lock().unwrap().take().unwrap();
    assert_eq!(successor.prev_quorum, claimed.prev_quorum);
    assert_eq!(successor.archive_fence, claimed.archive_fence);
    assert_eq!(
        env.base
            .log
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        Epoch(3)
    );
    assert_eq!(env.peer.log.read(LogPosition(1), 3).await.unwrap().len(), 3);
}

async fn open_owner(env: &RestartEnv, head: PartitionHead, token: VersionToken) -> PartitionOwner {
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.base.log).await.unwrap());
    PartitionOwner::new(SECOND, head, token, replica).unwrap()
}

struct RestartEnv {
    base: RecoveryEnv,
    store: RestartStore,
    peer: RestartPeer,
}

impl RestartEnv {
    async fn new(peer_entries: &[LogEntry]) -> Self {
        let mut base = stamped_env();
        base.boot = NonZeroU64::new(SECOND_STAMP + 1);
        let log = MemoryLogDevice::default();
        log.append(None, peer_entries).await.unwrap();
        Self {
            base,
            store: RestartStore::default(),
            peer: RestartPeer {
                replica: ReplicaState::open(PARTITION, &log).await.unwrap(),
                log,
                calls: AtomicUsize::new(0),
            },
        }
    }
}

impl Env for RestartEnv {
    type PrimaryStore = RestartStore;
    type Log = MemoryLogDevice;
    type PeerTransport = RestartPeer;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        self.base.log_device()
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.peer
    }
    fn clock(&self) -> &Self::EnvClock {
        self.base.clock()
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.base.with_rng(f)
    }
    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.base.local_node_epoch(node_id)
    }
}

#[derive(Default)]
struct RestartStore {
    inner: MemoryObjectStore,
    next_update: Mutex<Option<Result<Bytes, StoreError>>>,
    successor: Mutex<Option<PartitionHead>>,
}

impl ObjectStore for RestartStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }
    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }
    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }
    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path != &head_path(PARTITION).unwrap() || !matches!(mode, PutMode::Update(_)) {
            return self.inner.put(path, body, mode).await;
        }
        let next_update = self.next_update.lock().unwrap().take();
        if let Some(update) = next_update {
            // Complete the old boot's activation just before the restart's conditional write.
            self.inner.put(path, update?, mode.clone()).await.unwrap();
        }
        let head = PartitionHead::from_json_bytes(&body).unwrap();
        let stored = self.inner.put(path, body, mode).await?;
        if !head.activated {
            *self.successor.lock().unwrap() = Some(head);
        }
        Ok(stored)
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

struct RestartPeer {
    log: MemoryLogDevice,
    replica: ReplicaState,
    calls: AtomicUsize,
}

impl Transport for RestartPeer {
    async fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        assert_eq!(peer_id, NODE);
        self.calls.fetch_add(1, Ordering::Relaxed);
        let reply = match method {
            METHOD_PROBE => encode_rpc(
                &self
                    .replica
                    .handle_probe(&self.log, &decode_rpc(&payload).unwrap())
                    .await
                    .unwrap(),
            ),
            METHOD_APPEND => encode_rpc(
                &self
                    .replica
                    .handle_append(&self.log, &decode_rpc(&payload).unwrap())
                    .await
                    .unwrap(),
            ),
            _ => panic!("unexpected replication RPC {method}"),
        };
        Ok(reply.unwrap())
    }
}
