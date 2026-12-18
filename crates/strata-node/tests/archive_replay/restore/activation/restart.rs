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
