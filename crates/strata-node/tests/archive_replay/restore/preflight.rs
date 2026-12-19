use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use rand::{SeedableRng, rngs::SmallRng};
use strata_node::coord::{CoordError, load_head};
use strata_node::repl::{
    CommitOutcome, METHOD_APPEND, METHOD_PROBE, PartitionOwner, ReconfigPolicy,
    compute_archive_fence, decode_rpc,
};
use strata_substrate::memory::ManualClock;
use strata_substrate::{Env, StoreError, Transport, TransportError};

use super::*;

#[tokio::test]
async fn deleted_degraded_upload_still_requires_the_claimed_watermark() {
    let mut env = RecoveryEnv::new();
    env.boot = NonZeroU64::new(SECOND_STAMP);
    let store = &env.store;
    let owner = initial_head();
    let token = create_head(store, &owner).await.unwrap();
    let barrier = [barrier_frame(1, 1, 0)];
    upload_degraded(store, &barrier).await;
    upload_degraded(store, &[write_frame(2, 1, 1)]).await;
    let sealed = write_and_seal(store, &owner, &barrier).await;
    let fence = compute_archive_fence(store, &owner).await.unwrap().unwrap();
    assert_eq!(fence.next_seq, 3);
    let next = owner
        .next_takeover_with_node_epoch(SECOND, SECOND_STAMP, 3, Some(fence))
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, &token, &next).await.unwrap()
    else {
        panic!("expected initial claim");
    };
    delete_write_upload(store).await;

    assert_missing_watermark(store, &sealed).await;
    assert_ordinary_activation_rejects_missing_watermark(&env, &head, &token).await;
    assert_reconfiguration_carries_watermark(store, &head).await;

    let fence = compute_archive_fence(store, &head).await.unwrap().unwrap();
    assert_eq!(fence.next_seq, 2);
    assert_eq!(fence.survivor_node, SECOND);
    let mut successor = head
        .next_takeover_with_node_epoch("node-c", SECOND_STAMP + 1, 4, Some(fence.clone()))
        .unwrap();
    head.record_abandoned_predecessor(&mut successor).unwrap();
    let mut regressed = successor.clone();
    regressed.archive_fence = Some(fence);
    assert!(matches!(
        cas_update_head(store, &token, &regressed).await,
        Err(strata_node::coord::CoordError::InvalidTransition(reason))
            if reason.contains("pending A5 archive watermark")
    ));
    let HeadCasOutcome::Committed { head, .. } =
        cas_update_head(store, &token, &successor).await.unwrap()
    else {
        panic!("expected superseding claim");
    };
    let carried = head.archive_fence.unwrap();
    assert_eq!(carried.survivor_node, SECOND);
    assert_eq!(carried.next_seq, 3);
    assert_missing_watermark(store, &sealed).await;
}

async fn assert_reconfiguration_carries_watermark(store: &MemoryObjectStore, head: &PartitionHead) {
    let shrink = head.next_shrink_degraded(SECOND, 4).unwrap();
    let fenced = head.archive_fence.as_ref().unwrap();
    assert_eq!(shrink.archive_fence.as_ref(), Some(fenced));

    let learner = head.next_add_learner("node-c", 4).unwrap();
    let regrow = learner.next_promote_regrow("node-c", 5).unwrap();
    assert_eq!(regrow.archive_fence.as_ref(), Some(fenced));

    let (_, token) = load_head(store, PARTITION).await.unwrap();
    let mut regressed = regrow;
    regressed.archive_fence = None;
    assert!(matches!(
        cas_update_head(store, &token, &regressed).await,
        Err(CoordError::InvalidTransition(reason)) if reason.contains("pending A5 archive watermark")
    ));
}

async fn delete_write_upload(store: &MemoryObjectStore) {
    let upload = degraded_segment_path(PARTITION, Epoch(1), LogPosition(2), LogPosition(2));
    store.delete(&upload.unwrap()).await.unwrap();
}

async fn assert_ordinary_activation_rejects_missing_watermark(
    env: &RecoveryEnv,
    head: &PartitionHead,
    token: &VersionToken,
) {
    let store = &env.store;
    let too_early = head.next_activate_at(4, Some(LogPosition(2))).unwrap();
    assert!(matches!(
        cas_update_head(store, token, &too_early).await,
        Err(CoordError::A5BarrierShortfall {
            barrier: LogPosition(2),
            required: LogPosition(3),
            ..
        })
    ));
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(
        &head.owner,
        head.clone(),
        token.clone(),
        Arc::clone(&replica),
    )
    .unwrap();
    assert!(matches!(
        owner.recover_and_activate(env).await,
        Err(ReplError::Coord(CoordError::A5BarrierShortfall {
            barrier: LogPosition(2),
            required: LogPosition(3),
            ..
        }))
    ));
    assert_eq!(replica.last_point().await, point(1));
    let barrier =
        degraded_segment_path(PARTITION, head.epoch, LogPosition(2), LogPosition(2)).unwrap();
    assert!(matches!(
        store.head(&barrier).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        load_head(store, PARTITION).await.unwrap(),
        (head.clone(), token.clone())
    );
}

#[tokio::test]
async fn acknowledgement_after_the_fence_scan_invalidates_the_claim() {
    check_acknowledgement_race(false).await;
    check_acknowledgement_race(true).await;
}

async fn check_acknowledgement_race(auto_shrink: bool) {
    let mut env = RecoveryEnv::new();
    env.node_id = NODE;
    env.boot = NonZeroU64::new(NODE_EPOCH);
    let store = &env.store;
    let mut initial = initial_head();
    initial.activated = false;
    initial.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), NODE, NODE_EPOCH),
    );
    let token = create_head(store, &initial).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(NODE, initial, token, replica).unwrap();
    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        LogPosition(1)
    );
    let stale_token = owner.head_token().clone();
    let fence = compute_archive_fence(store, owner.head())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fence.next_seq, 2);
    let stale_claim = owner.head().next_takeover(SECOND, 3, Some(fence)).unwrap();
    let sealed = write_and_seal(store, owner.head(), &[barrier_frame(1, 1, 0)]).await;

    let payloads = vec![Bytes::from_static(b"acknowledged")];
    if auto_shrink {
        assert!(matches!(
            owner.commit_batch_with_shrink(&env, payloads, &ReconfigPolicy::default()).await.unwrap(),
            CommitOutcome::Committed { positions } if positions == [LogPosition(2)]
        ));
    } else {
        assert_eq!(
            owner.commit_batch(&env, payloads).await.unwrap(),
            [LogPosition(2)]
        );
    }
    assert!(matches!(
        cas_update_head(store, &stale_token, &stale_claim).await.unwrap(),
        HeadCasOutcome::Conflict { current, .. } if &current == owner.head()
    ));
    delete_write_upload(store).await;

    let fence = compute_archive_fence(store, owner.head())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fence.next_seq, 2);
    let next = owner.head().next_takeover(SECOND, 4, Some(fence)).unwrap();
    assert_eq!(next.archive_fence.as_ref().unwrap().next_seq, 3);
    assert!(matches!(
        cas_update_head(store, owner.head_token(), &next)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    assert_missing_watermark(store, &sealed).await;
}

pub(super) struct RecoveryEnv<S = MemoryObjectStore, L = MemoryLogDevice> {
    pub(super) store: S,
    pub(super) log: L,
    clock: ManualClock,
    rng: Mutex<SmallRng>,
    pub(super) boot: Option<NonZeroU64>,
    pub(super) node_id: &'static str,
    pub(super) peer: RecoveryPeer,
}

impl RecoveryEnv {
    pub(super) fn new() -> Self {
        Self::with_store(MemoryObjectStore::default())
    }
}

impl<S> RecoveryEnv<S> {
    pub(super) fn with_store(store: S) -> Self {
        Self::with_log(store, MemoryLogDevice::default())
    }
}

impl<S, L> RecoveryEnv<S, L> {
    pub(super) fn with_log(store: S, log: L) -> Self {
        Self {
            store,
            log,
            clock: ManualClock::default(),
            rng: Mutex::new(SmallRng::seed_from_u64(43)),
            boot: None,
            node_id: SECOND,
            peer: RecoveryPeer::default(),
        }
    }
}

impl<S: ObjectStore + 'static, L: LogDevice + 'static> Env for RecoveryEnv<S, L> {
    type PrimaryStore = S;
    type Log = L;
    type PeerTransport = RecoveryPeer;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &self.peer
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        f(&mut self.rng.lock().unwrap())
    }
    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        (node_id == self.node_id).then_some(self.boot).flatten()
    }
}

#[derive(Default)]
pub(super) struct RecoveryPeer {
    replica: Option<ReplicaState>,
    log: MemoryLogDevice,
    disconnect_on_append: bool,
    disconnected: AtomicBool,
}

impl RecoveryPeer {
    pub(super) async fn new(disconnect_on_append: bool) -> Self {
        let log = MemoryLogDevice::default();
        Self {
            replica: Some(ReplicaState::open(PARTITION, &log).await.unwrap()),
            log,
            disconnect_on_append,
            disconnected: AtomicBool::new(false),
        }
    }
}

impl Transport for RecoveryPeer {
    async fn call(
        &self,
        peer_id: &str,
        method: &str,
        payload: Bytes,
    ) -> Result<Bytes, TransportError> {
        let unreachable = || TransportError::Unreachable(peer_id.to_owned());
        let replica = self.replica.as_ref().ok_or_else(unreachable)?;
        assert_eq!(peer_id, NODE);
        if self.disconnected.load(Ordering::Relaxed) {
            return Err(unreachable());
        }
        let result = match method {
            METHOD_PROBE => encode_rpc(
                &replica
                    .handle_probe(&self.log, &decode_rpc(&payload).unwrap())
                    .await
                    .unwrap(),
            ),
            METHOD_APPEND if self.disconnect_on_append => {
                self.disconnected.store(true, Ordering::Relaxed);
                return Err(unreachable());
            }
            METHOD_APPEND => encode_rpc(
                &replica
                    .handle_append(&self.log, &decode_rpc(&payload).unwrap())
                    .await
                    .unwrap(),
            ),
            _ => panic!("unexpected replication RPC {method}"),
        };
        Ok(result.unwrap())
    }
}

async fn assert_missing_watermark(
    store: &MemoryObjectStore,
    sealed: &ArchiveFenceCursor<'_, MemoryObjectStore>,
) {
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::ArchiveFenceCoverage(LogPosition(2)))
    ));
    assert_empty_journal(&log).await;
}

#[tokio::test]
async fn oversized_restore_suffix_leaves_the_local_journal_untouched() {
    let store = MemoryObjectStore::default();
    let owner = initial_head();
    let token = create_head(&store, &owner).await.unwrap();
    let mut frames = vec![barrier_frame(1, 1, 0)];
    frames.extend((2..=65_537).map(|position| write_frame(position, 1, 1)));
    let sealed = write_and_seal(&store, &owner, &frames).await;
    claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(&sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::ReplayBudgetExceeded {
            max_entries: 65_536,
            ..
        })
    ));
    assert_empty_journal(&log).await;
}
