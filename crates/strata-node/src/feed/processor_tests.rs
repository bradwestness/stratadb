//! Unit tests for `{ks}.leases.{consumer}` balancing, split lineage batches,
//! `OnPositionExpired` restart policies, and poison/dead-letter replay.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Clock, Env, Epoch, LogPosition, Redundancy};

use crate::coord::{PartitionHead, create_head};
use crate::doc::{DocStoreConfig, DocumentVersion, PartitionDocumentStore};
use crate::feed::{
    FeedChange, FeedChangeKind, FeedCursor, FeedError, LEASE_EXPIRY_WINDOW, LeaseDoc, LineageEvent,
    MAX_LEASE_GAP_HISTORY, MonotonicLivenessTracker, OnPositionExpired, PoisonDisposition,
    PoisonReason, RebalanceAction, apply_position_expired_policy, apply_split_lineage_batch,
    build_poison_doc, heartbeat_instance, list_instances, list_leases, plan_rebalance_action,
    record_delivery_failure, release_instance_gracefully, replay_dead_letters, seed_initial_leases,
    update_lease_cas, write_dead_letter,
};
use crate::repl::{PartitionOwner, ReplicaState};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(99)),
        }
    }
}

impl Env for TestEnv {
    type PrimaryStore = MemoryObjectStore;
    type Log = MemoryLogDevice;
    type PeerTransport = NoopTransport;
    type EnvClock = ManualClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        &self.store
    }
    fn log_device(&self) -> Option<&Self::Log> {
        Some(&self.log)
    }
    fn transport(&self) -> &Self::PeerTransport {
        &NoopTransport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

async fn open_grouped_store(env: &TestEnv, pid: &str) -> PartitionDocumentStore {
    let head = PartitionHead::initial(pid, "n1", BTreeSet::from(["n1".into()]), 1).unwrap();
    let tok = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(pid, &env.log).await.unwrap());
    let owner = PartitionOwner::new("n1", head, tok, replica).unwrap();
    PartitionDocumentStore::open_and_activate(
        owner,
        env,
        DocStoreConfig {
            group_depth: Some(1),
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn lease_seed_rebalance_steal_expiry_split_batch_and_graceful_release() {
    let env = TestEnv::new();
    let mut store = open_grouped_store(&env, "p-leases").await;
    let pids = vec!["p0".into(), "p1".into(), "p2".into(), "p3".into()];
    assert!(
        seed_initial_leases(&env, &mut store, &pids, LogPosition(0))
            .await
            .unwrap()
    );
    assert!(
        !seed_initial_leases(&env, &mut store, &pids, LogPosition(0))
            .await
            .unwrap()
    );

    let _ = heartbeat_instance(&env, &mut store, "inst-a")
        .await
        .unwrap();
    let _ = heartbeat_instance(&env, &mut store, "inst-b")
        .await
        .unwrap();
    assert_eq!(list_instances(&env, &mut store).await.unwrap().len(), 2);

    // inst-a claims all 4 leases initially.
    for obs in list_leases(&env, &mut store).await.unwrap() {
        let mut owned = obs.doc.clone();
        owned.owner = Some("inst-a".into());
        let _ = update_lease_cas(&env, &mut store, obs.version, &owned)
            .await
            .unwrap();
    }

    // With 2 live instances and 4 leases (floor=2, target=2), inst-b steals lowest PID ("p0")!
    let live = BTreeSet::from(["inst-a".to_owned(), "inst-b".to_owned()]);
    let leases = list_leases(&env, &mut store).await.unwrap();
    let mut tracker = MonotonicLivenessTracker::new();
    for l in &leases {
        tracker.observe(&l.doc.partition_id, l.version, env.clock.now());
    }
    let action = plan_rebalance_action("inst-b", &live, &leases, &tracker, env.clock.now());
    assert!(matches!(
        action,
        RebalanceAction::Steal { ref partition_id, ref from_owner, .. }
        if partition_id == "p0" && from_owner == "inst-a"
    ));

    // After 30 s with unchanged version, lease expires and is claimable directly!
    env.clock.advance(LEASE_EXPIRY_WINDOW);
    assert!(tracker.is_expired("p0", env.clock.now()));
    let expired_act = plan_rebalance_action("inst-b", &live, &leases, &tracker, env.clock.now());
    assert!(matches!(
        expired_act,
        RebalanceAction::Claim { ref partition_id, .. } if partition_id == "p0"
    ));

    // Atomic split-lineage Batch deletes p0 and creates p0a + p0b at seal_position = 42!
    let p0 = &leases[0];
    let _ = apply_split_lineage_batch(
        &env,
        &mut store,
        p0.version,
        &LineageEvent {
            partition_id: "p0".into(),
            seal_position: LogPosition(42),
            split_key: Bytes::from_static(b"m"),
            child_partition_ids: vec!["p0a".into(), "p0b".into()],
        },
        "inst-a",
    )
    .await
    .unwrap();
    let after_split = list_leases(&env, &mut store).await.unwrap();
    assert!(!after_split.iter().any(|l| l.doc.partition_id == "p0"));
    assert_eq!(
        after_split
            .iter()
            .find(|l| l.doc.partition_id == "p0a")
            .unwrap()
            .doc
            .position,
        0
    );
    assert_eq!(
        after_split
            .iter()
            .find(|l| l.doc.partition_id == "p0b")
            .unwrap()
            .doc
            .position,
        0
    );

    // Graceful release clears inst-a ownership and removes its heartbeat.
    let released = release_instance_gracefully(&env, &mut store, "inst-a")
        .await
        .unwrap();
    assert_eq!(released, 5);
    assert_eq!(list_instances(&env, &mut store).await.unwrap().len(), 1);
}

#[test]
fn position_expired_policies_and_gap_ring_buffer_bound() {
    let mut lease = LeaseDoc {
        partition_id: "p0".into(),
        owner: Some("inst-a".into()),
        position: 5,
        epoch: 1,
        parent: None,
        delivery: None,
        gaps: Vec::new(),
    };
    assert!(matches!(
        apply_position_expired_policy(
            OnPositionExpired::Stop,
            &mut lease,
            LogPosition(20),
            LogPosition(50),
            1000,
        ),
        Err(FeedError::PositionExpired {
            earliest_available: LogPosition(20)
        })
    ));

    let resumed = apply_position_expired_policy(
        OnPositionExpired::RestartFromEarliest,
        &mut lease,
        LogPosition(20),
        LogPosition(50),
        1000,
    )
    .unwrap();
    assert_eq!(resumed, LogPosition(19));
    assert_eq!(lease.gaps.len(), 1);
    assert_eq!(lease.gaps[0].policy, "restart_from_earliest");

    for i in 0..15_u64 {
        let _ = apply_position_expired_policy(
            OnPositionExpired::RestartFromNow,
            &mut lease,
            LogPosition(20 + i),
            LogPosition(100 + i),
            2000 + i,
        )
        .unwrap();
    }
    assert_eq!(lease.gaps.len(), MAX_LEASE_GAP_HISTORY);
    assert_eq!(lease.position, 114);
}

#[tokio::test]
async fn poison_isolation_deadletter_idempotency_and_replay() {
    let env = TestEnv::new();
    let mut dlq = open_grouped_store(&env, "p-dlq").await;
    let mut lease = LeaseDoc {
        partition_id: "p0".into(),
        owner: Some("inst-a".into()),
        position: 10,
        epoch: 1,
        parent: None,
        delivery: None,
        gaps: Vec::new(),
    };

    // Deserialization poison triggers on attempt 1.
    assert_eq!(
        record_delivery_failure(&mut lease, 11, PoisonReason::Deserialization, 5),
        PoisonDisposition::Poisoned { attempts: 1 }
    );
    // Handler failures retry until attempt 5.
    for expected in 1..=4 {
        assert_eq!(
            record_delivery_failure(&mut lease, 12, PoisonReason::Handler, 5),
            PoisonDisposition::Retry { attempts: expected }
        );
    }
    assert_eq!(
        record_delivery_failure(&mut lease, 12, PoisonReason::Handler, 5),
        PoisonDisposition::Poisoned { attempts: 5 }
    );

    let change = FeedChange {
        cursor: FeedCursor {
            partition_id: "p0".into(),
            epoch: Epoch(1),
            position: LogPosition(12),
        },
        op_index: 0,
        key: Bytes::from_static(b"k-bad"),
        committed_at_micros: 1_700_000_000_000_000,
        previous_expiry: crate::doc::DocumentExpiry::NEVER,
        kind: FeedChangeKind::Upsert {
            old_json: Some(Bytes::from_static(br#"{"v":1}"#)),
            new_json: Bytes::from_static(br#"{"v":2}"#),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(12),
            },
            expiry: crate::doc::DocumentExpiry::NEVER,
        },
    };
    let poison = build_poison_doc(&change, PoisonReason::Handler, "boom", 5, 1_700_000_000_000);
    let v1 = write_dead_letter(&env, &mut dlq, &change.key, &poison)
        .await
        .unwrap();
    let v2 = write_dead_letter(&env, &mut dlq, &change.key, &poison)
        .await
        .unwrap();
    assert_eq!(v1, v2, "deterministic idempotency key deduplicates retries");

    // First replay fails -> attempts increments from 5 -> 6; second replay succeeds -> deleted!
    let fail_rep = replay_dead_letters(&env, &mut dlq, |_| Err("still broken".into()))
        .await
        .unwrap();
    assert_eq!(fail_rep.replayed_failed, 1);
    let mut seen_attempts = 0;
    let ok_rep = replay_dead_letters(&env, &mut dlq, |doc| {
        seen_attempts = doc.attempts;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(seen_attempts, 6);
    assert_eq!(ok_rep.replayed_succeeded, 1);
}
