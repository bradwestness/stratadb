//! Deterministic multi-seed simulation proof of split-brain-free 3rd-region CAS witness failover:
//! 1. Region A acquires `dr/lease.json` on 3rd-region witness Region C (`gen-1`).
//! 2. Network partition cuts Region A off from Region C while Region B1 & B2 remain connected.
//! 3. Virtual clock advances past `ttl - safety_margin`: Region A self-fences (`is_write_safe == false`)
//!    strictly BEFORE `expires_at_us + takeover_grace_us` (standbys are still blocked!).
//! 4. Virtual clock advances past `expires_at_us + takeover_grace_us`: two competing standbys
//!    (Region B1 and Region B2) race concurrently; strictly ONE wins CAS and promotes to `gen-2`,
//!    while the other observes `LostRace` without mutating its bucket.
//! 5. Partition heals: Region A reconnects to Region C, attempts renewal, receives `Superseded`,
//!    and remains fenced permanently against `gen-1` writes.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::archive::{ArchivePartition, SegmentBuilder, SegmentHeader, segment_path};
use strata_node::coord::{PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind, DocumentExpiry};
use strata_node::dr::{
    DualUploadMirror, WitnessLeaseConfig, WitnessLeaseGuard, WitnessRenewOutcome,
    WitnessTakeoverOutcome, WitnessTakeoverRequest, drain_primary_to_standby, load_witness_lease,
    try_takeover_expired_witness_lease,
};
use strata_node::ops::AuditActor;
use strata_node::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};
use strata_sim::{SimCluster, SimObjectStore};
use strata_substrate::{
    ByteRange, Clock, DurabilityClass, Env, Epoch, LogPosition, Object, ObjectMeta, ObjectPath,
    ObjectStore, PutMode, Redundancy, StoreError, Stored,
};

struct PartitionableStore {
    inner: Arc<SimObjectStore>,
    partitioned: Arc<AtomicBool>,
}

impl ObjectStore for PartitionableStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("witness partitioned".to_owned()));
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("witness partitioned".to_owned()));
        }
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("witness partitioned".to_owned()));
        }
        self.inner.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("witness partitioned".to_owned()));
        }
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Err(StoreError::Unavailable("witness partitioned".to_owned()));
        }
        self.inner.delete(path).await
    }
}

async fn seed_region_a_and_mirror<S1: ObjectStore, S2: ObjectStore>(
    region_a: &S1,
    standby_b1: &S2,
    standby_b2: &S2,
    pid: &str,
    hlc_us: u64,
) {
    let head = PartitionHead::initial_stateless(
        pid.to_owned(),
        "node-a1".to_owned(),
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        Vec::new(),
        1,
    )
    .unwrap();
    let _ = create_head(region_a, &head).await.unwrap();
    let archive_pid = ArchivePartition::parse(pid).unwrap();
    let mut seg = SegmentBuilder::new(SegmentHeader {
        node_epoch: 1,
        sequence: 1,
        created_at_ms: hlc_us / 1_000,
    })
    .unwrap();
    let b_hdr = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Barrier,
        flags: 0,
        partition_id: archive_pid.frame_id(),
        epoch: Epoch(1),
        position: LogPosition(1),
        hlc_us,
        prev_epoch: Epoch(0),
    };
    seg.push(Epoch(1), &encode_stle(&b_hdr, &[]).unwrap())
        .unwrap();
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: i64::try_from(hlc_us).unwrap_or(i64::MAX),
        mutations: vec![CommittedMutation::Put {
            key: encode_tuple(&[KeyElement::str("acct"), KeyElement::str("42")]).unwrap(),
            new_json: Bytes::from_static(br#"{"balance":1000}"#),
            previous: None,
            expiry: DocumentExpiry::NEVER,
        }],
    };
    let w_hdr = StleHeader {
        version: STLE_VERSION_V1,
        kind: StleKind::Write,
        flags: 0,
        partition_id: archive_pid.frame_id(),
        epoch: Epoch(1),
        position: LogPosition(2),
        hlc_us,
        prev_epoch: Epoch(1),
    };
    seg.push(
        Epoch(1),
        &encode_stle(&w_hdr, &rec.encode().unwrap()).unwrap(),
    )
    .unwrap();
    let path = segment_path(1, RetentionClass::Standard, "node-a1", 1, 1).unwrap();
    region_a
        .put(&path, seg.finish(), PutMode::Create)
        .await
        .unwrap();

    let mut m1 = DualUploadMirror::default();
    let _ = drain_primary_to_standby(region_a, standby_b1, &mut m1)
        .await
        .unwrap();
    let mut m2 = DualUploadMirror::default();
    let _ = drain_primary_to_standby(region_a, standby_b2, &mut m2)
        .await
        .unwrap();
}

fn standby_req(region: &str, owner: &str) -> WitnessTakeoverRequest {
    WitnessTakeoverRequest {
        standby_region_id: region.to_owned(),
        target_owner_node_id: owner.to_owned(),
        new_replicas: BTreeSet::from([owner.to_owned()]),
        active_region_endpoint: Some(format!("https://{region}.strata.internal:7000")),
        ttl_us: 30_000_000,
        takeover_grace_us: 2_000_000,
        reason: format!("auto failover to {region}"),
    }
}

async fn run_split_brain_scenario(seed: u64) -> (String, u64) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let env = cluster
        .add_node("node-a1", "us-east-1", DurabilityClass::Node, None)
        .expect("add node")
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);
    let pid = "0000000000000001";
    let witness_shared = Arc::new(SimObjectStore::new(seed ^ 0xC3C3, Redundancy::MultiZone));
    let standby_b1 = SimObjectStore::new(seed ^ 0xB1B1, Redundancy::MultiZone);
    let standby_b2 = SimObjectStore::new(seed ^ 0xB2B2, Redundancy::MultiZone);
    let a_partitioned = Arc::new(AtomicBool::new(false));
    let witness_for_a = PartitionableStore {
        inner: Arc::clone(&witness_shared),
        partitioned: Arc::clone(&a_partitioned),
    };

    let t0 = env.clock().wall().0;
    seed_region_a_and_mirror(env.primary_store(), &standby_b1, &standby_b2, pid, t0).await;

    let mut guard_a = WitnessLeaseGuard::new(WitnessLeaseConfig {
        region_id: "us-east-1".to_owned(),
        holder_node_id: "node-a1".to_owned(),
        ttl_us: 30_000_000,
        safety_margin_us: 5_000_000,
        active_region_endpoint: Some("https://us-east.strata.internal:7000".to_owned()),
    })
    .unwrap();
    let acq = guard_a
        .acquire_or_renew(&witness_for_a, env.clock(), NonZeroU64::MIN)
        .await
        .unwrap();
    assert!(matches!(acq, WitnessRenewOutcome::Acquired(_)));
    assert!(guard_a.is_write_safe(env.clock().now()));

    // Cut Region A off from the 3rd-region witness.
    a_partitioned.store(true, Ordering::SeqCst);
    assert!(
        guard_a
            .acquire_or_renew(&witness_for_a, env.clock(), NonZeroU64::MIN)
            .await
            .is_err()
    );

    // At T + 26s (> 25s safety fence, < 32s takeover cut): A is fenced, B1/B2 are still blocked!
    env.clock().world().advance(Duration::from_secs(26));
    assert!(
        !guard_a.is_write_safe(env.clock().now()),
        "Region A MUST self-fence before standby takeover window opens"
    );
    let early = try_takeover_expired_witness_lease(
        witness_shared.as_ref(),
        &standby_b1,
        env.clock(),
        &standby_req("eu-west-1", "node-b1"),
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert!(matches!(
        early,
        WitnessTakeoverOutcome::LeaseStillValid { .. }
    ));

    // At T + 33s (> 32s takeover cut): EU and AP standbys race concurrently — strictly ONE wins CAS!
    env.clock().world().advance(Duration::from_secs(7));
    let (winner_region, winner_gen) = race_dual_standbys(
        witness_shared.as_ref(),
        &standby_b1,
        &standby_b2,
        env.clock(),
        pid,
    )
    .await;

    // Heal partition: Region A tries to renew gen-1 -> Superseded and permanently fenced!
    a_partitioned.store(false, Ordering::SeqCst);
    let healed = guard_a
        .acquire_or_renew(&witness_for_a, env.clock(), NonZeroU64::MIN)
        .await
        .unwrap();
    assert!(matches!(healed, WitnessRenewOutcome::Superseded(_)));
    assert!(!guard_a.is_write_safe(env.clock().now()));

    let (final_lease, _) = load_witness_lease(witness_shared.as_ref())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_lease.active_region_id, winner_region);
    assert_eq!(final_lease.generation, winner_gen);
    (winner_region, winner_gen)
}

async fn race_dual_standbys<W: ObjectStore, S: ObjectStore, C: Clock>(
    witness: &W,
    eu_store: &S,
    ap_store: &S,
    clock: &C,
    pid: &str,
) -> (String, u64) {
    let eu_req = standby_req("eu-west-1", "node-b1");
    let ap_req = standby_req("ap-south-1", "node-b2");
    let (eu_outcome, ap_outcome) = tokio::join!(
        try_takeover_expired_witness_lease(
            witness,
            eu_store,
            clock,
            &eu_req,
            AuditActor::local_operator(),
        ),
        try_takeover_expired_witness_lease(
            witness,
            ap_store,
            clock,
            &ap_req,
            AuditActor::local_operator(),
        ),
    );
    match (eu_outcome.unwrap(), ap_outcome.unwrap()) {
        (
            WitnessTakeoverOutcome::Promoted { lease, .. },
            WitnessTakeoverOutcome::LostRace
            | WitnessTakeoverOutcome::LeaseStillValid { generation: 2, .. },
        ) => {
            let (h, _) = load_head(eu_store, pid).await.unwrap();
            assert_eq!(h.generation, 2);
            assert!(load_head(ap_store, pid).await.is_err());
            (lease.active_region_id, lease.generation)
        }
        (
            WitnessTakeoverOutcome::LostRace
            | WitnessTakeoverOutcome::LeaseStillValid { generation: 2, .. },
            WitnessTakeoverOutcome::Promoted { lease, .. },
        ) => {
            let (h, _) = load_head(ap_store, pid).await.unwrap();
            assert_eq!(h.generation, 2);
            assert!(load_head(eu_store, pid).await.is_err());
            (lease.active_region_id, lease.generation)
        }
        (a, b) => {
            panic!("expected strictly one winner and one rejected standby, got ({a:?}, {b:?})")
        }
    }
}

#[tokio::test]
async fn witness_partition_and_dual_standby_race_never_split_brain_across_seeds() {
    for seed in [3001_u64, 3002, 3003] {
        let r1 = run_split_brain_scenario(seed).await;
        let r2 = run_split_brain_scenario(seed).await;
        assert_eq!(
            r1, r2,
            "witness failover must be deterministic for seed {seed}"
        );
        assert_eq!(r1.1, 2);
    }
}
