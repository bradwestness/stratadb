//! Deterministic 2-region simulation tests for DR failover & RPO-0 switchover orchestration:
//! - Planned RPO-0 switchover Region A -> Region B (`gen-1 -> gen-2`)
//! - Reverse mirroring Region B -> Region A under `gen-2` without colliding with `gen-1`
//! - Planned failback Region B -> Region A (`gen-2 -> gen-3`)
//! - Bit-for-bit determinism across multiple seeds.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::archive::{ArchivePartition, SegmentBuilder, SegmentHeader, segment_path};
use strata_node::coord::{PartitionHead, RetentionClass, create_head, load_head};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    PreviousDocSnapshot,
};
use strata_node::dr::{
    DualUploadMirror, RegionState, StandbyReadReplica, StandbyReplicaConfig, SwitchoverRequest,
    drain_primary_to_standby, execute_switchover, load_cluster_generation, load_region_dr_state,
};
use strata_node::ops::AuditActor;
use strata_node::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};
use strata_sim::{SimCluster, SimObjectStore};
use strata_substrate::{
    Clock, DurabilityClass, Env, Epoch, LogPosition, ObjectStore, PutMode, Redundancy,
};

fn key(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).expect("encode key")
}

struct SegmentSpec<'a> {
    pid: &'a str,
    generation: u64,
    owner: &'a str,
    node_epoch: u64,
    seq: u64,
    start_pos: u64,
    hlc_us: u64,
    include_barrier: bool,
}

async fn write_stateless_segment<S: ObjectStore>(
    store: &S,
    spec: &SegmentSpec<'_>,
    mutations_per_entry: Vec<Vec<CommittedMutation>>,
) {
    let archive_pid = ArchivePartition::parse(spec.pid).expect("parse pid");
    let mut seg = SegmentBuilder::new(SegmentHeader {
        node_epoch: spec.node_epoch,
        sequence: spec.seq,
        created_at_ms: spec.hlc_us / 1_000,
    })
    .expect("seg builder");
    let mut pos = spec.start_pos;
    if spec.include_barrier {
        let hdr = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Barrier,
            flags: 0,
            partition_id: archive_pid.frame_id(),
            epoch: Epoch(1),
            position: LogPosition(pos),
            hlc_us: spec.hlc_us,
            prev_epoch: Epoch(0),
        };
        seg.push(Epoch(1), &encode_stle(&hdr, &[]).unwrap())
            .unwrap();
        pos += 1;
    }
    for mutations in mutations_per_entry {
        let rec = DocLogRecord {
            kind: DocRecordKind::Batch,
            idempotency_key: None,
            request_fingerprint: 0,
            updated_at_micros: i64::try_from(spec.hlc_us).unwrap_or(i64::MAX),
            mutations,
        };
        let hdr = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: archive_pid.frame_id(),
            epoch: Epoch(1),
            position: LogPosition(pos),
            hlc_us: spec.hlc_us,
            prev_epoch: Epoch(1),
        };
        seg.push(
            Epoch(1),
            &encode_stle(&hdr, &rec.encode().unwrap()).unwrap(),
        )
        .unwrap();
        pos += 1;
    }
    let path = segment_path(
        spec.generation,
        RetentionClass::Standard,
        spec.owner,
        spec.node_epoch,
        spec.seq,
    )
    .expect("seg path");
    store
        .put(&path, seg.finish(), PutMode::Create)
        .await
        .expect("put seg");
}

async fn seed_region_a<S: ObjectStore>(store: &S, pid: &str, t0: u64) {
    let head_a = PartitionHead::initial_stateless(
        pid.to_owned(),
        "node-a1".to_owned(),
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        Vec::new(),
        1,
    )
    .unwrap();
    let _ = create_head(store, &head_a).await.unwrap();
    let spec = SegmentSpec {
        pid,
        generation: 1,
        owner: "node-a1",
        node_epoch: 1,
        seq: 1,
        start_pos: 1,
        hlc_us: t0,
        include_barrier: true,
    };
    write_stateless_segment(
        store,
        &spec,
        vec![
            vec![CommittedMutation::Put {
                key: key(&["acme", "1"]),
                new_json: Bytes::from_static(br#"{"origin":"us-east-1","v":1}"#),
                previous: None,
                expiry: DocumentExpiry::NEVER,
            }],
            vec![CommittedMutation::Put {
                key: key(&["acme", "2"]),
                new_json: Bytes::from_static(br#"{"origin":"us-east-1","v":2}"#),
                previous: None,
                expiry: DocumentExpiry::NEVER,
            }],
            vec![CommittedMutation::Delete {
                key: key(&["acme", "2"]),
                reason: DeleteReason::Write,
                previous: PreviousDocSnapshot {
                    json: Bytes::from_static(br#"{"origin":"us-east-1","v":2}"#),
                    version: DocumentVersion {
                        epoch: Epoch(1),
                        position: LogPosition(3),
                    },
                    updated_at_micros: i64::try_from(t0).unwrap_or(i64::MAX),
                    expiry: DocumentExpiry::NEVER,
                },
            }],
            vec![CommittedMutation::Put {
                key: key(&["beta", "3"]),
                new_json: Bytes::from_static(br#"{"origin":"us-east-1","v":3}"#),
                previous: None,
                expiry: DocumentExpiry::NEVER,
            }],
        ],
    )
    .await;
}

async fn verify_region_a_reverse_replica<S: ObjectStore, C: Clock>(
    store: &S,
    clock: &C,
    pid: &str,
    now_us: u64,
) {
    let mut replica_a = StandbyReadReplica::new(StandbyReplicaConfig::new(2, pid));
    replica_a.poll_once(store, clock).await.unwrap();
    assert!(
        replica_a
            .get(&key(&["acme", "1"]), now_us, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica_a
            .get(&key(&["acme", "2"]), now_us, None)
            .unwrap()
            .is_none()
    );
    assert!(
        replica_a
            .get(&key(&["beta", "3"]), now_us, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica_a
            .get(&key(&["gamma", "4"]), now_us, None)
            .unwrap()
            .is_some()
    );
}

async fn run_switchover_and_failback(seed: u64) -> (u64, u64, Vec<Bytes>) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let env = cluster
        .add_node("node-a1", "us-east-1", DurabilityClass::Node, None)
        .expect("add node")
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);
    let region_b = SimObjectStore::new(seed ^ 0xA5A5, Redundancy::MultiZone);
    let pid = "0000000000000001";

    // 1. Seed Region A on gen-1: put acme/1, put acme/2, delete acme/2, put beta/3.
    let t0 = env.clock().wall().0;
    seed_region_a(env.primary_store(), pid, t0).await;

    // 2. Planned RPO-0 switchover A -> B (gen-1 -> gen-2).
    let mut mirror_ab = DualUploadMirror::default();
    let sw1 = execute_switchover(
        env.primary_store(),
        &region_b,
        &mut mirror_ab,
        &SwitchoverRequest {
            old_region_id: "us-east-1".to_owned(),
            new_region_id: "eu-west-1".to_owned(),
            current_generation: NonZeroU64::MIN,
            new_owner_node_id: "node-b1".to_owned(),
            new_replicas: BTreeSet::from(["node-b1".to_owned()]),
            new_active_region_endpoint: Some("https://eu-west.strata.internal:7000".to_owned()),
            reason: "planned switchover A->B".to_owned(),
            dry_run: false,
        },
        env.clock(),
        AuditActor::local_operator(),
    )
    .await
    .expect("switchover A->B");
    assert_eq!(sw1.promotion.new_generation, 2);
    assert_eq!(sw1.promotion.materialized_documents, 2);
    assert!(sw1.old_region_demoted);

    // 3. Region B accepts a new write (gamma/4) under gen-2 and reverse-mirrors B -> A.
    env.clock()
        .world()
        .advance(std::time::Duration::from_secs(5));
    let t1 = env.clock().wall().0;
    write_stateless_segment(
        &region_b,
        &SegmentSpec {
            pid,
            generation: 2,
            owner: "node-b1",
            node_epoch: 1,
            seq: 2,
            start_pos: 10,
            hlc_us: t1,
            include_barrier: false,
        },
        vec![vec![CommittedMutation::Put {
            key: key(&["gamma", "4"]),
            new_json: Bytes::from_static(br#"{"origin":"eu-west-1","v":4}"#),
            previous: None,
            expiry: DocumentExpiry::NEVER,
        }]],
    )
    .await;
    let mut mirror_ba = DualUploadMirror::default();
    let _ = drain_primary_to_standby(&region_b, env.primary_store(), &mut mirror_ba)
        .await
        .expect("reverse mirror B->A");

    // Region A (demoted ReadReplica on gen-2) reads all 3 live documents.
    verify_region_a_reverse_replica(env.primary_store(), env.clock(), pid, t1).await;

    // 4. Planned failback B -> A (gen-2 -> gen-3).
    let sw2 = execute_switchover(
        &region_b,
        env.primary_store(),
        &mut mirror_ba,
        &SwitchoverRequest {
            old_region_id: "eu-west-1".to_owned(),
            new_region_id: "us-east-1".to_owned(),
            current_generation: NonZeroU64::new(2).unwrap(),
            new_owner_node_id: "node-a1".to_owned(),
            new_replicas: BTreeSet::from(["node-a1".to_owned()]),
            new_active_region_endpoint: Some("https://us-east.strata.internal:7000".to_owned()),
            reason: "planned failback B->A".to_owned(),
            dry_run: false,
        },
        env.clock(),
        AuditActor::local_operator(),
    )
    .await
    .expect("failback B->A");
    assert_eq!(sw2.promotion.new_generation, 3);
    assert_eq!(sw2.promotion.materialized_documents, 3);

    verify_final_gen3_state(env.primary_store(), &region_b, env.clock(), pid, t1).await
}

async fn verify_final_gen3_state<S1: ObjectStore, S2: ObjectStore, C: Clock>(
    region_a: &S1,
    region_b: &S2,
    clock: &C,
    pid: &str,
    now_us: u64,
) -> (u64, u64, Vec<Bytes>) {
    let (head_a_final, _) = load_head(region_a, pid).await.unwrap();
    assert_eq!(head_a_final.generation, 3);
    let (gen_a, _) = load_cluster_generation(region_a).await.unwrap().unwrap();
    assert_eq!(gen_a.generation, 3);
    let (state_b, _) = load_region_dr_state(region_b).await.unwrap().unwrap();
    assert_eq!(state_b.role, RegionState::ReadReplica);
    assert_eq!(state_b.generation, 3);

    let mut verify_gen3 = StandbyReadReplica::new(StandbyReplicaConfig::new(3, pid));
    verify_gen3.poll_once(region_a, clock).await.unwrap();
    let final_keys: Vec<Bytes> = verify_gen3
        .live_documents(now_us)
        .into_iter()
        .map(|d| d.key)
        .collect();
    assert_eq!(
        final_keys,
        vec![
            key(&["acme", "1"]),
            key(&["beta", "3"]),
            key(&["gamma", "4"])
        ]
    );
    (2, 3, final_keys)
}

#[tokio::test]
async fn two_region_switchover_and_reverse_failback_are_deterministic_across_seeds() {
    for seed in [1001_u64, 1002, 1003] {
        let r1 = run_switchover_and_failback(seed).await;
        let r2 = run_switchover_and_failback(seed).await;
        assert_eq!(
            r1, r2,
            "switchover/failback must replay identically for seed {seed}"
        );
        assert_eq!(r1.0, 2);
        assert_eq!(r1.1, 3);
    }
}
