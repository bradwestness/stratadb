//! Unit tests for DR failover and RPO-0 switchover orchestration (`freeze_region`,
//! `promote_region`, `execute_switchover`, generation bump `gen-1 -> gen-2`, and reverse mirroring).

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    Clock, Epoch, LogPosition, MonoTime, ObjectStore, PutMode, Redundancy, WallTime,
};

use crate::TierProfile;
use crate::archive::{ArchivePartition, SegmentBuilder, SegmentHeader, segment_path_in};
use crate::coord::{PartitionHead, RetentionClass, create_head, load_head};
use crate::doc::{CommittedMutation, DocLogRecord, DocRecordKind, DocumentExpiry};
use crate::dr::{
    DrError, DualUploadMirror, PromoteRegionRequest, RegionState, StandbyReadReplica,
    StandbyReplicaConfig, SwitchoverRequest, execute_switchover, freeze_region,
    load_cluster_generation, load_region_dr_state, promote_region,
};
use crate::ops::AuditActor;
use crate::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};

struct TestClock(u64);

impl Clock for TestClock {
    fn now(&self) -> MonoTime {
        MonoTime(self.0 * 1_000)
    }

    fn wall(&self) -> WallTime {
        WallTime(self.0)
    }

    async fn sleep(&self, _dur: std::time::Duration) {}

    async fn sleep_until(&self, _deadline: MonoTime) {}
}

fn key(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).expect("encode key")
}

async fn seed_region_a_stateless(store: &MemoryObjectStore, pid: &str, hlc_us: u64) {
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
    let _ = create_head(store, &head).await.unwrap();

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

    for (idx, (k, body)) in [
        (key(&["acme", "1"]), br#"{"v":1}"#.as_slice()),
        (key(&["acme", "2"]), br#"{"v":2}"#.as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
        let rec = DocLogRecord {
            kind: DocRecordKind::Put,
            idempotency_key: None,
            request_fingerprint: 0,
            updated_at_micros: i64::try_from(hlc_us).unwrap_or(i64::MAX),
            mutations: vec![CommittedMutation::Put {
                key: k,
                new_json: Bytes::copy_from_slice(body),
                previous: None,
                expiry: DocumentExpiry::NEVER,
            }],
        };
        let hdr = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: archive_pid.frame_id(),
            epoch: Epoch(1),
            position: LogPosition(2 + idx as u64),
            hlc_us,
            prev_epoch: Epoch(1),
        };
        seg.push(
            Epoch(1),
            &encode_stle(&hdr, &rec.encode().unwrap()).unwrap(),
        )
        .unwrap();
    }
    let path = segment_path_in(
        Some(&archive_pid),
        1,
        RetentionClass::Standard,
        "node-a1",
        1,
        1,
    )
    .unwrap();
    store
        .put(&path, seg.finish(), PutMode::Create)
        .await
        .unwrap();
}

#[tokio::test]
async fn freeze_is_idempotent_and_persists_dr_state_and_audit() {
    let store = MemoryObjectStore::new(Redundancy::MultiZone);
    let r1 = freeze_region(
        &store,
        "us-east-1",
        NonZeroU64::MIN,
        5_000_000,
        AuditActor::local_operator(),
        "planned maintenance",
    )
    .await
    .unwrap();
    assert!(!r1.already_frozen);
    assert_eq!(r1.generation, 1);

    let (state, _) = load_region_dr_state(&store).await.unwrap().unwrap();
    assert_eq!(state.role, RegionState::Frozen);
    assert_eq!(state.frozen_at_us, Some(5_000_000));

    let r2 = freeze_region(
        &store,
        "us-east-1",
        NonZeroU64::MIN,
        6_000_000,
        AuditActor::local_operator(),
        "idempotent retry",
    )
    .await
    .unwrap();
    assert!(r2.already_frozen);
    assert_eq!(r2.frozen_at_us, 5_000_000);
}

#[tokio::test]
async fn planned_rpo0_switchover_bumps_generation_and_preserves_all_documents() {
    let region_a = MemoryObjectStore::new(Redundancy::MultiZone);
    let region_b = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = TestClock(10_000_000);
    seed_region_a_stateless(&region_a, pid, 9_000_000).await;

    let mut mirror = DualUploadMirror::default();
    let report = execute_switchover(
        &region_a,
        &region_b,
        &mut mirror,
        &SwitchoverRequest {
            old_region_id: "us-east-1".to_owned(),
            new_region_id: "eu-west-1".to_owned(),
            current_generation: NonZeroU64::MIN,
            new_owner_node_id: "node-b1".to_owned(),
            new_replicas: BTreeSet::from(["node-b1".to_owned()]),
            new_active_region_endpoint: Some("https://eu-west.strata.internal:7000".to_owned()),
            reason: "quarterly DR drill".to_owned(),
            dry_run: false,
        },
        &clock,
        AuditActor::local_operator(),
    )
    .await
    .unwrap();

    assert!(report.old_region_demoted);
    assert_eq!(report.promotion.previous_generation, 1);
    assert_eq!(report.promotion.new_generation, 2);
    assert_eq!(report.promotion.promoted_partitions, 1);
    assert_eq!(report.promotion.materialized_documents, 2);

    // Region B live head & generation marker are now at generation 2.
    let (head_b, _) = load_head(&region_b, pid).await.unwrap();
    assert_eq!(head_b.generation, 2);
    assert_eq!(head_b.owner, "node-b1");
    let (gen_b, _) = load_cluster_generation(&region_b).await.unwrap().unwrap();
    assert_eq!(gen_b.generation, 2);
    let (state_b, _) = load_region_dr_state(&region_b).await.unwrap().unwrap();
    assert_eq!(state_b.role, RegionState::Active);

    // Region A is demoted to ReadReplica pointing at Region B on generation 2.
    let (state_a, _) = load_region_dr_state(&region_a).await.unwrap().unwrap();
    assert_eq!(state_a.role, RegionState::ReadReplica);
    assert_eq!(state_a.generation, 2);
    assert_eq!(
        state_a.active_region_endpoint.as_deref(),
        Some("https://eu-west.strata.internal:7000")
    );

    // A gen-2 standby replica reading Region B immediately sees both materialized documents.
    let mut verifier = StandbyReadReplica::new(StandbyReplicaConfig::new(2, pid));
    let sync = verifier.poll_once(&region_b, &clock).await.unwrap();
    assert_eq!(sync.manifests_applied, 1);
    assert!(
        verifier
            .get(&key(&["acme", "1"]), 10_000_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        verifier
            .get(&key(&["acme", "2"]), 10_000_000, None)
            .unwrap()
            .is_some()
    );

    // Re-promoting at stale generation 1 fails closed with GenerationConflict.
    let dup = promote_region(
        &region_b,
        &PromoteRegionRequest {
            region_id: "eu-west-1".to_owned(),
            current_generation: NonZeroU64::MIN,
            target_owner_node_id: "node-b1".to_owned(),
            new_replicas: BTreeSet::from(["node-b1".to_owned()]),
            active_region_endpoint: None,
            reason: "duplicate promotion".to_owned(),
            dry_run: false,
        },
        &clock,
        AuditActor::local_operator(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        dup,
        DrError::GenerationConflict {
            current: 2,
            requested: 2
        }
    ));
}

#[tokio::test]
async fn promote_region_retries_idempotently_after_partial_head_install() {
    let region_a = MemoryObjectStore::new(Redundancy::MultiZone);
    let region_b = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = TestClock(10_000_000);
    seed_region_a_stateless(&region_a, pid, 9_000_000).await;

    let mut mirror = DualUploadMirror::default();
    let _ = crate::dr::drain_primary_to_standby(&region_a, &region_b, &mut mirror)
        .await
        .unwrap();

    // Simulate a partial prior promotion that already wrote the gen-2 live head before failing
    // prior to committing dr/state.json.
    let mut partial_head = PartitionHead::initial_stateless(
        pid.to_owned(),
        "node-b1".to_owned(),
        NonZeroU64::MIN,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        Vec::new(),
        2,
    )
    .unwrap();
    partial_head.generation = 2;
    let _ = create_head(&region_b, &partial_head).await.unwrap();

    // Retry with the same target owner completes cleanly instead of wedging on GenerationConflict.
    let report = promote_region(
        &region_b,
        &PromoteRegionRequest {
            region_id: "eu-west-1".to_owned(),
            current_generation: NonZeroU64::MIN,
            target_owner_node_id: "node-b1".to_owned(),
            new_replicas: BTreeSet::from(["node-b1".to_owned()]),
            active_region_endpoint: None,
            reason: "retry after transient failure".to_owned(),
            dry_run: false,
        },
        &clock,
        AuditActor::local_operator(),
    )
    .await
    .expect("idempotent retry must succeed");
    assert_eq!(report.new_generation, 2);
    assert_eq!(report.materialized_documents, 2);
    let (state_b, _) = load_region_dr_state(&region_b).await.unwrap().unwrap();
    assert_eq!(state_b.role, RegionState::Active);
    assert_eq!(state_b.generation, 2);
}

#[tokio::test]
async fn standby_read_replica_skips_stfn_fences_in_segments_prefix() {
    let store = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = TestClock(10_000_000);
    seed_region_a_stateless(&store, pid, 9_000_000).await;

    // Place a valid STFN first-gap fence at sequence 2 in the same `/segments/` prefix.
    let archive_pid = ArchivePartition::parse(pid).unwrap();
    let fence_path = segment_path_in(
        Some(&archive_pid),
        1,
        RetentionClass::Standard,
        "node-a1",
        1,
        2,
    )
    .unwrap();
    let fence = crate::archive::SegmentFence {
        fenced_node_epoch: 1,
        sequence: 2,
        fenced_by_epoch: 2,
        created_at_ms: 9_000,
    };
    store
        .put(&fence_path, fence.encode().unwrap(), PutMode::Create)
        .await
        .unwrap();

    let mut replica = StandbyReadReplica::new(StandbyReplicaConfig::new(1, pid));
    replica
        .poll_once(&store, &clock)
        .await
        .expect("STFN fence must not stall standby replica");
    assert!(
        replica
            .get(&key(&["acme", "1"]), 10_000_000, None)
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn dr_mirror_and_promote_region_preserve_latest_rbac_access_revocations() {
    let region_a = MemoryObjectStore::new(Redundancy::MultiZone);
    let region_b = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = TestClock(10_000_000);
    seed_region_a_stateless(&region_a, pid, 9_000_000).await;

    // Seed v1 (grant) and v2 (revocation) immutable RBAC snapshots on Region A.
    let v1_policy = crate::security::NamespaceAccess {
        read: BTreeSet::from(["old.reader".to_owned(), "kept.reader".to_owned()]),
        write: BTreeSet::new(),
        admin: BTreeSet::from(["ns.admin".to_owned()]),
    };
    let v2_policy = crate::security::NamespaceAccess {
        read: BTreeSet::from(["kept.reader".to_owned()]),
        write: BTreeSet::new(),
        admin: BTreeSet::from(["ns.admin".to_owned()]),
    };
    let v1_path = super::versioned_access_mirror_path(1, "default", 1).unwrap();
    let v2_path = super::versioned_access_mirror_path(1, "default", 2).unwrap();
    assert!(super::should_mirror_path(v1_path.as_str()));
    assert!(!super::should_mirror_path(
        "gen-1/catalog/default/_access.json"
    ));

    region_a
        .put(
            &v1_path,
            Bytes::from(serde_json::to_vec(&v1_policy).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();
    region_a
        .put(
            &v2_path,
            Bytes::from(serde_json::to_vec(&v2_policy).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    let mut mirror = DualUploadMirror::default();
    super::drain_primary_to_standby(&region_a, &region_b, &mut mirror)
        .await
        .expect("drain");

    let report = promote_region(
        &region_b,
        &PromoteRegionRequest {
            region_id: "region-b".to_owned(),
            current_generation: NonZeroU64::MIN,
            target_owner_node_id: "node-b1".to_owned(),
            new_replicas: BTreeSet::from(["node-b1".to_owned()]),
            active_region_endpoint: None,
            reason: "dr rbac promotion test".to_owned(),
            dry_run: false,
        },
        &clock,
        AuditActor::local_operator(),
    )
    .await
    .expect("promote");
    assert_eq!(report.new_generation, 2);

    // Promoted gen-2 live _access.json and immutable access/v-1 MUST reflect v2 revocation!
    let live_gen2 =
        strata_substrate::ObjectPath::parse("gen-2/catalog/default/_access.json").unwrap();
    let promoted_raw = region_b
        .get(&live_gen2, None)
        .await
        .expect("gen-2 _access.json");
    let promoted: crate::security::NamespaceAccess =
        serde_json::from_slice(&promoted_raw.bytes).expect("decode promoted policy");
    assert_eq!(promoted, v2_policy);
    assert!(!promoted.read.contains("old.reader"));

    let snap_gen2 = super::versioned_access_mirror_path(2, "default", 1).unwrap();
    assert!(region_b.head(&snap_gen2).await.is_ok());
}
