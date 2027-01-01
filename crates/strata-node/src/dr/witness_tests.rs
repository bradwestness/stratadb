//! Unit tests for 3rd-region CAS witness leases (`WitnessLeaseGuard` and
//! `try_takeover_expired_witness_lease`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};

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
    DualUploadMirror, WitnessLeaseConfig, WitnessLeaseGuard, WitnessRenewOutcome,
    WitnessTakeoverOutcome, WitnessTakeoverRequest, drain_primary_to_standby, load_witness_lease,
    try_takeover_expired_witness_lease,
};
use crate::ops::AuditActor;
use crate::repl::{STLE_VERSION_V1, StleHeader, StleKind, encode_stle};

struct ManualClock {
    us: AtomicU64,
}

impl ManualClock {
    const fn new(us: u64) -> Self {
        Self {
            us: AtomicU64::new(us),
        }
    }

    fn advance_us(&self, delta_us: u64) {
        self.us.fetch_add(delta_us, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> MonoTime {
        MonoTime(self.us.load(Ordering::SeqCst) * 1_000)
    }

    fn wall(&self) -> WallTime {
        WallTime(self.us.load(Ordering::SeqCst))
    }

    async fn sleep(&self, _dur: std::time::Duration) {}

    async fn sleep_until(&self, _deadline: MonoTime) {}
}

async fn seed_mirrored_pair(
    primary: &MemoryObjectStore,
    standby: &MemoryObjectStore,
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
    let _ = create_head(primary, &head).await.unwrap();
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
            key: encode_tuple(&[KeyElement::str("order"), KeyElement::str("1")]).unwrap(),
            new_json: Bytes::from_static(br#"{"status":"paid"}"#),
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
    let path = segment_path_in(
        Some(&archive_pid),
        1,
        RetentionClass::Standard,
        "node-a1",
        1,
        1,
    )
    .unwrap();
    primary
        .put(&path, seg.finish(), PutMode::Create)
        .await
        .unwrap();
    let mut mirror = DualUploadMirror::default();
    let _ = drain_primary_to_standby(primary, standby, &mut mirror)
        .await
        .unwrap();
}

#[tokio::test]
async fn primary_fences_strictly_before_standby_can_take_over_witness_lease() {
    let witness = MemoryObjectStore::new(Redundancy::MultiZone);
    let primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let standby = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = ManualClock::new(100_000_000);
    seed_mirrored_pair(&primary, &standby, pid, 99_000_000).await;

    let mut guard = WitnessLeaseGuard::new(WitnessLeaseConfig {
        region_id: "us-east-1".to_owned(),
        holder_node_id: "node-a1".to_owned(),
        ttl_us: 30_000_000,
        safety_margin_us: 5_000_000,
        active_region_endpoint: Some("https://us-east.strata.internal:7000".to_owned()),
    })
    .unwrap();
    assert!(!guard.is_write_safe(clock.now()));

    let outcome = guard
        .acquire_or_renew(&witness, &clock, NonZeroU64::MIN)
        .await
        .unwrap();
    assert!(matches!(outcome, WitnessRenewOutcome::Acquired(_)));
    assert!(guard.is_write_safe(clock.now()));

    let takeover_req = WitnessTakeoverRequest {
        standby_region_id: "eu-west-1".to_owned(),
        target_owner_node_id: "node-b1".to_owned(),
        new_replicas: BTreeSet::from(["node-b1".to_owned()]),
        active_region_endpoint: Some("https://eu-west.strata.internal:7000".to_owned()),
        ttl_us: 30_000_000,
        takeover_grace_us: 2_000_000,
        reason: "automated witness failover".to_owned(),
    };

    // At T + 26s (> ttl - margin = 25s, < ttl + grace = 32s):
    // Primary is ALREADY fenced locally, while standby is STILL blocked from taking over!
    clock.advance_us(26_000_000);
    assert!(
        !guard.is_write_safe(clock.now()),
        "primary must self-fence before lease expiry"
    );
    let early = try_takeover_expired_witness_lease(
        &witness,
        &standby,
        &clock,
        &takeover_req,
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert!(matches!(
        early,
        WitnessTakeoverOutcome::LeaseStillValid { .. }
    ));

    // At T + 33s (> ttl + grace = 32s): standby claims witness CAS and promotes to gen-2!
    clock.advance_us(7_000_000);
    let won = try_takeover_expired_witness_lease(
        &witness,
        &standby,
        &clock,
        &takeover_req,
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    match won {
        WitnessTakeoverOutcome::Promoted { lease, promotion } => {
            assert_eq!(lease.active_region_id, "eu-west-1");
            assert_eq!(lease.generation, 2);
            assert_eq!(promotion.new_generation, 2);
            assert_eq!(promotion.materialized_documents, 1);
        }
        other => panic!("expected Promoted, got {other:?}"),
    }

    let (head_b, _) = load_head(&standby, pid).await.unwrap();
    assert_eq!(head_b.generation, 2);
    let (lease, _) = load_witness_lease(&witness).await.unwrap().unwrap();
    assert_eq!(lease.active_region_id, "eu-west-1");
    assert_eq!(lease.generation, 2);

    // When Region A reconnects to witness, renew returns Superseded and stays fenced!
    let stale = guard
        .acquire_or_renew(&witness, &clock, NonZeroU64::MIN)
        .await
        .unwrap();
    assert!(matches!(stale, WitnessRenewOutcome::Superseded(_)));
    assert!(!guard.is_write_safe(clock.now()));
}

#[tokio::test]
async fn witness_takeover_resumes_promotion_if_standby_already_won_lease_before_crash() {
    let witness = MemoryObjectStore::new(Redundancy::MultiZone);
    let primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let standby = MemoryObjectStore::new(Redundancy::MultiZone);
    let pid = "0000000000000001";
    let clock = ManualClock::new(200_000_000);
    seed_mirrored_pair(&primary, &standby, pid, 199_000_000).await;

    // Simulate a standby that already committed dr/lease.json at gen-2 and crashed before
    // promote_region finished writing dr/state.json.
    let pre_won = crate::dr::WitnessLease {
        active_region_id: "eu-west-1".to_owned(),
        generation: 2,
        holder_node_id: "node-b1".to_owned(),
        lease_epoch: 2,
        renewed_at_us: 200_000_000,
        expires_at_us: 230_000_000,
        ttl_us: 30_000_000,
        active_region_endpoint: None,
    };
    witness
        .put(
            &strata_substrate::ObjectPath::parse(crate::dr::DR_WITNESS_LEASE_PATH).unwrap(),
            Bytes::from(serde_json::to_vec(&pre_won).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    let req = WitnessTakeoverRequest {
        standby_region_id: "eu-west-1".to_owned(),
        target_owner_node_id: "node-b1".to_owned(),
        new_replicas: BTreeSet::from(["node-b1".to_owned()]),
        active_region_endpoint: None,
        ttl_us: 30_000_000,
        takeover_grace_us: 2_000_000,
        reason: "resume promotion after crash".to_owned(),
    };
    let resumed = try_takeover_expired_witness_lease(
        &witness,
        &standby,
        &clock,
        &req,
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert!(matches!(resumed, WitnessTakeoverOutcome::Promoted { .. }));

    // A subsequent call now observes AlreadyOwner without re-promoting.
    let again = try_takeover_expired_witness_lease(
        &witness,
        &standby,
        &clock,
        &req,
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert!(matches!(again, WitnessTakeoverOutcome::AlreadyOwner(_)));
}
