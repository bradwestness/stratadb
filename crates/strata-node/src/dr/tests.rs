//! Unit and crash-recovery tests for DR dual-upload mirroring and live tier-profile migrations.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{
    Env, Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, Redundancy,
};

use crate::TierProfile;
use crate::catalog::FeedImagePolicy;
use crate::coord::{NodeCapabilities, PartitionHead, create_head, load_head};
use crate::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest};
use crate::feed::{DecodedFeedEntry, decode_log_entry};
use crate::ops::DiscoveredPeer;
use crate::repl::{
    LogRecord, PartitionOwner, ReplicaState, StleKind, journal_frame_header, stle_from_log_entry,
};

use super::{
    DrError, DualUploadMirror, ProfileSwitchCrashPoint, execute_profile_switch, find_profile_seal,
    plan_profile_switch, roll_forward_profile_switch, should_mirror_path,
    validate_profile_prerequisites, versioned_head_mirror_path, versioned_schema_mirror_path,
};

struct TestEnv {
    store: MemoryObjectStore,
    log: MemoryLogDevice,
    transport: NoopTransport,
    clock: ManualClock,
    rng: std::sync::Mutex<rand::rngs::SmallRng>,
}

impl TestEnv {
    fn new() -> Self {
        use rand::SeedableRng;
        Self {
            store: MemoryObjectStore::new(Redundancy::MultiZone),
            log: MemoryLogDevice::new(),
            transport: NoopTransport,
            clock: ManualClock::new(0, 1_700_000_000_000_000),
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(0xD00D)),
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
        &self.transport
    }
    fn clock(&self) -> &Self::EnvClock {
        &self.clock
    }
    fn local_node_epoch(&self, _node_id: &str) -> Option<NonZeroU64> {
        Some(NonZeroU64::MIN)
    }
    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        let mut guard = self.rng.lock().unwrap();
        f(&mut guard)
    }
}

fn peer(id: &str, zone: &str, has_log_device: bool, draining: bool) -> DiscoveredPeer {
    let profiles = if has_log_device {
        vec![
            TierProfile::Object,
            TierProfile::MemoryObject,
            TierProfile::Full,
        ]
    } else {
        vec![TierProfile::Object, TierProfile::MemoryObject]
    };
    DiscoveredPeer {
        node_id: id.to_owned(),
        zone: zone.to_owned(),
        advertise_addr: format!("10.0.0.1:{}", 7000 + id.len()),
        incarnation: 10,
        heartbeat_seq: 1,
        capabilities: NodeCapabilities {
            log_device: if has_log_device { "local-file" } else { "none" }.to_owned(),
            memory_bytes: 8 * 1024 * 1024 * 1024,
            profiles,
            draining,
        },
        live: true,
        owned_partitions: 0,
    }
}

#[test]
fn should_mirror_path_follows_formats_spec_allow_and_deny_rules() {
    assert!(should_mirror_path("gen-1/partitions/p1/segments/e0001.seg"));
    assert!(should_mirror_path(
        "gen-1/partitions/p1/history/h-0001.json"
    ));
    assert!(should_mirror_path("gen-1/partitions/p1/sst/0001.sst"));
    assert!(should_mirror_path("gen-1/partitions/p1/manifests/m-00001"));
    assert!(should_mirror_path(
        "gen-1/catalog/ns/ks/routing/v-00001.json"
    ));
    assert!(should_mirror_path("gen-1/partitions/p1/pitr/0001.json"));
    assert!(should_mirror_path("gen-1/audit/20261228/01H.json"));
    assert!(should_mirror_path(
        "partitions/p1/degraded/e0001-s0001-e0002"
    ));
    assert!(should_mirror_path(
        "partitions/p1/head/v-00000000000000000005.json"
    ));
    assert!(should_mirror_path(
        "gen-1/catalog/ns/ks/schema/v-00000000000000000002-00000000000000000001.json"
    ));

    // Excluded volatile/mutable paths.
    assert!(!should_mirror_path("cluster/nodes/n1"));
    assert!(!should_mirror_path("gen-1/cluster/nodes/n1"));
    assert!(!should_mirror_path("gen-1/leases/compaction/p1"));
    assert!(!should_mirror_path("gen-1/consumers/c1/cursor"));
    assert!(!should_mirror_path("partitions/p1/fences/n1-e1-s1"));
    assert!(!should_mirror_path("gen-1/advice/n1/20261228T1200.json"));
    assert!(!should_mirror_path("partitions/p1/head"));
    assert!(!should_mirror_path("gen-1/catalog/ns/ks/schema.json"));
    assert!(!should_mirror_path("gen-1/catalog/ns/ks/routing/current"));
    assert!(!should_mirror_path("gen-1/partitions/p1/manifests/current"));
}

#[tokio::test]
async fn dual_upload_mirror_copies_immutable_and_versioned_snapshots_idempotently() {
    let primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let secondary = MemoryObjectStore::new(Redundancy::MultiZone);
    let mut mirror = DualUploadMirror::new();

    let sst_path = ObjectPath::parse("gen-1/partitions/p1/sst/0001.sst").unwrap();
    primary
        .put(&sst_path, Bytes::from_static(b"sst-bytes"), PutMode::Create)
        .await
        .unwrap();
    let liveness_path = ObjectPath::parse("cluster/nodes/n1").unwrap();

    assert!(mirror.enqueue_immutable(sst_path.clone()).unwrap());
    assert!(!mirror.enqueue_immutable(sst_path.clone()).unwrap());
    assert!(!mirror.enqueue_immutable(liveness_path).unwrap());
    assert!(
        mirror
            .enqueue_head_snapshot("p1", 7, Bytes::from_static(br#"{"revision":7}"#))
            .unwrap()
    );
    assert!(
        mirror
            .enqueue_schema_snapshot(2, "ns", "ks", 3, 2, Bytes::from_static(b"{}"))
            .unwrap()
    );

    let report = mirror.flush_all(&primary, &secondary).await;
    assert_eq!(report.uploaded, 3);
    assert_eq!(report.failed, 0);
    assert_eq!(report.remaining, 0);

    let mirrored_sst = secondary.get(&sst_path, None).await.unwrap();
    assert_eq!(mirrored_sst.bytes, Bytes::from_static(b"sst-bytes"));
    let head_v7 = versioned_head_mirror_path("p1", 7).unwrap();
    assert_eq!(
        secondary.get(&head_v7, None).await.unwrap().bytes,
        Bytes::from_static(br#"{"revision":7}"#)
    );
    let schema_v = versioned_schema_mirror_path(2, "ns", "ks", 3, 2).unwrap();
    assert_eq!(
        secondary.get(&schema_v, None).await.unwrap().bytes,
        Bytes::from_static(b"{}")
    );

    // Re-enqueueing an already mirrored immutable object succeeds idempotently.
    assert!(mirror.enqueue_immutable(sst_path).unwrap());
    let second = mirror.flush_all(&primary, &secondary).await;
    assert_eq!(second.uploaded, 0);
    assert_eq!(second.skipped_existing, 1);
    assert_eq!(second.remaining, 0);
    assert_eq!(mirror.stats().skipped_existing, 1);
}

#[test]
fn profile_seal_log_record_stle_and_feed_control_round_trip() {
    let record = LogRecord::ProfileSeal {
        from: TierProfile::Full,
        to: TierProfile::Object,
    };
    let encoded = record.encode().unwrap();
    assert_eq!(encoded.len(), 3);
    assert_eq!(LogRecord::decode(&encoded).unwrap(), record);

    assert!(
        LogRecord::ProfileSeal {
            from: TierProfile::Full,
            to: TierProfile::Full,
        }
        .encode()
        .is_err()
    );

    let entry = LogEntry {
        position: LogPosition(4),
        epoch: Epoch(2),
        payload: encoded,
    };
    let header = journal_frame_header(&entry, 11, Epoch(2)).unwrap();
    assert_eq!(header.kind, StleKind::ProfileSeal);
    let frame = stle_from_log_entry(11, StleKind::ProfileSeal, Epoch(2), 0, &entry).unwrap();
    assert!(!frame.is_empty());

    let decoded = decode_log_entry("p1", &entry, FeedImagePolicy::New).unwrap();
    assert_eq!(decoded, DecodedFeedEntry::Control);
}

#[test]
fn validate_profile_prerequisites_enforces_distinct_log_device_zones() {
    let stateless_only = vec![
        peer("n1", "az-a", false, false),
        peer("n2", "az-b", false, false),
    ];
    assert!(matches!(
        validate_profile_prerequisites(&stateless_only, TierProfile::Full, 2),
        Err(DrError::ProfilePrerequisites { .. })
    ));

    let single_zone = vec![
        peer("n1", "az-a", true, false),
        peer("n2", "az-a", true, false),
    ];
    assert!(matches!(
        validate_profile_prerequisites(&single_zone, TierProfile::Full, 2),
        Err(DrError::ProfilePrerequisites { .. })
    ));

    let two_zones = vec![
        peer("n1", "az-a", true, false),
        peer("n2", "az-b", true, false),
    ];
    assert_eq!(
        validate_profile_prerequisites(&two_zones, TierProfile::Full, 2)
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        validate_profile_prerequisites(&two_zones, TierProfile::Full, 3),
        Err(DrError::ProfilePrerequisites { .. })
    ));
}

async fn setup_active_doc_store(
    partition_id: &str,
) -> (TestEnv, PartitionDocumentStore, PartitionHead) {
    let env = TestEnv::new();
    let head =
        PartitionHead::initial(partition_id, "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(partition_id, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new("n1", head, token, replica).unwrap();
    let doc_store =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let (live_head, _) = load_head(env.primary_store(), partition_id).await.unwrap();
    (env, doc_store, live_head)
}

#[tokio::test]
async fn live_profile_switch_commits_seal_folds_and_rolls_forward_after_crash_r1() {
    let (env, mut doc_store, head) = setup_active_doc_store("p-migrate").await;
    doc_store
        .put(
            &env,
            PutRequest {
                key: Bytes::from_static(b"users/alice"),
                json: Bytes::from_static(br#"{"role":"admin"}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();

    let peers = vec![
        peer("n1", "az-a", true, false),
        peer("n2", "az-b", false, false),
    ];
    let plan = plan_profile_switch(&head, &peers, TierProfile::MemoryObject, 1).unwrap();
    assert_eq!(plan.partition_id, "p-migrate");
    assert_eq!(plan.from, TierProfile::Full);
    assert_eq!(plan.to, TierProfile::MemoryObject);
    assert_eq!(plan.followers, vec!["n2".to_owned()]);

    // Simulate crash immediately after committing ProfileSeal before fold/head CAS.
    let err = execute_profile_switch(
        &env,
        &mut doc_store,
        &plan,
        Some(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        DrError::SimulatedCrash(ProfileSwitchCrashPoint::AfterProfileSealBeforeFold)
    ));

    // ProfileSeal is durably in the log; head is still on Full.
    let seal = find_profile_seal(doc_store.owner().local_replica())
        .await
        .unwrap()
        .expect("profile seal recorded");
    assert_eq!(seal.1, TierProfile::Full);
    assert_eq!(seal.2, TierProfile::MemoryObject);
    let (pre_roll_head, _) = load_head(env.primary_store(), "p-migrate").await.unwrap();
    assert_eq!(pre_roll_head.tier_profile, TierProfile::Full);

    // Roll forward idempotently completes fold + head CAS preserving partition_id & monotonicity.
    let result = roll_forward_profile_switch(&env, Some(&mut doc_store), &plan, Some(seal.0))
        .await
        .unwrap();
    assert_eq!(result.head.partition_id, "p-migrate");
    assert_eq!(result.head.tier_profile, TierProfile::MemoryObject);
    assert_eq!(result.head.epoch, Epoch(head.epoch.0 + 1));
    assert!(result.folded_manifest_version.is_some());
    assert!(!result.head.degraded);

    // Calling roll-forward a second time is a pure idempotent no-op.
    let again = roll_forward_profile_switch(&env, None, &plan, Some(seal.0))
        .await
        .unwrap();
    assert_eq!(again.head, result.head);
}
