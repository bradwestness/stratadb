//! Unit tests for immutable audit log, rolling-upgrade gate, scrub, PITR/cluster restore,
//! and break-glass `UnsafeRecover`.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_substrate::memory::{ManualClock, MemoryLogDevice, MemoryObjectStore, NoopTransport};
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, PutMode, Redundancy};

use crate::coord::{PartitionHead, create_head, load_head};
use crate::doc::{DocStoreConfig, PartitionDocumentStore, PutRequest};
use crate::dr::DualUploadMirror;
use crate::repl::{PartitionOwner, ReplicaState};

use super::OpsError;
use super::admin::{
    UpgradeGate, is_automation_paused, scrub_partition, set_upgrade_gate, unsafe_recover_head,
};
use super::audit::{AuditAction, AuditActor, AuditRecord, audit_day_string, list_audit_records};
use super::restore::{restore_cluster_from_secondary, restore_to_point};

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
            clock: ManualClock::new(0, 1_766_966_400_000_000), // 2025-12-29T00:00:00Z
            rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(0xA0D1)),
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
        let mut g = self.rng.lock().unwrap();
        f(&mut g)
    }
}

async fn open_doc_store(env: &TestEnv, pid: &str) -> PartitionDocumentStore {
    let head = PartitionHead::initial(pid, "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new("n1", head, token, replica).unwrap();
    PartitionDocumentStore::open_and_activate(owner, env, DocStoreConfig::default())
        .await
        .unwrap()
}

#[test]
fn audit_day_string_formats_utc_calendar_dates() {
    assert_eq!(audit_day_string(0), "19700101");
    assert_eq!(audit_day_string(1_700_000_000_000_000), "20231114");
    assert_eq!(audit_day_string(1_766_966_400_000_000), "20251229");
}

#[tokio::test]
async fn upgrade_gate_and_immutable_audit_records_round_trip() {
    let env = TestEnv::new();
    assert!(!is_automation_paused(env.primary_store(), 1).await.unwrap());

    let gate = UpgradeGate {
        paused: true,
        target_version: "0.2.0".to_owned(),
        updated_at_us: env.clock().wall().0,
        reason: "rolling upgrade window".to_owned(),
    };
    let actor = AuditActor::new("ops@example.com", Some("cli".to_owned()));
    let path = set_upgrade_gate(env.primary_store(), 1, &gate, actor)
        .await
        .unwrap();
    assert!(path.as_str().starts_with("gen-1/audit/20251229/"));
    assert!(is_automation_paused(env.primary_store(), 1).await.unwrap());

    let records = list_audit_records(env.primary_store(), 1, Some("20251229"), 10)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].action, AuditAction::UpgradeGateChanged);
    assert_eq!(records[0].actor.sub, "ops@example.com");
}

#[tokio::test]
async fn scrub_partition_verifies_folded_ssts_and_detects_corruption() {
    let env = TestEnv::new();
    let mut store = open_doc_store(&env, "p-scrub").await;
    store
        .put(
            &env,
            PutRequest {
                key: Bytes::from_static(b"k1"),
                json: Bytes::from_static(br#"{"ok":true}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let fold = store.capture_fold().expect("dirty fold");
    let snap = fold.publish(&env).await.unwrap().expect("manifest");
    let sst_path = snap.manifest.unwrap().levels[0][0].path.clone();

    let clean = scrub_partition(
        &env,
        NonZeroU64::MIN,
        "p-scrub",
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert_eq!(clean.ssts_checked, 1);
    assert!(clean.bytes_checked > 0);
    assert_eq!(clean.issues, Vec::<String>::new());

    // Corrupt the SST payload in object storage and verify scrub reports it cleanly.
    let sst_meta = env.primary_store().head(&sst_path).await.unwrap();
    env.primary_store()
        .put(
            &sst_path,
            Bytes::from_static(b"corrupt-sst"),
            PutMode::Update(sst_meta.token),
        )
        .await
        .unwrap();
    let dirty = scrub_partition(
        &env,
        NonZeroU64::MIN,
        "p-scrub",
        AuditActor::local_operator(),
    )
    .await
    .unwrap();
    assert_eq!(dirty.ssts_checked, 1);
    assert_ne!(dirty.issues.len(), 0);
}

#[tokio::test]
async fn restore_cluster_from_secondary_recovers_latest_heads_schemas_and_ssts() {
    let primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let secondary = MemoryObjectStore::new(Redundancy::MultiZone);
    let mut mirror = DualUploadMirror::new();

    let sst = ObjectPath::parse("gen-1/partitions/p1/sst/0001.sst").unwrap();
    primary
        .put(&sst, Bytes::from_static(b"sst-payload"), PutMode::Create)
        .await
        .unwrap();
    mirror.enqueue_immutable(sst.clone()).unwrap();
    mirror
        .enqueue_head_snapshot("p1", 1, Bytes::from_static(br#"{"rev":1}"#))
        .unwrap();
    mirror
        .enqueue_head_snapshot("p1", 4, Bytes::from_static(br#"{"rev":4}"#))
        .unwrap();
    mirror
        .enqueue_schema_snapshot(
            1,
            "default",
            "orders",
            2,
            1,
            Bytes::from_static(br#"{"v":2}"#),
        )
        .unwrap();
    mirror.flush_all(&primary, &secondary).await;

    let recovered_primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let report = restore_cluster_from_secondary(
        &recovered_primary,
        &secondary,
        1,
        1_766_966_400_000_000,
        false,
        AuditActor::local_operator(),
        "regional failover drill",
    )
    .await
    .unwrap();
    assert_eq!(report.restored_heads, 1);
    assert_eq!(report.restored_schemas, 1);
    assert_eq!(report.copied_objects, 1);

    let head = recovered_primary
        .get(&ObjectPath::parse("partitions/p1/head").unwrap(), None)
        .await
        .unwrap();
    assert_eq!(head.bytes, Bytes::from_static(br#"{"rev":4}"#));
    let schema = recovered_primary
        .get(
            &ObjectPath::parse("gen-1/keyspaces/default/orders/schema.json").unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(schema.bytes, Bytes::from_static(br#"{"v":2}"#));
    assert_eq!(
        recovered_primary.get(&sst, None).await.unwrap().bytes,
        Bytes::from_static(b"sst-payload")
    );
}

#[tokio::test]
async fn restore_cluster_normalizes_legacy_catalog_prefix_and_fails_closed_on_conflicting_head() {
    let secondary = MemoryObjectStore::new(Redundancy::MultiZone);
    let legacy_schema = ObjectPath::parse(
        "gen-1/catalog/app/items/schema/v-00000000000000000001-00000000000000000001.json",
    )
    .unwrap();
    secondary
        .put(
            &legacy_schema,
            Bytes::from_static(br#"{"legacy":true}"#),
            PutMode::Create,
        )
        .await
        .unwrap();

    let head_backup = PartitionHead::initial(
        "p0",
        "n1",
        std::collections::BTreeSet::from(["n1".to_owned()]),
        10,
    )
    .unwrap();
    let head_v1 = ObjectPath::parse("partitions/p0/head/v-00000000000000000001.json").unwrap();
    secondary
        .put(
            &head_v1,
            Bytes::from(serde_json::to_vec(&head_backup).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    // 1. Conflicting non-older existing bootstrap head fails closed instead of silently skipping.
    let conflicting_primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let local_bootstrap = PartitionHead::initial(
        "p0",
        "n2",
        std::collections::BTreeSet::from(["n2".to_owned()]),
        10,
    )
    .unwrap();
    conflicting_primary
        .put(
            &ObjectPath::parse("partitions/p0/head").unwrap(),
            Bytes::from(serde_json::to_vec(&local_bootstrap).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();
    let err = restore_cluster_from_secondary(
        &conflicting_primary,
        &secondary,
        1,
        1_766_966_400_000_000,
        false,
        AuditActor::local_operator(),
        "must reject conflicting head",
    )
    .await
    .unwrap_err();
    assert!(matches!(err, OpsError::HeadCasConflict(_)));

    // 2. Clean primary restores legacy catalog/ schema to canonical keyspaces/ prefix.
    let clean_primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let report = restore_cluster_from_secondary(
        &clean_primary,
        &secondary,
        1,
        1_766_966_400_000_000,
        false,
        AuditActor::local_operator(),
        "legacy normalize",
    )
    .await
    .unwrap();
    assert_eq!(report.restored_heads, 1);
    assert_eq!(report.restored_schemas, 1);
    assert_eq!(
        clean_primary
            .get(
                &ObjectPath::parse("gen-1/keyspaces/app/items/schema.json").unwrap(),
                None
            )
            .await
            .unwrap()
            .bytes,
        Bytes::from_static(br#"{"legacy":true}"#)
    );
}

#[tokio::test]
async fn restore_to_point_and_unsafe_recover_enforce_reasons_and_emit_audit_records() {
    let env = TestEnv::new();
    let target_env = TestEnv::new();
    let mut source = open_doc_store(&env, "p-src").await;
    let mut target = open_doc_store(&target_env, "p-dst").await;

    let k_before = encode_tuple(&[KeyElement::str("before")]).unwrap();
    let k_after = encode_tuple(&[KeyElement::str("after")]).unwrap();

    source
        .put(
            &env,
            PutRequest {
                key: k_before.clone(),
                json: Bytes::from_static(br#"{"v":1}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let cut_ts = env.clock().wall().0;
    env.clock.advance(std::time::Duration::from_secs(10));
    source
        .put(
            &env,
            PutRequest {
                key: k_after.clone(),
                json: Bytes::from_static(br#"{"v":2}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();

    let pitr = restore_to_point(
        &env,
        &target_env,
        1,
        &mut source,
        &mut target,
        cut_ts,
        AuditActor::local_operator(),
        "accidental bulk overwrite",
    )
    .await
    .unwrap();
    assert_eq!(pitr.restored_documents, 1);
    assert_eq!(pitr.skipped_after_target, 1);
    assert!(target.get(&target_env, &k_before).await.unwrap().is_some());
    assert!(target.get(&target_env, &k_after).await.unwrap().is_none());

    // UnsafeRecover rejects empty reason.
    assert!(matches!(
        unsafe_recover_head(&env, 1, "p-src", "n2", "   ", AuditActor::local_operator()).await,
        Err(OpsError::InvalidArgument(_))
    ));

    let rec = unsafe_recover_head(
        &env,
        1,
        "p-src",
        "n2",
        "double-AZ disk loss break-glass",
        AuditActor::new("sre@example.com", None),
    )
    .await
    .unwrap();
    assert_eq!(rec.previous_epoch, 1);
    assert_eq!(rec.new_epoch, 2);
    assert_eq!(rec.new_owner, "n2");
    let (head, _) = load_head(env.primary_store(), "p-src").await.unwrap();
    assert_eq!(head.epoch.0, 2);
    assert_eq!(head.owner, "n2");

    let audits = list_audit_records(env.primary_store(), 1, None, 20)
        .await
        .unwrap();
    assert!(
        audits
            .iter()
            .any(|r| r.action == AuditAction::RestoreToPoint)
    );
    assert!(
        audits
            .iter()
            .any(|r| r.action == AuditAction::UnsafeRecover)
    );
    assert_eq!(
        AuditRecord::deterministic_id(10, 1),
        "00000000000000000010-00000001"
    );
}
