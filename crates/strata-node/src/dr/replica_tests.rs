//! Unit tests for read-only cross-region [`StandbyReadReplica`].

mod doubles;

use std::num::NonZeroU64;

use bytes::Bytes;
use doubles::{FixedClock, ReadOnlyCountingStore};
use strata_keys::{KeyElement, KeyspaceId, encode_tuple};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    Epoch, LogEntry, LogPosition, ObjectPath, ObjectStore, PutMode, Redundancy,
};

use crate::TierProfile;
use crate::archive::{ArchivePartition, SegmentBuilder, SegmentHeader};
use crate::catalog::{FeedImagePolicy, KeyspaceSchema, KeyspaceState};
use crate::coord::{PartitionHead, RetentionClass};
use crate::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    GetManyRequest, PreviousDocSnapshot, ScanComponent, ScanPattern, ScanRequest, TtlMode,
};
use crate::dr::{
    DrError, DualUploadMirror, StandbyReadReplica, StandbyReplicaConfig,
    versioned_head_mirror_path, versioned_schema_mirror_path,
};
use crate::repl::{DegradedSegment, LogRecord, STLE_VERSION_V1, StleHeader, StleKind, encode_stle};
use crate::sst::manifest::{ManifestScope, SstManifest, SstRef};
use crate::sst::{SstBuilder, SstRecord};

fn key(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).expect("encode key")
}

fn make_doc_entry(
    pos: u64,
    epoch: u64,
    hlc_us: u64,
    mutations: Vec<CommittedMutation>,
) -> LogEntry {
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: i64::try_from(hlc_us).unwrap_or(i64::MAX),
        mutations,
    };
    let payload = LogRecord::Data {
        payload: rec.encode().expect("encode doc record"),
    }
    .encode()
    .expect("encode log record");
    LogEntry {
        position: LogPosition(pos),
        epoch: Epoch(epoch),
        payload,
    }
}

async fn write_sst_manifest(
    store: &MemoryObjectStore,
    scope: &ManifestScope,
    manifest_ver: u64,
    applied_pos: u64,
    applied_hlc_us: u64,
    file_id: &str,
    records: &[SstRecord],
) -> (ObjectPath, ObjectPath) {
    let mut sst = SstBuilder::new();
    for rec in records {
        sst.add(rec).unwrap();
    }
    let sst_bytes = sst.finish().unwrap();
    let sst_path = scope.table_path("p0", file_id).unwrap();
    store
        .put(&sst_path, sst_bytes.clone(), PutMode::Create)
        .await
        .unwrap();
    let manifest_json = serde_json::json!({
        "generation": 1,
        "partition_id": "p0",
        "manifest_version": manifest_ver,
        "writer_epoch": 1,
        "applied_position": applied_pos,
        "applied_hlc_us": applied_hlc_us,
        "levels": [[SstRef {
            file_id: file_id.to_owned(),
            path: sst_path.clone(),
            size_bytes: sst_bytes.len() as u64,
            content_sha256: None,
            min_key: records.first().unwrap().key.clone(),
            max_key: records.last().unwrap().key.clone(),
            key_count: NonZeroU64::new(records.len() as u64).unwrap(),
            min_expires_at_us: None,
            source_partition_id: "p0".to_owned(),
        }]]
    });
    let manifest: SstManifest = serde_json::from_value(manifest_json).unwrap();
    let manifest_path = scope
        .manifest_path(NonZeroU64::new(manifest_ver).unwrap())
        .unwrap();
    store
        .put(
            &manifest_path,
            Bytes::from(serde_json::to_vec(&manifest).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();
    (sst_path, manifest_path)
}

async fn seed_sst_and_manifest(
    primary: &MemoryObjectStore,
    scope: &ManifestScope,
) -> (ObjectPath, ObjectPath) {
    write_sst_manifest(
        primary,
        scope,
        1,
        2,
        1_100_000,
        "01J00000000000000000000001",
        &[
            SstRecord {
                key: key(&["acme", "a"]),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(1),
                },
                value: Some(Bytes::from_static(br#"{"v":1,"tier":"gold"}"#)),
                updated_at_micros: 1_000_000,
                expiry: DocumentExpiry::NEVER,
            },
            SstRecord {
                key: key(&["acme", "b"]),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(2),
                },
                value: Some(Bytes::from_static(br#"{"v":2,"tier":"silver"}"#)),
                updated_at_micros: 1_100_000,
                expiry: DocumentExpiry::NEVER,
            },
        ],
    )
    .await
}

async fn seed_stsg_and_degraded(primary: &MemoryObjectStore) -> (ObjectPath, ObjectPath) {
    let delete_rec = make_doc_entry(
        3,
        1,
        2_000_000,
        vec![CommittedMutation::Delete {
            key: key(&["acme", "b"]),
            reason: DeleteReason::Write,
            previous: PreviousDocSnapshot {
                json: Bytes::from_static(br#"{"v":2,"tier":"silver"}"#),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(2),
                },
                updated_at_micros: 1_100_000,
                expiry: DocumentExpiry::NEVER,
            },
        }],
    );
    let ttl_rec = make_doc_entry(
        4,
        1,
        2_500_000,
        vec![CommittedMutation::Put {
            key: key(&["acme", "c"]),
            new_json: Bytes::from_static(br#"{"v":3,"tier":"gold"}"#),
            previous: None,
            expiry: DocumentExpiry {
                ttl_mode: TtlMode::Duration,
                ttl_s: 1,
                expires_at_us: 3_000_000,
            },
        }],
    );
    let pid = ArchivePartition::parse("p0").unwrap();
    let mut seg_builder = SegmentBuilder::new(SegmentHeader {
        node_epoch: 1,
        sequence: 1,
        created_at_ms: 2_500,
    })
    .unwrap();
    for entry in [&delete_rec, &ttl_rec] {
        let hdr = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: pid.frame_id(),
            epoch: entry.epoch,
            position: entry.position,
            hlc_us: 2_500_000,
            prev_epoch: Epoch(1),
        };
        let frame = encode_stle(&hdr, &entry.payload).unwrap();
        seg_builder.push(Epoch(1), &frame).unwrap();
    }
    let seg_path = ObjectPath::parse("gen-1/standard/n1-e1/segments/000000000001.stsg").unwrap();
    primary
        .put(&seg_path, seg_builder.finish(), PutMode::Create)
        .await
        .unwrap();

    let degraded_rec = make_doc_entry(
        5,
        1,
        2_800_000,
        vec![CommittedMutation::Put {
            key: key(&["beta", "d"]),
            new_json: Bytes::from_static(br#"{"v":4,"tier":"gold"}"#),
            previous: None,
            expiry: DocumentExpiry::NEVER,
        }],
    );
    let deg = DegradedSegment {
        partition_id: "p0".to_owned(),
        epoch: Epoch(1),
        entries: vec![degraded_rec],
    };
    let deg_path = ObjectPath::parse("partitions/p0/degraded/e1-5-5.json").unwrap();
    primary
        .put(
            &deg_path,
            Bytes::from(serde_json::to_vec(&deg).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();
    (seg_path, deg_path)
}

async fn mirror_all_fixture_objects(
    primary: &MemoryObjectStore,
    secondary: &MemoryObjectStore,
    paths: &[&ObjectPath],
) {
    let mut mirror = DualUploadMirror::default();
    for p in paths {
        mirror.enqueue_immutable((*p).clone()).unwrap();
    }
    let head = PartitionHead::initial(
        "p0".to_owned(),
        "n1".to_owned(),
        ["n1".to_owned()].into_iter().collect(),
        1,
    )
    .unwrap();
    mirror
        .enqueue_head_snapshot(
            "p0",
            head.revision,
            Bytes::from(serde_json::to_vec(&head).unwrap()),
        )
        .unwrap();
    let schema = KeyspaceSchema {
        generation: NonZeroU64::MIN,
        keyspace_id: KeyspaceId::new(1).unwrap(),
        namespace: "default".to_owned(),
        keyspace: "orders".to_owned(),
        schema_version: NonZeroU64::MIN,
        state_version: NonZeroU64::MIN,
        state: KeyspaceState::Active,
        purge_after_ms: None,
        tier_profile: TierProfile::Full,
        retention_class: RetentionClass::Standard,
        key_levels: vec![],
        group_depth: 0,
        max_group_bytes: None,
        feed_images: FeedImagePolicy::NewAndOld,
        default_ttl_s: None,
        indexes: vec![],
        updated_at_ms: 2_800,
    };
    mirror
        .enqueue_schema_snapshot(
            1,
            "default",
            "orders",
            1,
            1,
            Bytes::from(serde_json::to_vec(&schema).unwrap()),
        )
        .unwrap();
    let report = mirror.flush_all(primary, secondary).await;
    assert_eq!(report.failed, 0);
    assert!(
        secondary
            .head(&versioned_head_mirror_path("p0", 1).unwrap())
            .await
            .is_ok()
    );
    assert!(
        secondary
            .head(&versioned_schema_mirror_path(1, "default", "orders", 1, 1).unwrap())
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn standby_replica_replays_sst_stsg_and_degraded_strictly_read_only() {
    let primary = MemoryObjectStore::new(Redundancy::MultiZone);
    let secondary = MemoryObjectStore::new(Redundancy::MultiZone);
    let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
    let (sst_path, manifest_path) = seed_sst_and_manifest(&primary, &scope).await;
    let (seg_path, deg_path) = seed_stsg_and_degraded(&primary).await;
    mirror_all_fixture_objects(
        &primary,
        &secondary,
        &[&sst_path, &manifest_path, &seg_path, &deg_path],
    )
    .await;

    let ro_secondary = ReadOnlyCountingStore::new(secondary);
    let clock = FixedClock::new(2_900_000);
    let mut cfg = StandbyReplicaConfig::new(1, "p0");
    cfg.default_max_staleness_ms = Some(500);
    cfg.active_region_hint = Some("https://us-east.strata.internal:7000".to_owned());
    let mut replica = StandbyReadReplica::new(cfg);

    let sync = replica.poll_once(&ro_secondary, &clock).await.unwrap();
    assert!(sync.head_updated);
    assert_eq!(sync.schemas_updated, 1);
    assert_eq!(sync.manifests_applied, 1);
    assert_eq!(sync.segments_applied, 2);
    assert_eq!(sync.applied_position, LogPosition(5));
    assert_eq!(sync.applied_hlc_us, 2_800_000);
    assert_eq!(sync.replication_lag_us, 100_000);
    assert_eq!(
        ro_secondary.write_ops(),
        0,
        "replica must never write to secondary store"
    );

    assert_replica_queries(&replica, &clock);
}

fn assert_replica_queries(replica: &StandbyReadReplica, clock: &FixedClock) {
    assert!(
        replica
            .get(&key(&["acme", "a"]), 2_900_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .get(&key(&["acme", "b"]), 2_900_000, None)
            .unwrap()
            .is_none()
    );
    assert!(
        replica
            .get(&key(&["acme", "c"]), 2_900_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .get(&key(&["beta", "d"]), 2_900_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .get(&key(&["acme", "c"]), 3_100_000, None)
            .unwrap()
            .is_none()
    );

    let gm = replica
        .get_many_request(
            &GetManyRequest {
                keys: vec![key(&["acme", "a"]), key(&["beta", "d"])],
                filter_cel: Some("doc.v >= 4".to_owned()),
            },
            2_900_000,
            None,
        )
        .unwrap();
    assert!(gm.entries[0].document.is_none());
    assert!(gm.entries[1].document.is_some());

    let page = replica
        .scan(
            &ScanRequest {
                pattern: ScanPattern {
                    components: vec![ScanComponent::Exact(KeyElement::str("acme"))],
                },
                total_levels: 2,
                limit: 10,
                page_token: None,
                reverse: false,
                include_metrics: true,
                filter_cel: Some(r#"doc.tier == "gold""#.to_owned()),
            },
            2_900_000,
            None,
        )
        .unwrap();
    assert_eq!(page.documents.len(), 2);

    clock.set_wall_us(4_000_000);
    let err = replica
        .get(&key(&["acme", "a"]), 4_000_000, None)
        .unwrap_err();
    assert!(matches!(
        err,
        DrError::ReplicaStale {
            lag_ms: 1200,
            max_staleness_ms: 500
        }
    ));

    let ro_err = replica.read_only_error();
    assert!(matches!(
        ro_err,
        DrError::ReadOnlyReplica {
            active_region_hint: Some(ref hint)
        } if hint == "https://us-east.strata.internal:7000"
    ));
}

#[tokio::test]
async fn compacted_manifest_purges_superseded_omitted_keys_without_zombie_resurrection() {
    let secondary = MemoryObjectStore::new(Redundancy::MultiZone);
    let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
    let _ = seed_sst_and_manifest(&secondary, &scope).await;

    let clock = FixedClock::new(2_000_000);
    let mut replica = StandbyReadReplica::new(StandbyReplicaConfig::new(1, "p0"));
    replica.poll_once(&secondary, &clock).await.unwrap();
    assert!(
        replica
            .get(&key(&["acme", "a"]), 2_000_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .get(&key(&["acme", "b"]), 2_000_000, None)
            .unwrap()
            .is_some()
    );

    // Publish compacted manifest v2 at pos 10 containing ONLY `acme/a` (`acme/b` deleted & GC'd).
    let _ = write_sst_manifest(
        &secondary,
        &scope,
        2,
        10,
        2_000_000,
        "01J00000000000000000000002",
        &[SstRecord {
            key: key(&["acme", "a"]),
            version: DocumentVersion {
                epoch: Epoch(1),
                position: LogPosition(1),
            },
            value: Some(Bytes::from_static(br#"{"v":1}"#)),
            updated_at_micros: 1_000_000,
            expiry: DocumentExpiry::NEVER,
        }],
    )
    .await;

    let report = replica.poll_once(&secondary, &clock).await.unwrap();
    assert_eq!(report.manifests_applied, 1);
    assert!(
        replica
            .get(&key(&["acme", "a"]), 2_000_000, None)
            .unwrap()
            .is_some()
    );
    assert!(
        replica
            .get(&key(&["acme", "b"]), 2_000_000, None)
            .unwrap()
            .is_none(),
        "key omitted by newer compacted manifest must not resurrect as a zombie"
    );
}
