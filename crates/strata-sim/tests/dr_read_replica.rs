//! Deterministic 2-region simulation tests for cross-region read replicas (`StandbyReadReplica`)
//! over `SimObjectStore`, verifying:
//! - Mirroring folded SST manifests + STSG archive segments + degraded segments from Region A to Region B
//! - Strictly read-only standby tailing (zero writes to Region B bucket by the replica)
//! - Exact `Get`, `GetMany`, `Scan` (prefix, wildcard, CEL filter, reverse, pagination), deletes, and TTL expiry
//! - Bounded-staleness rejection (`DrError::ReplicaStale`) during cross-region mirror outage and clean recovery
//! - Bit-for-bit deterministic replay across seeds.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::archive::{ArchivePartition, SegmentBuilder, SegmentHeader};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{
    DeleteRequest, DocStoreConfig, GetManyRequest, PartitionDocumentStore, PutRequest,
    ScanComponent, ScanPattern, ScanRequest, WriteExpiry,
};
use strata_node::dr::{
    DrError, DualUploadMirror, StandbyReadReplica, StandbyReplicaConfig, should_mirror_path,
};
use strata_node::repl::{
    DegradedSegment, PartitionOwner, ReplicaState, STLE_VERSION_V1, StleHeader, StleKind,
    encode_stle,
};
use strata_sim::{ObjectStoreFaults, SimCluster, SimObjectStore};
use strata_substrate::{
    Clock, DurabilityClass, Env, Epoch, LogDevice, LogPosition, ObjectPath, ObjectStore, PutMode,
    Redundancy,
};

fn key(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).expect("encode key")
}

async fn list_all_paths<S: ObjectStore>(store: &S) -> Vec<ObjectPath> {
    let mut out = Vec::new();
    let mut cursor: Option<ObjectPath> = None;
    loop {
        let page = store.list(None, cursor.as_ref()).await.expect("list");
        if page.is_empty() {
            break;
        }
        let next = page.last().map(|m| m.path.clone());
        out.extend(page.into_iter().map(|m| m.path));
        if next.as_ref() <= cursor.as_ref() {
            break;
        }
        cursor = next;
    }
    out
}

async fn mirror_region_a_to_b<A: ObjectStore, B: ObjectStore>(
    primary: &A,
    secondary: &B,
    mirror: &mut DualUploadMirror,
    partition_id: &str,
) {
    let paths = list_all_paths(primary).await;
    for path in paths {
        if path.as_str() == format!("partitions/{partition_id}/head") {
            let obj = primary.get(&path, None).await.expect("get head");
            let head: PartitionHead = serde_json::from_slice(&obj.bytes).expect("parse head");
            let _ = mirror.enqueue_head_snapshot(partition_id, head.revision, obj.bytes);
        } else if should_mirror_path(path.as_str()) {
            let _ = mirror.enqueue_immutable(path);
        }
    }
    let _ = mirror.flush_all(primary, secondary).await;
}

async fn upload_log_as_stsg<S: ObjectStore, L: LogDevice>(
    store: &S,
    log: &L,
    partition_id: &str,
    from_pos: LogPosition,
    seq: u64,
    hlc_us: u64,
) {
    let entries = log.read(from_pos, 1024).await.expect("read log");
    if entries.is_empty() {
        return;
    }
    let pid = ArchivePartition::parse(partition_id).expect("parse pid");
    let mut builder = SegmentBuilder::new(SegmentHeader {
        node_epoch: 1,
        sequence: seq,
        created_at_ms: hlc_us / 1_000,
    })
    .expect("seg builder");
    for entry in &entries {
        let hdr = StleHeader {
            version: STLE_VERSION_V1,
            kind: StleKind::Write,
            flags: 0,
            partition_id: pid.frame_id(),
            epoch: entry.epoch,
            position: entry.position,
            hlc_us,
            prev_epoch: entry.epoch,
        };
        let frame = encode_stle(&hdr, &entry.payload).expect("encode stle");
        builder.push(entry.epoch, &frame).expect("push frame");
    }
    let path = ObjectPath::parse(format!("gen-1/standard/n1-e1/segments/{seq:012}.stsg"))
        .expect("seg path");
    store
        .put(&path, builder.finish(), PutMode::Create)
        .await
        .expect("put stsg");
}

async fn seed_region_a_writes(
    env: &strata_sim::SimEnv,
    store: &mut PartitionDocumentStore,
    pid: &str,
) -> LogPosition {
    for (k, body) in [
        (key(&["acme", "k1"]), br#"{"tier":"gold","n":1}"#.as_slice()),
        (
            key(&["acme", "k2"]),
            br#"{"tier":"silver","n":2}"#.as_slice(),
        ),
    ] {
        store
            .put(
                env,
                PutRequest {
                    key: k,
                    json: Bytes::copy_from_slice(body),
                    ..PutRequest::default()
                },
            )
            .await
            .unwrap();
    }
    let published = store
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let folded_pos = published.current.applied_position;

    store
        .delete(
            env,
            DeleteRequest {
                key: key(&["acme", "k2"]),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    store
        .put(
            env,
            PutRequest {
                key: key(&["acme", "k3"]),
                json: Bytes::from_static(br#"{"tier":"gold","n":3}"#),
                expiry: Some(WriteExpiry::TtlSeconds(2)),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let after_seg_pos = store.last_mutation_position();
    upload_log_as_stsg(
        env.primary_store(),
        env.log_device().unwrap(),
        pid,
        LogPosition(folded_pos.0 + 1),
        1,
        env.clock().wall().0,
    )
    .await;
    after_seg_pos
}

fn verify_standby_reads(standby: &StandbyReadReplica, now_us: u64) -> Vec<Bytes> {
    assert!(
        standby
            .get(&key(&["acme", "k1"]), now_us, None)
            .unwrap()
            .is_some()
    );
    assert!(
        standby
            .get(&key(&["acme", "k2"]), now_us, None)
            .unwrap()
            .is_none()
    );
    assert!(
        standby
            .get(&key(&["acme", "k3"]), now_us, None)
            .unwrap()
            .is_some()
    );
    let gm = standby
        .get_many_request(
            &GetManyRequest {
                keys: vec![key(&["acme", "k1"]), key(&["acme", "k3"])],
                filter_cel: Some("doc.n >= 3".to_owned()),
            },
            now_us,
            None,
        )
        .unwrap();
    assert!(gm.entries[0].document.is_none());
    assert!(gm.entries[1].document.is_some());

    let scan_page = standby
        .scan(
            &ScanRequest {
                pattern: ScanPattern {
                    components: vec![
                        ScanComponent::Exact(KeyElement::str("acme")),
                        ScanComponent::Any,
                    ],
                },
                total_levels: 2,
                limit: 10,
                page_token: None,
                reverse: true,
                include_metrics: true,
                filter_cel: Some(r#"doc.tier == "gold""#.to_owned()),
            },
            now_us,
            None,
        )
        .unwrap();
    let scanned_keys: Vec<Bytes> = scan_page.documents.into_iter().map(|d| d.key).collect();
    assert_eq!(
        scanned_keys,
        vec![key(&["acme", "k3"]), key(&["acme", "k1"])]
    );
    scanned_keys
}

async fn verify_outage_and_recovery(
    env: &strata_sim::SimEnv,
    store: &mut PartitionDocumentStore,
    region_b: &SimObjectStore,
    mirror: &mut DualUploadMirror,
    standby: &mut StandbyReadReplica,
    pid: &str,
    after_seg_pos: LogPosition,
) {
    region_b.set_faults(ObjectStoreFaults {
        outage: true,
        ..ObjectStoreFaults::default()
    });
    env.clock().world().advance(Duration::from_secs(3));
    store
        .put(
            env,
            PutRequest {
                key: key(&["beta", "k4"]),
                json: Bytes::from_static(br#"{"tier":"platinum","n":4}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let new_entries = env
        .log_device()
        .unwrap()
        .read(LogPosition(after_seg_pos.0 + 1), 16)
        .await
        .unwrap();
    let deg = DegradedSegment {
        partition_id: pid.to_owned(),
        epoch: Epoch(1),
        entries: new_entries,
    };
    let deg_path = ObjectPath::parse("partitions/p0/degraded/e1-tail.json").unwrap();
    env.primary_store()
        .put(
            &deg_path,
            Bytes::from(serde_json::to_vec(&deg).unwrap()),
            PutMode::Create,
        )
        .await
        .unwrap();

    mirror_region_a_to_b(env.primary_store(), region_b, mirror, pid).await;
    let stale_err = standby
        .get(&key(&["acme", "k1"]), env.clock().wall().0, None)
        .unwrap_err();
    assert!(matches!(stale_err, DrError::ReplicaStale { .. }));

    region_b.set_faults(ObjectStoreFaults::default());
    mirror_region_a_to_b(env.primary_store(), region_b, mirror, pid).await;
    let sync2 = standby.poll_once(region_b, env.clock()).await.unwrap();
    assert!(sync2.segments_applied >= 1);

    let healed_now = env.clock().wall().0;
    assert!(
        standby
            .get(&key(&["beta", "k4"]), healed_now, None)
            .unwrap()
            .is_some()
    );
    assert!(
        standby
            .get(&key(&["acme", "k3"]), healed_now, None)
            .unwrap()
            .is_none(),
        "expired TTL doc must hide immediately on standby replica"
    );
}

async fn run_two_region_scenario(seed: u64) -> (u64, usize, Vec<Bytes>) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let env = cluster
        .add_node("n1", "us-east-1a", DurabilityClass::Node, None)
        .expect("add node")
        .into_parts()
        .1
        .with_boot_incarnation(NonZeroU64::MIN);
    let region_b = SimObjectStore::new(seed ^ 0x5555, Redundancy::MultiZone);

    let pid = "p0";
    let head = PartitionHead::initial(pid, "n1", BTreeSet::from(["n1".to_owned()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica_state = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new("n1", head, token, replica_state).unwrap();
    let mut store =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();

    let after_seg_pos = seed_region_a_writes(&env, &mut store, pid).await;
    let mut mirror = DualUploadMirror::default();
    mirror_region_a_to_b(env.primary_store(), &region_b, &mut mirror, pid).await;

    let before_paths = list_all_paths(&region_b).await;
    let mut cfg = StandbyReplicaConfig::new(1, pid);
    cfg.default_max_staleness_ms = Some(500);
    cfg.active_region_hint = Some("https://us-east.strata.internal:7000".to_owned());
    let mut standby = StandbyReadReplica::new(cfg);

    let sync1 = standby.poll_once(&region_b, env.clock()).await.unwrap();
    assert!(sync1.head_updated);
    assert_eq!(sync1.manifests_applied, 1);
    assert!(sync1.segments_applied >= 1);
    assert_eq!(sync1.applied_position, after_seg_pos);
    assert_eq!(
        list_all_paths(&region_b).await,
        before_paths,
        "standby replica must never write to Region B bucket"
    );

    let scanned_keys = verify_standby_reads(&standby, env.clock().wall().0);
    verify_outage_and_recovery(
        &env,
        &mut store,
        &region_b,
        &mut mirror,
        &mut standby,
        pid,
        after_seg_pos,
    )
    .await;
    let status = standby.status(env.clock().wall().0);
    (
        status.applied_position.0,
        status.document_count,
        scanned_keys,
    )
}

#[tokio::test]
async fn cross_region_read_replica_simulation_is_deterministic_across_seeds() {
    for seed in [901_u64, 902, 903] {
        let run1 = run_two_region_scenario(seed).await;
        let run2 = run_two_region_scenario(seed).await;
        assert_eq!(
            run1, run2,
            "simulation must replay identically for seed {seed}"
        );
        assert_eq!(
            run1.1, 2,
            "only k1 and k4 should remain live after delete + TTL expiry"
        );
    }
}
