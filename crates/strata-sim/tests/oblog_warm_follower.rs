//! Deterministic simulation tests for `OblogFollower` SST base pruning (`C3`) and
//! `select_oblog_takeover_order` warm-follower priority (`O2`).

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::coord::{
    LivenessRecord, NodeCapabilities, PartitionHead, RetentionClass, create_head,
};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    PreviousDocSnapshot, ScanPattern, ScanRequest,
};
use strata_node::oblog::{
    OblogConfig, OblogFollower, OblogOwner, scan_overlay_and_sst, select_oblog_takeover_order,
};
use strata_node::sst::manifest::ManifestScope;
use strata_sim::{SimEnv, SimObjectStore};
use strata_substrate::{Env, Epoch, LogPosition, Redundancy};

const GEN: NonZeroU64 = NonZeroU64::MIN;
const PART_ID: &str = "0000000000000009";

fn start_clock_driver(
    store: &Arc<SimObjectStore>,
) -> (Arc<AtomicBool>, tokio::task::JoinHandle<()>) {
    let driver_store = Arc::clone(store);
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = tokio::spawn(async move {
        while !flag.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            driver_store
                .world_clock()
                .advance(Duration::from_millis(30));
            tokio::task::yield_now().await;
        }
    });
    (stop, handle)
}

fn make_liveness(node_id: &str, warm_following: Vec<String>) -> LivenessRecord {
    LivenessRecord {
        node_id: node_id.to_owned(),
        zone: "az-a".to_owned(),
        advertise_addr: format!("http://{node_id}:9000"),
        incarnation: 1,
        heartbeat_seq: 1,
        write_nonce: 1,
        wall_us: 1_000_000,
        renewed_at_ms: 1_000,
        capabilities: NodeCapabilities::stateless(1024 * 1024),
        degraded_owned: Vec::new(),
        degraded_owned_truncated: false,
        oblog_owned: Vec::new(),
        oblog_owned_truncated: false,
        warm_following,
    }
}

fn put_payload(key: Bytes, json: &str, now_us: i64) -> Bytes {
    DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Put {
            key,
            new_json: Bytes::from(json.as_bytes().to_vec()),
            previous: None,
            expiry: DocumentExpiry::default(),
        }],
    }
    .encode()
    .unwrap()
}

fn delete_payload(key: Bytes, now_us: i64) -> Bytes {
    DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Delete {
            key,
            previous: PreviousDocSnapshot {
                json: Bytes::from_static(br#"{"v":1}"#),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(1),
                },
                updated_at_micros: 1_000,
                expiry: DocumentExpiry::default(),
            },
            reason: DeleteReason::Write,
        }],
    }
    .encode()
    .unwrap()
}

#[test]
fn select_oblog_takeover_order_prioritizes_head_followers_then_warm_following() {
    let head = PartitionHead::initial_stateless(
        PART_ID.to_owned(),
        "n-dead".to_owned(),
        NonZeroU64::new(1).unwrap(),
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec!["n-head-follower".to_owned()],
        1,
    )
    .unwrap();

    let mut live = BTreeMap::new();
    live.insert("n-cold-a".to_owned(), make_liveness("n-cold-a", vec![]));
    live.insert(
        "n-warm-z".to_owned(),
        make_liveness("n-warm-z", vec![PART_ID.to_owned()]),
    );
    live.insert(
        "n-head-follower".to_owned(),
        make_liveness("n-head-follower", vec![]),
    );
    live.insert(
        "n-warm-b".to_owned(),
        make_liveness("n-warm-b", vec![PART_ID.to_owned()]),
    );
    live.insert(
        "n-dead".to_owned(),
        make_liveness("n-dead", vec![PART_ID.to_owned()]),
    );

    let order = select_oblog_takeover_order(&head, &live);
    assert_eq!(
        order,
        vec![
            "n-head-follower".to_owned(),
            "n-warm-b".to_owned(),
            "n-warm-z".to_owned(),
            "n-cold-a".to_owned(),
        ]
    );
}

#[tokio::test]
async fn advance_base_and_scan_never_resurrect_sst_tombstoned_key() {
    let store = Arc::new(SimObjectStore::new(42, Redundancy::MultiZone));
    let inc = NonZeroU64::new(1).unwrap();
    let env =
        Arc::new(SimEnv::for_node("n1", "az-a", 42, &store, false).with_boot_incarnation(inc));
    let (stop, driver) = start_clock_driver(&store);

    let head = PartitionHead::initial_stateless(
        PART_ID.to_owned(),
        "n1".to_owned(),
        inc,
        TierProfile::MemoryObject,
        RetentionClass::Standard,
        vec![],
        7,
    )
    .unwrap();
    let tok = create_head(env.primary_store(), &head).await.unwrap();
    let cfg = OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    };
    let (handle, uploader) = cfg
        .spawn_uploader(Arc::clone(&env), GEN, "n1", inc, None)
        .unwrap();
    let uploader_task = tokio::spawn(async move {
        let _ = uploader.run().await;
    });
    let mut owner = OblogOwner::new("n1", inc, head, tok, handle, Vec::new()).unwrap();
    owner.activate(env.as_ref()).await.unwrap();

    let key_del = encode_tuple(&[KeyElement::String("a".into())]).unwrap();
    let key_live = encode_tuple(&[KeyElement::String("b".into())]).unwrap();

    // Commit two writes at pos 1 and pos 2; follower catches up to pos 2.
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(key_del.clone(), r#"{"v":1}"#, 1_000),
                put_payload(key_live.clone(), r#"{"v":2}"#, 1_100),
            ],
        )
        .await
        .unwrap();

    let mut follower = OblogFollower::new(PART_ID).unwrap();
    follower.catch_up_from_owner(&owner).unwrap();
    assert!(follower.get_eventual(&key_del).is_some());

    // Owner deletes key_del and updates key_live, then folds into SSTs.
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                delete_payload(key_del.clone(), 2_000),
                put_payload(key_live.clone(), r#"{"v":22}"#, 2_100),
            ],
        )
        .await
        .unwrap();
    let sst_file_id = owner
        .fold_to_sst(env.as_ref())
        .await
        .unwrap()
        .expect("folded");
    assert!(sst_file_id >= 1);
    let sst_pos = owner.base_applied_position();
    assert!(sst_pos > follower.applied_position());

    // Even BEFORE advance_base prunes the stale overlay (pos <= sst_pos),
    // scan_overlay_and_sst must ignore overlay entries <= sst_applied_position.
    let scope = ManifestScope::new(GEN, PART_ID).unwrap();
    let (stale_overlay, applied_pos) = follower.scan_snapshot();
    let page = scan_overlay_and_sst(
        env.as_ref(),
        Some(scope),
        &stale_overlay,
        applied_pos,
        &ScanRequest {
            pattern: ScanPattern::new(),
            total_levels: 1,
            limit: 10,
            ..Default::default()
        },
        3_000,
    )
    .await
    .unwrap();
    assert_eq!(page.documents.len(), 1);
    assert_eq!(page.documents[0].key, key_live);
    assert_eq!(page.documents[0].json, Bytes::from_static(br#"{"v":22}"#));

    // After advance_base(sst_pos), stale overlay entries are pruned and applied_position advances.
    follower.advance_base(sst_pos);
    assert_eq!(follower.overlay_len(), 0);
    assert_eq!(follower.applied_position(), sst_pos);
    assert!(follower.get_eventual(&key_del).is_none());

    stop.store(true, Ordering::SeqCst);
    let _ = driver.await;
    drop(owner);
    uploader_task.abort();
}
