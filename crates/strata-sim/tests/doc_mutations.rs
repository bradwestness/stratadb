//! End-to-end deterministic simulation tests for `strata-node::doc`:
//! `Get`, `Put`, `Patch` (lazy UTF-8 JSON splicing, `I13`), `Delete` (before-images, `I14`),
//! atomic transaction-group `Batch`, `if_version` optimistic concurrency, and in-flight /
//! durable idempotency across interrupted quorums, auto-shrink, and `A6` archive takeover (`I1`–`I6`).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use serde_json::{Value, json};
use strata_keys::{KeyElement, KeyTuple, encode_tuple};
use strata_node::coord::{
    DEFAULT_BASE_STAGGER, DEFAULT_LIVENESS_EXPIRY, LivenessRenewer, LivenessTracker, PartitionHead,
    StormGuard, cas_update_head, create_head, load_head,
};
use strata_node::doc::{
    BatchMutation, BatchOpOutcome, BatchRequest, CommittedMutation, DeleteRequest, DocError,
    DocLogRecord, DocRecordKind, DocStoreConfig, DocumentVersion, IncrementDelta, MAX_BATCH_OPS,
    MAX_DOCUMENT_BYTES, MAX_JSON_DEPTH, MAX_JSON_POINTER_BYTES, MAX_PATCH_OPS,
    PartitionDocumentStore, PatchError, PatchOp, PatchRequest, PreviousDocSnapshot, PutRequest,
    apply_patch_ops,
};
use strata_node::repl::{
    FailoverOutcome, PartitionOwner, ReconfigPolicy, ReplError, ReplicaState, takeover_and_activate,
};
use strata_sim::{
    CommittedRecord, FaultEvent, HistoryOracle, MutationOracle, ObjectStoreFaults, PeerHandler,
    PeerResponseFuture, ReadObservation, SimCluster, SimLogDevice, SimWorldClock,
};
use strata_substrate::{
    DurabilityClass, Env, Epoch, LogDevice, LogPosition, ObjectPath, ObjectStore, Redundancy,
};

struct ReplicaRpcHandler {
    replica: Arc<ReplicaState>,
    log: Arc<SimLogDevice>,
}

impl PeerHandler for ReplicaRpcHandler {
    fn handle(&self, _from_node: &str, method: &str, payload: Bytes) -> PeerResponseFuture<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            self.replica
                .dispatch_rpc(self.log.as_ref(), &method, &payload)
                .await
        })
    }
}

async fn drive_clock_until<F: std::future::Future>(
    world: Arc<SimWorldClock>,
    step: Duration,
    fut: F,
) -> F::Output {
    let done = Arc::new(AtomicBool::new(false));
    let done_driver = Arc::clone(&done);
    let driver = tokio::spawn(async move {
        while !done_driver.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(step);
        }
    });
    let out = fut.await;
    done.store(true, Ordering::SeqCst);
    driver.await.expect("clock driver");
    out
}

async fn wire_node_replica(
    cluster: &mut SimCluster,
    node_id: &str,
    zone: &str,
) -> (
    strata_node::StrataNode<strata_sim::SimEnv>,
    Arc<ReplicaState>,
) {
    let node = cluster
        .add_node(node_id, zone, DurabilityClass::Node, None)
        .expect("add node");
    let replica = Arc::new(
        ReplicaState::open("p0", node.env().log_device().expect("log"))
            .await
            .expect("open replica"),
    );
    let sim_log = Arc::clone(node.env().sim_log().expect("sim_log"));
    cluster.network().set_handler(
        node_id,
        Arc::new(ReplicaRpcHandler {
            replica: Arc::clone(&replica),
            log: sim_log,
        }),
    );
    (node, replica)
}

async fn boot_rf2_doc_store(
    seed: u64,
    config: DocStoreConfig,
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionDocumentStore,
) {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;
    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("initial");
    let token = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let owner = PartitionOwner::new("n1", head, token, r1).expect("owner");
    let store = PartitionDocumentStore::open_and_activate(owner, n1.env(), config)
        .await
        .expect("open doc store");
    (cluster, n1, n2, store)
}

fn enc_order_key(region: &str, customer: &str, order: &str, line: &str) -> Bytes {
    encode_tuple(&[
        KeyElement::str(region),
        KeyElement::str(customer),
        KeyElement::str(order),
        KeyElement::str(line),
    ])
    .expect("encode order key")
}

fn canonical_json_bytes(raw: &[u8]) -> Bytes {
    let val: Value = serde_json::from_slice(raw).expect("valid JSON");
    Bytes::from(serde_json::to_vec(&val).expect("canonical serialize"))
}

#[test]
fn json_splice_set_add_remove_replace_increment_move_satisfy_i13() {
    let key = Bytes::from_static(b"product-1");
    let initial = Bytes::from_static(
        br#"{"price":29900,"inventory":{"us_west":10,"eu~1/a":3},"tags":["audio","pro"],"legacy":"old","rating":4.5}"#,
    );
    let mut oracle = MutationOracle::default();
    oracle.apply_put(key.clone(), canonical_json_bytes(&initial));

    let ops = vec![
        PatchOp::Set {
            path: "/price".to_owned(),
            value: Bytes::from_static(b"24900"),
        },
        PatchOp::Increment {
            path: "/inventory/us_west".to_owned(),
            delta: IncrementDelta::Int(-2),
        },
        PatchOp::Increment {
            path: "/inventory/eu~01~1a".to_owned(),
            delta: IncrementDelta::Int(5),
        },
        PatchOp::Increment {
            path: "/rating".to_owned(),
            delta: IncrementDelta::Float(0.25),
        },
        PatchOp::Add {
            path: "/tags/1".to_owned(),
            value: Bytes::from_static(br#""wireless""#),
        },
        PatchOp::Add {
            path: "/tags/-".to_owned(),
            value: Bytes::from_static(br#""2026""#),
        },
        PatchOp::Replace {
            path: "/tags/0".to_owned(),
            value: Bytes::from_static(br#""hi-fi""#),
        },
        PatchOp::Move {
            from_path: "/legacy".to_owned(),
            to_path: "/badge".to_owned(),
        },
        PatchOp::Set {
            path: "/meta/nested/promo".to_owned(),
            value: Bytes::from_static(b"true"),
        },
        PatchOp::Remove {
            path: "/tags/2".to_owned(),
        },
    ];

    let spliced = apply_patch_ops(&initial, &ops).expect("splice all 6 ops");
    let expected = json!({
        "price": 24900,
        "inventory": { "us_west": 8, "eu~1/a": 8 },
        "tags": ["hi-fi", "wireless", "2026"],
        "badge": "old",
        "rating": 4.75,
        "meta": { "nested": { "promo": true } }
    });
    let expected_bytes = Bytes::from(serde_json::to_vec(&expected).expect("serialize expected"));
    oracle
        .check_patch(key, &canonical_json_bytes(&spliced), &expected_bytes)
        .expect("I13 spliced JSON must equal reference evaluation");
}

#[test]
fn json_splice_rejects_invalid_pointers_bounds_and_overflows() {
    let doc =
        Bytes::from_static(br#"{"a":9223372036854775807,"arr":[1,2],"s":"txt","obj":{"k":1}}"#);
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Increment {
                path: "/a".to_owned(),
                delta: IncrementDelta::Int(1),
            }]
        ),
        Err(PatchError::TypeMismatch(_))
    ));
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Increment {
                path: "/s".to_owned(),
                delta: IncrementDelta::Int(1),
            }]
        ),
        Err(PatchError::TypeMismatch(_))
    ));
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Add {
                path: "/missing/child".to_owned(),
                value: Bytes::from_static(b"1"),
            }]
        ),
        Err(PatchError::ParentNotFound(_))
    ));
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Move {
                from_path: "/obj".to_owned(),
                to_path: "/obj/sub".to_owned(),
            }]
        ),
        Err(PatchError::InvalidPointer(_))
    ));
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Remove {
                path: String::new(),
            }]
        ),
        Err(PatchError::InvalidPointer(_))
    ));
    assert!(matches!(
        apply_patch_ops(
            &doc,
            &[PatchOp::Replace {
                path: "/arr/5".to_owned(),
                value: Bytes::from_static(b"9"),
            }]
        ),
        Err(PatchError::IndexOutOfBounds { index: 5, len: 2 })
    ));
}

fn put_req(
    key: Bytes,
    json: &'static [u8],
    if_version: Option<DocumentVersion>,
    if_not_exists: bool,
    idempotency_key: Option<&str>,
) -> PutRequest {
    PutRequest {
        key,
        json: Bytes::from_static(json),
        if_version,
        if_not_exists,
        idempotency_key: idempotency_key.map(str::to_owned),
    }
}

fn del_req(key: Bytes, if_version: Option<DocumentVersion>) -> DeleteRequest {
    DeleteRequest {
        key,
        if_version,
        idempotency_key: None,
    }
}

#[tokio::test]
async fn put_get_delete_and_if_version_enforce_i1_i5_and_i14() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9101, DocStoreConfig::default()).await;
    let key =
        encode_tuple(&[KeyElement::str("electronics"), KeyElement::str("sku-1")]).expect("key");
    let mut mut_oracle = MutationOracle::default();
    let mut history = HistoryOracle::default();

    let v1_json = Bytes::from_static(br#"{"price":100}"#);
    let put1 = store
        .put(
            n1.env(),
            put_req(key.clone(), br#"{"price":100}"#, None, true, None),
        )
        .await
        .expect("initial put");
    assert!(put1.previous.is_none());
    mut_oracle.apply_put(key.clone(), v1_json.clone());

    assert!(matches!(
        store
            .put(
                n1.env(),
                put_req(key.clone(), br#"{"price":200}"#, None, true, None),
            )
            .await,
        Err(DocError::VersionMismatch { expected: None, .. })
    ));

    let wrong_ver = DocumentVersion {
        epoch: Epoch(1),
        position: LogPosition(999),
    };
    assert!(matches!(
        store
            .put(
                n1.env(),
                put_req(
                    key.clone(),
                    br#"{"price":200}"#,
                    Some(wrong_ver),
                    false,
                    None
                ),
            )
            .await,
        Err(DocError::VersionMismatch { .. })
    ));

    let v2_json = Bytes::from_static(br#"{"price":150}"#);
    let put2 = store
        .put(
            n1.env(),
            put_req(
                key.clone(),
                br#"{"price":150}"#,
                Some(put1.version),
                false,
                None,
            ),
        )
        .await
        .expect("conditional put");
    assert_eq!(put2.previous.as_ref().map(|d| &d.json), Some(&v1_json));
    mut_oracle.apply_put(key.clone(), v2_json.clone());

    let tuple = KeyTuple::new([KeyElement::str("electronics"), KeyElement::str("sku-1")]);
    let got = store
        .get_tuple(n1.env(), &tuple)
        .await
        .expect("get")
        .expect("doc present");
    assert_eq!(got.json, v2_json);
    assert_eq!(got.version, put2.version);
    history
        .check_read(ReadObservation {
            min_required_position: put2.version.position,
            max_allowed_position: put2.version.position,
            observed_position: store.applied_position(),
        })
        .expect("I5");

    let del = store
        .delete(n1.env(), del_req(key.clone(), Some(put2.version)))
        .await
        .expect("delete");
    assert!(del.deleted);
    mut_oracle
        .check_delete(&key, del.previous.as_ref().map(|d| &d.json))
        .expect("I14");
    assert!(store.get(n1.env(), &key).await.expect("get").is_none());

    let del_missing = store
        .delete(n1.env(), del_req(key, None))
        .await
        .expect("delete missing");
    assert!(!del_missing.deleted && del_missing.previous.is_none());
}

#[tokio::test]
async fn batch_rejects_cross_group_and_rolls_back_failed_ops() {
    let config = DocStoreConfig {
        group_depth: Some(3),
        ..DocStoreConfig::default()
    };
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9102, config).await;

    let k_summary = enc_order_key("us-west", "cust-42", "ord-1", "summary");
    let k_line1 = enc_order_key("us-west", "cust-42", "ord-1", "item-1");
    let k_other = enc_order_key("us-west", "cust-42", "ord-2", "summary");

    let cross_err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![
                    BatchMutation::Put(put_req(
                        k_summary.clone(),
                        br#"{"total":100}"#,
                        None,
                        true,
                        None,
                    )),
                    BatchMutation::Put(put_req(k_other, br#"{"total":200}"#, None, true, None)),
                ],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("cross-group batch must be rejected");
    assert!(matches!(cross_err, DocError::CrossGroupBatch { .. }));

    let rollback_err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![
                    BatchMutation::Put(put_req(k_summary, br#"{"total":100}"#, None, true, None)),
                    BatchMutation::Patch(PatchRequest {
                        key: k_line1,
                        ops: vec![PatchOp::Increment {
                            path: "/qty".to_owned(),
                            delta: IncrementDelta::Int(1),
                        }],
                        if_version: None,
                        idempotency_key: None,
                        return_document: true,
                    }),
                ],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("batch with failing op must roll back");
    assert!(matches!(rollback_err, DocError::NotFound));
    assert_eq!(store.doc_count(), 0);
}

#[tokio::test]
async fn batch_commits_same_group_read_your_own_writes_atomically() {
    let config = DocStoreConfig {
        group_depth: Some(3),
        ..DocStoreConfig::default()
    };
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9105, config).await;

    let k_summary = enc_order_key("us-west", "cust-42", "ord-1", "summary");
    let k_line1 = enc_order_key("us-west", "cust-42", "ord-1", "item-1");
    let res = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![
                    BatchMutation::Put(put_req(
                        k_summary.clone(),
                        br#"{"total":0,"items":0}"#,
                        None,
                        true,
                        None,
                    )),
                    BatchMutation::Put(put_req(
                        k_line1,
                        br#"{"sku":"pro-5","price":299}"#,
                        None,
                        true,
                        None,
                    )),
                    BatchMutation::Patch(PatchRequest {
                        key: k_summary.clone(),
                        ops: vec![
                            PatchOp::Increment {
                                path: "/total".to_owned(),
                                delta: IncrementDelta::Int(299),
                            },
                            PatchOp::Increment {
                                path: "/items".to_owned(),
                                delta: IncrementDelta::Int(1),
                            },
                        ],
                        if_version: None,
                        idempotency_key: None,
                        return_document: true,
                    }),
                ],
                idempotency_key: Some("order-create-1".to_owned()),
            },
        )
        .await
        .expect("atomic same-group batch");
    assert!(!res.deduplicated && res.results.len() == 3);
    assert!(matches!(res.results[2], BatchOpOutcome::Patch(_)));

    let summary = store
        .get(n1.env(), &k_summary)
        .await
        .expect("get summary")
        .expect("summary present");
    assert_eq!(summary.version, res.version);
    assert_eq!(
        serde_json::from_slice::<Value>(&summary.json).expect("json"),
        json!({"total": 299, "items": 1})
    );
}

#[tokio::test]
async fn idempotency_deduplicates_retries_detects_conflicts_and_survives_interrupted_quorum_i6() {
    let (cluster, n1, _n2, mut store) = boot_rf2_doc_store(9103, DocStoreConfig::default()).await;
    let key = Bytes::from_static(b"inv-1");
    let mut history = HistoryOracle::default();

    let put = store
        .put(
            n1.env(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from_static(br#"{"stock":10}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: Some("init-inv-1".to_owned()),
            },
        )
        .await
        .expect("init");
    history
        .record_commit(CommittedRecord {
            position: put.version.position,
            epoch: put.version.epoch,
            owner: "n1".to_owned(),
            payload: Bytes::from_static(br#"{"stock":10}"#),
            idempotency_key: Some("init-inv-1".to_owned()),
        })
        .expect("I6");

    // 1. Committed Patch retry returns deduplicated=true and does NOT decrement stock twice.
    let dec_req = PatchRequest {
        key: key.clone(),
        ops: vec![PatchOp::Increment {
            path: "/stock".to_owned(),
            delta: IncrementDelta::Int(-2),
        }],
        if_version: None,
        idempotency_key: Some("reserve-1".to_owned()),
        return_document: true,
    };
    let r1 = store
        .patch(n1.env(), dec_req.clone())
        .await
        .expect("patch 1");
    let r2 = store.patch(n1.env(), dec_req).await.expect("patch retry");
    assert!(!r1.deduplicated);
    assert!(r2.deduplicated);
    assert_eq!(r1.version, r2.version);
    assert_eq!(r1.document, r2.document);

    // 2. Reusing same idempotency_key with a different mutation returns IdempotencyConflict.
    let conflict = store
        .patch(
            n1.env(),
            PatchRequest {
                key: key.clone(),
                ops: vec![PatchOp::Increment {
                    path: "/stock".to_owned(),
                    delta: IncrementDelta::Int(-5),
                }],
                if_version: None,
                idempotency_key: Some("reserve-1".to_owned()),
                return_document: true,
            },
        )
        .await
        .expect_err("reusing idempotency key with different payload must fail");
    assert!(matches!(conflict, DocError::IdempotencyConflict { .. }));

    // 3. Interrupted RF-2 quorum: zone cut causes local append + QuorumFailed; after heal, retry
    //    commits the pending entry ONCE without applying Increment(-1) twice (`I6`)!
    cluster.network().cut_zone("az-b");
    let inflight_req = PatchRequest {
        key: key.clone(),
        ops: vec![PatchOp::Increment {
            path: "/stock".to_owned(),
            delta: IncrementDelta::Int(-1),
        }],
        if_version: None,
        idempotency_key: Some("reserve-inflight".to_owned()),
        return_document: true,
    };
    let err = store
        .patch(n1.env(), inflight_req.clone())
        .await
        .expect_err("zone cut must fail RF-2 quorum");
    assert!(matches!(
        err,
        DocError::Repl(ReplError::QuorumFailed { .. })
    ));

    cluster.network().heal_all();
    let retry = store
        .patch(n1.env(), inflight_req)
        .await
        .expect("retry after heal commits pending entry once");
    assert!(retry.deduplicated);
    let current = store
        .get(n1.env(), &key)
        .await
        .expect("get")
        .expect("present");
    assert_eq!(
        serde_json::from_slice::<Value>(&current.json).expect("json"),
        json!({"stock": 7}) // 10 - 2 - 1 = 7 (NEVER 6!)
    );
}

async fn run_a6_takeover_doc_store(
    cluster: &mut SimCluster,
    n3: &strata_node::StrataNode<strata_sim::SimEnv>,
    r3: Arc<ReplicaState>,
    ren3: &mut LivenessRenewer,
    config: DocStoreConfig,
) -> PartitionDocumentStore {
    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard3 = StormGuard::default();
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll");
    cluster.apply_fault(&FaultEvent::CrashNode {
        node_id: "n1".to_owned(),
        wipe_disk: true,
    });
    cluster.network().heal_all();
    cluster
        .world_clock()
        .advance(DEFAULT_LIVENESS_EXPIRY + Duration::from_secs(1));
    ren3.renew(n3.env()).await.expect("renew n3");
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll expired");

    let failover = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut guard3,
            DEFAULT_BASE_STAGGER,
            r3,
        ),
    )
    .await
    .expect("A6 takeover");
    let FailoverOutcome::BecameOwner { owner: owner3, .. } = failover else {
        panic!("expected BecameOwner");
    };
    PartitionDocumentStore::open_and_activate(owner3, n3.env(), config)
        .await
        .expect("reopen doc store on n3")
}

#[tokio::test]
async fn durable_idempotency_and_documents_survive_auto_shrink_and_a6_archive_takeover() {
    let policy = ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        ..ReconfigPolicy::default()
    };
    let config = DocStoreConfig {
        reconfig_policy: Some(policy),
        ..DocStoreConfig::default()
    };
    let (mut cluster, n1, _n2, mut store1) = boot_rf2_doc_store(9104, config.clone()).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;

    let mut ren1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("ren1");
    let mut ren3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("ren3");
    ren1.renew(n1.env()).await.expect("renew n1");
    ren3.renew(n3.env()).await.expect("renew n3");

    let key = Bytes::from_static(b"doc-rpo0");
    let initial_put = put_req(key.clone(), br#"{"count":1}"#, None, true, Some("k-put-1"));
    let p1 = store1
        .put(n1.env(), initial_put.clone())
        .await
        .expect("rf2 put");

    cluster.network().cut_zone("az-b");
    let patch_req = PatchRequest {
        key: key.clone(),
        ops: vec![PatchOp::Increment {
            path: "/count".to_owned(),
            delta: IncrementDelta::Int(4),
        }],
        if_version: Some(p1.version),
        idempotency_key: Some("k-patch-shrink".to_owned()),
        return_document: true,
    };
    let p2 = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        store1.patch(n1.env(), patch_req.clone()),
    )
    .await
    .expect("auto-shrink patch");
    assert_eq!(store1.owner().head().epoch, Epoch(2));
    assert!(store1.owner().head().degraded);

    let live_before_crash = store1
        .get(n1.env(), &key)
        .await
        .expect("get")
        .expect("present");
    assert_eq!(live_before_crash.version, p2.version);
    assert_eq!(
        serde_json::from_slice::<Value>(&live_before_crash.json).expect("json"),
        json!({"count": 5})
    );

    let mut store3 = run_a6_takeover_doc_store(&mut cluster, &n3, r3, &mut ren3, config).await;

    let recovered = store3
        .get(n3.env(), &key)
        .await
        .expect("get on n3")
        .expect("doc survived A6 takeover");
    assert_eq!(recovered.json, live_before_crash.json);
    assert_eq!(recovered.version, p2.version);

    let dedup_put = store3.put(n3.env(), initial_put).await.expect("dedup put");
    assert!(dedup_put.deduplicated && dedup_put.version == p1.version);

    let dedup_patch = store3
        .patch(n3.env(), patch_req)
        .await
        .expect("dedup patch");
    assert!(dedup_patch.deduplicated && dedup_patch.version == p2.version);
    assert_eq!(
        serde_json::from_slice::<Value>(&dedup_patch.document.expect("doc").json).expect("json"),
        json!({"count": 5})
    );
}

#[test]
fn doc_log_record_binary_codec_roundtrips_and_rejects_corrupt_inputs() {
    let prev = PreviousDocSnapshot {
        json: Bytes::from_static(br#"{"v":1}"#),
        version: DocumentVersion {
            epoch: Epoch(1),
            position: LogPosition(2),
        },
        updated_at_micros: 123_456,
    };
    let rec = DocLogRecord {
        kind: DocRecordKind::Batch,
        updated_at_micros: 234_567,
        request_fingerprint: 0xdead_beef_cafe_babe,
        idempotency_key: Some("idem-1".to_owned()),
        mutations: vec![
            CommittedMutation::Put {
                key: Bytes::from_static(b"k1"),
                new_json: Bytes::from_static(br#"{"v":2}"#),
                previous: Some(prev.clone()),
            },
            CommittedMutation::Patch {
                key: Bytes::from_static(b"k2"),
                new_json: Bytes::from_static(br#"{"v":3}"#),
                previous: prev.clone(),
            },
            CommittedMutation::Delete {
                key: Bytes::from_static(b"k3"),
                previous: prev,
            },
            CommittedMutation::NoopDelete {
                key: Bytes::from_static(b"k4"),
            },
        ],
    };
    let encoded = rec.encode().expect("encode");
    assert_eq!(DocLogRecord::decode(&encoded).expect("decode"), rec);

    // Reject truncated, bad version, and trailing garbage.
    assert!(DocLogRecord::decode(&encoded[..encoded.len() - 1]).is_err());
    let mut bad_ver = encoded.to_vec();
    bad_ver[0] = 0x99;
    assert!(DocLogRecord::decode(&bad_ver).is_err());
    let mut trailing = encoded.to_vec();
    trailing.push(0x00);
    assert!(DocLogRecord::decode(&trailing).is_err());
}

#[test]
fn json_splice_duplicate_keys_remove_and_move_match_i13() {
    // 1. Remove deletes all occurrences (including escaped duplicates) without resurrection.
    for raw in [
        &br#"{"a":1,"a":2}"#[..],
        &br#"{"\u0061":1,"a":2}"#[..],
        &br#"{"a":1,"a":2,"a":3}"#[..],
    ] {
        let out = apply_patch_ops(
            &Bytes::copy_from_slice(raw),
            &[PatchOp::Remove {
                path: "/a".to_owned(),
            }],
        )
        .expect("remove duplicate keys");
        assert_eq!(
            serde_json::from_slice::<Value>(&out).expect("json"),
            json!({})
        );
    }

    // Interleaved and trailing adjacent duplicates preserve surviving members cleanly.
    let interleaved = Bytes::from_static(br#"{"x":0,"a":1,"b":2,"a":3,"a":4}"#);
    let out = apply_patch_ops(
        &interleaved,
        &[PatchOp::Remove {
            path: "/a".to_owned(),
        }],
    )
    .expect("remove interleaved duplicates");
    assert_eq!(
        serde_json::from_slice::<Value>(&out).expect("json"),
        json!({"x": 0, "b": 2})
    );

    // 2. Move does not resurrect shadowed duplicates, and self-move deduplicates.
    let dup = Bytes::from_static(br#"{"role":"admin","\u0072ole":"user"}"#);
    let moved = apply_patch_ops(
        &dup,
        &[PatchOp::Move {
            from_path: "/role".to_owned(),
            to_path: "/active_role".to_owned(),
        }],
    )
    .expect("move duplicate key");
    assert_eq!(
        serde_json::from_slice::<Value>(&moved).expect("json"),
        json!({"active_role": "user"})
    );
    let self_moved = apply_patch_ops(
        &dup,
        &[PatchOp::Move {
            from_path: "/role".to_owned(),
            to_path: "/role".to_owned(),
        }],
    )
    .expect("self move deduplicates");
    assert_eq!(self_moved.as_ref(), br#"{"\u0072ole":"user"}"#);
}

#[test]
fn json_splice_duplicate_keys_mutate_and_nested_ancestors_match_i13() {
    // 1. Set/Add/Replace/Increment strip earlier shadowed occurrences so later Remove yields {}.
    let num_dup = Bytes::from_static(br#"{"a":1,"b":2,"a":10}"#);
    for (op, expected) in [
        (
            PatchOp::Set {
                path: "/a".to_owned(),
                value: Bytes::from_static(b"99"),
            },
            json!({"a": 99, "b": 2}),
        ),
        (
            PatchOp::Add {
                path: "/a".to_owned(),
                value: Bytes::from_static(b"42"),
            },
            json!({"a": 42, "b": 2}),
        ),
        (
            PatchOp::Replace {
                path: "/a".to_owned(),
                value: Bytes::from_static(b"77"),
            },
            json!({"a": 77, "b": 2}),
        ),
        (
            PatchOp::Increment {
                path: "/a".to_owned(),
                delta: IncrementDelta::Int(5),
            },
            json!({"a": 15, "b": 2}),
        ),
    ] {
        let updated = apply_patch_ops(&num_dup, &[op]).expect("mutate duplicate");
        assert_eq!(
            serde_json::from_slice::<Value>(&updated).expect("json"),
            expected
        );
        let after_rm = apply_patch_ops(
            &updated,
            &[PatchOp::Remove {
                path: "/a".to_owned(),
            }],
        )
        .expect("remove after mutate");
        assert_eq!(
            serde_json::from_slice::<Value>(&after_rm).expect("json"),
            json!({"b": 2})
        );
    }

    // 2. Nested shadowed ancestor objects are stripped cleanly when patching descendants.
    let nested = Bytes::from_static(br#"{"a":{"x":1},"a":{"x":2}}"#);
    let patched = apply_patch_ops(
        &nested,
        &[PatchOp::Set {
            path: "/a/x".to_owned(),
            value: Bytes::from_static(b"3"),
        }],
    )
    .expect("patch nested duplicate");
    assert_eq!(patched.as_ref(), br#"{"a":{"x":3}}"#);
}

#[test]
fn json_splice_enforces_max_json_depth_and_rejects_u64_overflow_and_huge_values() {
    fn nested_arrays(depth: usize) -> Bytes {
        let mut buf = Vec::with_capacity(depth * 2);
        buf.extend(std::iter::repeat_n(b'[', depth));
        buf.extend(std::iter::repeat_n(b']', depth));
        Bytes::from(buf)
    }

    // 1. Empty containers at depth MAX_JSON_DEPTH pass; MAX_JSON_DEPTH + 1 fails.
    let at_limit = nested_arrays(MAX_JSON_DEPTH);
    assert!(apply_patch_ops(&at_limit, &[]).is_ok());
    let over_limit = nested_arrays(MAX_JSON_DEPTH + 1);
    assert!(matches!(
        apply_patch_ops(&over_limit, &[]),
        Err(PatchError::InvalidJson(_))
    ));

    // 2. Splicing a deep value at a deep path cannot exceed MAX_JSON_DEPTH.
    let base = Bytes::from_static(b"{}");
    let path_64 = "/a".repeat(64);
    let val_64 = nested_arrays(64);
    let val_65 = nested_arrays(65);
    let ok_deep = apply_patch_ops(
        &base,
        &[PatchOp::Set {
            path: path_64.clone(),
            value: val_64,
        }],
    )
    .expect("64 + 64 == 128 must succeed");
    assert!(
        apply_patch_ops(
            &ok_deep,
            &[PatchOp::Set {
                path: "/top".to_owned(),
                value: Bytes::from_static(b"1"),
            }]
        )
        .is_ok(),
        "committed depth-128 document must remain patchable"
    );
    assert!(matches!(
        apply_patch_ops(
            &base,
            &[PatchOp::Set {
                path: path_64,
                value: val_65,
            }]
        ),
        Err(PatchError::InvalidJson(_))
    ));

    // Move cannot transplant a subtree past MAX_JSON_DEPTH either.
    let move_doc = Bytes::from(format!(
        r#"{{"src":{},"dst":{{"a":1}}}}"#,
        std::str::from_utf8(&nested_arrays(MAX_JSON_DEPTH - 1)).expect("utf8")
    ));
    assert!(matches!(
        apply_patch_ops(
            &move_doc,
            &[PatchOp::Move {
                from_path: "/src".to_owned(),
                to_path: "/dst/a".to_owned(),
            }]
        ),
        Err(PatchError::InvalidJson(_))
    ));

    // 3. Integer Increment on integers outside i64 range must fail instead of lossy f64 rounding.
    let big_u64 = Bytes::from_static(br#"{"n":10000000000000000001,"neg":-9223372036854775809}"#);
    for path in ["/n", "/neg"] {
        assert!(matches!(
            apply_patch_ops(
                &big_u64,
                &[PatchOp::Increment {
                    path: path.to_owned(),
                    delta: IncrementDelta::Int(1),
                }]
            ),
            Err(PatchError::TypeMismatch(_))
        ));
    }

    // 4. Oversized PatchOp values fail fast before validation/allocation.
    let huge = Bytes::from(vec![b'1'; MAX_DOCUMENT_BYTES + 1]);
    for op in [
        PatchOp::Set {
            path: "/a".to_owned(),
            value: huge.clone(),
        },
        PatchOp::Add {
            path: "/a".to_owned(),
            value: huge.clone(),
        },
        PatchOp::Replace {
            path: "/a".to_owned(),
            value: huge,
        },
    ] {
        assert!(matches!(
            apply_patch_ops(&Bytes::from_static(br#"{"a":1}"#), &[op]),
            Err(PatchError::DocumentTooLarge { .. })
        ));
    }
}

#[tokio::test]
async fn max_size_2mib_documents_update_and_patch_cleanly_and_oversized_batch_is_invalid_request() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9106, DocStoreConfig::default()).await;
    let key = Bytes::from_static(b"big-doc");
    let prefix = br#"{"c":0,"pad":""#;
    let suffix = br#""}"#;
    let pad_len = MAX_DOCUMENT_BYTES - prefix.len() - suffix.len();
    let mut doc1 = Vec::with_capacity(MAX_DOCUMENT_BYTES);
    doc1.extend_from_slice(prefix);
    doc1.extend(std::iter::repeat_n(b'a', pad_len));
    doc1.extend_from_slice(suffix);
    assert_eq!(doc1.len(), MAX_DOCUMENT_BYTES);

    let mut doc2 = Vec::with_capacity(MAX_DOCUMENT_BYTES);
    doc2.extend_from_slice(prefix);
    doc2.extend(std::iter::repeat_n(b'b', pad_len));
    doc2.extend_from_slice(suffix);
    assert_eq!(doc2.len(), MAX_DOCUMENT_BYTES);

    let p1 = store
        .put(
            n1.env(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from(doc1),
                if_version: None,
                if_not_exists: true,
                idempotency_key: Some("big-1".to_owned()),
            },
        )
        .await
        .expect("initial 2 MiB put");
    let p2 = store
        .put(
            n1.env(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from(doc2.clone()),
                if_version: Some(p1.version),
                if_not_exists: false,
                idempotency_key: Some("big-2".to_owned()),
            },
        )
        .await
        .expect("updating 2 MiB doc with full 2 MiB before-image must succeed");
    assert_eq!(
        p2.previous.as_ref().map(|d| d.json.len()),
        Some(MAX_DOCUMENT_BYTES)
    );

    let p3 = store
        .patch(
            n1.env(),
            PatchRequest {
                key: key.clone(),
                ops: vec![PatchOp::Increment {
                    path: "/c".to_owned(),
                    delta: IncrementDelta::Int(1),
                }],
                if_version: Some(p2.version),
                idempotency_key: Some("big-3".to_owned()),
                return_document: true,
            },
        )
        .await
        .expect("patching 2 MiB doc must succeed");
    assert_eq!(
        p3.document.as_ref().map(|d| d.json.len()),
        Some(MAX_DOCUMENT_BYTES)
    );

    let oversized_err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: (0..4)
                    .map(|i| {
                        BatchMutation::Put(PutRequest {
                            key: Bytes::from(format!("b-{i}")),
                            json: Bytes::from(doc2.clone()),
                            if_version: None,
                            if_not_exists: true,
                            idempotency_key: None,
                        })
                    })
                    .collect(),
                idempotency_key: None,
            },
        )
        .await
        .expect_err("8 MiB batch must fail as InvalidRequest");
    assert!(matches!(oversized_err, DocError::InvalidRequest(_)));
}

#[tokio::test]
async fn patch_request_validator_rejects_oversized_values_pointers_and_nan_fast() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9113, DocStoreConfig::default()).await;
    let bad_ptr = format!("/{}", "a".repeat(MAX_JSON_POINTER_BYTES));
    assert!(matches!(
        store
            .patch(
                n1.env(),
                PatchRequest {
                    key: Bytes::from_static(b"missing"),
                    ops: vec![PatchOp::Remove { path: bad_ptr }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                },
            )
            .await,
        Err(DocError::Patch(PatchError::InvalidPointer(_)))
    ));
    assert!(matches!(
        store
            .patch(
                n1.env(),
                PatchRequest {
                    key: Bytes::from_static(b"missing"),
                    ops: vec![PatchOp::Increment {
                        path: "/c".to_owned(),
                        delta: IncrementDelta::Float(f64::NAN),
                    }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                },
            )
            .await,
        Err(DocError::Patch(PatchError::TypeMismatch(_)))
    ));
    assert!(matches!(
        store
            .patch(
                n1.env(),
                PatchRequest {
                    key: Bytes::from_static(b"missing"),
                    ops: vec![PatchOp::Set {
                        path: "/x".to_owned(),
                        value: Bytes::from(vec![b'1'; MAX_DOCUMENT_BYTES + 1]),
                    }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                },
            )
            .await,
        Err(DocError::Patch(PatchError::DocumentTooLarge { .. }))
    ));
}

#[tokio::test]
async fn stale_partitioned_and_fenced_owners_reject_with_repl_error_not_stale_state_i5() {
    // 1. Partitioned RF-2 owner (no shrink policy) must return QuorumFailed instead of
    //    stale NotFound / VersionMismatch / Patch errors.
    let (cluster, n1, _n2, mut store) = boot_rf2_doc_store(9107, DocStoreConfig::default()).await;
    let k1 = Bytes::from_static(b"k1");
    let k2 = Bytes::from_static(b"k2");
    let p1 = store
        .put(
            n1.env(),
            put_req(k1.clone(), br#"{"v":1}"#, None, true, None),
        )
        .await
        .expect("put k1");

    cluster.network().cut_zone("az-b");
    let wrong_ver = DocumentVersion {
        epoch: Epoch(2),
        position: LogPosition(99),
    };
    assert!(matches!(
        store
            .put(
                n1.env(),
                put_req(k1.clone(), br#"{"v":2}"#, None, true, None)
            )
            .await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store
            .put(
                n1.env(),
                put_req(k1.clone(), br#"{"v":2}"#, Some(wrong_ver), false, None)
            )
            .await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store
            .patch(
                n1.env(),
                PatchRequest {
                    key: k2.clone(),
                    ops: vec![PatchOp::Increment {
                        path: "/v".to_owned(),
                        delta: IncrementDelta::Int(1),
                    }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                }
            )
            .await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store
            .delete(n1.env(), del_req(k1.clone(), Some(wrong_ver)))
            .await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store
            .batch(
                n1.env(),
                BatchRequest {
                    ops: vec![BatchMutation::Put(put_req(
                        k1.clone(),
                        br#"{"v":3}"#,
                        None,
                        true,
                        None,
                    ))],
                    idempotency_key: None,
                }
            )
            .await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    let _ = p1;
}

#[tokio::test]
async fn fenced_zombie_owner_rejects_with_fenced_not_not_found_i5() {
    let k1 = Bytes::from_static(b"k1");
    let k2 = Bytes::from_static(b"k2");
    let policy = ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        ..ReconfigPolicy::default()
    };
    let config = DocStoreConfig {
        reconfig_policy: Some(policy),
        ..DocStoreConfig::default()
    };
    let (mut cluster2, o1, _o2, mut store1) = boot_rf2_doc_store(9108, config.clone()).await;
    let (o3, r3) = wire_node_replica(&mut cluster2, "n3", "az-c").await;
    let mut ren1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("ren1");
    let mut ren3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("ren3");
    ren1.renew(o1.env()).await.expect("renew n1");
    ren3.renew(o3.env()).await.expect("renew n3");

    let _ = store1
        .put(
            o1.env(),
            put_req(k1.clone(), br#"{"v":1}"#, None, true, None),
        )
        .await
        .expect("rf2 put");
    cluster2.network().cut_zone("az-b");
    let _ = drive_clock_until(
        Arc::clone(cluster2.world_clock()),
        Duration::from_millis(50),
        store1.get(o1.env(), &k1),
    )
    .await
    .expect("auto-shrink to degraded RF-1");
    assert!(store1.owner().head().degraded);

    // n3 takes over via A6 without wiping n1's memory (simulating a stale zombie owner n1).
    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard3 = StormGuard::default();
    tracker3
        .poll_all(o3.env().primary_store(), o3.env().clock())
        .await
        .expect("poll");
    cluster2
        .world_clock()
        .advance(DEFAULT_LIVENESS_EXPIRY + Duration::from_secs(1));
    ren3.renew(o3.env()).await.expect("renew n3");
    tracker3
        .poll_all(o3.env().primary_store(), o3.env().clock())
        .await
        .expect("poll expired");
    let failover = drive_clock_until(
        Arc::clone(cluster2.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            o3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut guard3,
            DEFAULT_BASE_STAGGER,
            r3,
        ),
    )
    .await
    .expect("A6 takeover");
    let FailoverOutcome::BecameOwner { owner: owner3, .. } = failover else {
        panic!("expected BecameOwner");
    };
    let mut store3 = PartitionDocumentStore::open_and_activate(owner3, o3.env(), config)
        .await
        .expect("open store3");
    let _ = store3
        .put(
            o3.env(),
            put_req(k2.clone(), br#"{"v":10}"#, None, true, None),
        )
        .await
        .expect("new owner writes k2");

    // Stale zombie n1 must report Fenced (NOT NotFound!) and step down.
    let zombie_err = store1
        .patch(
            o1.env(),
            PatchRequest {
                key: k2,
                ops: vec![PatchOp::Increment {
                    path: "/v".to_owned(),
                    delta: IncrementDelta::Int(1),
                }],
                if_version: None,
                idempotency_key: None,
                return_document: false,
            },
        )
        .await
        .expect_err("fenced zombie owner must not return NotFound");
    assert!(matches!(
        zombie_err,
        DocError::Repl(ReplError::Fenced { .. })
    ));
    assert!(store1.owner().is_stepped_down());
}

async fn run_with_post_apply_ambiguous_shrink<F: std::future::Future>(
    cluster: &SimCluster,
    expected_epoch: Epoch,
    fut: F,
) -> F::Output {
    cluster.store().set_faults(ObjectStoreFaults {
        indeterminate_prob: 1.0,
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });
    let store = Arc::clone(cluster.store());
    let world = Arc::clone(cluster.world_clock());
    let done = Arc::new(AtomicBool::new(false));
    let done_drv = Arc::clone(&done);
    let head_obj = ObjectPath::parse("partitions/p0/head").expect("head path");
    let driver = tokio::spawn(async move {
        let mut tripped = false;
        while !done_drv.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world.advance(Duration::from_millis(25));
            if !tripped
                && let Ok(obj) = store.inner().get(&head_obj, None).await
                && let Ok(head) = PartitionHead::from_json_bytes(&obj.bytes)
                && head.epoch == expected_epoch
            {
                tripped = true;
                store.set_faults(ObjectStoreFaults {
                    outage: true,
                    ..ObjectStoreFaults::default()
                });
            }
        }
    });
    let out = fut.await;
    done.store(true, Ordering::SeqCst);
    driver.await.expect("driver");
    cluster.store().set_faults(ObjectStoreFaults::default());
    out
}

#[tokio::test]
async fn auto_shrink_recovers_after_transient_indeterminate_and_outage_object_store_faults() {
    let policy = ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        ..ReconfigPolicy::default()
    };
    let config = DocStoreConfig {
        reconfig_policy: Some(policy),
        ..DocStoreConfig::default()
    };
    let (cluster, n1, _n2, mut store) = boot_rf2_doc_store(9109, config).await;
    let key = Bytes::from_static(b"shrink-retry");
    let _ = store
        .put(
            n1.env(),
            put_req(key.clone(), br#"{"n":10}"#, None, true, Some("init")),
        )
        .await
        .expect("initial rf2 put");

    // Partition peer n2 and inject post-apply AmbiguousWrite during auto-shrink head CAS.
    cluster.network().cut_zone("az-b");
    let patch_req = PatchRequest {
        key: key.clone(),
        ops: vec![PatchOp::Increment {
            path: "/n".to_owned(),
            delta: IncrementDelta::Int(5),
        }],
        if_version: None,
        idempotency_key: Some("shrink-idem".to_owned()),
        return_document: true,
    };
    let first_err = run_with_post_apply_ambiguous_shrink(
        &cluster,
        Epoch(2),
        store.patch(n1.env(), patch_req.clone()),
    )
    .await
    .expect_err("ambiguous shrink head CAS must fail first attempt");
    assert!(matches!(first_err, DocError::Repl(_)));
    assert!(!store.owner().is_ready() && !store.owner().is_stepped_down());

    // After object store heals, retry must reconcile Epoch 2, complete degraded activation
    // (never wedged in EpochNotActivated), and deduplicate the pending patch (`n == 15`).
    let retry = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        store.patch(n1.env(), patch_req),
    )
    .await
    .expect("retry after object-store recovery must succeed");
    assert!(retry.deduplicated);
    assert!(store.owner().is_ready() && store.owner().head().degraded);
    assert_eq!(store.owner().head().epoch, Epoch(2));
    let doc = store
        .get(n1.env(), &key)
        .await
        .expect("get after recovery")
        .expect("present");
    assert_eq!(
        serde_json::from_slice::<Value>(&doc.json).expect("json"),
        json!({"n": 15})
    );
}

#[tokio::test]
async fn auto_shrink_recovers_after_post_cas_degraded_upload_outage() {
    let key = Bytes::from_static(b"shrink-retry");
    let (cluster2, m1, _m2, mut store2) = boot_rf2_doc_store(
        9112,
        DocStoreConfig {
            reconfig_policy: Some(ReconfigPolicy {
                peer_ack_timeout: Duration::from_secs(2),
                retry_backoff: Duration::from_millis(100),
                ..ReconfigPolicy::default()
            }),
            ..DocStoreConfig::default()
        },
    )
    .await;
    let _ = store2
        .put(
            m1.env(),
            put_req(key.clone(), br#"{"n":1}"#, None, true, None),
        )
        .await
        .expect("seed m1");
    cluster2.network().cut_zone("az-b");
    cluster2.store().set_faults(ObjectStoreFaults {
        min_latency_ms: 50,
        max_latency_ms: 50,
        ..ObjectStoreFaults::default()
    });
    let store_handle = Arc::clone(cluster2.store());
    let world2 = Arc::clone(cluster2.world_clock());
    let done = Arc::new(AtomicBool::new(false));
    let done_drv = Arc::clone(&done);
    let head_obj = ObjectPath::parse("partitions/p0/head").expect("head path");
    let driver = tokio::spawn(async move {
        let mut tripped = false;
        while !done_drv.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            world2.advance(Duration::from_millis(25));
            if !tripped
                && let Ok(obj) = store_handle.inner().get(&head_obj, None).await
                && let Ok(head) = PartitionHead::from_json_bytes(&obj.bytes)
                && head.epoch == Epoch(2)
            {
                tripped = true;
                store_handle.set_faults(ObjectStoreFaults {
                    outage: true,
                    ..ObjectStoreFaults::default()
                });
            }
        }
    });
    let get_err = store2
        .get(m1.env(), &key)
        .await
        .expect_err("outage after shrink head CAS must fail");
    done.store(true, Ordering::SeqCst);
    driver.await.expect("driver");
    cluster2.store().set_faults(ObjectStoreFaults::default());
    assert!(matches!(get_err, DocError::Repl(_)));
    assert!(!store2.owner().is_ready() && !store2.owner().is_stepped_down());

    // After object store heals, store2.get must finish activating degraded Epoch 2 and succeed.
    let recovered = store2
        .get(m1.env(), &key)
        .await
        .expect("get after degraded activation retry")
        .expect("present");
    assert!(store2.owner().is_ready() && store2.owner().head().degraded);
    assert_eq!(recovered.json.as_ref(), br#"{"n":1}"#);
}

#[tokio::test]
async fn idempotency_table_enforces_byte_budget_and_drops_unused_payloads() {
    let config = DocStoreConfig {
        max_idempotency_entries: 16_384,
        max_idempotency_bytes: 8 * 1024,
        ..DocStoreConfig::default()
    };
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9110, config).await;

    // 1. Initial Put of a 32 KiB doc with previous=None must NOT retain the 32 KiB new_json.
    let big_pad = "x".repeat(32 * 1024);
    let big_json = Bytes::from(format!(r#"{{"pad":"{big_pad}"}}"#));
    let k_big = Bytes::from_static(b"k-big");
    let big_req = PutRequest {
        key: k_big,
        json: big_json,
        if_version: None,
        if_not_exists: true,
        idempotency_key: Some("idem-big-insert".to_owned()),
    };
    let r1 = store
        .put(n1.env(), big_req.clone())
        .await
        .expect("big insert");
    assert!(store.idempotency_bytes() < 1024);
    let r2 = store
        .put(n1.env(), big_req)
        .await
        .expect("dedup big insert");
    assert!(r2.deduplicated && r2.version == r1.version && r2.previous.is_none());

    // 2. Many ~1 KiB patches must evict FIFO to stay strictly within the 8 KiB byte budget.
    let k_seq = Bytes::from_static(b"k-seq");
    let pad_1k = "z".repeat(1024);
    let _ = store
        .put(
            n1.env(),
            PutRequest {
                key: k_seq.clone(),
                json: Bytes::from(format!(r#"{{"i":0,"p":"{pad_1k}"}}"#)),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
            },
        )
        .await
        .expect("seed k_seq");
    for i in 1..=20 {
        let _ = store
            .patch(
                n1.env(),
                PatchRequest {
                    key: k_seq.clone(),
                    ops: vec![PatchOp::Increment {
                        path: "/i".to_owned(),
                        delta: IncrementDelta::Int(1),
                    }],
                    if_version: None,
                    idempotency_key: Some(format!("patch-{i}")),
                    return_document: true,
                },
            )
            .await
            .expect("patch");
        assert!(store.idempotency_bytes() <= 8 * 1024);
    }
    assert!(store.idempotency_count() < 20);
    // Most recent entry is still cached and deduplicates cleanly.
    let dedup_last = store
        .patch(
            n1.env(),
            PatchRequest {
                key: k_seq,
                ops: vec![PatchOp::Increment {
                    path: "/i".to_owned(),
                    delta: IncrementDelta::Int(1),
                }],
                if_version: None,
                idempotency_key: Some("patch-20".to_owned()),
                return_document: true,
            },
        )
        .await
        .expect("dedup latest");
    assert!(dedup_last.deduplicated);
    assert_eq!(
        serde_json::from_slice::<Value>(&dedup_last.document.expect("doc").json).expect("json")["i"],
        json!(20)
    );
}

#[tokio::test]
async fn sync_applied_log_rejects_non_contiguous_log_gaps() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9111, DocStoreConfig::default()).await;
    for i in 1..=2 {
        let _ = store
            .put(
                n1.env(),
                put_req(
                    Bytes::from(format!("k-{i}")),
                    br#"{"v":1}"#,
                    None,
                    true,
                    None,
                ),
            )
            .await
            .expect("put");
    }
    // Bump to non-degraded RF-2 Epoch 2 and activate so Barrier(2) is committed at pos 4 on n1 & n2.
    let (head1, tok1) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head1");
    let mut head2 = head1.clone();
    head2.epoch = Epoch(2);
    head2.revision += 1;
    head2.write_nonce = 42;
    head2.activated = false;
    head2.degraded = false;
    head2.owner_history.insert(
        2,
        strata_node::coord::OwnerHistoryEntry::new(Epoch(2), "n1"),
    );
    let _ = cas_update_head(n1.env().primary_store(), &tok1, &head2)
        .await
        .expect("cas head2");
    let (loaded2, tok2) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load head2");
    let r1 = Arc::clone(store.owner().local_replica());
    let mut owner2 = PartitionOwner::new("n1", loaded2, tok2, r1).expect("owner2");
    let barrier2_pos = owner2
        .recover_and_activate(n1.env())
        .await
        .expect("activate epoch 2");
    assert!(barrier2_pos.0 >= 4);

    // Trim entries 1..(barrier2_pos - 1) on n1 only: prev=(barrier2_pos - 1) and Barrier(2)
    // remain intact for RF-2 rehydration, while positions 1..=(barrier2_pos - 2) are missing.
    let log = n1.env().log_device().expect("log");
    log.trim_before(LogPosition(barrier2_pos.0 - 1))
        .await
        .expect("trim log");
    let gapped_replica = Arc::new(ReplicaState::open("p0", log).await.expect("reopen replica"));
    let (head_active, tok_active) = load_head(n1.env().primary_store(), "p0")
        .await
        .expect("load active head2");
    let owner = PartitionOwner::new("n1", head_active, tok_active, gapped_replica).expect("owner");
    let Err(err) =
        PartitionDocumentStore::open_and_activate(owner, n1.env(), DocStoreConfig::default()).await
    else {
        panic!("non-contiguous log gap must fail sync_applied_log");
    };
    assert!(
        matches!(err, DocError::Codec(ref msg) if msg.contains("non-contiguous")),
        "expected non-contiguous DocError::Codec, got {err:?}"
    );
}

struct SeededIdemOps {
    put_req: PutRequest,
    put_ver: DocumentVersion,
    patch_req: PatchRequest,
    del_req: DeleteRequest,
    batch_req: BatchRequest,
}

async fn seed_cached_idem_ops(
    env: &strata_sim::SimEnv,
    store: &mut PartitionDocumentStore,
) -> SeededIdemOps {
    let put_key = Bytes::from_static(b"idem-k-put");
    let patch_key = Bytes::from_static(b"idem-k-patch");
    let del_key = Bytes::from_static(b"idem-k-del");
    let tx_key = Bytes::from_static(b"idem-k-tx");

    let put_orig = put_req(put_key, br#"{"v":1}"#, None, true, Some("op-put-1"));
    let p_res = store.put(env, put_orig.clone()).await.expect("seed put");
    let _ = store
        .put(
            env,
            put_req(patch_key.clone(), br#"{"c":0}"#, None, true, None),
        )
        .await
        .expect("seed patch target");
    let patch_orig = PatchRequest {
        key: patch_key,
        ops: vec![PatchOp::Increment {
            path: "/c".to_owned(),
            delta: IncrementDelta::Int(1),
        }],
        if_version: None,
        idempotency_key: Some("op-patch-1".to_owned()),
        return_document: true,
    };
    let _ = store
        .patch(env, patch_orig.clone())
        .await
        .expect("seed patch");
    let _ = store
        .put(
            env,
            put_req(del_key.clone(), br#"{"d":1}"#, None, true, None),
        )
        .await
        .expect("seed del target");
    let del_orig = DeleteRequest {
        key: del_key,
        if_version: None,
        idempotency_key: Some("op-del-1".to_owned()),
    };
    let _ = store
        .delete(env, del_orig.clone())
        .await
        .expect("seed delete");
    let batch_orig = BatchRequest {
        ops: vec![BatchMutation::Put(put_req(
            tx_key,
            br#"{"b":1}"#,
            None,
            true,
            None,
        ))],
        idempotency_key: Some("op-batch-1".to_owned()),
    };
    let _ = store
        .batch(env, batch_orig.clone())
        .await
        .expect("seed batch");
    SeededIdemOps {
        put_req: put_orig,
        put_ver: p_res.version,
        patch_req: patch_orig,
        del_req: del_orig,
        batch_req: batch_orig,
    }
}

#[tokio::test]
async fn partitioned_rf2_owner_rejects_cached_idempotency_hits_and_conflicts_with_quorum_failed_i5()
{
    let (cluster, n1, _n2, mut store) = boot_rf2_doc_store(9114, DocStoreConfig::default()).await;
    let seeded = seed_cached_idem_ops(n1.env(), &mut store).await;

    // Partition peer n2: cached idempotency hits AND conflicts must all return QuorumFailed (`I5`).
    cluster.network().cut_zone("az-b");

    // 1. Exact retries (cached hits) must fail with QuorumFailed, NOT Ok(deduplicated: true).
    assert!(matches!(
        store.put(n1.env(), seeded.put_req.clone()).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store.patch(n1.env(), seeded.patch_req.clone()).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store.delete(n1.env(), seeded.del_req.clone()).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    assert!(matches!(
        store.batch(n1.env(), seeded.batch_req.clone()).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));

    // 2. Conflicting payloads with cached keys must fail with QuorumFailed, NOT IdempotencyConflict.
    let mut conflict_put = seeded.put_req.clone();
    conflict_put.json = Bytes::from_static(br#"{"v":2}"#);
    assert!(matches!(
        store.put(n1.env(), conflict_put.clone()).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    let mut conflict_patch = seeded.patch_req;
    conflict_patch.ops = vec![PatchOp::Increment {
        path: "/c".to_owned(),
        delta: IncrementDelta::Int(9),
    }];
    assert!(matches!(
        store.patch(n1.env(), conflict_patch).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    let mut conflict_del = seeded.del_req;
    conflict_del.key = Bytes::from_static(b"other-key");
    assert!(matches!(
        store.delete(n1.env(), conflict_del).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));
    let mut conflict_tx = seeded.batch_req;
    conflict_tx.ops = vec![BatchMutation::Put(put_req(
        Bytes::from_static(b"idem-k-tx"),
        br#"{"b":2}"#,
        None,
        false,
        None,
    ))];
    assert!(matches!(
        store.batch(n1.env(), conflict_tx).await,
        Err(DocError::Repl(ReplError::QuorumFailed { .. }))
    ));

    // After healing, exact retry deduplicates cleanly and conflict reports IdempotencyConflict.
    cluster.network().heal_all();
    let dedup = store
        .put(n1.env(), seeded.put_req)
        .await
        .expect("retry after heal");
    assert!(dedup.deduplicated && dedup.version == seeded.put_ver);
    assert!(matches!(
        store.put(n1.env(), conflict_put).await,
        Err(DocError::IdempotencyConflict { .. })
    ));
}

async fn setup_a6_fenced_zombie_with_cached_op(
    seed: u64,
    key: Bytes,
    idem_key: &str,
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionDocumentStore,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionDocumentStore,
) {
    let policy = ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        ..ReconfigPolicy::default()
    };
    let config = DocStoreConfig {
        max_idempotency_entries: 1,
        reconfig_policy: Some(policy),
        ..DocStoreConfig::default()
    };
    let (mut cluster, n1, _n2, mut store1) = boot_rf2_doc_store(seed, config.clone()).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;
    let mut ren1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("ren1");
    let mut ren3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("ren3");
    ren1.renew(n1.env()).await.expect("renew n1");
    ren3.renew(n3.env()).await.expect("renew n3");

    cluster.network().cut_zone("az-b");
    let _ = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        store1.put(
            n1.env(),
            put_req(key, br#"{"v":1}"#, None, true, Some(idem_key)),
        ),
    )
    .await
    .expect("degraded RF-1 put");
    assert!(store1.owner().head().degraded);

    // n3 takes over via A6 archive takeover without wiping n1's memory or touching n1's disk.
    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard3 = StormGuard::default();
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll");
    cluster
        .world_clock()
        .advance(DEFAULT_LIVENESS_EXPIRY + Duration::from_secs(1));
    ren3.renew(n3.env()).await.expect("renew n3");
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll expired");
    let failover = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut guard3,
            DEFAULT_BASE_STAGGER,
            r3,
        ),
    )
    .await
    .expect("A6 takeover");
    let FailoverOutcome::BecameOwner { owner: owner3, .. } = failover else {
        panic!("expected BecameOwner");
    };
    let store3 = PartitionDocumentStore::open_and_activate(owner3, n3.env(), config)
        .await
        .expect("open store3");
    (cluster, n1, store1, n3, store3)
}

#[tokio::test]
async fn fenced_a6_zombie_owner_rejects_cached_idempotency_hit_and_conflict_with_fenced_i5() {
    let key = Bytes::from_static(b"zombie-idem-k1");

    // Case A: exact cached idempotency hit on A6-fenced zombie must return Fenced & step down.
    let (_cluster_a, n1_a, mut zombie_a, _n3_a, _store3_a) =
        setup_a6_fenced_zombie_with_cached_op(9115, key.clone(), "op-1").await;
    let hit_err = zombie_a
        .put(
            n1_a.env(),
            put_req(key.clone(), br#"{"v":1}"#, None, true, Some("op-1")),
        )
        .await
        .expect_err("fenced zombie must not return deduplicated Ok");
    assert!(matches!(hit_err, DocError::Repl(ReplError::Fenced { .. })));
    assert!(zombie_a.owner().is_stepped_down());

    // Case B: after n3 evicts "op-1" and commits a new payload under "op-1", a retry hitting
    // zombie n1 must return Fenced & step down (NOT a false IdempotencyConflict).
    let (_cluster_b, n1_b, mut zombie_b, n3_b, mut store3_b) =
        setup_a6_fenced_zombie_with_cached_op(9116, key.clone(), "op-1").await;
    let _ = store3_b
        .put(
            n3_b.env(),
            put_req(
                Bytes::from_static(b"evictor"),
                br#"{"e":1}"#,
                None,
                true,
                Some("op-evict"),
            ),
        )
        .await
        .expect("evict op-1 on n3");
    let _ = store3_b
        .put(
            n3_b.env(),
            put_req(key.clone(), br#"{"v":2}"#, None, false, Some("op-1")),
        )
        .await
        .expect("commit new payload under op-1 on n3");

    let conflict_err = zombie_b
        .put(
            n1_b.env(),
            put_req(key, br#"{"v":2}"#, None, false, Some("op-1")),
        )
        .await
        .expect_err("fenced zombie must not return false IdempotencyConflict");
    assert!(matches!(
        conflict_err,
        DocError::Repl(ReplError::Fenced { .. })
    ));
    assert!(zombie_b.owner().is_stepped_down());
}

#[tokio::test]
async fn oversized_patch_batch_on_2mib_doc_fails_fast_during_staging() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(9117, DocStoreConfig::default()).await;
    let key = Bytes::from_static(b"big-patch-batch");
    let prefix = br#"{"i":0,"p":""#;
    let suffix = br#""}"#;
    // Leave 16 bytes of headroom so incrementing `/i` stays within MAX_DOCUMENT_BYTES.
    let pad_len = MAX_DOCUMENT_BYTES - prefix.len() - suffix.len() - 16;
    let mut big_doc = Vec::with_capacity(MAX_DOCUMENT_BYTES - 16);
    big_doc.extend_from_slice(prefix);
    big_doc.extend(std::iter::repeat_n(b'a', pad_len));
    big_doc.extend_from_slice(suffix);
    assert_eq!(big_doc.len(), MAX_DOCUMENT_BYTES - 16);

    let p1 = store
        .put(
            n1.env(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from(big_doc),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
            },
        )
        .await
        .expect("seed 2 MiB doc");

    // 256 chained Patch entries on a 2 MiB doc (~10 KiB request) must fail fast on op #2 during
    // staging instead of allocating ~512 MiB across all 256 mutations before checking record size.
    let ops = (0..MAX_BATCH_OPS)
        .map(|_| {
            BatchMutation::Patch(PatchRequest {
                key: key.clone(),
                ops: (0..16)
                    .map(|_| PatchOp::Increment {
                        path: "/i".to_owned(),
                        delta: IncrementDelta::Int(1),
                    })
                    .collect(),
                if_version: None,
                idempotency_key: None,
                return_document: false,
            })
        })
        .collect();
    let err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops,
                idempotency_key: Some("oversized-patch-batch".to_owned()),
            },
        )
        .await
        .expect_err("oversized 256-patch batch must fail as InvalidRequest");
    assert!(matches!(err, DocError::InvalidRequest(_)));

    // Existing document must remain completely untouched.
    let current = store
        .get(n1.env(), &key)
        .await
        .expect("get after rejected batch")
        .expect("present");
    assert_eq!(current.version, p1.version);
    assert_eq!(
        serde_json::from_slice::<Value>(&current.json).expect("json")["i"],
        json!(0)
    );

    // VersionMismatch on op #2 still takes precedence over pre-splice size rejection.
    let wrong_ver = DocumentVersion {
        epoch: Epoch(9),
        position: LogPosition(999),
    };
    let mismatch_err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![
                    BatchMutation::Patch(PatchRequest {
                        key: key.clone(),
                        ops: vec![PatchOp::Increment {
                            path: "/i".to_owned(),
                            delta: IncrementDelta::Int(1),
                        }],
                        if_version: Some(p1.version),
                        idempotency_key: None,
                        return_document: false,
                    }),
                    BatchMutation::Patch(PatchRequest {
                        key,
                        ops: vec![PatchOp::Increment {
                            path: "/i".to_owned(),
                            delta: IncrementDelta::Int(1),
                        }],
                        if_version: Some(wrong_ver),
                        idempotency_key: None,
                        return_document: false,
                    }),
                ],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("stale if_version must report VersionMismatch");
    assert!(matches!(mismatch_err, DocError::VersionMismatch { .. }));
}

fn make_near_2mib_counter_doc() -> Bytes {
    let prefix = br#"{"i":0,"p":""#;
    let suffix = br#""}"#;
    let pad_len = MAX_DOCUMENT_BYTES - prefix.len() - suffix.len() - 16;
    let mut big_doc = Vec::with_capacity(MAX_DOCUMENT_BYTES - 16);
    big_doc.extend_from_slice(prefix);
    big_doc.extend(std::iter::repeat_n(b'a', pad_len));
    big_doc.extend_from_slice(suffix);
    assert_eq!(big_doc.len(), MAX_DOCUMENT_BYTES - 16);
    Bytes::from(big_doc)
}

fn two_op_patch_batch(key: &Bytes) -> BatchRequest {
    BatchRequest {
        ops: vec![
            BatchMutation::Patch(PatchRequest {
                key: key.clone(),
                ops: vec![PatchOp::Increment {
                    path: "/i".to_owned(),
                    delta: IncrementDelta::Int(1),
                }],
                if_version: None,
                idempotency_key: None,
                return_document: false,
            }),
            BatchMutation::Patch(PatchRequest {
                key: key.clone(),
                ops: vec![PatchOp::Increment {
                    path: "/i".to_owned(),
                    delta: IncrementDelta::Int(1),
                }],
                if_version: None,
                idempotency_key: None,
                return_document: false,
            }),
        ],
        idempotency_key: None,
    }
}

fn four_key_delete_batch(keys: &[Bytes]) -> BatchRequest {
    BatchRequest {
        ops: keys
            .iter()
            .map(|k| BatchMutation::Delete(del_req(k.clone(), None)))
            .collect(),
        idempotency_key: None,
    }
}

async fn setup_a6_fenced_zombie_with_docs(
    seed: u64,
    docs: &[(Bytes, Bytes)],
) -> (
    SimCluster,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionDocumentStore,
    strata_node::StrataNode<strata_sim::SimEnv>,
    PartitionDocumentStore,
) {
    let policy = ReconfigPolicy {
        peer_ack_timeout: Duration::from_secs(2),
        retry_backoff: Duration::from_millis(100),
        ..ReconfigPolicy::default()
    };
    let config = DocStoreConfig {
        reconfig_policy: Some(policy),
        ..DocStoreConfig::default()
    };
    let (mut cluster, n1, _n2, mut store1) = boot_rf2_doc_store(seed, config.clone()).await;
    let (n3, r3) = wire_node_replica(&mut cluster, "n3", "az-c").await;
    let mut ren1 = LivenessRenewer::new("n1", "az-a", "10.0.0.1:7000", 1).expect("ren1");
    let mut ren3 = LivenessRenewer::new("n3", "az-c", "10.0.0.3:7000", 1).expect("ren3");
    ren1.renew(n1.env()).await.expect("renew n1");
    ren3.renew(n3.env()).await.expect("renew n3");

    cluster.network().cut_zone("az-b");
    for (key, json) in docs {
        let _ = drive_clock_until(
            Arc::clone(cluster.world_clock()),
            Duration::from_millis(50),
            store1.put(
                n1.env(),
                PutRequest {
                    key: key.clone(),
                    json: json.clone(),
                    if_version: None,
                    if_not_exists: true,
                    idempotency_key: None,
                },
            ),
        )
        .await
        .expect("seed degraded RF-1 doc");
    }
    assert!(store1.owner().head().degraded);

    let mut tracker3 = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    let mut guard3 = StormGuard::default();
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll");
    cluster
        .world_clock()
        .advance(DEFAULT_LIVENESS_EXPIRY + Duration::from_secs(1));
    ren3.renew(n3.env()).await.expect("renew n3");
    tracker3
        .poll_all(n3.env().primary_store(), n3.env().clock())
        .await
        .expect("poll expired");
    let failover = drive_clock_until(
        Arc::clone(cluster.world_clock()),
        Duration::from_millis(50),
        takeover_and_activate(
            n3.env(),
            "n3",
            "p0",
            &mut tracker3,
            &mut guard3,
            DEFAULT_BASE_STAGGER,
            r3,
        ),
    )
    .await
    .expect("A6 takeover");
    let FailoverOutcome::BecameOwner { owner: owner3, .. } = failover else {
        panic!("expected BecameOwner");
    };
    let store3 = PartitionDocumentStore::open_and_activate(owner3, n3.env(), config)
        .await
        .expect("open store3");
    (cluster, n1, store1, n3, store3)
}

#[tokio::test]
async fn partitioned_rf2_owner_confirms_authority_before_batch_size_rejection_i5() {
    let (cluster, n1, _n2, mut store) = boot_rf2_doc_store(9118, DocStoreConfig::default()).await;
    let big_doc = make_near_2mib_counter_doc();
    let keys: Vec<Bytes> = (1..=4)
        .map(|i| Bytes::from(format!("part-big-{i}")))
        .collect();
    for key in &keys {
        let _ = store
            .put(
                n1.env(),
                PutRequest {
                    key: key.clone(),
                    json: big_doc.clone(),
                    if_version: None,
                    if_not_exists: true,
                    idempotency_key: None,
                },
            )
            .await
            .expect("seed 2 MiB doc");
    }

    // Partition peer n2: staging a 2-op Patch batch or 4-op Delete batch exceeds 6 MiB solely
    // due to memtable document sizes, so the owner MUST confirm authority and report QuorumFailed.
    cluster.network().cut_zone("az-b");
    let patch_err = store
        .batch(n1.env(), two_op_patch_batch(&keys[0]))
        .await
        .expect_err("partitioned RF-2 owner must report QuorumFailed for patch batch");
    assert!(matches!(
        patch_err,
        DocError::Repl(ReplError::QuorumFailed { .. })
    ));

    let delete_err = store
        .batch(n1.env(), four_key_delete_batch(&keys))
        .await
        .expect_err("partitioned RF-2 owner must report QuorumFailed for delete batch");
    assert!(matches!(
        delete_err,
        DocError::Repl(ReplError::QuorumFailed { .. })
    ));

    // After healing, the authoritative owner confirms read authority and returns InvalidRequest.
    cluster.network().heal_all();
    assert!(matches!(
        store.batch(n1.env(), two_op_patch_batch(&keys[0])).await,
        Err(DocError::InvalidRequest(_))
    ));
    assert!(matches!(
        store.batch(n1.env(), four_key_delete_batch(&keys)).await,
        Err(DocError::InvalidRequest(_))
    ));
}

#[tokio::test]
async fn fenced_a6_zombie_owner_confirms_authority_before_batch_size_rejection_i5() {
    let big_doc = make_near_2mib_counter_doc();

    // Case A: A6-fenced zombie holds stale 2 MiB k1 while authoritative n3 shrinks k1 to {"i":0}.
    let k1 = Bytes::from_static(b"zombie-big-patch");
    let (_cluster_a, n1_a, mut zombie_a, n3_a, mut store3_a) =
        setup_a6_fenced_zombie_with_docs(9119, &[(k1.clone(), big_doc.clone())]).await;
    let _ = store3_a
        .put(
            n3_a.env(),
            put_req(k1.clone(), br#"{"i":0}"#, None, false, None),
        )
        .await
        .expect("shrink k1 on authoritative n3");

    let patch_err = zombie_a
        .batch(n1_a.env(), two_op_patch_batch(&k1))
        .await
        .expect_err("fenced zombie must return Fenced, not InvalidRequest");
    assert!(matches!(
        patch_err,
        DocError::Repl(ReplError::Fenced { .. })
    ));
    assert!(zombie_a.owner().is_stepped_down());

    // The exact same small batch succeeds on authoritative n3.
    let ok_patch = store3_a
        .batch(n3_a.env(), two_op_patch_batch(&k1))
        .await
        .expect("authoritative n3 executes 2-op patch batch");
    assert_eq!(ok_patch.results.len(), 2);

    // Case B: A6-fenced zombie holds four stale 2 MiB docs while authoritative n3 deletes them.
    let keys: Vec<Bytes> = (1..=4)
        .map(|i| Bytes::from(format!("zombie-big-del-{i}")))
        .collect();
    let seeded: Vec<(Bytes, Bytes)> = keys.iter().map(|k| (k.clone(), big_doc.clone())).collect();
    let (_cluster_b, n1_b, mut zombie_b, n3_b, mut store3_b) =
        setup_a6_fenced_zombie_with_docs(9120, &seeded).await;
    for key in &keys {
        let _ = store3_b
            .delete(n3_b.env(), del_req(key.clone(), None))
            .await
            .expect("delete on authoritative n3");
    }

    let delete_err = zombie_b
        .batch(n1_b.env(), four_key_delete_batch(&keys))
        .await
        .expect_err("fenced zombie must return Fenced, not InvalidRequest");
    assert!(matches!(
        delete_err,
        DocError::Repl(ReplError::Fenced { .. })
    ));
    assert!(zombie_b.owner().is_stepped_down());

    // The exact same 4-key delete batch succeeds cleanly on authoritative n3.
    let ok_del = store3_b
        .batch(n3_b.env(), four_key_delete_batch(&keys))
        .await
        .expect("authoritative n3 executes 4-key delete batch");
    assert_eq!(ok_del.results.len(), 4);
}

#[test]
fn json_patch_deep_escaped_2mib_doc_single_pass_regression_doc_r4_sec_001() {
    // 127 nested `{"a":...}` wrapping `{"n":0,"s":"\"AAAA..."}` -> exact depth MAX_JSON_DEPTH (128).
    let depth_wrappers = MAX_JSON_DEPTH - 1;
    let prefix = r#"{"a":"#.repeat(depth_wrappers);
    let suffix = "}".repeat(depth_wrappers);
    let inner_prefix = r#"{"n":0,"s":"\""#;
    let inner_suffix = r#""}"#;
    let overhead = prefix.len() + inner_prefix.len() + inner_suffix.len() + suffix.len();
    let payload_len = MAX_DOCUMENT_BYTES - overhead - 64;
    let mut raw = Vec::with_capacity(MAX_DOCUMENT_BYTES);
    raw.extend_from_slice(prefix.as_bytes());
    raw.extend_from_slice(inner_prefix.as_bytes());
    raw.resize(raw.len() + payload_len, b'A');
    raw.extend_from_slice(inner_suffix.as_bytes());
    raw.extend_from_slice(suffix.as_bytes());
    let doc = Bytes::from(raw);
    assert!(doc.len() < MAX_DOCUMENT_BYTES);

    let base_ptr = "/a".repeat(depth_wrappers);
    let path_n = format!("{base_ptr}/n");
    let path_m = format!("{base_ptr}/m");
    assert!(path_n.len() <= MAX_JSON_POINTER_BYTES);

    // 128 alternating Move ops between /a/.../n and /a/.../m.
    let move_ops: Vec<PatchOp> = (0..MAX_PATCH_OPS)
        .map(|i| {
            if i % 2 == 0 {
                PatchOp::Move {
                    from_path: path_n.clone(),
                    to_path: path_m.clone(),
                }
            } else {
                PatchOp::Move {
                    from_path: path_m.clone(),
                    to_path: path_n.clone(),
                }
            }
        })
        .collect();
    let moved = apply_patch_ops(&doc, &move_ops).expect("128 deep moves on ~2 MiB escaped doc");

    // 128 Increment ops at depth 128.
    let inc_ops: Vec<PatchOp> = (0..MAX_PATCH_OPS)
        .map(|_| PatchOp::Increment {
            path: path_n.clone(),
            delta: IncrementDelta::Int(1),
        })
        .collect();
    let incremented =
        apply_patch_ops(&moved, &inc_ops).expect("128 deep increments on ~2 MiB escaped doc");
    assert!(incremented.len() <= MAX_DOCUMENT_BYTES);
    let needle = format!(r#""n":{MAX_PATCH_OPS}"#);
    assert!(
        std::str::from_utf8(&incremented)
            .expect("valid utf-8")
            .contains(&needle),
        "incremented leaf counter must equal {MAX_PATCH_OPS}"
    );
}

#[test]
fn json_lexer_inplace_string_escape_and_surrogate_validation() {
    // Valid escapes (simple, BMP \uXXXX, surrogate pair \uD83D\uDE00) in keys and values.
    let valid_doc = Bytes::from_static(
        br#"{"k\u002f\uD83D\uDE00":1,"skip":"\"\\\/\b\f\n\r\t\u0000\u0041\u00e9\u4e2d\uD83D\uDE00"}"#,
    );
    let patched = apply_patch_ops(
        &valid_doc,
        &[PatchOp::Increment {
            path: "/k~1\u{1F600}".to_owned(),
            delta: IncrementDelta::Int(4),
        }],
    )
    .expect("valid escapes and surrogate-pair key match");
    let parsed: Value = serde_json::from_slice(&patched).expect("valid JSON");
    assert_eq!(parsed["k/\u{1F600}"], json!(5));

    // Invalid escapes and broken UTF-16 surrogates must all be rejected.
    let invalid_cases: &[&[u8]] = &[
        br#"{"s":"\a"}"#,
        br#"{"s":"\x41"}"#,
        br#"{"s":"\"#,
        br#"{"s":"\u12"}"#,
        br#"{"s":"\u123G"}"#,
        br#"{"s":"\uD800"}"#,
        br#"{"s":"\uD800\n"}"#,
        br#"{"s":"\uD800\u0041"}"#,
        br#"{"s":"\uDC00"}"#,
        br#"{"s":"\uDC00\uD800"}"#,
        b"{\"s\":\"raw\x01ctrl\"}",
    ];
    for raw in invalid_cases {
        let err = apply_patch_ops(
            &Bytes::copy_from_slice(raw),
            &[PatchOp::Set {
                path: "/other".to_owned(),
                value: Bytes::from_static(b"1"),
            }],
        )
        .expect_err("malformed string escape must be rejected");
        assert!(
            matches!(err, PatchError::InvalidJson(_)),
            "expected InvalidJson for {:?}, got {err:?}",
            String::from_utf8_lossy(raw)
        );
    }
}

#[test]
fn json_single_pass_duplicate_key_shadowing_and_move_edge_cases() {
    // Earlier duplicate with wrong type (scalar) is shadowed by later object.
    let doc1 = Bytes::from_static(br#"{"a":42,"a":{"x":1}}"#);
    let res1 = apply_patch_ops(
        &doc1,
        &[PatchOp::Increment {
            path: "/a/x".to_owned(),
            delta: IncrementDelta::Int(9),
        }],
    )
    .expect("later duplicate object shadows earlier scalar");
    assert_eq!(std::str::from_utf8(&res1).unwrap(), r#"{"a":{"x":10}}"#);

    // Earlier duplicate array with out-of-bounds index is shadowed by longer later array.
    let doc2 = Bytes::from_static(br#"{"a":[1],"a":[1,2,3]}"#);
    let res2 = apply_patch_ops(
        &doc2,
        &[PatchOp::Replace {
            path: "/a/2".to_owned(),
            value: Bytes::from_static(b"99"),
        }],
    )
    .expect("later array shadows earlier shorter array");
    assert_eq!(std::str::from_utf8(&res2).unwrap(), r#"{"a":[1,2,99]}"#);

    // Earlier duplicate array with non-numeric segment is shadowed by later object.
    let doc3 = Bytes::from_static(br#"{"a":[1,2],"a":{"foo":3}}"#);
    let res3 = apply_patch_ops(
        &doc3,
        &[PatchOp::Set {
            path: "/a/foo".to_owned(),
            value: Bytes::from_static(b"7"),
        }],
    )
    .expect("later object shadows earlier array on non-numeric key");
    assert_eq!(std::str::from_utf8(&res3).unwrap(), r#"{"a":{"foo":7}}"#);

    // Later scalar shadows earlier valid object -> must fail with TypeMismatch.
    let doc4 = Bytes::from_static(br#"{"a":{"x":1},"a":42}"#);
    let err4 = apply_patch_ops(
        &doc4,
        &[PatchOp::Increment {
            path: "/a/x".to_owned(),
            delta: IncrementDelta::Int(1),
        }],
    )
    .expect_err("later scalar must shadow earlier object");
    assert!(matches!(err4, PatchError::TypeMismatch(_)));

    // Multi-level nested duplicate shadowing discards inner removes from superseded branch.
    let doc5 = Bytes::from_static(br#"{"a":{"b":1,"b":2},"a":{"b":3,"b":{"c":4}}}"#);
    let res5 = apply_patch_ops(
        &doc5,
        &[PatchOp::Increment {
            path: "/a/b/c".to_owned(),
            delta: IncrementDelta::Int(1),
        }],
    )
    .expect("multi-level nested duplicates");
    assert_eq!(
        std::str::from_utf8(&res5).unwrap(),
        r#"{"a":{"b":{"c":5}}}"#
    );

    // Array inside object followed by a duplicate key scans to closing ']' and finds later key.
    let doc6 = Bytes::from_static(br#"{"arr":[{"n":1},"tail"],"arr":[{"n":2},"tail2"]}"#);
    let res6 = apply_patch_ops(
        &doc6,
        &[PatchOp::Increment {
            path: "/arr/0/n".to_owned(),
            delta: IncrementDelta::Int(10),
        }],
    )
    .expect("array inside object shadowed by later duplicate");
    assert_eq!(
        std::str::from_utf8(&res6).unwrap(),
        r#"{"arr":[{"n":12},"tail2"]}"#
    );

    // Move reusing locate_path spans: object member with duplicates, array elements, and root no-op.
    let doc7 = Bytes::from_static(br#"{"x":1,"x":2,"arr":[10,20,30]}"#);
    let res7 = apply_patch_ops(
        &doc7,
        &[
            PatchOp::Move {
                from_path: "/x".to_owned(),
                to_path: "/y".to_owned(),
            },
            PatchOp::Move {
                from_path: "/arr/0".to_owned(),
                to_path: "/arr/-".to_owned(),
            },
            PatchOp::Move {
                from_path: String::new(),
                to_path: String::new(),
            },
        ],
    )
    .expect("move with duplicates, array shift, and root self-move");
    let parsed7: Value = serde_json::from_slice(&res7).expect("valid JSON");
    assert_eq!(parsed7, json!({ "y": 2, "arr": [20, 30, 10] }));
}

#[tokio::test]
async fn bounded_hlc_clamps_60s_wall_skew_h1() {
    use strata_substrate::Clock;

    let mut cluster = SimCluster::new(909, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("head");
    let tok = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let owner = PartitionOwner::new("n1", head, tok, Arc::clone(&r1)).expect("owner");
    let mut store =
        PartitionDocumentStore::open_and_activate(owner, n1.env(), DocStoreConfig::default())
            .await
            .expect("open store");

    let k1 = encode_tuple(&[KeyElement::str("electronics"), KeyElement::str("sku-1")]).expect("k1");
    let peer_wall = n2.env().clock().wall().0;
    store.observe_external_wall(n1.env(), peer_wall);
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: 60_000_000,
    });

    let put1 = store
        .put(
            n1.env(),
            PutRequest {
                key: k1.clone(),
                json: Bytes::from_static(br#"{"price":100}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: Some("h1-1".to_owned()),
            },
        )
        .await
        .expect("put1 under +60s skew");
    let doc1 = store.get(n1.env(), &k1).await.expect("get1").expect("doc1");
    let expected_ceiling =
        i64::try_from(peer_wall + strata_node::DEFAULT_HLC_DRIFT_BOUND_US).unwrap();
    assert_eq!(doc1.updated_at_micros, expected_ceiling);
    assert_eq!(store.hlc().skew_clamps(), 1);

    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: -60_000_000,
    });
    let _put2 = store
        .put(
            n1.env(),
            PutRequest {
                key: k1.clone(),
                json: Bytes::from_static(br#"{"price":120}"#),
                if_version: Some(put1.version),
                if_not_exists: false,
                idempotency_key: Some("h1-2".to_owned()),
            },
        )
        .await
        .expect("put2 under -60s skew");
    let doc2 = store.get(n1.env(), &k1).await.expect("get2").expect("doc2");
    assert_eq!(doc2.updated_at_micros, doc1.updated_at_micros + 1);
}

#[tokio::test]
async fn bounded_hlc_advances_across_sample_gaps_and_failed_batch_does_not_tick() {
    use strata_substrate::Clock;

    let (mut cluster, n1, n2, mut store) = boot_rf2_doc_store(911, DocStoreConfig::default()).await;
    let k1 = encode_tuple(&[KeyElement::str("electronics"), KeyElement::str("sku-1")]).expect("k1");
    let peer_wall = n2.env().clock().wall().0;
    store.observe_external_wall(n1.env(), peer_wall);

    // Advance virtual monotonic + wall clock by 5 s with no new peer samples (degraded RF 1 /
    // heartbeat gap). Healthy wall clock must advance smoothly without false clamping.
    cluster.world_clock().advance(Duration::from_secs(5));
    let healthy_wall = i64::try_from(n1.env().clock().wall().0).unwrap();
    let put1 = store
        .put(
            n1.env(),
            PutRequest {
                key: k1.clone(),
                json: Bytes::from_static(br#"{"price":130}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: Some("h1-gap-1".to_owned()),
            },
        )
        .await
        .expect("put after 5s gap with healthy clock");
    let doc1 = store.get(n1.env(), &k1).await.expect("get1").expect("doc1");
    assert_eq!(doc1.updated_at_micros, healthy_wall);
    assert_eq!(store.hlc().skew_clamps(), 0);

    // A rejected Batch must not advance HLC state or increment skew_clamps.
    cluster.apply_fault(&FaultEvent::SetWallSkew {
        node_id: "n1".to_owned(),
        offset_us: 60_000_000,
    });
    let hlc_before = store.hlc().last_hlc_us();
    let clamps_before = store.hlc().skew_clamps();
    let stale_ver = DocumentVersion {
        epoch: put1.version.epoch,
        position: LogPosition(put1.version.position.0 + 99),
    };
    let err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![BatchMutation::Put(PutRequest {
                    key: k1,
                    json: Bytes::from_static(br#"{"price":999}"#),
                    if_version: Some(stale_ver),
                    if_not_exists: false,
                    idempotency_key: None,
                })],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("stale if_version batch must fail");
    assert!(matches!(err, DocError::VersionMismatch { .. }));
    assert_eq!(store.hlc().last_hlc_us(), hlc_before);
    assert_eq!(store.hlc().skew_clamps(), clamps_before);
}

#[tokio::test]
async fn strict_json_ingress_rejects_non_object_and_duplicate_keys() {
    let mut cluster = SimCluster::new(910, Redundancy::MultiZone);
    let (n1, r1) = wire_node_replica(&mut cluster, "n1", "az-a").await;
    let (_n2, _r2) = wire_node_replica(&mut cluster, "n2", "az-b").await;

    let head = PartitionHead::initial(
        "p0",
        "n1",
        BTreeSet::from(["n1".to_owned(), "n2".to_owned()]),
        1,
    )
    .expect("head");
    let tok = create_head(n1.env().primary_store(), &head)
        .await
        .expect("create head");
    let owner = PartitionOwner::new("n1", head, tok, Arc::clone(&r1)).expect("owner");
    let mut store =
        PartitionDocumentStore::open_and_activate(owner, n1.env(), DocStoreConfig::default())
            .await
            .expect("open store");
    let k1 = encode_tuple(&[KeyElement::str("electronics"), KeyElement::str("sku-1")]).expect("k1");

    store
        .put(
            n1.env(),
            PutRequest {
                key: k1.clone(),
                json: Bytes::from_static(br#"{"price":100}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
            },
        )
        .await
        .expect("valid object put");

    for bad_doc in [
        &b"[1,2,3]"[..],
        &b"42"[..],
        &br#"{"a":1,"a":2}"#[..],
        &br#"{"a":1,"\u0061":2}"#[..],
        &br#"{"nested":{"x":1,"x":2}}"#[..],
    ] {
        let err = store
            .put(
                n1.env(),
                PutRequest {
                    key: k1.clone(),
                    json: Bytes::copy_from_slice(bad_doc),
                    if_version: None,
                    if_not_exists: false,
                    idempotency_key: None,
                },
            )
            .await
            .expect_err("must reject invalid JSON document");
        assert!(matches!(err, DocError::InvalidDocument(_)));
    }

    for op in [
        PatchOp::Set {
            path: String::new(),
            value: Bytes::from_static(b"[1,2]"),
        },
        PatchOp::Set {
            path: "/meta".to_owned(),
            value: Bytes::from_static(br#"{"k":1,"k":2}"#),
        },
        PatchOp::Move {
            from_path: "/price".to_owned(),
            to_path: String::new(),
        },
    ] {
        let err = store
            .patch(
                n1.env(),
                PatchRequest {
                    key: k1.clone(),
                    ops: vec![op],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                },
            )
            .await
            .expect_err("invalid patch value must fail");
        assert!(matches!(err, DocError::Patch(_)));
    }
}

#[tokio::test]
async fn patch_move_to_root_preserves_root_object_invariant() {
    let (_cluster, n1, _n2, mut store) = boot_rf2_doc_store(912, DocStoreConfig::default()).await;
    let k1 = encode_tuple(&[KeyElement::str("electronics"), KeyElement::str("sku-1")]).expect("k1");
    store
        .put(
            n1.env(),
            PutRequest {
                key: k1.clone(),
                json: Bytes::from_static(br#"{"price":100,"arr":[1,2]}"#),
                if_version: None,
                if_not_exists: true,
                idempotency_key: None,
            },
        )
        .await
        .expect("put");

    // Moving scalar or array to root "" must be rejected in both Patch and Batch.
    for from_path in ["/price", "/arr"] {
        let err = store
            .patch(
                n1.env(),
                PatchRequest {
                    key: k1.clone(),
                    ops: vec![PatchOp::Move {
                        from_path: from_path.to_owned(),
                        to_path: String::new(),
                    }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                },
            )
            .await
            .expect_err("move non-object to root must fail");
        assert!(matches!(err, DocError::Patch(PatchError::InvalidJson(_))));
    }

    let batch_err = store
        .batch(
            n1.env(),
            BatchRequest {
                ops: vec![BatchMutation::Patch(PatchRequest {
                    key: k1.clone(),
                    ops: vec![PatchOp::Move {
                        from_path: "/price".to_owned(),
                        to_path: String::new(),
                    }],
                    if_version: None,
                    idempotency_key: None,
                    return_document: false,
                })],
                idempotency_key: None,
            },
        )
        .await
        .expect_err("batch move of scalar to root must fail");
    assert!(matches!(
        batch_err,
        DocError::Patch(PatchError::InvalidJson(_))
    ));

    // Moving an object member to root "" is allowed and keeps the root-object invariant.
    store
        .patch(
            n1.env(),
            PatchRequest {
                key: k1.clone(),
                ops: vec![
                    PatchOp::Set {
                        path: "/nested".to_owned(),
                        value: Bytes::from_static(br#"{"ok":true}"#),
                    },
                    PatchOp::Move {
                        from_path: "/nested".to_owned(),
                        to_path: String::new(),
                    },
                ],
                if_version: None,
                idempotency_key: None,
                return_document: true,
            },
        )
        .await
        .expect("moving object to root should succeed");
    let doc = store.get(n1.env(), &k1).await.expect("get").expect("doc");
    assert_eq!(doc.json.as_ref(), br#"{"ok":true}"#);
}
