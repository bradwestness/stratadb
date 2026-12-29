//! Unit tests for atomic local secondary index maintenance on `Patch` and `Batch`,
//! online backfill/purge, and normal `Scan`/`Snapshot` isolation (`I11`).

use bytes::Bytes;
use strata_keys::encode_tuple;
use strata_substrate::Env;

use crate::catalog::{IndexDef, IndexKeyLevelDef, IndexScope, IndexState, KeyLevelKind};
use crate::doc::{
    BatchMutation, BatchRequest, DeleteRequest, DocError, DocStoreConfig, MAX_BATCH_OPS, PatchOp,
    PatchRequest, PutRequest, ScanComponent, ScanPattern, ScanRequest, SnapshotRequest,
    WriteExpiry,
};
use crate::index::tests::{TestEnv, enc, open_store, orders_schema};
use crate::index::{
    IndexError, LocalIndexScanOptions, backfill_local_index, batch_with_local_indexes,
    delete_with_local_indexes, local_index_marker, patch_with_local_indexes,
    purge_local_index_entries, put_with_local_indexes, scan_local_index, scan_local_index_page,
};

fn local_idx(state: IndexState) -> IndexDef {
    IndexDef {
        name: "by_status".to_owned(),
        scope: IndexScope::Local,
        key_levels: vec![
            IndexKeyLevelDef {
                name: "tenant".to_owned(),
                level_type: KeyLevelKind::String,
                source_expr: "$key.tenant".to_owned(),
            },
            IndexKeyLevelDef {
                name: "status".to_owned(),
                level_type: KeyLevelKind::String,
                source_expr: "$.status".to_owned(),
            },
        ],
        state,
    }
}

#[tokio::test]
async fn patch_batch_backfill_purge_and_normal_scan_isolation_work_atomically() {
    let env = TestEnv::new();
    let (mut store, _rep) = open_store(&env, "p0", Some(1)).await;
    let schema = orders_schema(&env, vec![local_idx(IndexState::Active)]).await;

    let _ = store
        .put(
            &env,
            PutRequest {
                key: enc(&["t1", "o0"]),
                json: Bytes::from_static(br#"{"status":"legacy"}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    let backfilled = backfill_local_index(&mut store, &env, &schema, &schema.indexes[0])
        .await
        .unwrap();
    assert_eq!(backfilled, 1);

    let _ = put_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PutRequest {
            key: enc(&["t1", "o1"]),
            json: Bytes::from_static(br#"{"status":"open"}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    let _ = patch_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PatchRequest {
            key: enc(&["t1", "o1"]),
            ops: vec![PatchOp::Set {
                path: "/status".to_owned(),
                value: Bytes::from_static(br#""paid""#),
            }],
            return_document: true,
            ..PatchRequest::default()
        },
    )
    .await
    .unwrap();

    let batch_res = batch_with_local_indexes(
        &mut store,
        &env,
        &schema,
        BatchRequest {
            ops: vec![
                BatchMutation::Put(PutRequest {
                    key: enc(&["t1", "o2"]),
                    json: Bytes::from_static(br#"{"status":"paid"}"#),
                    ..PutRequest::default()
                }),
                BatchMutation::Delete(DeleteRequest {
                    key: enc(&["t1", "o0"]),
                    if_version: None,
                    idempotency_key: None,
                }),
            ],
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(batch_res.results.len(), 2);

    let paid = scan_local_index(
        &mut store,
        &env,
        &schema,
        "by_status",
        &LocalIndexScanOptions {
            group_prefix: vec![strata_keys::KeyElement::str("t1")],
            suffix: vec![ScanComponent::Exact(strata_keys::KeyElement::str("paid"))],
            ..LocalIndexScanOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(paid.len(), 2);

    assert_isolation_and_purge(&mut store, &env, &schema).await;
}

async fn assert_isolation_and_purge(
    store: &mut crate::doc::PartitionDocumentStore,
    env: &TestEnv,
    schema: &crate::catalog::KeyspaceSchema,
) {
    let normal = store
        .scan_linearizable(
            env,
            &ScanRequest {
                pattern: ScanPattern::new()
                    .eq(strata_keys::KeyElement::str("t1"))
                    .any(),
                total_levels: 2,
                ..ScanRequest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(normal.documents.len(), 2);
    let snap = store
        .snapshot_page(env, &SnapshotRequest::default())
        .await
        .unwrap();
    assert_eq!(snap.documents.len(), 2);

    let purged = purge_local_index_entries(store, env, schema, "by_status")
        .await
        .unwrap();
    assert_eq!(purged, 2);
    let snap_after = store
        .snapshot_page(env, &SnapshotRequest::default())
        .await
        .unwrap();
    assert_eq!(snap_after.documents.len(), 2);
}

#[tokio::test]
async fn idempotent_retries_and_max_batch_ops_preserve_local_indexes() {
    let env = TestEnv::new();
    let (mut store, _rep) = open_store(&env, "p_idem", Some(1)).await;
    let schema = orders_schema(&env, vec![local_idx(IndexState::Active)]).await;

    let put_req = PutRequest {
        key: enc(&["t1", "o1"]),
        json: Bytes::from_static(br#"{"status":"open"}"#),
        if_not_exists: true,
        idempotency_key: Some("idem-put-1".to_owned()),
        ..PutRequest::default()
    };
    let put1 = put_with_local_indexes(&mut store, &env, &schema, put_req.clone())
        .await
        .unwrap();
    let put2 = put_with_local_indexes(&mut store, &env, &schema, put_req)
        .await
        .unwrap();
    assert_eq!(put1.version, put2.version);
    assert!(put2.deduplicated);

    // Patch changes indexed field AND carries if_version + precondition_cel.
    let patch_req = PatchRequest {
        key: enc(&["t1", "o1"]),
        ops: vec![PatchOp::Set {
            path: "/status".to_owned(),
            value: Bytes::from_static(br#""closed""#),
        }],
        if_version: Some(put1.version),
        precondition_cel: Some(r#"doc.status == "open""#.to_owned()),
        idempotency_key: Some("idem-patch-1".to_owned()),
        return_document: true,
        ..PatchRequest::default()
    };
    let patch1 = patch_with_local_indexes(&mut store, &env, &schema, patch_req.clone())
        .await
        .unwrap();
    let patch2 = patch_with_local_indexes(&mut store, &env, &schema, patch_req)
        .await
        .unwrap();
    assert_eq!(patch1.version, patch2.version);
    assert!(patch2.deduplicated);

    // Batch with if_not_exists + changing indexed field retries cleanly with same idempotency_key.
    let batch_req = BatchRequest {
        ops: vec![
            BatchMutation::Put(PutRequest {
                key: enc(&["t1", "o2"]),
                json: Bytes::from_static(br#"{"status":"open"}"#),
                if_not_exists: true,
                ..PutRequest::default()
            }),
            BatchMutation::Patch(PatchRequest {
                key: enc(&["t1", "o1"]),
                ops: vec![PatchOp::Set {
                    path: "/status".to_owned(),
                    value: Bytes::from_static(br#""archived""#),
                }],
                if_version: Some(patch1.version),
                ..PatchRequest::default()
            }),
        ],
        idempotency_key: Some("idem-batch-1".to_owned()),
    };
    let b1 = batch_with_local_indexes(&mut store, &env, &schema, batch_req.clone())
        .await
        .unwrap();
    let b2 = batch_with_local_indexes(&mut store, &env, &schema, batch_req)
        .await
        .unwrap();
    assert_eq!(b1.version, b2.version);
    assert!(b2.deduplicated);

    // Delete with if_version retries cleanly under idempotency_key.
    let del_req = DeleteRequest {
        key: enc(&["t1", "o2"]),
        if_version: Some(b1.version),
        idempotency_key: Some("idem-del-1".to_owned()),
    };
    let d1 = delete_with_local_indexes(&mut store, &env, &schema, del_req.clone())
        .await
        .unwrap();
    let d2 = delete_with_local_indexes(&mut store, &env, &schema, del_req)
        .await
        .unwrap();
    assert!(d1.deleted && d2.deleted && d2.deduplicated);
    assert_eq!(d1.version, d2.version);

    // Full MAX_BATCH_OPS (256) user batch with local index must succeed cleanly.
    let ops: Vec<BatchMutation> = (0..MAX_BATCH_OPS)
        .map(|i| {
            BatchMutation::Put(PutRequest {
                key: enc(&["t2", &format!("ord-{i:04}")]),
                json: Bytes::from_static(br#"{"status":"bulk"}"#),
                ..PutRequest::default()
            })
        })
        .collect();
    let bulk = batch_with_local_indexes(
        &mut store,
        &env,
        &schema,
        BatchRequest {
            ops,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(bulk.results.len(), MAX_BATCH_OPS);
}

#[tokio::test]
async fn local_index_entries_inherit_source_ttl_and_reject_reserved_client_keys() {
    let env = TestEnv::new();
    let cfg = DocStoreConfig {
        group_depth: Some(1),
        default_ttl_s: Some(60),
        ..DocStoreConfig::default()
    };
    let head = crate::coord::PartitionHead::initial(
        "p_ttl",
        "n1",
        std::collections::BTreeSet::from(["n1".to_owned()]),
        1,
    )
    .unwrap();
    let tok = crate::coord::create_head(env.primary_store(), &head)
        .await
        .unwrap();
    let rep = std::sync::Arc::new(
        crate::repl::ReplicaState::open("p_ttl", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner =
        crate::repl::PartitionOwner::new("n1", head, tok, std::sync::Arc::clone(&rep)).unwrap();
    let mut store = crate::doc::PartitionDocumentStore::open_and_activate(owner, &env, cfg)
        .await
        .unwrap();
    let schema = orders_schema(&env, vec![local_idx(IndexState::Active)]).await;

    let _ = put_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PutRequest {
            key: enc(&["t1", "never"]),
            json: Bytes::from_static(br#"{"status":"live"}"#),
            expiry: Some(WriteExpiry::NeverExpire),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    let _ = put_with_local_indexes(
        &mut store,
        &env,
        &schema,
        PutRequest {
            key: enc(&["t1", "ephemeral"]),
            json: Bytes::from_static(br#"{"status":"live"}"#),
            expiry: None,
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();

    // Advance clock past default_ttl_s (60s): ephemeral doc + its index entry expire, never stays.
    env.clock().advance(std::time::Duration::from_secs(120));
    let remaining = scan_local_index(
        &mut store,
        &env,
        &schema,
        "by_status",
        &LocalIndexScanOptions {
            group_prefix: vec![strata_keys::KeyElement::str("t1")],
            suffix: vec![ScanComponent::Exact(strata_keys::KeyElement::str("live"))],
            ..LocalIndexScanOptions::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, enc(&["t1", "never"]));
}

#[tokio::test]
async fn direct_client_access_to_reserved_local_index_keys_is_rejected() {
    let env = TestEnv::new();
    let (mut store, _rep) = open_store(&env, "p_reserved", Some(1)).await;
    let forged_key = encode_tuple(&[
        strata_keys::KeyElement::str("t1"),
        local_index_marker("by_status"),
        strata_keys::KeyElement::str("live"),
        strata_keys::KeyElement::Bytes(enc(&["t2", "secret"])),
    ])
    .unwrap();
    assert!(matches!(
        store
            .put(
                &env,
                PutRequest {
                    key: forged_key.clone(),
                    json: Bytes::from_static(br#"{"forged":true}"#),
                    ..PutRequest::default()
                },
            )
            .await,
        Err(DocError::InvalidKeyBytes(_))
    ));
    assert!(matches!(
        store.get(&env, &forged_key).await,
        Err(DocError::InvalidKeyBytes(_))
    ));
    assert!(matches!(
        store
            .scan_linearizable(
                &env,
                &ScanRequest {
                    pattern: ScanPattern::new()
                        .eq(strata_keys::KeyElement::str("t1"))
                        .eq(local_index_marker("by_status")),
                    total_levels: 4,
                    ..ScanRequest::default()
                },
            )
            .await,
        Err(DocError::InvalidKeyBytes(_))
    ));
}

#[tokio::test]
async fn local_index_scan_supports_pagination_and_reverse_order() {
    let env = TestEnv::new();
    let (mut store, _rep) = open_store(&env, "p_page", Some(1)).await;
    let schema = orders_schema(&env, vec![local_idx(IndexState::Active)]).await;

    for i in 0..5 {
        let _ = put_with_local_indexes(
            &mut store,
            &env,
            &schema,
            PutRequest {
                key: enc(&["t1", &format!("o{i}")]),
                json: Bytes::from(format!(r#"{{"status":"s{i}"}}"#)),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    }

    let mut fwd = Vec::new();
    let mut token = None;
    loop {
        let page = scan_local_index_page(
            &mut store,
            &env,
            &schema,
            "by_status",
            &LocalIndexScanOptions {
                group_prefix: vec![strata_keys::KeyElement::str("t1")],
                suffix: vec![ScanComponent::Any],
                limit: 2,
                page_token: token,
                reverse: false,
                ..LocalIndexScanOptions::default()
            },
        )
        .await
        .unwrap();
        fwd.extend(page.documents.into_iter().map(|d| d.key));
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(fwd.len(), 5);
    assert_eq!(fwd[0], enc(&["t1", "o0"]));
    assert_eq!(fwd[4], enc(&["t1", "o4"]));

    let mut rev = Vec::new();
    let mut rev_tok = None;
    loop {
        let page = scan_local_index_page(
            &mut store,
            &env,
            &schema,
            "by_status",
            &LocalIndexScanOptions {
                group_prefix: vec![strata_keys::KeyElement::str("t1")],
                suffix: vec![ScanComponent::Any],
                limit: 2,
                page_token: rev_tok,
                reverse: true,
                ..LocalIndexScanOptions::default()
            },
        )
        .await
        .unwrap();
        rev.extend(page.documents.into_iter().map(|d| d.key));
        rev_tok = page.next_page_token;
        if rev_tok.is_none() {
            break;
        }
    }
    fwd.reverse();
    assert_eq!(rev, fwd);

    // Ensure mismatched scope still returns IndexError::ScopeMismatch.
    let mut global_schema = schema.clone();
    global_schema.indexes[0].scope = IndexScope::Global;
    assert!(matches!(
        scan_local_index_page(
            &mut store,
            &env,
            &global_schema,
            "by_status",
            &LocalIndexScanOptions::default(),
        )
        .await,
        Err(IndexError::ScopeMismatch { .. })
    ));
}
