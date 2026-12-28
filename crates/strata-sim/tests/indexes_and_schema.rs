//! Deterministic Phase 5 `strata-sim` verification (`I11`, `S2`, `X1`):
//! - `S2`: CEL filter pushdown & `GetMany` oracle across memtable/tombstones/runtime errors
//! - `I11`: synchronous local secondary index convergence under puts, updates, deletes, and failed CAS
//! - `X1`: online global index build, `sourceVersion` verification, dead markers, and feed convergence
//! - Query metrics advice and declarative `ApplySchema` / soft `DropKeyspace` / `UndropKeyspace`.

#[path = "indexes_and_schema/global_and_schema.rs"]
mod global_and_schema;
#[path = "indexes_and_schema/harness.rs"]
mod harness;

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{KeyElement, decode_tuple};
use strata_node::cel::{CelMatch, CelProgram};
use strata_node::doc::{
    DeleteRequest, DocumentVersion, GetManyRequest, PartitionDocumentStore, PutRequest,
    ScanComponent, ScanPattern, ScanRequest,
};
use strata_node::index::{
    LocalIndexScanOptions, delete_with_local_indexes, put_with_local_indexes, scan_local_index,
};
use strata_sim::InvariantId;
use strata_substrate::LogPosition;

use harness::{
    OWNER, create_orders_schema, enc, local_status_index, make_cluster, open_partition_store,
};

async fn seed_cel_dataset(
    store: &mut PartitionDocumentStore,
    env: &strata_sim::SimEnv,
    seed: u64,
) -> BTreeMap<Bytes, Bytes> {
    let mut oracle = BTreeMap::new();
    for i in 0_u64..40 {
        let tenant = if i % 2 == 0 { "t-even" } else { "t-odd" };
        let key = enc(&[tenant, &format!("ord-{i:03}")]);
        let json = if i % 7 == 0 {
            Bytes::from(format!(
                r#"{{"price":"bad-{i}","status":"open","idx":{i}}}"#
            ))
        } else {
            let price = (i * 150) + (seed % 50);
            let status = if i % 3 == 0 { "open" } else { "closed" };
            Bytes::from(format!(
                r#"{{"price":{price},"status":"{status}","idx":{i}}}"#
            ))
        };
        store
            .put(
                env,
                PutRequest {
                    key: key.clone(),
                    json: json.clone(),
                    ..PutRequest::default()
                },
            )
            .await
            .unwrap();
        oracle.insert(key, json);
    }
    for i in [2_u64, 14, 28] {
        let key = enc(&["t-even", &format!("ord-{i:03}")]);
        store
            .delete(
                env,
                DeleteRequest {
                    key: key.clone(),
                    if_version: None,
                    idempotency_key: None,
                },
            )
            .await
            .unwrap();
        oracle.remove(&key);
    }
    oracle
}

async fn run_paginated_cel_scan(
    store: &mut PartitionDocumentStore,
    env: &strata_sim::SimEnv,
    expr: &str,
) -> (Vec<Bytes>, u64) {
    let mut actual_keys = Vec::new();
    let mut total_errors = 0_u64;
    let mut page_token = None;
    loop {
        let page = store
            .scan_linearizable(
                env,
                &ScanRequest {
                    pattern: ScanPattern::new().eq(KeyElement::str("t-even")),
                    total_levels: 2,
                    limit: 3,
                    page_token,
                    filter_cel: Some(expr.to_owned()),
                    include_metrics: true,
                    ..ScanRequest::default()
                },
            )
            .await
            .unwrap();
        total_errors += page.metrics.filter_errors;
        actual_keys.extend(page.documents.into_iter().map(|d| d.key));
        let Some(tok) = page.next_page_token else {
            break;
        };
        page_token = Some(tok);
    }
    (actual_keys, total_errors)
}

#[tokio::test]
async fn s2_cel_pushdown_and_get_many_match_reference_oracle_across_seeds() {
    assert_eq!(InvariantId::S2.to_string(), "S2");
    let expr = r#"doc.price < 2500.5 && key[0] == "t-even" && doc.status == "open""#;
    let prog = CelProgram::compile(expr).unwrap();

    for seed in [501_u64, 502, 503] {
        let fx = make_cluster(seed);
        let (mut store, _) = open_partition_store(&fx, OWNER, "p0", Some(1)).await;
        let oracle = seed_cel_dataset(&mut store, &fx.owner_env, seed).await;

        let mut expected_keys = Vec::new();
        let mut expected_errors = 0_u64;
        for (k, v) in &oracle {
            let tuple = decode_tuple(k).unwrap();
            if tuple.0[0] != KeyElement::str("t-even") {
                continue;
            }
            match prog.eval_bool(v, &tuple) {
                CelMatch::Matched => expected_keys.push(k.clone()),
                CelMatch::NotMatched => {}
                CelMatch::RuntimeError => expected_errors += 1,
            }
        }

        let (actual_keys, total_errors) =
            run_paginated_cel_scan(&mut store, &fx.owner_env, expr).await;
        assert_eq!(actual_keys, expected_keys);
        assert_eq!(total_errors, expected_errors);
        assert!(total_errors > 0);

        let probe_keys = vec![
            expected_keys[0].clone(),
            enc(&["t-even", "missing-key"]),
            expected_keys[0].clone(),
            enc(&["t-even", "ord-000"]),
        ];
        let gm = store
            .get_many_linearizable(
                &fx.owner_env,
                &GetManyRequest {
                    keys: probe_keys,
                    filter_cel: Some(expr.to_owned()),
                },
            )
            .await
            .unwrap();
        assert_eq!(gm.entries.len(), 4);
        assert!(gm.entries[0].document.is_some());
        assert!(gm.entries[1].document.is_none());
        assert!(gm.entries[2].document.is_some());
        assert!(gm.entries[3].document.is_none());
        assert!(gm.entries[3].filter_error);
        assert_eq!(gm.filter_errors, 1);
    }
}

async fn seed_local_index_docs(
    store: &mut PartitionDocumentStore,
    env: &strata_sim::SimEnv,
    schema: &strata_node::catalog::KeyspaceSchema,
) -> (
    BTreeMap<Bytes, (String, Option<i64>)>,
    BTreeMap<Bytes, DocumentVersion>,
) {
    let mut oracle = BTreeMap::new();
    let mut versions = BTreeMap::new();
    for i in 0_i64..15 {
        let key = enc(&["t1", &format!("o-{i:02}")]);
        let status = if i % 2 == 0 { "open" } else { "shipped" };
        let amount = (i % 5 != 0).then_some((15 - i) * 10);
        let json = match amount {
            Some(a) => Bytes::from(format!(r#"{{"status":"{status}","amount":{a}}}"#)),
            None => Bytes::from(format!(r#"{{"status":"{status}"}}"#)),
        };
        let put = put_with_local_indexes(
            store,
            env,
            schema,
            PutRequest {
                key: key.clone(),
                json,
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
        oracle.insert(key.clone(), (status.to_owned(), amount));
        versions.insert(key, put.version);
    }
    (oracle, versions)
}

#[tokio::test]
async fn i11_local_secondary_index_converges_atomically_across_mutations_and_cas_failures() {
    assert_eq!(InvariantId::I11.to_string(), "I11");
    let fx = make_cluster(511);
    let schema = create_orders_schema(&fx, vec![local_status_index()]).await;
    let (mut store, _) = open_partition_store(&fx, OWNER, "p0", Some(1)).await;
    let (mut oracle, versions) = seed_local_index_docs(&mut store, &fx.owner_env, &schema).await;

    // Stale CAS must fail and leave local index untouched.
    let k2 = enc(&["t1", "o-02"]);
    assert!(
        put_with_local_indexes(
            &mut store,
            &fx.owner_env,
            &schema,
            PutRequest {
                key: k2.clone(),
                json: Bytes::from_static(br#"{"status":"shipped","amount":999}"#),
                if_version: Some(DocumentVersion {
                    epoch: versions[&k2].epoch,
                    position: LogPosition(9999),
                }),
                ..PutRequest::default()
            },
        )
        .await
        .is_err()
    );

    // Valid update + delete update local index atomically.
    put_with_local_indexes(
        &mut store,
        &fx.owner_env,
        &schema,
        PutRequest {
            key: k2.clone(),
            json: Bytes::from_static(br#"{"status":"shipped","amount":5}"#),
            if_version: Some(versions[&k2]),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    oracle.insert(k2, ("shipped".into(), Some(5)));

    let k4 = enc(&["t1", "o-04"]);
    let del = delete_with_local_indexes(
        &mut store,
        &fx.owner_env,
        &schema,
        DeleteRequest {
            key: k4.clone(),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    assert!(del.deleted);
    oracle.remove(&k4);

    for status in ["open", "shipped"] {
        let mut expected: Vec<(i64, Bytes)> = oracle
            .iter()
            .filter_map(|(k, (s, amt))| (s == status).then_some((*amt)?).map(|a| (a, k.clone())))
            .collect();
        expected.sort();
        let expected_keys: Vec<Bytes> = expected.into_iter().map(|(_, k)| k).collect();
        let actual = scan_local_index(
            &mut store,
            &fx.owner_env,
            &schema,
            "by_status_amount",
            &LocalIndexScanOptions {
                group_prefix: vec![KeyElement::str("t1")],
                suffix: vec![ScanComponent::Exact(KeyElement::str(status))],
                limit: 50,
                ..LocalIndexScanOptions::default()
            },
        )
        .await
        .unwrap();
        let actual_keys: Vec<Bytes> = actual.into_iter().map(|d| d.key).collect();
        assert_eq!(actual_keys, expected_keys, "status={status}");
    }
}
