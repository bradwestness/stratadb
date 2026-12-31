//! Live integration test for PR 4.2 Rust `StrataClient` parity:
//! - Initial routing warmup on `connect()`
//! - Clean domain schema & upgrade-gate admin RPCs (zero protobuf leakage)
//! - Routed `batch`, `delete_range`, and `scan_all_partitions_with_metrics`

use bytes::Bytes;
use strata_keys::{KeyElement, KeyPattern, PatternElem};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use stratadb_client::{
    ApplySchemaRequest, BatchMutation, ClientConfig, ClientFeedImageMode, ClientKeyLevelKind,
    ClientTierProfile, KeyLevelSpec, KeyspaceRef, KeyspaceSpec, PutOptions, ScanOptions,
    StrataClient,
};
use tempfile::TempDir;

#[tokio::test]
async fn live_client_warms_routing_routes_delete_range_and_uses_domain_admin_types() {
    let dir = TempDir::new().expect("tempdir");
    let node = RunningNode::start(dev_config("n1".into(), "z1".into(), dir.path(), false))
        .await
        .expect("start node");
    let cfg = ClientConfig::new(node.endpoint_uri());
    let client = StrataClient::connect(cfg).await.expect("connect");

    let default_ks = KeyspaceRef::new("default", "default");
    assert!(
        client.cached_routing(&default_ks).await.is_some(),
        "connect() must warm initial routing table"
    );

    // Domain-typed schema admin RPCs (create_keyspace, list_keyspaces, apply_schema, drop_keyspace).
    let items_ks = KeyspaceRef::new("default", "items");
    let spec = KeyspaceSpec {
        keyspace: items_ks.clone(),
        tier_profile: ClientTierProfile::Full,
        key_levels: vec![
            KeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
            KeyLevelSpec {
                name: "id".to_owned(),
                level_type: ClientKeyLevelKind::String,
            },
        ],
        group_depth: 1,
        feed_images: ClientFeedImageMode::NewAndOld,
        default_ttl_seconds: None,
        indexes: Vec::new(),
        max_group_bytes: None,
    };
    assert!(
        client
            .create_keyspace(&spec, true)
            .await
            .expect("create_keyspace")
    );
    let listed = client.list_keyspaces("default").await.expect("list");
    assert!(listed.iter().any(|s| s.keyspace == items_ks));

    let applied = client
        .apply_schema(&ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![spec],
            dry_run: true,
            ..ApplySchemaRequest::default()
        })
        .await
        .expect("apply_schema dry_run");
    assert!(!applied.applied);

    // UpgradeGate domain RPCs.
    let set_res = client
        .set_upgrade_gate(true, "0.6.0", "client parity test")
        .await
        .expect("set_upgrade_gate");
    assert!(set_res.paused);
    let got_res = client.get_upgrade_gate().await.expect("get_upgrade_gate");
    assert!(got_res.configured && got_res.paused && got_res.target_version == "0.6.0");
    client
        .set_upgrade_gate(false, "0.6.0", "resume")
        .await
        .expect("clear gate");

    verify_routed_batch_delete_range_and_scan(&client, &items_ks).await;

    let dropped = client
        .drop_keyspace(&items_ks, Some(60))
        .await
        .expect("drop_keyspace");
    assert!(dropped.dropped);
    node.shutdown().await.expect("shutdown");
}

async fn verify_routed_batch_delete_range_and_scan(client: &StrataClient, items_ks: &KeyspaceRef) {
    // Routed batch + delete_range + scan_all_partitions_with_metrics.
    let ops = vec![
        BatchMutation::Put {
            key: vec![
                KeyElement::String("t1".to_owned()),
                KeyElement::String("a1".to_owned()),
            ],
            json: Bytes::from_static(br#"{"n":1}"#),
            options: PutOptions::default(),
        },
        BatchMutation::Put {
            key: vec![
                KeyElement::String("t1".to_owned()),
                KeyElement::String("b1".to_owned()),
            ],
            json: Bytes::from_static(br#"{"n":2}"#),
            options: PutOptions::default(),
        },
        BatchMutation::Put {
            key: vec![
                KeyElement::String("t1".to_owned()),
                KeyElement::String("b2".to_owned()),
            ],
            json: Bytes::from_static(br#"{"n":3}"#),
            options: PutOptions::default(),
        },
        BatchMutation::Put {
            key: vec![
                KeyElement::String("t1".to_owned()),
                KeyElement::String("c1".to_owned()),
            ],
            json: Bytes::from_static(br#"{"n":4}"#),
            options: PutOptions::default(),
        },
    ];
    let batch = client
        .batch(items_ks, &ops, None, None)
        .await
        .expect("batch");
    assert_eq!(batch.result_count, 4);

    let del = client
        .delete_range(
            items_ks,
            Some(&[
                KeyElement::String("t1".to_owned()),
                KeyElement::String("b0".to_owned()),
            ]),
            Some(&[
                KeyElement::String("t1".to_owned()),
                KeyElement::String("c0".to_owned()),
            ]),
            10,
            None,
        )
        .await
        .expect("delete_range");
    assert_eq!(del.deleted_count, 2);
    assert!(!del.has_more);

    let scan_page = client
        .scan_all_partitions_with_metrics(
            items_ks,
            &KeyPattern(vec![PatternElem::Any, PatternElem::Any]),
            ScanOptions {
                populate_metrics: true,
                limit: 10,
                ..ScanOptions::default()
            },
        )
        .await
        .expect("scan_all_partitions_with_metrics");
    assert_eq!(scan_page.documents.len(), 2);
    assert!(scan_page.metrics.is_some());
}
