//! Live 6-language cross-SDK matrix verifying:
//! 1. Application schema & admin RPCs (`CreateKeyspace`, `ListKeyspaces`, `DescribeKeyspace`,
//!    `GetIndexAdvice`, `DropKeyspace`, `UndropKeyspace`)
//! 2. Time-travel & query extensions (`History`, `Get(as_of_micros)`, `Aggregate`, `Watch`)
//! 3. Live change-feed consumer lifecycle (`EnsureConsumer`, `ListConsumers`, `Subscribe`,
//!    `Checkpoint`, `GetCheckpoints`, `DropConsumer`) with `FaultProxy` TCP drop & 503
//!    disconnect/reconnect resume verification across all 6 SDKs.

mod common;

use serde_json::{Value, json};
use strata_conformance::{FaultController, FaultProxy, GrpcFaultProxy, ProxyFault, StdioRunner};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;

async fn call_ok(runner: &mut StdioRunner, op: &str, args: Value) -> Value {
    let resp = runner
        .call(op, args)
        .await
        .unwrap_or_else(|e| panic!("[{}] transport error on {op}: {e}", runner.name()));
    assert!(
        resp.ok,
        "[{}] expected ok on {op}, got {:?}",
        runner.name(),
        resp.error
    );
    resp.value
}

async fn verify_schema_admin_lifecycle(runner: &mut StdioRunner, ns: &str, ks: &str) {
    let create = call_ok(
        runner,
        "create_keyspace",
        json!({
            "spec": {
                "keyspace": { "namespace": ns, "keyspace": ks },
                "tier_profile": "full",
                "key_levels": [
                    { "name": "category", "level_type": "string" },
                    { "name": "sku", "level_type": "string" }
                ],
                "group_depth": 1
            },
            "if_not_exists": true
        }),
    )
    .await;
    assert_eq!(
        create["created"],
        true,
        "[{}] create_keyspace",
        runner.name()
    );

    let listed = call_ok(runner, "list_keyspaces", json!({ "namespace": ns })).await;
    let ks_arr = listed["keyspaces"].as_array().expect("keyspaces array");
    assert!(
        ks_arr.iter().any(|item| item["keyspace"] == ks),
        "[{}] list_keyspaces missing {ks}: {listed}",
        runner.name()
    );

    let desc = call_ok(
        runner,
        "describe_keyspace",
        json!({ "keyspace": { "namespace": ns, "keyspace": ks } }),
    )
    .await;
    assert_eq!(
        desc["spec"]["keyspace"],
        ks,
        "[{}] describe_keyspace mismatch: {desc}",
        runner.name()
    );

    let advice = call_ok(
        runner,
        "get_index_advice",
        json!({ "keyspace": { "namespace": ns, "keyspace": ks } }),
    )
    .await;
    assert!(
        advice["recommendations"].is_array(),
        "[{}] get_index_advice missing recommendations array: {advice}",
        runner.name()
    );

    let dropped = call_ok(
        runner,
        "drop_keyspace",
        json!({ "keyspace": { "namespace": ns, "keyspace": ks }, "grace_period_seconds": 300 }),
    )
    .await;
    assert_eq!(
        dropped["dropped"],
        true,
        "[{}] drop_keyspace",
        runner.name()
    );

    let restored = call_ok(
        runner,
        "undrop_keyspace",
        json!({ "keyspace": { "namespace": ns, "keyspace": ks } }),
    )
    .await;
    assert_eq!(
        restored["restored"],
        true,
        "[{}] undrop_keyspace",
        runner.name()
    );
}

async fn seed_query_docs(runner: &mut StdioRunner, ks_ref: &Value) {
    for (key, doc) in [
        (
            json!(["audio", "sku-1"]),
            json!({ "name": "Studio Mic", "price": 100, "dept": "audio" }),
        ),
        (
            json!(["audio", "sku-1"]),
            json!({ "name": "Studio Mic", "price": 250, "dept": "audio" }),
        ),
        (
            json!(["audio", "sku-2"]),
            json!({ "name": "Headphones", "price": 350, "dept": "audio" }),
        ),
        (
            json!(["displays", "sku-3"]),
            json!({ "name": "4K Monitor", "price": 600, "dept": "displays" }),
        ),
    ] {
        let _ = call_ok(
            runner,
            "put",
            json!({ "keyspace": ks_ref, "key": key, "json": doc }),
        )
        .await;
    }
}

async fn verify_query_extensions(runner: &mut StdioRunner, ns: &str, ks: &str) {
    let ks_ref = json!({ "namespace": ns, "keyspace": ks });
    seed_query_docs(runner, &ks_ref).await;
    verify_history_and_as_of(runner, &ks_ref).await;
    verify_aggregate_and_watch(runner, &ks_ref).await;
}

async fn verify_history_and_as_of(runner: &mut StdioRunner, ks_ref: &Value) {
    let hist = call_ok(
        runner,
        "history",
        json!({ "keyspace": ks_ref, "key": ["audio", "sku-1"], "limit": 10 }),
    )
    .await;
    let entries = hist["entries"].as_array().expect("history entries array");
    assert!(
        entries.len() >= 2,
        "[{}] expected >= 2 history entries, got {hist}",
        runner.name()
    );
    let v1_ts = entries[0]["committed_at_micros"]
        .as_i64()
        .expect("committed_at_micros on v1");
    assert_eq!(entries[0]["json"]["price"], 100);
    assert_eq!(entries[1]["json"]["price"], 250);

    let as_of = call_ok(
        runner,
        "get_as_of",
        json!({ "keyspace": ks_ref, "key": ["audio", "sku-1"], "as_of_micros": v1_ts }),
    )
    .await;
    assert!(
        as_of["document"].is_object(),
        "[{}] get_as_of missing document: {as_of}",
        runner.name()
    );
    assert_eq!(
        as_of["document"]["json"]["price"],
        100,
        "[{}] get_as_of returned wrong version: {as_of}",
        runner.name()
    );
}

async fn verify_aggregate_and_watch(runner: &mut StdioRunner, ks_ref: &Value) {
    let agg = call_ok(
        runner,
        "aggregate",
        json!({
            "keyspace": ks_ref,
            "pattern": ["*"],
            "filter_cel": "doc.price >= 200",
            "group_by": ["doc.dept"],
            "metrics": [
                { "alias": "cnt", "op": "COUNT" },
                { "alias": "sum_price", "op": "SUM", "field_path": "price" }
            ],
            "include_metrics": true
        }),
    )
    .await;
    assert_eq!(
        agg["total_matched_docs"],
        3,
        "[{}] aggregate total_matched_docs: {agg}",
        runner.name()
    );
    let buckets = agg["buckets"].as_array().expect("aggregate buckets");
    assert_eq!(
        buckets.len(),
        2,
        "[{}] aggregate group count: {agg}",
        runner.name()
    );

    let watched = call_ok(
        runner,
        "watch",
        json!({
            "keyspace": ks_ref,
            "pattern": ["*"],
            "filter_cel": "doc.price >= 300",
            "include_initial": true,
            "max_items": 10,
            "wait_ms": 150
        }),
    )
    .await;
    let items = watched["items"].as_array().expect("watch items");
    let entered_count = items
        .iter()
        .filter(|it| it["type"] == "event" && it["transition"] == "ENTERED")
        .count();
    assert!(
        entered_count >= 2,
        "[{}] expected >= 2 ENTERED watch items, got {watched}",
        runner.name()
    );
}

async fn verify_feed_reconnect_resume(
    runner: &mut StdioRunner,
    proxy: &dyn FaultController,
    ns: &str,
    ks: &str,
) {
    let ks_ref = json!({ "namespace": ns, "keyspace": ks });
    let group = format!("cg_{}", runner.name());
    let _ = call_ok(
        runner,
        "ensure_consumer",
        json!({ "keyspace": ks_ref, "consumer_group": group, "principal": runner.name() }),
    )
    .await;

    let consumers = call_ok(runner, "list_consumers", json!({ "keyspace": ks_ref })).await;
    let cg_list = consumers["consumers"].as_array().expect("consumers array");
    assert!(
        cg_list.iter().any(|c| c["consumer_group"] == group),
        "[{}] list_consumers missing {group}: {consumers}",
        runner.name()
    );

    // Subscribe batch 1 from beginning, checkpoint highest cursor per partition.
    let sub1 = call_ok(
        runner,
        "subscribe",
        json!({
            "keyspace": ks_ref,
            "consumer_group": group,
            "from_beginning": true,
            "max_items": 100
        }),
    )
    .await;
    let items1 = sub1["items"].as_array().expect("items1");
    let mut best_cursor: Option<(String, u64, u64)> = None;
    for item in items1 {
        if let Some(c) = item.get("cursor").filter(|v| v.is_object()) {
            let pid = c["partition_id"].as_str().unwrap_or("p0").to_owned();
            let epoch = c["epoch"].as_u64().unwrap_or(1);
            let pos = c["position"].as_u64().unwrap_or(0);
            if best_cursor.as_ref().is_none_or(|b| pos >= b.2) {
                best_cursor = Some((pid, epoch, pos));
            }
        }
    }
    let (pid, epoch, last_pos1) = best_cursor.unwrap_or_else(|| {
        panic!(
            "[{}] expected at least one cursor in subscribe batch 1: {sub1}",
            runner.name()
        )
    });

    let _ = call_ok(
        runner,
        "checkpoint",
        json!({
            "keyspace": ks_ref,
            "consumer_group": group,
            "cursors": [{ "partition_id": pid, "epoch": epoch, "position": last_pos1 }]
        }),
    )
    .await;

    let _ = call_ok(
        runner,
        "put",
        json!({
            "keyspace": ks_ref,
            "key": ["audio", "sku-after-drop"],
            "json": { "name": "Resumed Event", "price": 499, "dept": "audio" }
        }),
    )
    .await;

    inject_disconnect_and_verify_resume(runner, proxy, &ks_ref, &group).await;

    let dropped_cg = call_ok(
        runner,
        "drop_consumer",
        json!({ "keyspace": ks_ref, "consumer_group": group, "force": true }),
    )
    .await;
    assert_eq!(
        dropped_cg["dropped"],
        true,
        "[{}] drop_consumer",
        runner.name()
    );
}

async fn inject_disconnect_and_verify_resume(
    runner: &mut StdioRunner,
    proxy: &dyn FaultController,
    ks_ref: &Value,
    group: &str,
) {
    proxy.push_fault(ProxyFault::ForPath {
        path_contains: "/Subscribe".to_owned(),
        fault: Box::new(ProxyFault::DropConnection),
    });
    proxy.push_fault(ProxyFault::ForPath {
        path_contains: "/Subscribe".to_owned(),
        fault: Box::new(ProxyFault::InjectStatus {
            http_status: 503,
            code: "Unavailable".to_owned(),
            reason: "TRANSIENT_DISCONNECT".to_owned(),
            retry_after_ms: Some(10),
        }),
    });

    let resumed = runner
        .call(
            "subscribe",
            json!({
                "keyspace": ks_ref,
                "consumer_group": group,
                "from_checkpoint": true,
                "max_items": 50
            }),
        )
        .await
        .expect("subscribe resume call");
    assert!(
        resumed.ok,
        "[{}] subscribe did not recover from disconnect+503: {:?}",
        runner.name(),
        resumed.error
    );
    assert!(
        resumed.attempts >= 3,
        "[{}] expected >= 3 attempts across drop+503, got {}",
        runner.name(),
        resumed.attempts
    );
    let items2 = resumed.value["items"].as_array().expect("resumed items");
    assert!(
        items2.iter().any(|e| {
            e["key"]
                .as_array()
                .is_some_and(|k| k.last().and_then(Value::as_str) == Some("sku-after-drop"))
        }),
        "[{}] resumed feed missing post-disconnect write: {}",
        runner.name(),
        resumed.value
    );
}

#[tokio::test]
async fn live_6_language_query_admin_and_stream_resilience_matrix() {
    let dir = TempDir::new().unwrap();
    let scratch = TempDir::new().unwrap();
    let mut cfg = dev_config(
        "qas-matrix-node".to_owned(),
        "local".to_owned(),
        dir.path(),
        false,
    );
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.http_listen_addr = Some("127.0.0.1:0".to_owned());

    let node = RunningNode::start(cfg).await.unwrap();
    let http_addr = node.http_addr().expect("http gateway enabled");
    let proxy = FaultProxy::start(http_addr).await.unwrap();
    let grpc_proxy = GrpcFaultProxy::start(node.local_addr()).await.unwrap();
    let proxy_url = proxy.base_url();
    let grpc_proxy_url = grpc_proxy.base_url();

    let prepared = common::prepare_runners(
        &common::repo_root(),
        scratch.path(),
        env!("CARGO_BIN_EXE_strata-conformance-rust-runner"),
    );
    let names: Vec<&str> = prepared.iter().map(|r| r.name.as_str()).collect();
    eprintln!("=== Live Query/Admin/Stream Matrix Languages: {names:?} ===");

    for spec in &prepared {
        let args_ref: Vec<&str> = spec.args.iter().map(String::as_str).collect();
        let mut runner =
            StdioRunner::spawn(&spec.name, &spec.program, &args_ref, spec.cwd.as_deref()).unwrap();
        let ns = format!("ns_{}", spec.name);
        let ks = format!("ks_{}", spec.name);
        let cfg_resp = runner
            .call(
                "configure",
                json!({
                    "base_url": proxy_url,
                    "grpc_url": grpc_proxy_url,
                    "namespace": ns,
                    "keyspace": ks,
                    "max_retries": 4
                }),
            )
            .await
            .unwrap();
        assert!(cfg_resp.ok, "[{}] configure failed", spec.name);

        verify_schema_admin_lifecycle(&mut runner, &ns, &ks).await;
        verify_query_extensions(&mut runner, &ns, &ks).await;
        let controller: &dyn FaultController = if spec.name == "rust" {
            &grpc_proxy
        } else {
            &proxy
        };
        verify_feed_reconnect_resume(&mut runner, controller, &ns, &ks).await;
        eprintln!(
            "  [{}] PASS (admin + history/as_of/aggregate/watch + disconnect/resume)",
            spec.name
        );
        runner.close().await.unwrap();
    }

    grpc_proxy.shutdown().await;
    proxy.shutdown().await;
    node.shutdown().await.unwrap();
}
