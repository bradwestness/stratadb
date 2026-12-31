//! Live regression tests for PR 1.1 (`fix/generation-and-storage-safety`):
//! - Active cluster generation (`gen-2+`) honored across catalog, routing, consumers, checkpoints
//! - Direct writes to internal global index keyspaces rejected with `INTERNAL_KEYSPACE`
//! - `DropConsumer` and idle consumer cleanup unmount internal `.leases.` / `.deadletter.` keyspaces
//! - TTL expiry sweeper cleans up local secondary index entries alongside `EXPIRED` tombstones

use std::num::NonZeroU64;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Env, ObjectPath, ObjectStore};
use tempfile::TempDir;
use tonic::Code;
use tonic::transport::Channel;

fn ks_ref(ns: &str, ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: ns.to_owned(),
        keyspace: ks.to_owned(),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|p| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*p).to_owned())),
            })
            .collect(),
    }
}

fn orders_spec(ns: &str, ks: &str, indexes: Vec<v1::IndexSpec>) -> v1::KeyspaceSpec {
    let str_lvl = |name: &str| v1::KeyLevelSpec {
        name: name.to_owned(),
        level_type: v1::KeyLevelType::String as i32,
    };
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ns, ks)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![str_lvl("tenant"), str_lvl("id")],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        indexes,
        ..v1::KeyspaceSpec::default()
    }
}

async fn start_node_with_gen(
    id: &str,
    dir: &std::path::Path,
    generation: u64,
) -> (RunningNode, String) {
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir, true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.dr.generation = NonZeroU64::new(generation).expect("non-zero generation");
    let node = RunningNode::start(cfg).await.expect("start node");
    let uri = format!("http://{}", node.local_addr());
    (node, uri)
}

async fn connect_clients(
    uri: String,
) -> (
    StrataAdminClient<Channel>,
    StrataDataClient<Channel>,
    StrataFeedClient<Channel>,
) {
    let admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let data = StrataDataClient::connect(uri.clone()).await.expect("data");
    let feed = StrataFeedClient::connect(uri).await.expect("feed");
    (admin, data, feed)
}

#[tokio::test]
async fn generation_two_writes_catalog_consumers_and_checkpoints_under_gen_2() {
    let dir = TempDir::new().expect("tempdir");
    let (node, uri) = start_node_with_gen("gen2-node", dir.path(), 2).await;
    let (mut admin, mut data, mut feed) = connect_clients(uri).await;

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("shop", "orders", Vec::new())),
            if_not_exists: true,
        })
        .await
        .expect("create_keyspace");
    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("get_routing")
        .into_inner();
    let pid = routing.partitions[0].partition_id.clone();

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("shop", "orders")),
        key: Some(str_key(&["t1", "o1"])),
        json: Bytes::from_static(br#"{"total":42}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put under gen-2");

    admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            consumer_group: "billing".to_owned(),
            principal: "worker-1".to_owned(),
        })
        .await
        .expect("ensure_consumer");

    feed.checkpoint(v1::CheckpointRequest {
        keyspace: Some(ks_ref("shop", "orders")),
        consumer_group: "billing".to_owned(),
        cursors: vec![v1::FeedCursor {
            partition_id: pid.clone(),
            epoch: 1,
            position: 1,
        }],
    })
    .await
    .expect("checkpoint");

    let cps = feed
        .get_checkpoints(v1::GetCheckpointsRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            consumer_group: "billing".to_owned(),
        })
        .await
        .expect("get_checkpoints")
        .into_inner();
    assert_eq!(cps.cursors.len(), 1);
    assert_eq!(cps.cursors[0].position, 1);

    admin
        .drain_node(v1::DrainNodeRequest {
            node_id: "gen2-node".to_owned(),
            drain: false,
            reason: "verify gen-2 audit".to_owned(),
        })
        .await
        .expect("drain_node audit");

    let store = node.context().env.primary_store();
    let (primary_head, _) = strata_node::coord::load_head(store, &node.context().partition_id)
        .await
        .expect("load primary head");
    assert_eq!(primary_head.generation, 2);
    let (dyn_head, _) = strata_node::coord::load_head(store, &pid)
        .await
        .expect("load dynamic head");
    assert_eq!(dyn_head.generation, 2);

    let gen1 = store
        .list(Some(&ObjectPath::parse("gen-1").unwrap()), None)
        .await
        .expect("list gen-1");
    assert!(
        gen1.is_empty(),
        "no catalog/consumer/checkpoint/audit objects should be written under gen-1: {gen1:?}"
    );
    let gen2 = store
        .list(Some(&ObjectPath::parse("gen-2").unwrap()), None)
        .await
        .expect("list gen-2");
    assert!(gen2.iter().any(|m| {
        m.path
            .as_str()
            .contains("keyspaces/shop/orders/schema.json")
    }));
    assert!(gen2.iter().any(|m| {
        m.path
            .as_str()
            .contains("consumers/shop/orders/checkpoints/billing.json")
    }));
    assert!(gen2.iter().any(|m| m.path.as_str().contains("audit/")));

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn direct_writes_to_internal_index_keyspace_are_rejected_with_internal_keyspace() {
    let dir = TempDir::new().expect("tempdir");
    let (node, uri) = start_node_with_gen("idx-guard-node", dir.path(), 1).await;
    let (mut admin, mut data, _) = connect_clients(uri).await;

    let global_idx = v1::IndexSpec {
        name: "by_email".to_owned(),
        scope: v1::IndexScope::Global as i32,
        key_levels: vec![v1::IndexKeyLevelSpec {
            name: "email".to_owned(),
            level_type: v1::KeyLevelType::String as i32,
            source_expr: "$.email".to_owned(),
        }],
        state: v1::IndexState::Active as i32,
    };
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("shop", "users", vec![global_idx])),
            if_not_exists: true,
        })
        .await
        .expect("create users");

    let put_err = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("shop", "users.by_email")),
            key: Some(str_key(&["a@b.com", "u1"])),
            json: Bytes::from_static(br#"{"sourceVersion":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("direct put to global index keyspace must fail");
    assert_eq!(put_err.code(), Code::InvalidArgument);
    let detail = decode_error_detail(put_err.details()).expect("error detail");
    assert_eq!(
        detail.info.as_ref().map(|i| i.reason.as_str()),
        Some("INTERNAL_KEYSPACE")
    );

    let del_err = data
        .delete(v1::DeleteRequest {
            keyspace: Some(ks_ref("shop", "users.by_email")),
            key: Some(str_key(&["a@b.com", "u1"])),
            ..v1::DeleteRequest::default()
        })
        .await
        .expect_err("direct delete to global index keyspace must fail");
    assert_eq!(del_err.code(), Code::InvalidArgument);

    // Consumer lease & deadletter keyspaces remain writable.
    let ensured = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref("shop", "users")),
            consumer_group: "sync".to_owned(),
            principal: "svc".to_owned(),
        })
        .await
        .expect("ensure_consumer")
        .into_inner();
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("shop", &ensured.lease_keyspace)),
        key: Some(str_key(&["instance", "i1"])),
        json: Bytes::from_static(br#"{"instanceId":"i1"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("consumer lease keyspace remains writable");

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn drop_consumer_and_idle_cleanup_unmount_internal_keyspaces() {
    let dir = TempDir::new().expect("tempdir");
    let (node, uri) = start_node_with_gen("consumer-drop-node", dir.path(), 1).await;
    let (mut admin, mut data, _) = connect_clients(uri).await;

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("shop", "events", Vec::new())),
            if_not_exists: true,
        })
        .await
        .expect("create events");

    let c1 = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref("shop", "events")),
            consumer_group: "group_a".to_owned(),
            principal: "svc".to_owned(),
        })
        .await
        .expect("ensure group_a")
        .into_inner();
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("shop", &c1.lease_keyspace)),
        key: Some(str_key(&["instance", "i1"])),
        json: Bytes::from_static(br#"{"instanceId":"i1"}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("lease keyspace writable before drop");

    admin
        .drop_consumer(v1::DropConsumerRequest {
            keyspace: Some(ks_ref("shop", "events")),
            consumer_group: "group_a".to_owned(),
            force: true,
        })
        .await
        .expect("drop group_a");

    let write_after_drop = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("shop", &c1.lease_keyspace)),
            key: Some(str_key(&["instance", "i1"])),
            json: Bytes::from_static(br#"{"instanceId":"i1"}"#),
            ..v1::PutRequest::default()
        })
        .await;
    assert!(
        write_after_drop.is_err(),
        "dropped consumer lease keyspace must be unmounted and reject writes"
    );

    // Idle consumer cleanup with explicit short TTL drops and unmounts stale consumers.
    let c2 = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref("shop", "events")),
            consumer_group: "group_idle".to_owned(),
            principal: "svc".to_owned(),
        })
        .await
        .expect("ensure group_idle")
        .into_inner();
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut dropped = 0_u64;
    while Instant::now() < deadline {
        dropped = node
            .context()
            .run_consumer_cleanup_with_ttl(1)
            .await
            .expect("run_consumer_cleanup_with_ttl");
        if dropped > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(dropped, 1);

    let write_after_idle_drop = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("shop", &c2.lease_keyspace)),
            key: Some(str_key(&["instance", "i2"])),
            json: Bytes::from_static(br#"{"instanceId":"i2"}"#),
            ..v1::PutRequest::default()
        })
        .await;
    assert!(
        write_after_idle_drop.is_err(),
        "idle-dropped consumer lease keyspace must be unmounted and reject writes"
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn ttl_expiry_sweep_removes_orphan_local_secondary_index_entries() {
    let dir = TempDir::new().expect("tempdir");
    let (node, uri) = start_node_with_gen("ttl-idx-node", dir.path(), 1).await;
    let (mut admin, mut data, _) = connect_clients(uri).await;

    let local_idx = v1::IndexSpec {
        name: "by_status".to_owned(),
        scope: v1::IndexScope::Local as i32,
        key_levels: vec![
            v1::IndexKeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
                source_expr: "$key.tenant".to_owned(),
            },
            v1::IndexKeyLevelSpec {
                name: "status".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
                source_expr: "$.status".to_owned(),
            },
        ],
        state: v1::IndexState::Active as i32,
    };
    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec("shop", "jobs", vec![local_idx])),
            if_not_exists: true,
        })
        .await
        .expect("create jobs");

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("shop", "jobs")),
        key: Some(str_key(&["t1", "j1"])),
        json: Bytes::from_static(br#"{"status":"open"}"#),
        ttl_seconds: Some(1),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put indexed ttl doc");

    let deadline = Instant::now() + Duration::from_secs(4);
    let mut swept = 0_u64;
    while Instant::now() < deadline {
        swept = node
            .context()
            .run_expiry_sweep_all_once()
            .await
            .expect("run_expiry_sweep_all_once");
        if swept > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(swept, 1);

    let scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("shop", "jobs")),
            pattern: Some(v1::KeyPattern {
                components: vec![
                    v1::KeyComponentMatcher {
                        matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
                            value: Some(v1::key_value::Value::StringValue("t1".to_owned())),
                        })),
                    },
                    v1::KeyComponentMatcher {
                        matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
                            value: Some(v1::key_value::Value::StringValue("open".to_owned())),
                        })),
                    },
                ],
            }),
            index_hint: Some("by_status".to_owned()),
            ..v1::ScanRequest::default()
        })
        .await
        .expect("local index scan after ttl sweep")
        .into_inner();
    assert_eq!(scan.documents.len(), 0);

    node.shutdown().await.expect("shutdown");
}
