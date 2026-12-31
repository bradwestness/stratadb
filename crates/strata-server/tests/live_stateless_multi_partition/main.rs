//! Live end-to-end integration tests for multi-partition stateless (`object` & `memory-object`)
//! nodes: dynamic keyspaces, SST folding, local & global secondary indexes, metadata-only splits,
//! `PartitionSealed` feed lineage, live profile switching, TTL expiry sweep, and clean restart.

mod profile_and_ttl;

use std::time::Duration;

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection,
};
use strata_server::runtime::RunningNode;

pub(crate) fn stateless_node_config(dir: &std::path::Path, node_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: "az-a".to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::MemoryObject,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: None,
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: "0000000000000001".to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

pub(crate) fn ks_ref(ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: ks.to_owned(),
    }
}

pub(crate) fn tuple_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

pub(crate) fn key_level(name: &str) -> v1::KeyLevelSpec {
    v1::KeyLevelSpec {
        name: name.to_owned(),
        level_type: v1::KeyLevelType::String as i32,
    }
}

fn exact_comp(s: &str) -> v1::KeyComponentMatcher {
    v1::KeyComponentMatcher {
        matcher: Some(v1::key_component_matcher::Matcher::Exact(v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue(s.to_owned())),
        })),
    }
}

fn any_comp() -> v1::KeyComponentMatcher {
    v1::KeyComponentMatcher {
        matcher: Some(v1::key_component_matcher::Matcher::Any(true)),
    }
}

fn orders_spec() -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref("orders")),
        tier_profile: v1::TierProfile::Object as i32,
        key_levels: vec![key_level("tenant"), key_level("order_id")],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        indexes: vec![
            v1::IndexSpec {
                name: "by_status".into(),
                scope: v1::IndexScope::Local as i32,
                key_levels: vec![
                    v1::IndexKeyLevelSpec {
                        name: "tenant".into(),
                        level_type: v1::KeyLevelType::String as i32,
                        source_expr: "$key.tenant".into(),
                    },
                    v1::IndexKeyLevelSpec {
                        name: "status".into(),
                        level_type: v1::KeyLevelType::String as i32,
                        source_expr: "$.status".into(),
                    },
                ],
                state: v1::IndexState::Active as i32,
            },
            v1::IndexSpec {
                name: "by_region".into(),
                scope: v1::IndexScope::Global as i32,
                key_levels: vec![v1::IndexKeyLevelSpec {
                    name: "region".into(),
                    level_type: v1::KeyLevelType::String as i32,
                    source_expr: "$.region".into(),
                }],
                state: v1::IndexState::Building as i32,
            },
        ],
        ..Default::default()
    }
}

async fn seed_orders(data: &mut StrataDataClient<tonic::transport::Channel>) {
    for (tenant, id, status, region) in [
        ("alpha", "o1", "open", "us-east"),
        ("bravo", "o2", "paid", "eu-west"),
        ("charlie", "o3", "open", "us-east"),
        ("delta", "o4", "paid", "ap-south"),
    ] {
        let resp = data
            .put(v1::PutRequest {
                keyspace: Some(ks_ref("orders")),
                key: Some(tuple_key(&[tenant, id])),
                json: Bytes::from(format!(
                    r#"{{"status":"{status}","region":"{region}","id":"{id}"}}"#
                )),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(resp.achieved_durability, v1::Durability::Archived as i32);
    }
}

async fn verify_parent_sealed_lineage(
    feed: &mut StrataFeedClient<tonic::transport::Channel>,
    parent_pid: String,
) {
    let mut sub = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("orders")),
            partition_id: parent_pid,
            consumer_group: "cg-split".into(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let mut saw_sealed = false;
    let mut change_count = 0usize;
    while let Ok(Ok(Some(item))) = tokio::time::timeout(Duration::from_secs(3), sub.message()).await
    {
        match item.item {
            Some(v1::subscribe_item::Item::Change(ch)) => {
                let is_idx = ch.key.as_ref().is_some_and(|k| {
                    k.components.iter().any(|c| {
                        matches!(
                            &c.value,
                            Some(v1::key_value::Value::StringValue(s))
                                if s.starts_with(strata_node::index::LOCAL_INDEX_MARKER_PREFIX)
                        )
                    })
                });
                assert!(!is_idx, "internal local index mutation leaked to feed!");
                change_count += 1;
            }
            Some(v1::subscribe_item::Item::Sealed(sealed)) => {
                assert_eq!(
                    sealed.child_partition_ids,
                    vec!["0000000000000010".to_owned(), "0000000000000011".to_owned()]
                );
                saw_sealed = true;
                break;
            }
            _ => {}
        }
    }
    assert_eq!(
        change_count, 4,
        "expected exactly 4 user changes, no index leaks"
    );
    assert!(
        saw_sealed,
        "expected PartitionSealed lineage on stateless parent"
    );
}

async fn verify_orders_indexes_and_point_read(
    node: &RunningNode,
    data: &mut StrataDataClient<tonic::transport::Channel>,
) {
    let got = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("orders")),
            key: Some(tuple_key(&["alpha", "o1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.document.is_some());

    let local_idx_scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_comp("alpha"), exact_comp("open")],
            }),
            index_hint: Some("by_status".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(local_idx_scan.documents.len(), 1);

    node.context().run_index_maintenance_once().await.unwrap();
    let global_idx_scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![exact_comp("us-east")],
            }),
            index_hint: Some("by_region".into()),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(global_idx_scan.documents.len(), 2);
}

#[tokio::test]
async fn stateless_node_hosts_multiple_keyspaces_indexes_fold_split_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(stateless_node_config(dir.path(), "stateless-1"))
        .await
        .unwrap();
    let uri = node.endpoint_uri();

    let mut admin = StrataAdminClient::connect(uri.clone()).await.unwrap();
    let mut data = StrataDataClient::connect(uri.clone()).await.unwrap();
    let mut feed = StrataFeedClient::connect(uri).await.unwrap();

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(orders_spec()),
            if_not_exists: true,
        })
        .await
        .unwrap();
    seed_orders(&mut data).await;

    let folded = node.context().run_stateless_fold_once(true).await.unwrap();
    assert!(folded >= 1, "expected orders stateless partition to fold");
    verify_orders_indexes_and_point_read(&node, &mut data).await;

    let routing_before = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("orders")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let parent_pid = routing_before.partitions[0].partition_id.clone();

    let split_resp = admin
        .split_partition(v1::SplitPartitionRequest {
            keyspace: Some(ks_ref("orders")),
            partition_id: parent_pid.clone(),
            left_child_id: "0000000000000010".into(),
            right_child_id: "0000000000000011".into(),
            split_key: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(split_resp.routing_version, 2);

    verify_parent_sealed_lineage(&mut feed, parent_pid).await;

    let all_scan = data
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![any_comp(), any_comp()],
            }),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(all_scan.documents.len(), 4);

    node.shutdown().await.unwrap();
    let node2 = RunningNode::start(stateless_node_config(dir.path(), "stateless-1"))
        .await
        .unwrap();
    let mut data2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .unwrap();
    let after_restart = data2
        .scan(v1::ScanRequest {
            keyspace: Some(ks_ref("orders")),
            pattern: Some(v1::KeyPattern {
                components: vec![any_comp(), any_comp()],
            }),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(after_restart.documents.len(), 4);
    node2.shutdown().await.unwrap();
}
