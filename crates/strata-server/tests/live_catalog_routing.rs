//! Live gRPC tests for keyspace catalog RPCs (`CreateKeyspace`, `DescribeKeyspace`,
//! `ListKeyspaces`, versioned `GetRouting` with `min_version` / `version`) and structured
//! `MOVED` / `NOT_OWNER` redirects.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::catalog::{
    PartitionRoutingEntry, RoutingTable, encode_hex, load_latest_routing, publish_routing_version,
};
use strata_node::coord::{KeyRangeHex, PartitionHead, create_head};
use strata_node::{NodeConfig, TierProfile};
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection, dev_config,
};
use strata_substrate::{Env, Epoch};
use tempfile::TempDir;
use tonic::Code;

fn ks_ref(namespace: &str, keyspace: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
    }
}

fn str_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

fn sample_spec(namespace: &str, keyspace: &str, max_group_bytes: Option<u64>) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(namespace, keyspace)),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![
            v1::KeyLevelSpec {
                name: "tenant".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
            v1::KeyLevelSpec {
                name: "id".to_owned(),
                level_type: v1::KeyLevelType::String as i32,
            },
        ],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        default_ttl_seconds: Some(3600),
        max_group_bytes,
        indexes: Vec::new(),
    }
}

fn rf2_node_config(
    node_id: &str,
    zone: &str,
    store_dir: &Path,
    journal_dir: &Path,
    initial_owner: &str,
    peers: BTreeMap<String, String>,
) -> ServerConfig {
    let mut replicas = BTreeSet::new();
    replicas.insert("node-1".to_owned());
    replicas.insert("node-2".to_owned());
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: store_dir.to_path_buf(),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: journal_dir.to_path_buf(),
            }),
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            peers,
            partition_id: "p0".to_owned(),
            namespace: "default".to_owned(),
            keyspace: "default".to_owned(),
            replicas,
            initial_owner: Some(initial_owner.to_owned()),
            group_depth: Some(1),
            ..NetworkConfig::default()
        },
        dr: strata_server::DrConfig::default(),
    }
}

#[tokio::test]
async fn live_catalog_create_describe_and_list_keyspaces() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cat-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");

    let c1 = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("shop", "orders", Some(16_384))),
            if_not_exists: false,
        })
        .await
        .expect("create shop/orders")
        .into_inner();
    assert!(c1.created);
    assert_eq!(c1.routing_version, 1);
    assert_eq!(c1.spec.as_ref().unwrap().max_group_bytes, Some(16_384));

    let dup = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("shop", "orders", Some(16_384))),
            if_not_exists: false,
        })
        .await
        .expect_err("duplicate create");
    assert_eq!(dup.code(), Code::AlreadyExists);

    let idem = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("shop", "orders", Some(16_384))),
            if_not_exists: true,
        })
        .await
        .expect("idempotent create")
        .into_inner();
    assert!(!idem.created);
    assert_eq!(idem.routing_version, 1);

    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("shop", "accounts", None)),
            if_not_exists: false,
        })
        .await
        .expect("create shop/accounts");

    let listed = admin
        .list_keyspaces(v1::ListKeyspacesRequest {
            namespace: "shop".to_owned(),
        })
        .await
        .expect("list_keyspaces")
        .into_inner();
    let names: Vec<&str> = listed
        .keyspaces
        .iter()
        .map(|s| s.keyspace.as_ref().unwrap().keyspace.as_str())
        .collect();
    assert_eq!(names, vec!["accounts", "orders"]);

    let desc = admin
        .describe_keyspace(v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_ref("shop", "orders")),
        })
        .await
        .expect("describe_keyspace")
        .into_inner();
    assert_eq!(desc.routing_version, 1);
    assert_eq!(desc.spec.unwrap().max_group_bytes, Some(16_384));

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn live_get_routing_supports_min_version_wait_and_historical_version() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cat-2".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");
    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");

    let _ = admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("shop", "orders", None)),
            if_not_exists: false,
        })
        .await
        .expect("create shop/orders");

    let store = node.context().env.primary_store();
    let (v1_table, ptr_tok) = load_latest_routing(store, NonZeroU64::MIN, "shop", "orders")
        .await
        .expect("load v1");

    let mut admin_waiter = admin.clone();
    let wait_task = tokio::spawn(async move {
        admin_waiter
            .get_routing(v1::GetRoutingRequest {
                keyspace: Some(ks_ref("shop", "orders")),
                min_version: Some(2),
                ..v1::GetRoutingRequest::default()
            })
            .await
    });

    let split_hex =
        encode_hex(&encode_tuple(&[KeyElement::String("m".to_owned())]).expect("encode split key"));
    let v2 = RoutingTable {
        version: NonZeroU64::new(2).unwrap(),
        updated_at_ms: v1_table.updated_at_ms + 100,
        partitions: vec![
            PartitionRoutingEntry {
                partition_id: "p_left".to_owned(),
                min_key_hex: String::new(),
                max_key_hex: split_hex.clone(),
                epoch: Epoch(1),
                owner: "cat-2".to_owned(),
                replicas: vec!["cat-2".to_owned()],
                sealed: false,
                child_partition_ids: Vec::new(),
            },
            PartitionRoutingEntry {
                partition_id: "p_right".to_owned(),
                min_key_hex: split_hex,
                max_key_hex: String::new(),
                epoch: Epoch(1),
                owner: "cat-2".to_owned(),
                replicas: vec!["cat-2".to_owned()],
                sealed: false,
                child_partition_ids: Vec::new(),
            },
        ],
        ..v1_table
    };
    let _ = publish_routing_version(store, &v2, ptr_tok.as_ref())
        .await
        .expect("publish v2");

    let waited = tokio::time::timeout(Duration::from_secs(3), wait_task)
        .await
        .expect("min_version wait finished")
        .expect("task join")
        .expect("get_routing min_version=2")
        .into_inner();
    assert_eq!(waited.routing_version, 2);
    assert_eq!(waited.partitions.len(), 2);

    let hist = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("shop", "orders")),
            version: Some(1),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("historical version=1")
        .into_inner();
    assert_eq!(hist.routing_version, 1);
    assert_eq!(hist.partitions.len(), 1);

    node.shutdown().await.expect("shutdown");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn passive_replica_returns_structured_not_owner() {
    let dir = TempDir::new().expect("tempdir");
    let store_dir = dir.path().join("store");
    let j1_dir = dir.path().join("j1");
    let j2_dir = dir.path().join("j2");

    let node2 = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &store_dir,
        &j2_dir,
        "node-1",
        BTreeMap::new(),
    ))
    .await
    .expect("start node-2");

    let mut peers1 = BTreeMap::new();
    peers1.insert("node-2".to_owned(), node2.endpoint_uri());
    let node1 = RunningNode::start(rf2_node_config(
        "node-1", "zone-a", &store_dir, &j1_dir, "node-1", peers1,
    ))
    .await
    .expect("start node-1");

    let mut data2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .expect("connect data2");
    let err = data2
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["a", "1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("passive replica rejects put");
    assert_eq!(err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(err.details()).expect("decode NOT_OWNER detail");
    assert_eq!(detail.info.as_ref().unwrap().reason, "NOT_OWNER");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::NotOwner(no))
            if !no.owner_node.is_empty() && !no.replica_hints.is_empty()
    ));

    node1.shutdown().await.expect("shutdown node-1");
    node2.shutdown().await.expect("shutdown node-2");
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn out_of_range_key_returns_structured_moved() {
    let dir_moved = TempDir::new().expect("tempdir moved");
    let store_moved = dir_moved.path().join("store");
    let j_moved = dir_moved.path().join("journal");
    let split_hex =
        encode_hex(&encode_tuple(&[KeyElement::String("m".to_owned())]).expect("split key"));
    let mut cfg = dev_config("mv-1".to_owned(), "zone-a".to_owned(), &j_moved, false);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.substrate.primary = PrimaryStoreConfig::Filesystem(FilesystemConfig {
        adapter: FilesystemTag::Filesystem,
        path: store_moved.clone(),
    });

    let fs_store = strata_host::FilesystemObjectStore::open(&store_moved).expect("open fs store");
    let mut head = PartitionHead::initial("p0", "mv-1", BTreeSet::from(["mv-1".to_owned()]), 1)
        .expect("init head");
    head.range = Some(KeyRangeHex {
        min_key_hex: String::new(),
        max_key_hex: split_hex,
    });
    let _ = create_head(&fs_store, &head)
        .await
        .expect("create bounded head");

    let node_mv = RunningNode::start(cfg).await.expect("start bounded node");
    let mut admin_mv = StrataAdminClient::connect(node_mv.endpoint_uri())
        .await
        .expect("connect admin mv");
    let _ = admin_mv
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(sample_spec("default", "default", None)),
            if_not_exists: true,
        })
        .await
        .expect("create catalog for default/default");

    let mut data_mv = StrataDataClient::connect(node_mv.endpoint_uri())
        .await
        .expect("connect data mv");

    data_mv
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["alpha", "1"])),
            json: Bytes::from_static(br#"{"ok":true}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("in-range put succeeds");

    let moved_err = data_mv
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["zebra", "1"])),
            json: Bytes::from_static(br#"{"ok":false}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("out-of-range put returns MOVED");
    assert_eq!(moved_err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(moved_err.details()).expect("decode MOVED detail");
    assert_eq!(detail.info.as_ref().unwrap().reason, "MOVED");
    assert!(matches!(
        detail.detail,
        Some(v1::error_detail::Detail::Moved(m))
            if m.routing_version >= 1 && !m.partitions.is_empty()
    ));

    node_mv.shutdown().await.expect("shutdown mv");
}
