//! Integration tests for stateless `object` and `memory-object` startup and recovery.

use strata_node::NodeConfig;
use strata_node::coord::{DEFAULT_LIVENESS_EXPIRY, LivenessTracker};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_substrate::Env;

use crate::config::{
    FilesystemConfig, FilesystemTag, NetworkConfig, PrimaryStoreConfig, ServerConfig,
    SubstrateSection,
};
use crate::runtime::RunningNode;

fn stateless_config(dir: &std::path::Path, node_id: &str) -> ServerConfig {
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
        dr: crate::config::DrConfig::default(),
    }
}

fn key(name: &str) -> v1::TupleKey {
    v1::TupleKey {
        components: vec![v1::KeyValue {
            value: Some(v1::key_value::Value::StringValue(name.to_owned())),
        }],
    }
}

fn ks() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: "default".into(),
    }
}

#[tokio::test]
async fn stateless_memory_object_node_serves_crud_and_recovers_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(stateless_config(dir.path(), "stateless-1"))
        .await
        .unwrap();
    assert!(node.context().is_ready());
    assert!(node.env().log_device().is_none());

    // Verify liveness advertises log_device = "none" and oblog_owned = [partition_id].
    let mut tracker = LivenessTracker::new(DEFAULT_LIVENESS_EXPIRY);
    tracker
        .poll_node(
            node.env().primary_store(),
            "stateless-1",
            node.env().clock(),
        )
        .await
        .unwrap();
    let rec = &tracker.peer("stateless-1").unwrap().record;
    assert_eq!(rec.capabilities.log_device, "none");
    assert_eq!(rec.oblog_owned, vec!["0000000000000001".to_owned()]);

    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let put = client
        .put(v1::PutRequest {
            keyspace: Some(ks()),
            key: Some(key("item")),
            json: bytes::Bytes::from_static(br#"{"count":42}"#),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(put.achieved_durability, v1::Durability::Archived as i32);

    // Linearizable OWNER read (uses CoalescedNodeEpochChecker) and EVENTUAL read both see {"count":42}.
    for consistency in [
        v1::ReadConsistency::Linearizable,
        v1::ReadConsistency::Eventual,
    ] {
        let got = client
            .get(v1::GetRequest {
                keyspace: Some(ks()),
                key: Some(key("item")),
                consistency: consistency as i32,
                as_of_micros: None,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            got.document.unwrap().json,
            bytes::Bytes::from_static(br#"{"count":42}"#)
        );
    }
    node.shutdown().await.unwrap();

    // Restart as a new stateless node: takes over with STFN first-gap fence & replays item!
    let node2 = RunningNode::start(stateless_config(dir.path(), "stateless-2"))
        .await
        .unwrap();
    let mut client2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .unwrap();
    let recovered = client2
        .get(v1::GetRequest {
            keyspace: Some(ks()),
            key: Some(key("item")),
            consistency: v1::ReadConsistency::Linearizable as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        recovered.document.unwrap().json,
        bytes::Bytes::from_static(br#"{"count":42}"#)
    );

    let del = client2
        .delete(v1::DeleteRequest {
            keyspace: Some(ks()),
            key: Some(key("item")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(del.deleted);
    assert_eq!(
        del.previous.unwrap().json,
        bytes::Bytes::from_static(br#"{"count":42}"#)
    );
    node2.shutdown().await.unwrap();
}
