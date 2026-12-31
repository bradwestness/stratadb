//! Adversarial hardening regression tests for PR 4.1 (C3, H2, H4/H5, L1).

use std::collections::BTreeSet;
use std::path::Path;

use bytes::Bytes;
use strata_node::NodeConfig;
use strata_node::coord::{KeyRangeHex, PartitionHead, cas_update_head, create_head, load_head};
use strata_proto::peer::v1::peer_replication_client::PeerReplicationClient;
use strata_proto::peer::v1::{AppendRequest, HeadChangeReason, HeadChangedRequest, ProbeRequest};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::config::{
    FilesystemConfig, FilesystemTag, LogAdapterKind, LogDeviceConfig, NetworkConfig,
    PrimaryStoreConfig, ServerConfig, SubstrateSection,
};
use strata_server::runtime::RunningNode;
use strata_substrate::Env;

fn full_node_cfg(dir: &Path, node_id: &str, zone: &str, partition_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::Full,
        },
        substrate: SubstrateSection {
            primary: PrimaryStoreConfig::Filesystem(FilesystemConfig {
                adapter: FilesystemTag::Filesystem,
                path: dir.join("store"),
            }),
            secondary: None,
            log: Some(LogDeviceConfig {
                adapter: LogAdapterKind::LocalFile,
                path: dir.join(format!("wal-{node_id}")),
            }),
        },
        network: NetworkConfig {
            listen_addr: "127.0.0.1:0".to_owned(),
            partition_id: partition_id.to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

fn stateless_node_cfg(dir: &Path, node_id: &str, zone: &str, partition_id: &str) -> ServerConfig {
    ServerConfig {
        node: NodeConfig {
            node_id: node_id.to_owned(),
            zone: zone.to_owned(),
            multi_zone: false,
            allow_volatile_log: false,
            default_profile: strata_node::TierProfile::Object,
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
            partition_id: partition_id.to_owned(),
            ..NetworkConfig::default()
        },
        dr: strata_server::config::DrConfig::default(),
    }
}

fn ks_ref(ks: &str) -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "default".into(),
        keyspace: ks.to_owned(),
    }
}

fn tuple_key(parts: &[&str]) -> v1::TupleKey {
    v1::TupleKey {
        components: parts
            .iter()
            .map(|s| v1::KeyValue {
                value: Some(v1::key_value::Value::StringValue((*s).to_owned())),
            })
            .collect(),
    }
}

fn keyspace_spec(ks: &str, profile: v1::TierProfile) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ks)),
        tier_profile: profile as i32,
        key_levels: vec![v1::KeyLevelSpec {
            name: "id".into(),
            level_type: v1::KeyLevelType::String as i32,
        }],
        group_depth: 1,
        ..Default::default()
    }
}

/// Regression test for C3 + L1:
/// - Lazy passive mount of a dynamic partition whose catalog routing entry is not yet visible
///   MUST NOT fall back to `(default, default)` or hijack primary keyspace reads/writes.
/// - `PeerReplication::Append` with an invalid `partition_id` (e.g. path traversal) is rejected
///   with `InvalidArgument` before touching object storage (`L1`).
#[tokio::test]
async fn c3_unresolved_lazy_passive_does_not_hijack_primary_keyspace_and_l1_validates_id() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(full_node_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();

    // Seed an orphan dynamic PartitionHead (no catalog routing table!) with n1 as passive replica.
    let replicas: BTreeSet<String> = ["n2".into(), "n1".into()].into_iter().collect();
    let mut head = PartitionHead::initial("0000000000000099", "n2", replicas, 1).unwrap();
    head.range = Some(KeyRangeHex {
        min_key_hex: String::new(),
        max_key_hex: String::new(),
    });
    create_head(n1.context().env.primary_store(), &head)
        .await
        .unwrap();

    // Trigger lazy passive mount via PeerReplication::Probe.
    let mut peer = PeerReplicationClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    let _probe = peer
        .probe(ProbeRequest {
            partition_id: "0000000000000099".into(),
            epoch: 2,
            entries_after: 0,
            max_entries: 0,
        })
        .await
        .unwrap();

    // L1: invalid partition_id in Append must fail with InvalidArgument immediately.
    let bad_append = peer
        .append(AppendRequest {
            partition_id: "../escape".into(),
            epoch: 1,
            prev: None,
            entries: Vec::new(),
            leader_commit: 0,
            catchup_target: None,
        })
        .await
        .expect_err("invalid partition_id must be rejected");
    assert_eq!(bad_append.code(), tonic::Code::InvalidArgument);

    // Primary default/default data plane must remain completely unaffected (C3).
    let mut data = StrataDataClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default")),
        key: Some(tuple_key(&["k1"])),
        json: Bytes::from_static(br#"{"ok":true}"#),
        ..Default::default()
    })
    .await
    .unwrap();
    let got = data
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default")),
            key: Some(tuple_key(&["k1"])),
            consistency: v1::ReadConsistency::Linearizable as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.document.is_some());

    let _ = n1.shutdown().await;
}

/// Regression test for H5:
/// - Standalone stateless-only node (`log: None`) MUST refuse `CreateKeyspace(Full)` with
///   `FailedPrecondition` rather than placing a `Full` partition onto a stateless node.
/// - Mixed cluster (`Full` + stateless node) running `ApplySchema` with BOTH a `Full` keyspace
///   and an `Object` keyspace places each keyspace on an eligible node for its profile.
#[tokio::test]
async fn h5_stateless_rejects_full_and_mixed_apply_schema_places_by_profile() {
    // Part A: standalone stateless node refuses Full keyspace creation.
    let dir_a = tempfile::tempdir().unwrap();
    let solo = RunningNode::start(stateless_node_cfg(
        dir_a.path(),
        "s-only",
        "az-a",
        "0000000000000001",
    ))
    .await
    .unwrap();
    let mut solo_admin = StrataAdminClient::connect(format!("http://{}", solo.local_addr()))
        .await
        .unwrap();
    let err = solo_admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(keyspace_spec("needs_log", v1::TierProfile::Full)),
            if_not_exists: true,
        })
        .await
        .expect_err("stateless-only cluster must reject Full keyspace");
    assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    let _ = solo.shutdown().await;

    // Part B: mixed cluster places Full on n-full and Object on n-stateless in one ApplySchema.
    let dir_b = tempfile::tempdir().unwrap();
    let n_full = RunningNode::start(full_node_cfg(
        dir_b.path(),
        "n-full",
        "az-a",
        "0000000000000001",
    ))
    .await
    .unwrap();
    let n_stateless = RunningNode::start(stateless_node_cfg(
        dir_b.path(),
        "n-stateless",
        "az-b",
        "0000000000000002",
    ))
    .await
    .unwrap();
    let _ = n_full
        .context()
        .refresh_discovered_peers_once()
        .await
        .unwrap();
    let _ = n_stateless
        .context()
        .refresh_discovered_peers_once()
        .await
        .unwrap();

    let mut admin = StrataAdminClient::connect(format!("http://{}", n_full.local_addr()))
        .await
        .unwrap();
    let applied = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".into(),
            keyspaces: vec![
                keyspace_spec("mixed_full", v1::TierProfile::Full),
                keyspace_spec("mixed_obj", v1::TierProfile::Object),
            ],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(applied.applied);

    let full_route = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("mixed_full")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(full_route.partitions[0].owner_node_id, "n-full");

    let obj_route = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("mixed_obj")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(obj_route.partitions[0].owner_node_id, "n-stateless");

    let _ = n_full.shutdown().await;
    let _ = n_stateless.shutdown().await;
}

/// Regression test for H2:
/// Owned -> Passive demotion on `HeadChanged` reuses `(PartitionEnv, ReplicaState)` without
/// hitting `FormattedJournal`'s exclusive directory flock collision.
#[tokio::test]
async fn h2_owned_to_passive_demotion_reuses_journal_without_flock_collision() {
    let dir = tempfile::tempdir().unwrap();
    let n1 = RunningNode::start(full_node_cfg(dir.path(), "n1", "az-a", "0000000000000001"))
        .await
        .unwrap();
    let n2 = RunningNode::start(full_node_cfg(dir.path(), "n2", "az-b", "0000000000000002"))
        .await
        .unwrap();
    let _ = n1.context().refresh_discovered_peers_once().await.unwrap();
    let _ = n2.context().refresh_discovered_peers_once().await.unwrap();

    let mut admin1 = StrataAdminClient::connect(format!("http://{}", n1.local_addr()))
        .await
        .unwrap();
    admin1
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(keyspace_spec("ledger", v1::TierProfile::Full)),
            if_not_exists: true,
        })
        .await
        .unwrap();
    let route = admin1
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("ledger")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .partitions
        .into_iter()
        .find(|p| !p.sealed)
        .unwrap();
    let (owner_node, new_owner_id) = if route.owner_node_id == "n1" {
        (&n1, "n2")
    } else {
        (&n2, "n1")
    };

    // Advance head.json via next_handoff to a higher epoch owned by the peer while keeping old owner in replicas.
    let store = owner_node.context().env.primary_store();
    let (head, tok) = load_head(store, &route.partition_id).await.unwrap();
    let next = head.next_handoff(new_owner_id, 42).unwrap();
    cas_update_head(store, &tok, &next).await.unwrap();

    // Deliver HeadChanged to old owner: must demote Owned -> Passive reusing the same journal.
    let mut peer = PeerReplicationClient::connect(format!("http://{}", owner_node.local_addr()))
        .await
        .unwrap();
    peer.head_changed(HeadChangedRequest {
        partition_id: route.partition_id.clone(),
        epoch: next.epoch.0,
        reason: HeadChangeReason::Handoff as i32,
    })
    .await
    .unwrap();

    // Old owner must still serve PeerReplication::Probe cleanly as a passive replica.
    let probe = peer
        .probe(ProbeRequest {
            partition_id: route.partition_id.clone(),
            epoch: next.epoch.0,
            entries_after: 0,
            max_entries: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(probe.result.is_some());

    let _ = n1.shutdown().await;
    let _ = n2.shutdown().await;
}
