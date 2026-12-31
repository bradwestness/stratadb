//! Live end-to-end integration tests for stateless profile switching, TTL expiry sweep,
//! and boot-time `ProfileSeal` roll-forward.

use std::time::Duration;

use bytes::Bytes;
use strata_proto::testing::v1 as tv1;
use strata_proto::testing::v1::test_control_client::TestControlClient;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::grpc::test_control::{TestHooksState, build_grpc_router_with_test_control};
use strata_server::runtime::RunningNode;
use strata_substrate::Env;

use super::{key_level, ks_ref, stateless_node_config, tuple_key};

fn single_key_spec(
    ks: &str,
    profile: v1::TierProfile,
    key_name: &str,
    default_ttl_seconds: Option<u64>,
) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref(ks)),
        tier_profile: profile as i32,
        key_levels: vec![key_level(key_name)],
        default_ttl_seconds,
        ..Default::default()
    }
}

async fn get_session_exists(
    data: &mut StrataDataClient<tonic::transport::Channel>,
    sid: &str,
    consistency: v1::ReadConsistency,
) -> bool {
    data.get(v1::GetRequest {
        keyspace: Some(ks_ref("sessions")),
        key: Some(tuple_key(&[sid])),
        consistency: consistency as i32,
        as_of_micros: None,
    })
    .await
    .unwrap()
    .into_inner()
    .document
    .is_some()
}

#[tokio::test]
async fn stateless_node_profile_switch_and_ttl_expiry_sweep() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(stateless_node_config(dir.path(), "stateless-2"))
        .await
        .unwrap();
    let uri = node.endpoint_uri();

    let mut admin = StrataAdminClient::connect(uri.clone()).await.unwrap();
    let mut data = StrataDataClient::connect(uri).await.unwrap();

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(single_key_spec(
                "sessions",
                v1::TierProfile::Object,
                "sid",
                Some(1),
            )),
            if_not_exists: true,
        })
        .await
        .unwrap();

    for (sid, json, ttl) in [
        ("s1", r#"{"user":"alice"}"#, 3600),
        ("s_short", r#"{"user":"ephemeral"}"#, 1),
    ] {
        data.put(v1::PutRequest {
            keyspace: Some(ks_ref("sessions")),
            key: Some(tuple_key(&[sid])),
            json: Bytes::from(json),
            ttl_seconds: Some(ttl),
            ..Default::default()
        })
        .await
        .unwrap();
    }

    let applied = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".into(),
            keyspaces: vec![single_key_spec(
                "sessions",
                v1::TierProfile::MemoryObject,
                "sid",
                Some(1),
            )],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(applied.applied);
    assert!(get_session_exists(&mut data, "s1", v1::ReadConsistency::Eventual).await);

    // Verify MemoryObject warm follower stays in sync after Object -> MemoryObject switch (S4).
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("sessions")),
        key: Some(tuple_key(&["s_after_switch"])),
        json: Bytes::from_static(br#"{"user":"bob"}"#),
        ttl_seconds: Some(3600),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(get_session_exists(&mut data, "s_after_switch", v1::ReadConsistency::Eventual).await);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut swept = 0u64;
    while tokio::time::Instant::now() < deadline {
        swept += node.context().run_expiry_sweep_all_once().await.unwrap();
        if swept >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(swept, 1);
    assert!(!get_session_exists(&mut data, "s_short", v1::ReadConsistency::Linearizable).await);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn stateless_node_rolls_forward_interrupted_profile_seal_on_boot() {
    let dir = tempfile::tempdir().unwrap();
    let node = RunningNode::start(stateless_node_config(dir.path(), "stateless-rf"))
        .await
        .unwrap();
    let uri = node.endpoint_uri();

    let tc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tc_addr = tc_listener.local_addr().unwrap();
    let tc_router = build_grpc_router_with_test_control(node.context(), TestHooksState::default());
    let tc_task = tokio::spawn(async move {
        let _ = tc_router
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(tc_listener))
            .await;
    });

    let mut admin = StrataAdminClient::connect(uri.clone()).await.unwrap();
    let mut data = StrataDataClient::connect(uri).await.unwrap();
    let mut tc = TestControlClient::connect(format!("http://{tc_addr}"))
        .await
        .unwrap();

    admin
        .create_keyspace(v1::CreateKeyspaceRequest {
            spec: Some(single_key_spec(
                "profiles",
                v1::TierProfile::Object,
                "id",
                None,
            )),
            if_not_exists: true,
        })
        .await
        .unwrap();
    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("profiles")),
        key: Some(tuple_key(&["k1"])),
        json: Bytes::from_static(br#"{"ok":true}"#),
        ..Default::default()
    })
    .await
    .unwrap();

    let pid = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(ks_ref("profiles")),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .partitions[0]
        .partition_id
        .clone();

    tc.hold_profile_change(tv1::HoldProfileChangeRequest {
        partition_id: pid.clone(),
        hold: true,
    })
    .await
    .unwrap();
    let err = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".into(),
            keyspaces: vec![single_key_spec(
                "profiles",
                v1::TierProfile::MemoryObject,
                "id",
                None,
            )],
            drop_keyspaces: Vec::new(),
            dry_run: false,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Aborted);
    tc_task.abort();
    node.shutdown().await.unwrap();

    // Restart without the crash hook: boot-time ProfileSeal roll-forward must finish switching
    // `profiles` to `MemoryObject` and keep `k1` readable!
    let node2 = RunningNode::start(stateless_node_config(dir.path(), "stateless-rf"))
        .await
        .unwrap();
    let (head, _) = strata_node::coord::load_head(node2.env().primary_store(), &pid)
        .await
        .unwrap();
    assert_eq!(head.tier_profile, strata_node::TierProfile::MemoryObject);
    let mut data2 = StrataDataClient::connect(node2.endpoint_uri())
        .await
        .unwrap();
    let got = data2
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("profiles")),
            key: Some(tuple_key(&["k1"])),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.document.is_some());
    node2.shutdown().await.unwrap();
}
