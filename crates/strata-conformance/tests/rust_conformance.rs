//! End-to-end conformance harness tests exercising `strata.testing.v1.TestControl`,
//! `FaultProxy`, YAML scenarios under `conformance/scenarios/`, and the compiled Rust runner.

use std::path::PathBuf;

use serde_json::json;
use strata_conformance::{
    ConformanceOrchestrator, GrpcFaultProxy, StdioRunner, load_scenarios_from_dir,
    verify_cross_language_crud, verify_field_naming_parity, verify_key_encoding_parity,
};
use strata_proto::testing::v1 as tv1;
use strata_proto::testing::v1::test_control_client::TestControlClient;
use strata_proto::testing::v1::test_control_server::TestControlServer;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_server::grpc::test_control::{TestControlService, TestHooksState};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

#[tokio::test]
async fn test_control_grpc_service_arms_and_resets_hooks() {
    let hooks = TestHooksState::default();
    let router = tonic::transport::Server::builder().add_service(TestControlServer::new(
        TestControlService::new(hooks.clone()),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });

    let mut client = TestControlClient::connect(format!("http://{addr}"))
        .await
        .expect("connect TestControl");

    client
        .pause_commit(tv1::PauseCommitRequest {
            idempotency_key: "idem-1".to_owned(),
            delay_ms: 250,
            clear: false,
        })
        .await
        .expect("pause_commit");
    client
        .expire_before(tv1::ExpireBeforeRequest {
            partition_id: "p0".to_owned(),
            min_position: 42,
        })
        .await
        .expect("expire_before");
    client
        .hold_split(tv1::HoldSplitRequest {
            partition_id: "p0".to_owned(),
            hold: true,
        })
        .await
        .expect("hold_split");
    client
        .hold_index(tv1::HoldIndexRequest {
            index_name: "by_brand".to_owned(),
            hold: true,
        })
        .await
        .expect("hold_index");
    client
        .hold_profile_change(tv1::HoldProfileChangeRequest {
            partition_id: "p0".to_owned(),
            hold: true,
        })
        .await
        .expect("hold_profile_change");
    client
        .cut_peer_link(tv1::CutPeerLinkRequest {
            peer_node_id: "node-b".to_owned(),
            cut: true,
        })
        .await
        .expect("cut_peer_link");
    let sweep = client
        .run_expiry_sweep(tv1::RunExpirySweepRequest {
            keyspace: "carts".to_owned(),
            now_micros: 1000,
        })
        .await
        .expect("sweep")
        .into_inner();
    assert_eq!(sweep.expired_count, 1);

    let snap = hooks.snapshot();
    assert_eq!(snap.paused_commits.get("idem-1"), Some(&250));
    assert_eq!(snap.expire_before.get("p0"), Some(&42));
    assert!(snap.held_splits.contains("p0"));
    assert!(snap.held_indexes.contains("by_brand"));
    assert!(snap.held_profile_changes.contains("p0"));
    assert!(snap.cut_peers.contains("node-b"));

    client
        .reset_hooks(tv1::ResetHooksRequest {})
        .await
        .expect("reset");
    assert!(hooks.snapshot().paused_commits.is_empty());
    assert!(hooks.snapshot().cut_peers.is_empty());

    task.abort();
}

#[tokio::test]
async fn rust_conformance_runner_passes_all_yaml_scenarios_through_grpc_fault_proxy() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("conf-1".to_owned(), "zone-a".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);

    let node = RunningNode::start(cfg).await.expect("start node");
    let grpc_proxy = GrpcFaultProxy::start(node.local_addr())
        .await
        .expect("start gRPC fault proxy");

    let runner_bin = env!("CARGO_BIN_EXE_strata-conformance-rust-runner");
    let mut runner = StdioRunner::spawn("rust-grpc", runner_bin, &[], None).expect("spawn");
    let cfg_resp = runner
        .call(
            "configure",
            json!({
                "grpc_url": grpc_proxy.base_url(),
                "namespace": "default",
                "keyspace": "default",
                "max_retries": 3
            }),
        )
        .await
        .expect("configure rust gRPC runner");
    assert!(cfg_resp.ok, "configure failed: {cfg_resp:?}");

    verify_key_encoding_parity(&mut runner)
        .await
        .expect("KY-05/KY-06 parity");
    verify_field_naming_parity(&mut runner)
        .await
        .expect("FN parity");

    let scenarios_dir =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../conformance/scenarios");
    let scenarios = load_scenarios_from_dir(&scenarios_dir).expect("load scenarios");
    assert!(
        scenarios.len() >= 10,
        "expected >= 10 YAML conformance scenarios, found {}",
        scenarios.len()
    );

    let orchestrator = ConformanceOrchestrator::new(Some(&grpc_proxy));
    let report = orchestrator.run_all(&mut runner, &scenarios).await;
    for res in &report.results {
        assert!(
            res.passed,
            "scenario {} ({}) failed: {:?}",
            res.id, res.area, res.failure_detail
        );
    }

    // Verify direct <-> proxied Rust StrataClient CRUD interoperability.
    let mut direct_runner =
        StdioRunner::spawn("rust-direct", runner_bin, &[], None).expect("spawn");
    let direct_cfg = direct_runner
        .call(
            "configure",
            json!({
                "grpc_url": format!("http://{}", node.local_addr()),
                "namespace": "default",
                "keyspace": "default"
            }),
        )
        .await
        .expect("configure direct grpc runner");
    assert!(
        direct_cfg.ok,
        "direct grpc configure failed: {direct_cfg:?}"
    );

    verify_cross_language_crud(&mut direct_runner, &mut runner, "rust-pair")
        .await
        .expect("direct <-> proxied StrataClient CRUD");

    direct_runner.close().await.expect("close direct runner");
    runner.close().await.expect("close grpc runner");
    grpc_proxy.shutdown().await;
    node.shutdown().await.expect("shutdown node");
}
