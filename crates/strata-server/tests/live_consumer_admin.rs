//! Live HTTP/2 gRPC test for `EnsureConsumer`, `ListConsumers`, and `DropConsumer`
//! including internal keyspace provisioning, `CONSUMER_IN_USE` guards, and 30-day drop markers.

use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tonic::Code;

fn ks_ref() -> v1::KeyspaceRef {
    v1::KeyspaceRef {
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
    }
}

#[tokio::test]
async fn live_consumer_admin_rpcs_manage_registry_guards_and_recreated_markers() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("cg-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");

    let first = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "search_indexer".to_owned(),
            principal: "svc-search".to_owned(),
        })
        .await
        .expect("ensure consumer")
        .into_inner();
    assert!(first.created);
    assert!(!first.recreated);
    assert_eq!(first.lease_keyspace, "orders.leases.search_indexer");
    assert_eq!(
        first.deadletter_keyspace,
        "orders.deadletter.search_indexer"
    );

    let second = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "search_indexer".to_owned(),
            principal: "svc-search".to_owned(),
        })
        .await
        .expect("idempotent ensure")
        .into_inner();
    assert!(!second.created);
    assert!(!second.recreated);

    let listed = admin
        .list_consumers(v1::ListConsumersRequest {
            keyspace: Some(ks_ref()),
        })
        .await
        .expect("list consumers")
        .into_inner();
    assert_eq!(listed.consumers.len(), 1);
    assert_eq!(listed.consumers[0].consumer_group, "search_indexer");
    assert_eq!(listed.consumers[0].created_by, "svc-search");
    assert!(listed.consumers[0].drop_after_ms.is_some());
    assert!(!listed.consumers[0].drop_pending);

    // Non-force drop within 10 min active window fails with FAILED_PRECONDITION (CONSUMER_IN_USE).
    let err = admin
        .drop_consumer(v1::DropConsumerRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "search_indexer".to_owned(),
            force: false,
        })
        .await
        .expect_err("must reject active consumer without force");
    assert_eq!(err.code(), Code::FailedPrecondition);
    let detail = decode_error_detail(err.details()).expect("ErrorDetail");
    assert_eq!(detail.info.unwrap().reason, "CONSUMER_IN_USE");

    // Force drop succeeds and subsequent EnsureConsumer reports recreated = true!
    let dropped = admin
        .drop_consumer(v1::DropConsumerRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "search_indexer".to_owned(),
            force: true,
        })
        .await
        .expect("force drop")
        .into_inner();
    assert!(dropped.dropped);

    let recreated = admin
        .ensure_consumer(v1::EnsureConsumerRequest {
            keyspace: Some(ks_ref()),
            consumer_group: "search_indexer".to_owned(),
            principal: "svc-search-v2".to_owned(),
        })
        .await
        .expect("recreate consumer")
        .into_inner();
    assert!(recreated.created);
    assert!(recreated.recreated);

    node.shutdown().await.expect("shutdown");
}
