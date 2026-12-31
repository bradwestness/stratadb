//! Live HTTP/2 gRPC tests for declarative `ApplySchema` and soft `DropKeyspace`/`UndropKeyspace`.

use std::collections::HashMap;

use bytes::Bytes;
use strata_proto::decode_error_detail;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;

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

fn default_spec(ks: &str, group_depth: u32, ttl_s: Option<u64>) -> v1::KeyspaceSpec {
    v1::KeyspaceSpec {
        keyspace: Some(ks_ref("default", ks)),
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
        group_depth,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        default_ttl_seconds: ttl_s,
        ..v1::KeyspaceSpec::default()
    }
}

#[tokio::test]
async fn live_grpc_apply_schema_plan_apply_reject_and_soft_drop_undrop() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("sch-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");
    let mut feed = StrataFeedClient::connect(node.endpoint_uri())
        .await
        .expect("connect feed");

    // 1. Dry-run plans CREATE without mutating catalog.
    let dry = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![default_spec("default", 1, None)],
            dry_run: true,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("dry run")
        .into_inner();
    assert!(!dry.applied);
    assert_eq!(dry.changes[0].action, "CREATE");

    // 2. Apply creates keyspace; re-run is idempotent (UNCHANGED).
    let applied = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![default_spec("default", 1, None)],
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("apply")
        .into_inner();
    assert!(applied.applied);
    assert_eq!(applied.changes[0].action, "CREATE");

    let rerun = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![default_spec("default", 1, None)],
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("rerun")
        .into_inner();
    assert!(rerun.applied);
    assert_eq!(rerun.changes[0].action, "UNCHANGED");

    // 3. Immutable field change rejects whole apply atomically; expected_schema_versions conflict
    // returns FAILED_PRECONDITION (SCHEMA_VERSION_CONFLICT).
    let rejected = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![
                default_spec("extra", 1, None),
                default_spec("default", 2, None),
            ],
            dry_run: false,
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("reject response")
        .into_inner();
    assert!(!rejected.applied);
    assert_eq!(rejected.changes[1].action, "REJECT");

    let conflict = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "default".to_owned(),
            keyspaces: vec![default_spec("default", 1, Some(300))],
            dry_run: false,
            expected_schema_versions: HashMap::from([("default".to_owned(), 99)]),
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect_err("version conflict");
    assert_eq!(conflict.code(), tonic::Code::FailedPrecondition);
    let detail = decode_error_detail(conflict.details()).expect("error detail");
    assert_eq!(detail.info.expect("info").reason, "SCHEMA_VERSION_CONFLICT");

    assert_soft_drop_and_undrop(&mut admin, &mut data, &mut feed).await;
    node.shutdown().await.expect("shutdown");
}

async fn assert_soft_drop_and_undrop(
    admin: &mut StrataAdminClient<tonic::transport::Channel>,
    data: &mut StrataDataClient<tonic::transport::Channel>,
    feed: &mut StrataFeedClient<tonic::transport::Channel>,
) {
    // 4. Soft-drop blocks Data & Feed with NOT_FOUND (KEYSPACE_DROPPED + purge_after metadata).
    let drop_resp = admin
        .drop_keyspace(v1::DropKeyspaceRequest {
            keyspace: Some(ks_ref("default", "default")),
            grace_period_seconds: Some(3600),
        })
        .await
        .expect("drop keyspace")
        .into_inner();
    assert!(drop_resp.dropped);
    assert!(drop_resp.purge_after_ms > 0);

    let put_err = data
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["t1", "k1"])),
            json: Bytes::from_static(br#"{"v":1}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect_err("put on dropped keyspace must fail");
    assert_eq!(put_err.code(), tonic::Code::NotFound);
    let put_info = decode_error_detail(put_err.details())
        .expect("detail")
        .info
        .expect("info");
    assert_eq!(put_info.reason, "KEYSPACE_DROPPED");
    assert_eq!(
        put_info.metadata.get("purge_after").map(String::as_str),
        Some(drop_resp.purge_after_ms.to_string().as_str())
    );

    let feed_err = feed
        .subscribe(v1::SubscribeRequest {
            keyspace: Some(ks_ref("default", "default")),
            consumer_group: "cg-drop".to_owned(),
            partition_id: "p0".to_owned(),
            start_from: Some(v1::subscribe_request::StartFrom::FromBeginning(true)),
            max_batch_size: 32,
        })
        .await
        .expect_err("subscribe on dropped keyspace must fail");
    assert_eq!(feed_err.code(), tonic::Code::NotFound);

    // 5. Undrop restores active access!
    let undrop = admin
        .undrop_keyspace(v1::UndropKeyspaceRequest {
            keyspace: Some(ks_ref("default", "default")),
        })
        .await
        .expect("undrop")
        .into_inner();
    assert!(undrop.restored);

    data.put(v1::PutRequest {
        keyspace: Some(ks_ref("default", "default")),
        key: Some(str_key(&["t1", "k1"])),
        json: Bytes::from_static(br#"{"v":1}"#),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put succeeds after undrop");
}
