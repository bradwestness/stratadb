//! Live HTTP/2 gRPC tests for operator admin RPCs (`DrainNode`, `Scrub`, `RestoreToPoint`,
//! `RestoreCluster`, `UnsafeRecover`) and immutable `gen-{g}/audit/` records.

use bytes::Bytes;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::RunningNode;
use strata_server::config::dev_config;
use tempfile::TempDir;
use tonic::Code;
use tonic::transport::Channel;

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

async fn verify_restore_and_unsafe_recover(admin: &mut StrataAdminClient<Channel>) {
    // 3. RestoreToPoint requires a reason and counts docs <= target timestamp.
    let empty_reason = admin
        .restore_to_point(v1::RestoreToPointRequest {
            source_partition_id: String::new(),
            target_partition_id: "p-restore".to_owned(),
            target_timestamp_micros: i64::MAX,
            reason: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(empty_reason.code(), Code::InvalidArgument);

    let pitr = admin
        .restore_to_point(v1::RestoreToPointRequest {
            source_partition_id: String::new(),
            target_partition_id: "p-restore".to_owned(),
            target_timestamp_micros: i64::MAX,
            reason: "verify pitr cutoff".to_owned(),
        })
        .await
        .expect("restore_to_point")
        .into_inner();
    assert_eq!(pitr.restored_documents, 1);
    assert_eq!(pitr.skipped_after_target, 0);
    assert!(pitr.audit_record_path.starts_with("gen-1/audit/"));

    // 4. RestoreCluster dry_run writes an audit record and enforces non-empty reason.
    let restore_cluster = admin
        .restore_cluster(v1::RestoreClusterRequest {
            generation: Some(1),
            dry_run: true,
            reason: "DR failover rehearsal".to_owned(),
        })
        .await
        .expect("restore_cluster")
        .into_inner();
    assert!(
        restore_cluster
            .audit_record_path
            .starts_with("gen-1/audit/")
    );

    // 5. UnsafeRecover rejects empty reason and bumps partition epoch with audit record.
    let err = admin
        .unsafe_recover(v1::UnsafeRecoverRequest {
            partition_id: String::new(),
            new_owner: "ops-1".to_owned(),
            reason: "  ".to_owned(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let recover = admin
        .unsafe_recover(v1::UnsafeRecoverRequest {
            partition_id: String::new(),
            new_owner: "ops-1".to_owned(),
            reason: "break-glass recovery test".to_owned(),
        })
        .await
        .expect("unsafe_recover")
        .into_inner();
    assert_eq!(recover.new_epoch, recover.previous_epoch + 1);
    assert_eq!(recover.new_owner, "ops-1");
    assert!(recover.audit_record_path.starts_with("gen-1/audit/"));
}

#[tokio::test]
async fn live_grpc_operator_admin_rpcs_and_audit_log() {
    let dir = TempDir::new().expect("tempdir");
    let mut cfg = dev_config("ops-1".to_owned(), "local".to_owned(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.expect("start node");

    let mut admin = StrataAdminClient::connect(node.endpoint_uri())
        .await
        .expect("connect admin");
    let mut data = StrataDataClient::connect(node.endpoint_uri())
        .await
        .expect("connect data");

    // Seed a document so RestoreToPoint and Scrub have live state.
    let put_resp = data
        .put(v1::PutRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".to_owned(),
                keyspace: "default".to_owned(),
            }),
            key: Some(str_key(&["users", "alice"])),
            json: Bytes::from_static(br#"{"role":"ops"}"#),
            ..v1::PutRequest::default()
        })
        .await
        .expect("put")
        .into_inner();
    assert!(put_resp.version.is_some());

    // 1. DrainNode marks node draining and writes an immutable audit record.
    let drain = admin
        .drain_node(v1::DrainNodeRequest {
            node_id: "ops-1".to_owned(),
            drain: true,
            reason: "planned kernel reboot".to_owned(),
        })
        .await
        .expect("drain_node")
        .into_inner();
    assert!(drain.draining);
    assert!(drain.audit_record_path.starts_with("gen-1/audit/"));

    // 2. Scrub verifies partition head/manifest cleanly and writes an audit record.
    let scrub = admin
        .scrub(v1::ScrubRequest {
            partition_id: String::new(),
            generation: Some(1),
        })
        .await
        .expect("scrub")
        .into_inner();
    assert_eq!(scrub.issues, Vec::<String>::new());
    assert!(scrub.audit_record_path.starts_with("gen-1/audit/"));

    verify_restore_and_unsafe_recover(&mut admin).await;
    node.shutdown().await.expect("shutdown");
}
