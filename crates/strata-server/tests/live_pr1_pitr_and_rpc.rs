//! Live regression tests for PR 1.2 (`fix/true-pitr-and-rpc-semantics`):
//! - True historical `RestoreToPoint` (resurrects overwritten/deleted docs, excludes post-cut creates)
//! - Stateless `object`-profile `RestoreToPoint` and catalog registration of restored target keyspace
//! - `Patch` `INCREMENT` on absent object members starting from `0` (`specs/proto.md` §3)
//! - Canonical gRPC error codes (`ConditionFailed` -> `ABORTED`, `SchemaVersionConflict` -> `FAILED_PRECONDITION`)
//! - Multi-op `Batch` error details carrying exact `op_index` and `key`

use std::time::Duration;

use bytes::Bytes;
use strata_node::TierProfile;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::{decode_error_detail, v1};
use strata_server::RunningNode;
use strata_server::config::dev_config;
use strata_substrate::{Clock, Env};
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

async fn start_node(
    id: &str,
    dir: &std::path::Path,
    profile: TierProfile,
) -> (
    RunningNode,
    StrataAdminClient<Channel>,
    StrataDataClient<Channel>,
) {
    let mut cfg = dev_config(id.to_owned(), "local".to_owned(), dir, true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.node.default_profile = profile;
    if profile != TierProfile::Full {
        cfg.substrate.log = None;
    }
    let node = RunningNode::start(cfg).await.expect("start node");
    let uri = format!("http://{}", node.local_addr());
    let admin = StrataAdminClient::connect(uri.clone())
        .await
        .expect("admin");
    let data = StrataDataClient::connect(uri).await.expect("data");
    (node, admin, data)
}

async fn put_json(
    data: &mut StrataDataClient<Channel>,
    ks: &v1::KeyspaceRef,
    key: &[&str],
    json: &'static [u8],
) {
    data.put(v1::PutRequest {
        keyspace: Some(ks.clone()),
        key: Some(str_key(key)),
        json: Bytes::from_static(json),
        ..v1::PutRequest::default()
    })
    .await
    .expect("put");
}

async fn get_json(
    data: &mut StrataDataClient<Channel>,
    ks: &v1::KeyspaceRef,
    key: &[&str],
) -> Option<Bytes> {
    data.get(v1::GetRequest {
        keyspace: Some(ks.clone()),
        key: Some(str_key(key)),
        ..v1::GetRequest::default()
    })
    .await
    .expect("get")
    .into_inner()
    .document
    .map(|d| d.json)
}

#[tokio::test]
async fn restore_to_point_resurrects_overwritten_and_deleted_docs_with_catalog_routing() {
    let dir = TempDir::new().expect("tempdir");
    let (node, mut admin, mut data) = start_node("pitr-full", dir.path(), TierProfile::Full).await;
    let def = ks_ref("default", "default");

    put_json(&mut data, &def, &["doc-overwritten"], br#"{"state":"v1"}"#).await;
    put_json(
        &mut data,
        &def,
        &["doc-deleted"],
        br#"{"state":"alive-at-cut"}"#,
    )
    .await;
    put_json(
        &mut data,
        &def,
        &["doc-deleted-before-cut"],
        br#"{"state":"temp"}"#,
    )
    .await;
    data.delete(v1::DeleteRequest {
        keyspace: Some(def.clone()),
        key: Some(str_key(&["doc-deleted-before-cut"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete before cut");

    let cut_ts = node.context().env.clock().wall().0;
    tokio::time::sleep(Duration::from_millis(5)).await;

    put_json(
        &mut data,
        &def,
        &["doc-overwritten"],
        br#"{"state":"v2-bad"}"#,
    )
    .await;
    data.delete(v1::DeleteRequest {
        keyspace: Some(def.clone()),
        key: Some(str_key(&["doc-deleted"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete after cut");
    put_json(
        &mut data,
        &def,
        &["doc-created-after"],
        br#"{"state":"after"}"#,
    )
    .await;

    let rep = admin
        .restore_to_point(v1::RestoreToPointRequest {
            source_partition_id: String::new(),
            target_partition_id: "pitr_target_1".to_owned(),
            target_timestamp_micros: i64::try_from(cut_ts).unwrap_or(i64::MAX),
            reason: "recover accidental overwrite and delete".to_owned(),
        })
        .await
        .expect("restore_to_point")
        .into_inner();
    assert_eq!(rep.restored_documents, 2);

    let restore_ks = ks_ref("restore", "pitr_target_1");
    let routing = admin
        .get_routing(v1::GetRoutingRequest {
            keyspace: Some(restore_ks.clone()),
            ..v1::GetRoutingRequest::default()
        })
        .await
        .expect("get_routing on restore target")
        .into_inner();
    assert_eq!(routing.partitions.len(), 1);
    assert_eq!(routing.partitions[0].partition_id, "pitr_target_1");

    assert_eq!(
        get_json(&mut data, &restore_ks, &["doc-overwritten"]).await,
        Some(Bytes::from_static(br#"{"state":"v1"}"#))
    );
    assert_eq!(
        get_json(&mut data, &restore_ks, &["doc-deleted"]).await,
        Some(Bytes::from_static(br#"{"state":"alive-at-cut"}"#))
    );
    assert_eq!(
        get_json(&mut data, &restore_ks, &["doc-deleted-before-cut"]).await,
        None
    );
    assert_eq!(
        get_json(&mut data, &restore_ks, &["doc-created-after"]).await,
        None
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn restore_to_point_works_from_stateless_object_profile_source() {
    let dir = TempDir::new().expect("tempdir");
    let (node, mut admin, mut data) =
        start_node("pitr-object", dir.path(), TierProfile::Object).await;
    let def = ks_ref("default", "default");

    put_json(&mut data, &def, &["k1"], br#"{"v":1}"#).await;
    let cut_ts = node.context().env.clock().wall().0;
    tokio::time::sleep(Duration::from_millis(5)).await;
    data.delete(v1::DeleteRequest {
        keyspace: Some(def),
        key: Some(str_key(&["k1"])),
        ..v1::DeleteRequest::default()
    })
    .await
    .expect("delete k1 after cut");

    let rep = admin
        .restore_to_point(v1::RestoreToPointRequest {
            source_partition_id: String::new(),
            target_partition_id: "oblog_pitr_1".to_owned(),
            target_timestamp_micros: i64::try_from(cut_ts).unwrap_or(i64::MAX),
            reason: "stateless pitr".to_owned(),
        })
        .await
        .expect("stateless restore_to_point")
        .into_inner();
    assert_eq!(rep.restored_documents, 1);
    assert_eq!(
        get_json(&mut data, &ks_ref("restore", "oblog_pitr_1"), &["k1"]).await,
        Some(Bytes::from_static(br#"{"v":1}"#))
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn patch_increment_absent_member_initializes_from_zero() {
    let dir = TempDir::new().expect("tempdir");
    let (node, _, mut data) = start_node("patch-inc", dir.path(), TierProfile::Full).await;
    let def = ks_ref("default", "default");

    put_json(&mut data, &def, &["g1", "a"], br#"{"name":"alice"}"#).await;
    data.patch(v1::PatchRequest {
        keyspace: Some(def.clone()),
        key: Some(str_key(&["g1", "a"])),
        ops: vec![
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                    path: "/views".to_owned(),
                    delta: Some(v1::patch_increment_op::Delta::IntDelta(5)),
                })),
            },
            v1::PatchOp {
                op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                    path: "/score".to_owned(),
                    delta: Some(v1::patch_increment_op::Delta::FloatDelta(-1.5)),
                })),
            },
        ],
        return_document: true,
        ..v1::PatchRequest::default()
    })
    .await
    .expect("increment absent fields");
    let raw = get_json(&mut data, &def, &["g1", "a"])
        .await
        .expect("patched doc");
    let v: serde_json::Value = serde_json::from_slice(&raw).expect("json");
    assert_eq!(v["views"], 5);
    assert_eq!(v["score"], -1.5);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn batch_errors_report_op_index_and_canonical_status_codes() {
    let dir = TempDir::new().expect("tempdir");
    let (node, _, mut data) = start_node("rpc-sem", dir.path(), TierProfile::Full).await;
    let def = ks_ref("default", "default");
    put_json(&mut data, &def, &["g1", "a"], br#"{"views":5}"#).await;

    let cond_err = data
        .batch(v1::BatchRequest {
            keyspace: Some(def.clone()),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "b"])),
                        json: Bytes::from_static(br#"{"ok":true}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Patch(v1::PatchRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "a"])),
                        precondition_cel: Some("doc.views > 100".to_owned()),
                        ops: vec![v1::PatchOp {
                            op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                                path: "/views".to_owned(),
                                delta: Some(v1::patch_increment_op::Delta::IntDelta(1)),
                            })),
                        }],
                        ..v1::PatchRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect_err("condition failed in batch");
    assert_eq!(cond_err.code(), Code::Aborted);
    match decode_error_detail(cond_err.details())
        .expect("detail")
        .detail
    {
        Some(v1::error_detail::Detail::ConditionFailed(cf)) => assert_eq!(cf.op_index, 1),
        other => panic!("expected ConditionFailed, got {other:?}"),
    }

    let ver_err = data
        .batch(v1::BatchRequest {
            keyspace: Some(def.clone()),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "b"])),
                        json: Bytes::from_static(br#"{"ok":true}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "c"])),
                        json: Bytes::from_static(br#"{"ok":true}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def),
                        key: Some(str_key(&["g1", "a"])),
                        json: Bytes::from_static(br#"{"clash":true}"#),
                        if_not_exists: true,
                        ..v1::PutRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect_err("version conflict at op_index 2");
    assert_eq!(ver_err.code(), Code::Aborted);
    match decode_error_detail(ver_err.details())
        .expect("detail")
        .detail
    {
        Some(v1::error_detail::Detail::VersionConflict(vc)) => {
            assert_eq!(vc.op_index, 2);
            assert!(!vc.key.is_empty());
        }
        other => panic!("expected VersionConflict, got {other:?}"),
    }

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn apply_schema_stale_version_returns_failed_precondition() {
    let dir = TempDir::new().expect("tempdir");
    let (node, mut admin, _) = start_node("schema-conflict", dir.path(), TierProfile::Full).await;
    let spec = v1::KeyspaceSpec {
        keyspace: Some(ks_ref("shop", "items")),
        tier_profile: v1::TierProfile::Full as i32,
        key_levels: vec![v1::KeyLevelSpec {
            name: "id".to_owned(),
            level_type: v1::KeyLevelType::String as i32,
        }],
        group_depth: 1,
        feed_images: v1::FeedImageMode::NewAndOld as i32,
        ..v1::KeyspaceSpec::default()
    };
    admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "shop".to_owned(),
            keyspaces: vec![spec.clone()],
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect("initial apply_schema");
    let conflict_err = admin
        .apply_schema(v1::ApplySchemaRequest {
            namespace: "shop".to_owned(),
            keyspaces: vec![spec],
            expected_schema_versions: std::collections::HashMap::from([("items".to_owned(), 99)]),
            ..v1::ApplySchemaRequest::default()
        })
        .await
        .expect_err("stale schema version must fail");
    assert_eq!(conflict_err.code(), Code::FailedPrecondition);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn stateless_batch_errors_report_exact_op_index_and_key() {
    let dir = TempDir::new().expect("tempdir");
    let (node, _, mut data) = start_node("oblog-batch-err", dir.path(), TierProfile::Object).await;
    let def = ks_ref("default", "default");
    put_json(&mut data, &def, &["g1", "a"], br#"{"views":5}"#).await;

    let cond_err = data
        .batch(v1::BatchRequest {
            keyspace: Some(def.clone()),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "b"])),
                        json: Bytes::from_static(br#"{"ok":true}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Patch(v1::PatchRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "a"])),
                        precondition_cel: Some("doc.views > 100".to_owned()),
                        ops: vec![v1::PatchOp {
                            op: Some(v1::patch_op::Op::Increment(v1::PatchIncrementOp {
                                path: "/views".to_owned(),
                                delta: Some(v1::patch_increment_op::Delta::IntDelta(1)),
                            })),
                        }],
                        ..v1::PatchRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect_err("stateless condition failed");
    assert_eq!(cond_err.code(), Code::Aborted);
    match decode_error_detail(cond_err.details())
        .expect("detail")
        .detail
    {
        Some(v1::error_detail::Detail::ConditionFailed(cf)) => assert_eq!(cf.op_index, 1),
        other => panic!("expected ConditionFailed, got {other:?}"),
    }

    let ver_err = data
        .batch(v1::BatchRequest {
            keyspace: Some(def.clone()),
            ops: vec![
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def.clone()),
                        key: Some(str_key(&["g1", "b"])),
                        json: Bytes::from_static(br#"{"ok":true}"#),
                        ..v1::PutRequest::default()
                    })),
                },
                v1::BatchOp {
                    op: Some(v1::batch_op::Op::Put(v1::PutRequest {
                        keyspace: Some(def),
                        key: Some(str_key(&["g1", "a"])),
                        json: Bytes::from_static(br#"{"clash":true}"#),
                        if_not_exists: true,
                        ..v1::PutRequest::default()
                    })),
                },
            ],
            ..v1::BatchRequest::default()
        })
        .await
        .expect_err("stateless version conflict at op_index 1");
    assert_eq!(ver_err.code(), Code::Aborted);
    match decode_error_detail(ver_err.details())
        .expect("detail")
        .detail
    {
        Some(v1::error_detail::Detail::VersionConflict(vc)) => {
            assert_eq!(vc.op_index, 1);
            assert!(!vc.key.is_empty());
        }
        other => panic!("expected VersionConflict, got {other:?}"),
    }

    node.shutdown().await.expect("shutdown");
}
