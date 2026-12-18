use std::num::NonZeroU64;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocumentVersion, PutRequest,
};
use strata_node::repl::LogRecord;
use strata_proto::v1::{self, key_value, strata_data_server::StrataData};
use strata_substrate::{LogEntry, LogPosition};
use tokio::time::Instant;
use tonic::{Code, Request};

use crate::grpc::data_service::StrataDataService;

use super::*;

async fn activate_without_uploader(cfg: &ServerConfig, incarnation: u64) -> Arc<ServerContext> {
    let (_, mut env) = boot_node(cfg).unwrap().into_parts();
    let node_id = "node-a";
    env.set_local_identity(node_id.into(), NonZeroU64::new(incarnation).unwrap());
    let replica = Arc::new(
        ReplicaState::open("p0", env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let (head, token) = ensure_partition_head(&env, node_id, &cfg.network, &replica)
        .await
        .unwrap();
    let mut ctx = ServerContext::new(
        node_id.into(),
        "zone-a".into(),
        "http://127.0.0.1:9000".into(),
        "p0".into(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(Arc::clone(&replica)),
    );
    ctx.require_degraded_archive = true;
    activate_owner_store(&ctx, node_id, head, token, replica, None)
        .await
        .unwrap();
    ctx.set_ready(true);
    Arc::new(ctx)
}

fn put(key: &str) -> PutRequest {
    PutRequest {
        key: encode_tuple(&[KeyElement::String(key.into())]).unwrap(),
        json: Bytes::from_static(b"{}"),
        if_version: None,
        if_not_exists: false,
        idempotency_key: Some(key.into()),
    }
}

#[tokio::test]
async fn recovered_a5_backlog_blocks_fresh_writes_until_archive_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::dev_config("node-a".into(), "zone-a".into(), dir.path(), false);
    let original = {
        let ctx = activate_without_uploader(&cfg, 1).await;
        let handle = ctx.owner_store().await.unwrap();
        let mut store = handle.lock().await;
        assert!(ctx.archive_durability.accepts_degraded_writes());
        store.put(ctx.env.as_ref(), put("original")).await.unwrap()
    };

    let ctx = activate_without_uploader(&cfg, 2).await;
    check_recovered_admission(&ctx, original.version).await;
    let handle = ctx.owner_store().await.unwrap();
    let retry = handle
        .lock()
        .await
        .put(ctx.env.as_ref(), put("original"))
        .await
        .unwrap();
    assert!(retry.deduplicated);
    assert_eq!(retry.version, original.version);
}

#[tokio::test]
async fn a5_activation_of_uncommitted_tail_blocks_fresh_writes_until_archive_catches_up() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::dev_config("node-a".into(), "zone-a".into(), dir.path(), false);
    let original = {
        let ctx = activate_without_uploader(&cfg, 1).await;
        let handle = ctx.owner_store().await.unwrap();
        let store = handle.lock().await;
        assert!(ctx.archive_durability.accepts_degraded_writes());
        let replica = store.owner().local_replica();
        let prev = replica.last_point().await;
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros: 1,
            request_fingerprint: 0,
            idempotency_key: None,
            mutations: vec![CommittedMutation::Put {
                key: put("original").key,
                new_json: Bytes::from_static(b"{}"),
                previous: None,
            }],
        };
        let version = DocumentVersion {
            epoch: prev.epoch,
            position: LogPosition(2),
        };
        let entry = LogEntry {
            epoch: version.epoch,
            position: version.position,
            payload: LogRecord::Data {
                payload: record.encode().unwrap(),
            }
            .encode()
            .unwrap(),
        };
        replica
            .append_as_owner(
                ctx.env.log_device().unwrap(),
                "p0",
                prev.epoch,
                prev,
                &[entry],
            )
            .await
            .unwrap();
        let (head, _) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
        assert_eq!(
            head.owner_history[&prev.epoch.0].last_position,
            Some(LogPosition(1))
        );
        version
    };

    let ctx = activate_without_uploader(&cfg, 2).await;
    check_recovered_admission(&ctx, original).await;
}

async fn check_recovered_admission(ctx: &Arc<ServerContext>, original: DocumentVersion) {
    let handle = ctx.owner_store().await.unwrap();
    let (replica, before) = {
        let store = handle.lock().await;
        let head = store.owner().head();
        assert!(head.epoch > original.epoch);
        let history = &head.owner_history[&head.epoch.0];
        assert_eq!(history.first_position, Some(LogPosition(3)));
        assert_eq!(history.last_position, history.first_position);
        (
            Arc::clone(store.owner().local_replica()),
            store.applied_position(),
        )
    };
    let request = v1::PutRequest {
        keyspace: Some(v1::KeyspaceRef {
            namespace: ctx.namespace.clone(),
            keyspace: ctx.keyspace.clone(),
        }),
        key: Some(v1::TupleKey {
            components: vec![v1::KeyValue {
                value: Some(key_value::Value::StringValue("fresh".into())),
            }],
        }),
        json: Bytes::from_static(b"{}"),
        ..v1::PutRequest::default()
    };
    let status = StrataDataService::new(Arc::downgrade(ctx))
        .put(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    let detail = strata_proto::decode_error_detail(status.details()).unwrap();
    assert_eq!(detail.info.unwrap().reason, "NO_QUORUM");
    assert_eq!(replica.last_point().await.position, before);

    let uploader = archive_runtime::spawn(ctx).await.unwrap();
    ctx.archive_durability
        .wait_from(ctx, original, Instant::now(), true)
        .await
        .unwrap();
    assert!(ctx.archive_durability.accepts_degraded_writes());
    ctx.trigger_shutdown();
    uploader.await.unwrap();
}
