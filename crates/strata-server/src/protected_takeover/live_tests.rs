use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytes::Bytes;
use strata_node::coord::{CoordError, LivenessRenewer, reserve_boot_incarnation};
use strata_node::doc::DocError;
use strata_node::sst::SstStoreError;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::{
    Durability, GetRequest, KeyValue, KeyspaceRef, PutRequest, ReadConsistency, TupleKey, key_value,
};
use strata_substrate::{Clock, Env, ObjectPath, ObjectStore, StoreError};
use tokio::sync::oneshot;

use super::worker::{run_until_owner_with_spawner, spawn_recovery_thread};
use super::*;
use crate::grpc::ServerContext;
use crate::{RunningNode, dev_config};

#[tokio::test]
async fn a_missing_base_table_fails_protected_startup_and_shuts_down() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    client.put(archived_put_request()).await.unwrap();
    let fold = owner
        .context()
        .owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .capture_fold()
        .unwrap();
    let manifest = fold
        .publish(owner.env().as_ref())
        .await
        .unwrap()
        .unwrap()
        .manifest
        .unwrap();
    let missing = manifest.levels[0][0].path.clone();
    owner.shutdown().await.unwrap();

    let standby = start_standby(dir.path()).await;
    let ctx = standby.context();
    ctx.env.primary_store().delete(&missing).await.unwrap();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        run_until_owner_with_spawner(ctx, policy(), None, spawn_recovery_thread),
    )
    .await
    .expect("protected recovery finishes after a permanent base read failure")
    .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::BaseStore(SstStoreError::Store(StoreError::NotFound(path)))) if path == &missing
    ));
    let (head, _) = load_head(ctx.env.primary_store(), &ctx.partition_id)
        .await
        .unwrap();
    assert_eq!(head.owner, ctx.node_id);
    assert!(head.activated);
    assert!(!ctx.is_ready());
    assert!(ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
    standby.shutdown().await.unwrap();
}

#[tokio::test]
async fn protected_startup_reloads_the_head_after_an_unavailable_base_read() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    client.put(archived_put_request()).await.unwrap();
    owner.shutdown().await.unwrap();
    let standby = start_standby(dir.path()).await;
    let ctx = standby.context();
    let blocked = block_manifest_read(dir.path(), ctx).await;
    let mut attempts = 0;
    tokio::time::timeout(
        Duration::from_secs(10),
        run_until_owner_with_spawner(ctx, policy(), None, |job| {
            attempts += 1;
            if attempts == 2 {
                let ctx = std::sync::Arc::clone(ctx);
                let runtime = tokio::runtime::Handle::current();
                let blocked = blocked.clone();
                return spawn_recovery_thread(Box::new(move || {
                    let (head, _) = runtime
                        .block_on(load_head(ctx.env.primary_store(), &ctx.partition_id))
                        .unwrap();
                    assert!(head.activated);
                    assert_eq!(head.owner, ctx.node_id);
                    std::fs::remove_file(blocked).unwrap();
                    job();
                }));
            }
            spawn_recovery_thread(job)
        }),
    )
    .await
    .expect("protected recovery retries an unavailable base read")
    .unwrap();
    assert_eq!(attempts, 2);
    assert!(ctx.is_ready());
    let installed = ctx.owner_store().await.unwrap();
    let (head, token) = load_head(ctx.env.primary_store(), &ctx.partition_id)
        .await
        .unwrap();
    {
        let store = installed.lock().await;
        assert_eq!(store.owner().head(), &head);
        assert_eq!(store.owner().head_token(), &token);
    }
    standby.shutdown().await.unwrap();
}

#[tokio::test]
async fn corrupt_head_after_unavailable_base_read_shuts_down_protected_startup() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    client.put(archived_put_request()).await.unwrap();
    owner.shutdown().await.unwrap();

    let standby = start_standby(dir.path()).await;
    let ctx = standby.context();
    let _blocked = block_manifest_read(dir.path(), ctx).await;
    let mut head_file = Some(dir.path().join("store/objects/partitions/p0/head@obj"));
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        run_until_owner_with_spawner(ctx, policy(), None, |job| {
            let path = head_file
                .take()
                .expect("corrupt head should prevent another attempt");
            spawn_recovery_thread(Box::new(move || {
                job();
                // The worker joins this thread before installing the recovered owner.
                // The manifest read then defers installation before the next head read.
                std::fs::write(path, b"truncated head object").unwrap();
            }))
        }),
    )
    .await
    .expect("permanent head read failure should terminate protected recovery")
    .unwrap_err();
    assert!(matches!(
        err.downcast_ref::<CoordError>(),
        Some(CoordError::Store(StoreError::Corrupt { .. }))
    ));
    assert!(!ctx.is_ready());
    assert!(ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
    standby.shutdown().await.unwrap();
}

async fn block_manifest_read(dir: &Path, ctx: &ServerContext) -> PathBuf {
    // A regular file in place of the directory makes the manifest read temporarily unavailable.
    let blocked = dir.join("store/objects/gen-1/partitions/p0/manifests");
    std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    std::fs::write(&blocked, b"temporary read failure").unwrap();
    let pointer = ObjectPath::parse("gen-1/partitions/p0/manifests/current").unwrap();
    assert!(matches!(
        ctx.env.primary_store().get(&pointer, Some(0..1)).await,
        Err(StoreError::Unavailable(_))
    ));
    blocked
}

#[tokio::test]
async fn takeover_retries_after_a_thread_spawn_failure_and_serves_grpc() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let request = archived_put_request();
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let response = client.put(request.clone()).await.unwrap().into_inner();
    assert_eq!(response.achieved_durability(), Durability::Archived);
    let old_epoch = response.version.unwrap().epoch;
    owner.shutdown().await.unwrap();

    let standby = start_standby(dir.path()).await;
    let ctx = standby.context();
    assert!(ctx.owner_store().await.is_none());
    let mut attempts = 0;
    tokio::time::timeout(
        Duration::from_secs(10),
        run_until_owner_with_spawner(ctx, policy(), None, |job| {
            attempts += 1;
            if attempts == 1 {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "injected spawn failure",
                ));
            }
            spawn_recovery_thread(job)
        }),
    )
    .await
    .expect("recovery completes after the injected spawn failure")
    .unwrap();
    assert!(attempts >= 2);
    assert!(ctx.is_ready());
    assert!(ctx.archive_source.read().await.is_some());
    let (head, _) = load_head(ctx.env.primary_store(), &ctx.partition_id)
        .await
        .unwrap();
    assert!(head.activated);
    assert_eq!(head.owner, ctx.node_id);
    assert_eq!(head.epoch, Epoch(old_epoch + 1));

    let mut client = StrataDataClient::connect(standby.endpoint_uri())
        .await
        .unwrap();
    let document = client
        .get(GetRequest {
            keyspace: request.keyspace,
            key: request.key,
            consistency: ReadConsistency::Linearizable as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner()
        .document
        .unwrap();
    assert_eq!(document.json, request.json);
    standby.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_a_spawned_recovery_attempt_before_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    owner.shutdown().await.unwrap();
    let standby = start_standby(dir.path()).await;
    let ctx = standby.context();
    let primary = ctx.env.primary_store();
    let (_, before) = load_head(primary, &ctx.partition_id).await.unwrap();
    let (spawned, started) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let mut barrier = Some((spawned, proceed));
    let worker = run_until_owner_with_spawner(ctx, policy(), None, |job| {
        let (spawned, proceed) = barrier.take().expect("only one spawn before shutdown");
        spawn_recovery_thread(Box::new(move || {
            spawned.send(()).unwrap();
            proceed.blocking_recv().unwrap();
            job();
        }))
    });
    let shutdown = async {
        started.await.unwrap();
        ctx.trigger_shutdown();
        release.send(()).unwrap();
    };
    let (recovered, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(worker, shutdown)
    })
    .await
    .expect("shutdown joins the recovery attempt");
    recovered.unwrap();
    let (_, after) = load_head(primary, &ctx.partition_id).await.unwrap();
    assert_eq!(before, after);
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
    standby.shutdown().await.unwrap();
}

fn config(node: &str, dir: &Path) -> ServerConfig {
    let mut cfg = dev_config(node.to_owned(), node.to_owned(), dir, false);
    cfg.substrate.log.as_mut().unwrap().path = dir.join(node);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    cfg.network.initial_owner = Some("node-a".to_owned());
    cfg.network.require_degraded_archive = true;
    cfg
}

async fn start_standby(dir: &Path) -> RunningNode {
    let standby = RunningNode::start(config("node-b", dir)).await.unwrap();
    let env = standby.env();
    // Publish a different boot's heartbeat so the retired owner is immediately ineligible.
    let boot = reserve_boot_incarnation(env.primary_store(), "node-a", env.clock().wall())
        .await
        .unwrap();
    let mut renewer =
        LivenessRenewer::new("node-a", "node-a", "http://127.0.0.1:9000", boot.get()).unwrap();
    renewer.renew(env.as_ref()).await.unwrap();
    standby
}

fn policy() -> TakeoverPolicy {
    TakeoverPolicy::try_from(&ProtectedArchiveConfig {
        generation: NonZeroU64::MIN,
        retention_classes: BTreeSet::from([RetentionClass::Standard]),
        historical: Vec::new(),
    })
    .unwrap()
}

fn archived_put_request() -> PutRequest {
    PutRequest {
        keyspace: Some(KeyspaceRef {
            namespace: "default".to_owned(),
            keyspace: "default".to_owned(),
        }),
        key: Some(TupleKey {
            components: vec![KeyValue {
                value: Some(key_value::Value::StringValue("document".to_owned())),
            }],
        }),
        json: Bytes::from_static(br#"{"value":1}"#),
        idempotency_key: "before-spawn-retry".to_owned(),
        durability: Durability::Archived as i32,
        ..PutRequest::default()
    }
}
