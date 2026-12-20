#[cfg(target_os = "linux")]
mod trimmed;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::pin::pin;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{ArchiveFenceRef, HeadCasOutcome, cas_update_head};
use strata_node::doc::{DocError, DocStoreConfig, PartitionDocumentStore, PutRequest};
use strata_proto::v1::{self, key_value, strata_data_server::StrataData};
use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore};

use crate::archive_runtime::PreparedOwnerArchive;
use crate::config::dev_config;
use crate::grpc::data_service::StrataDataService;
use crate::runtime::RunningNode;

use super::super::tests::{staged_startup_config, startup_context};
use super::*;

async fn activated_owner(
    ctx: &ServerContext,
    head: PartitionHead,
    token: VersionToken,
) -> PartitionOwner {
    let mut owner = attach_bootstrap(
        ctx,
        PartitionOwner::new(
            ctx.node_id.clone(),
            head,
            token,
            Arc::clone(ctx.replica.as_ref().unwrap()),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    owner.recover_and_activate(ctx.env.as_ref()).await.unwrap();
    owner
}

async fn claim_successor(ctx: &ServerContext, owner: &PartitionOwner) {
    let head = owner.head();
    let successor = head
        .next_takeover(
            "node-b",
            head.write_nonce.wrapping_add(1),
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 1,
            }),
        )
        .unwrap();
    assert!(matches!(
        cas_update_head(ctx.env.primary_store(), owner.head_token(), &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. },
    ));
}

#[tokio::test]
async fn staged_document_recovery_fence_reloads_the_successor_head() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, (head, token), spawn_uploader) =
        super::tests::staged_context(dir.path(), false).await;
    let uploader = spawn_uploader(&ctx);
    let owner = activated_owner(&ctx, head, token).await;
    claim_successor(&ctx, &owner).await;
    let Startup::WaitForArchive(pending) =
        finish_activation(&ctx, Box::new(owner), None, Activation::Complete)
            .await
            .unwrap()
    else {
        panic!("expected a fenced installation to reload the head");
    };
    let state = retry_staged_startup(&ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), "p0")
    })
    .await
    .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(!ctx.is_shutting_down());
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

#[tokio::test]
async fn staged_document_recovery_fence_with_unchanged_head_preserves_the_promise() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, (head, token), spawn_uploader) =
        super::tests::staged_context(dir.path(), false).await;
    let uploader = spawn_uploader(&ctx);
    let owner = activated_owner(&ctx, head, token).await;
    ctx.replica
        .as_ref()
        .unwrap()
        .fence_epoch(ctx.env.log_device().unwrap(), Epoch(2))
        .await
        .unwrap();
    let Startup::WaitForArchive(pending) =
        finish_activation(&ctx, Box::new(owner), None, Activation::Complete)
            .await
            .unwrap()
    else {
        panic!("expected a fenced installation to reload the head");
    };
    let err = retry_staged_startup(&ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), "p0")
    })
    .await
    .err()
    .unwrap();
    assert!(matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
    assert!(ctx.owner_store().await.is_none());
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

#[tokio::test]
async fn successor_during_archive_preparation_prevents_owner_publication() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = staged_startup_config(dir.path());
    let (mut ctx, head, token) = startup_context(&cfg, 1).await;
    let owner = activated_owner(&ctx, head, token).await;
    ctx.staged_a5 = TakeoverPolicy::configured(&cfg)
        .unwrap()
        .map(|policy| policy.streams().clone());
    let store = PartitionDocumentStore::open_recovered_from_base(
        owner,
        ctx.env.as_ref(),
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();
    claim_successor(&ctx, store.owner()).await;
    let Err((err, _)) = ctx.install_recovered_store(store, archive).await else {
        panic!("superseded owner store was installed");
    };
    assert!(matches!(
        err.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Fenced {
            promised_epoch: Epoch(2)
        }))
    ));
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());
    assert!(ctx.archive_source.read().await.is_none());
}

#[tokio::test]
async fn hot_eventual_get_completes_during_the_final_owner_authority_check() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dev_config("node-a".into(), "zone-a".into(), dir.path(), false);
    let (mut ctx, head, token) = startup_context(&cfg, 1).await;
    super::super::replica_reads::configure(&mut ctx, Some(&head)).unwrap();
    let ctx = Arc::new(ctx);
    let owner = activated_owner(&ctx, head, token).await;
    let mut store = PartitionDocumentStore::open_recovered(owner, DocStoreConfig::default())
        .await
        .unwrap();
    let json = Bytes::from_static(br#"{"value":7}"#);
    let version = store
        .put(
            ctx.env.as_ref(),
            PutRequest {
                key: encode_tuple(&[KeyElement::str("hot")]).unwrap(),
                json: json.clone(),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap()
        .version;
    let view = ctx.replica_documents.as_ref().unwrap();
    assert!(
        view.apply_page(ctx.env.log_device().unwrap())
            .await
            .unwrap()
    );
    let archive = PreparedOwnerArchive::prepare(&ctx, &store, None)
        .await
        .unwrap();

    let coordination_gate = File::open(dir.path().join("store/.store.lock")).unwrap();
    coordination_gate.try_lock().unwrap();
    let mut publish = pin!(ctx.install_recovered_store(store, archive));
    assert!(futures::poll!(&mut publish).is_pending());
    assert!(ctx.store.try_read().is_err());

    let service = StrataDataService::new(Arc::downgrade(&ctx));
    let read = tokio::time::timeout(
        Duration::from_secs(1),
        service.get(tonic::Request::new(v1::GetRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: ctx.namespace.clone(),
                keyspace: ctx.keyspace.clone(),
            }),
            key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(key_value::Value::StringValue("hot".into())),
                }],
            }),
            consistency: v1::ReadConsistency::Eventual as i32,
        })),
    )
    .await
    .expect("hot Get completes before the coordination gate opens")
    .unwrap()
    .into_inner();
    assert_eq!(read.read_position, version.position.0);
    assert_eq!(read.document.unwrap().json, json);
    drop(coordination_gate);
    assert!(publish.await.is_ok());
    assert!(ctx.owner_store().await.is_some());
}

async fn start_with_unavailable_manifest(
    dir: &Path,
) -> (
    Arc<ServerContext>,
    JoinHandle<Result<()>>,
    PathBuf,
    PendingActivation,
) {
    let mut config = staged_startup_config(dir);
    config.substrate = dev_config("node-a".into(), "zone-a".into(), dir, false).substrate;
    let (mut ctx, head, token) = startup_context(&config, 1).await;
    ctx.staged_a5 = Some(
        TakeoverPolicy::configured(&config)
            .unwrap()
            .unwrap()
            .streams()
            .clone(),
    );
    let worker = archive_runtime::prepare_bootstrap(
        &mut ctx,
        Some(&mut (head.clone(), token.clone())),
        None,
    )
    .await
    .unwrap()
    .unwrap();
    let ctx = Arc::new(ctx);
    let uploader = worker.spawn(&ctx);
    // A regular file where the manifest directory belongs makes the real
    // filesystem object read fail with ENOTDIR, which maps to Unavailable.
    let blocked = dir.join("store/objects/gen-1/partitions/p0/manifests");
    std::fs::create_dir_all(blocked.parent().unwrap()).unwrap();
    std::fs::write(&blocked, b"temporary read failure").unwrap();
    let path = ObjectPath::parse("gen-1/partitions/p0/manifests/current").unwrap();
    assert!(matches!(
        ctx.env.primary_store().get(&path, Some(0..1)).await,
        Err(StoreError::Unavailable(_))
    ));
    let Startup::WaitForArchive(pending) =
        activate_starting_owner(&ctx, Some((head, token)), None, None)
            .await
            .unwrap()
    else {
        panic!("expected startup to defer after the manifest read failed");
    };
    assert!(!ctx.is_ready());
    assert!(ctx.owner_store().await.is_none());
    assert!(
        load_head(ctx.env.primary_store(), "p0")
            .await
            .unwrap()
            .0
            .activated
    );
    (ctx, uploader, blocked, pending)
}

#[tokio::test]
async fn staged_startup_recovers_from_an_unavailable_manifest_read() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, uploader, blocked, pending) = start_with_unavailable_manifest(dir.path()).await;
    let mut reloads = 0;
    let load = || {
        reloads += 1;
        std::fs::remove_file(&blocked).unwrap();
        load_head(ctx.env.primary_store(), "p0")
    };
    let state = retry_staged_startup(&ctx, None, None, pending, load)
        .await
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert_eq!(reloads, 1);
    let installed = ctx.owner_store().await.unwrap();
    let (head, token) = load_head(ctx.env.primary_store(), "p0").await.unwrap();
    let store = installed.lock().await;
    assert_eq!(store.owner().head(), &head);
    assert_eq!(store.owner().head_token(), &token);
    assert_eq!(store.applied_position(), LogPosition(1));
    drop(store);
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

#[tokio::test]
async fn staged_startup_rechecks_the_durable_promise_after_a_base_read_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (ctx, uploader, blocked, pending) = start_with_unavailable_manifest(dir.path()).await;
    std::fs::remove_file(blocked).unwrap();
    ctx.replica
        .as_ref()
        .unwrap()
        .fence_epoch(ctx.env.log_device().unwrap(), Epoch(2))
        .await
        .unwrap();
    let load = || load_head(ctx.env.primary_store(), "p0");
    let Err(err) = retry_staged_startup(&ctx, None, None, pending, load).await else {
        panic!("expected the durable promise to fence the owner");
    };
    assert!(matches!(
        err.downcast_ref::<ReplError>(),
        Some(ReplError::Fenced {
            promised_epoch: Epoch(2)
        })
    ));
    assert!(ctx.owner_store().await.is_none());
    ctx.trigger_shutdown();
    uploader.await.unwrap().unwrap();
}

#[tokio::test]
async fn server_restarts_with_a_published_base_and_committed_suffix() {
    let directory = tempfile::tempdir().unwrap();
    let config = || {
        let mut config = dev_config("owner".into(), "zone".into(), directory.path(), false);
        "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
        config
    };
    let node = RunningNode::start(config()).await.unwrap();
    let folded_key = encode_tuple(&[KeyElement::str("folded")]).unwrap();
    let suffix_key = encode_tuple(&[KeyElement::str("suffix")]).unwrap();
    let folded_version = write(&node, &folded_key).await;
    let fold = {
        let owner = node.context().owner_store().await.unwrap();
        let owner = owner.lock().await;
        owner.capture_fold().unwrap()
    };
    let before_restart = fold.publish(node.env().as_ref()).await.unwrap().unwrap();
    assert_eq!(
        before_restart.current.applied_position,
        folded_version.position
    );
    let suffix_version = write(&node, &suffix_key).await;
    node.shutdown().await.unwrap();

    let node = RunningNode::start(config()).await.unwrap();
    {
        let owner = node.context().owner_store().await.unwrap();
        let mut owner = owner.lock().await;
        assert_eq!(owner.doc_count(), 1);
        for (key, version) in [(&folded_key, folded_version), (&suffix_key, suffix_version)] {
            let result = owner.get(node.env().as_ref(), key).await.unwrap().unwrap();
            assert_eq!(result.version, version);
            assert_eq!(result.json.as_ref(), br#"{"value":7}"#);
        }
    }
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn pinned_cold_read_bypasses_filesystem_coordination_lock() {
    let directory = tempfile::tempdir().unwrap();
    let config = || {
        let mut config = dev_config("owner".into(), "zone".into(), directory.path(), false);
        "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
        config
    };
    let node = RunningNode::start(config()).await.unwrap();
    let key = encode_tuple(&[KeyElement::str("folded")]).unwrap();
    let version = write(&node, &key).await;
    let fold = node
        .context()
        .owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .capture_fold()
        .unwrap();
    fold.publish(node.env().as_ref()).await.unwrap().unwrap();
    node.shutdown().await.unwrap();

    let node = RunningNode::start(config()).await.unwrap();
    let captured = node
        .context()
        .owner_store()
        .await
        .unwrap()
        .lock()
        .await
        .capture_get(node.env().as_ref(), &key)
        .await
        .unwrap();
    // Hold the normal store lock after read-index confirmation.
    let lock = File::open(directory.path().join("store/.store.lock")).unwrap();
    lock.try_lock().unwrap();
    let read = tokio::time::timeout(Duration::from_secs(5), captured.resolve())
        .await
        .expect("pinned payload read bypasses the filesystem coordination lock")
        .unwrap()
        .unwrap();
    assert_eq!(read.version, version);
    drop(lock);
    node.shutdown().await.unwrap();
    let journal = strata_host::FormattedJournal::open_local(directory.path().join("journal"))
        .expect("shutdown releases the journal");
    drop(journal);
}

async fn write(node: &RunningNode, key: &Bytes) -> strata_node::doc::DocumentVersion {
    let owner = node.context().owner_store().await.unwrap();
    owner
        .lock()
        .await
        .put(
            node.env().as_ref(),
            PutRequest {
                key: key.clone(),
                json: Bytes::from_static(br#"{"value":7}"#),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap()
        .version
}
