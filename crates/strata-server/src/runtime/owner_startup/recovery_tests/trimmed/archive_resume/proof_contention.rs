use crate::archive_runtime::ProofUnavailable;

use super::*;

#[tokio::test]
async fn deferred_archive_repairs_an_interrupted_append_after_proof_timeout() {
    let Recovered {
        _dir,
        ctx,
        store,
        retained,
        ..
    } = recovered().await;
    *ctx.archive_source.write().await = ArchiveSource::new(&store);
    let ConfiguredLogDevice::Shared(log) = ctx.env.log_device().unwrap() else {
        panic!("expected shared journal");
    };
    let mut worker = std::pin::pin!(archive_runtime::run(&ctx));
    let epoch = store.owner().head().epoch;
    with_pending_replica_append(log, store.owner().local_replica(), epoch, async {
        tokio::time::pause();
        assert!(futures::poll!(&mut worker).is_pending());
        // Hold the replica lock across a complete proof budget and its retry.
        for _ in 0..25 {
            tokio::time::advance(Duration::from_millis(100)).await;
            assert!(futures::poll!(&mut worker).is_pending());
        }
        tokio::time::resume();
    })
    .await;

    let wait_for_receipt = async {
        ctx.archive_durability
            .wait_from(
                &ctx,
                DocumentVersion {
                    epoch: retained.epoch,
                    position: retained.position,
                },
                tokio::time::Instant::now(),
                false,
            )
            .await
            .unwrap();
        ctx.trigger_shutdown();
    };
    let (result, ()) = Box::pin(tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(worker, wait_for_receipt)
    }))
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test]
async fn staged_attachment_retries_after_the_resume_proof_deadline() {
    let Recovered {
        _dir: dir,
        mut ctx,
        store,
        peer,
        ..
    } = recovered().await;
    enable_staged(&mut ctx, dir.path());
    let pending = timeout_staged_attachment(&ctx, store).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    ctx.env
        .transport()
        .set_peer_addr(PEER.into(), &listener.local_addr().unwrap().to_string())
        .unwrap();
    let peer_ctx = peer_context(Arc::try_unwrap(peer).ok().unwrap());
    let server =
        crate::runtime::spawn_grpc_server(listener, &peer_ctx, peer_ctx.subscribe_shutdown());
    let retry = retry_staged_startup(&ctx, None, None, pending, || {
        load_head(ctx.env.primary_store(), PARTITION)
    });
    let state = tokio::time::timeout(Duration::from_secs(5), retry)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(state, Some(Startup::Ready)));
    assert!(ctx.owner_store().await.is_some());
    assert!(ctx.archive_source.read().await.is_some());
    peer_ctx.trigger_shutdown();
    server.await.unwrap().unwrap();
}

pub(super) async fn timeout_staged_attachment(
    ctx: &ServerContext,
    mut store: PartitionDocumentStore,
) -> crate::runtime::owner_startup::PendingActivation {
    let archive = PreparedOwnerArchive::prepare(ctx, &store, None)
        .await
        .unwrap();
    store
        .verify_recovered_authority(ctx.env.as_ref())
        .await
        .unwrap();
    let ConfiguredLogDevice::Shared(log) = ctx.env.log_device().unwrap() else {
        panic!("expected shared journal");
    };
    let replica = Arc::clone(store.owner().local_replica());
    let epoch = store.owner().head().epoch;
    let error = with_pending_replica_append(log, &replica, epoch, async {
        tokio::time::pause();
        let mut attach = Box::pin(archive.attach(ctx, &store));
        assert!(futures::poll!(&mut attach).is_pending());
        tokio::time::advance(Duration::from_secs(3)).await;
        let Err(error) = attach.await else {
            panic!("attached with the replica lock held")
        };
        tokio::time::resume();
        error
    })
    .await;
    assert!(error.is::<ProofUnavailable>());
    assert!(ctx.owner_store().await.is_none());
    let Startup::WaitForArchive(pending) = installation_after_error(ctx, error, None).unwrap()
    else {
        panic!("expected proof contention to reload the head");
    };
    pending
}

fn peer_context(peer: TestPeer<MemoryLogDevice>) -> Arc<ServerContext> {
    let env = ServerEnv::new(
        ConfiguredObjectStore::Memory(MemoryObjectStore::default()),
        Some(ConfiguredLogDevice::Memory(peer.log)),
        TonicPeerTransport::new(TonicTransportConfig::default()),
    );
    Arc::new(ServerContext::new(
        peer.node.into(),
        "zone-b".into(),
        "http://127.0.0.1:0".into(),
        PARTITION.into(),
        "default".into(),
        "default".into(),
        Arc::new(env),
        Some(Arc::new(peer.replica)),
    ))
}
