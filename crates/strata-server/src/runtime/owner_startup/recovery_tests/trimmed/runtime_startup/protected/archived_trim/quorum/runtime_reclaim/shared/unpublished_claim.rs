use super::*;

#[tokio::test]
async fn reclaimed_shared_only_owner_restarts_after_an_unpublished_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, written) = prepare_reclaimed_shared_owner(dir.path()).await;
    interrupt_before_claim(dir.path(), &store, &before, cut).await;
    assert_restarts_shared_owner(dir.path(), &store, &before, cut, written).await;
}

#[tokio::test]
async fn reclaimed_shared_a5_standby_restarts_after_an_unpublished_claim() {
    let dir = tempfile::tempdir().unwrap();
    let (store, before, cut, written) = prepare_shared_owner(dir.path(), Some(PEER)).await;
    let (peer, _) = activate_peer(dir.path(), &store, &before, written).await;
    assert_eq!(peer.owner, PEER);

    interrupt_before_claim(dir.path(), &store, &peer, cut).await;
    let peer_slot = super::super::shared_live::slot_path(&peer, peer.retention_class, 1);
    let recovered = store.get(&peer_slot, None).await.unwrap();
    store.delete(&peer_slot).await.unwrap();
    assert_missing_archive_cut_blocks_boot(dir.path(), &store, &peer, cut).await;
    store
        .put(&peer_slot, recovered.bytes, PutMode::Create)
        .await
        .unwrap();
    let original = &peer.owner_history[&cut.epoch.0];
    let catalog =
        strata_node::archive::catalog_path(peer.generation, OWNER, original.node_epoch, 0).unwrap();
    store.get(&catalog, None).await.unwrap();
    store.delete(&catalog).await.unwrap();
    let successor = assert_restarts_shared_owner(dir.path(), &store, &peer, cut, written).await;
    assert_eq!(successor.owner, OWNER);
}

async fn interrupt_before_claim(
    dir: &Path,
    store: &FilesystemObjectStore,
    before: &PartitionHead,
    cut: LogPoint,
) {
    let record = load_head(store, PARTITION).await.unwrap();
    let (env, startup) = open_reclaimed_startup(&shared_config(dir)).await;
    let env = reboot_for_claim(env, store, OWNER, ActivationFault::RejectClaim).await;
    if before.owner != OWNER {
        supersede_uploader(store, env.as_ref(), &before.owner).await;
    }
    let error = attempt_staged_claim(&startup.replica, Arc::clone(&env), OWNER, before, cut)
        .await
        .err()
        .expect("the claim CAS should be interrupted before publication");
    assert!(
        format!("{error:#}").contains("claim write interrupted"),
        "{error:#}"
    );
    assert_eq!(load_head(store, PARTITION).await.unwrap(), record);
    assert_eq!(
        env.log_device()
            .unwrap()
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        Epoch(before.epoch.0 + 1)
    );
}
