use super::*;

pub(super) async fn open() -> (PausedEnv, PartitionDocumentStore, ManifestScope) {
    open_partition(
        &Arc::new(SimObjectStore::new(53, Redundancy::MultiZone)),
        PARTITION,
        91,
    )
    .await
}

pub(super) async fn open_partition(
    primary: &Arc<SimObjectStore>,
    partition: &str,
    seed: u64,
) -> (PausedEnv, PartitionDocumentStore, ManifestScope) {
    let env = PausedEnv::new(
        SimEnv::for_node(OWNER, "a", seed, primary, true).with_boot_incarnation(NonZeroU64::MIN),
        partition,
    );
    let head = PartitionHead::initial(partition, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(partition, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let documents =
        PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
            .await
            .unwrap();
    let scope = ManifestScope::new(NonZeroU64::MIN, partition).unwrap();
    (env, documents, scope)
}
