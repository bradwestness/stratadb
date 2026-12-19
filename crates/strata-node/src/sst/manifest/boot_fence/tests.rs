use strata_substrate::memory::MemoryObjectStore;

use super::*;

#[tokio::test]
async fn a_registration_grant_can_only_reuse_a_committed_slot() {
    let store = MemoryObjectStore::default();
    let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
    let paths = Paths::new("node-a").unwrap();
    register(&store, "node-a", 1, &scope, Epoch(1), MetadataIo::Direct)
        .await
        .unwrap();
    register(&store, "node-a", 1, &scope, Epoch(1), MetadataIo::Direct)
        .await
        .unwrap();
    assert_eq!(
        paths
            .read_registry(&store, MetadataIo::Direct)
            .await
            .unwrap()
            .0
            .registered,
        1
    );
    let target = Target {
        boot: 1,
        generation: scope.generation(),
        partition: scope.partition_id().to_owned(),
        epoch: Epoch(1),
    };
    paths
        .verify_grant(
            &store,
            "node-a",
            &Registry::default(),
            &target,
            Grant {
                slot: NonZeroU64::MIN,
            },
            MetadataIo::Direct,
        )
        .await
        .unwrap();

    store.delete(&paths.slot(1).unwrap()).await.unwrap();
    assert!(matches!(
        register(&store, "node-a", 1, &scope, Epoch(1), MetadataIo::Direct).await,
        Err(CoordError::Codec(message)) if message.contains("no matching registered slot")
    ));
}

#[tokio::test]
async fn a_surviving_slot_or_grant_prevents_boot_supersession_without_the_root() {
    for remove in ["slots/1", "grants/1/1/p0/1"] {
        let store = MemoryObjectStore::default();
        let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
        let paths = Paths::new("node-a").unwrap();
        register(&store, "node-a", 1, &scope, Epoch(1), MetadataIo::Direct)
            .await
            .unwrap();
        store.delete(&paths.root).await.unwrap();
        store
            .delete(&parse_coord_path(format!("{}/{remove}", paths.base)).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            fence_older_boots(&store, "node-a", 2).await,
            Err(CoordError::Codec(message)) if message.contains("missing manifest boot registry")
        ));
        assert!(matches!(
            store.head(&paths.root).await,
            Err(StoreError::NotFound(_))
        ));
    }
}

#[tokio::test]
async fn registration_resumes_after_the_first_slot_was_prepared() {
    let store = MemoryObjectStore::default();
    let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
    let paths = Paths::new("node-a").unwrap();
    put_record(
        &store,
        &paths.root,
        &Registry::default(),
        PutMode::Create,
        MetadataIo::Direct,
    )
    .await
    .unwrap();
    let target = Target {
        boot: 1,
        generation: scope.generation(),
        partition: scope.partition_id().to_owned(),
        epoch: Epoch(1),
    };
    create_target(&store, &paths.slot(1).unwrap(), &target, MetadataIo::Direct)
        .await
        .unwrap();
    register(&store, "node-a", 1, &scope, Epoch(1), MetadataIo::Direct)
        .await
        .unwrap();
    assert_eq!(
        paths
            .read_registry(&store, MetadataIo::Direct)
            .await
            .unwrap()
            .0
            .registered,
        1
    );
}
