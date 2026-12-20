use bytes::Bytes;
use strata_substrate::memory::MemoryObjectStore;

use super::*;

#[test]
fn cut_pin_slots_fence_legacy_readers_and_keep_manifest_slots_compatible() {
    #[derive(Deserialize)]
    struct LegacySlot {
        epoch: Epoch,
    }

    let mut target = Target {
        boot: 1,
        generation: NonZeroU64::MIN,
        partition: "p0".to_owned(),
        kind: TargetKind::Manifest(Epoch(2)),
    };
    let manifest = serde_json::to_vec(&target.to_wire().unwrap()).unwrap();
    assert_eq!(
        manifest,
        br#"{"boot":1,"generation":1,"partition":"p0","epoch":2}"#
    );
    assert_eq!(
        serde_json::from_slice::<LegacySlot>(&manifest)
            .unwrap()
            .epoch,
        Epoch(2)
    );
    target.kind = TargetKind::JournalCut(Epoch(2));
    let cut = serde_json::to_vec(&target.to_wire().unwrap()).unwrap();
    assert!(serde_json::from_slice::<LegacySlot>(&cut).is_err());
    let decode = |bytes: &[u8]| {
        serde_json::from_slice::<targets::TargetWire>(bytes)
            .unwrap()
            .validate()
    };
    assert!(decode(&cut).unwrap() == target);
    let wire: serde_json::Value = serde_json::from_slice(&cut).unwrap();
    for (field, value) in [
        ("boot", 3.into()),
        ("generation", 3.into()),
        ("partition", "p2".into()),
        ("cut_head_epoch", 3.into()),
        ("cut_slot_crc32c", serde_json::Value::Null),
    ] {
        let mut corrupt = wire.clone();
        corrupt[field] = value;
        assert!(matches!(
            decode(&serde_json::to_vec(&corrupt).unwrap()),
            Err(CoordError::Codec(_))
        ));
    }
    let mut wrong_kind = wire;
    wrong_kind.as_object_mut().unwrap().remove("cut_head_epoch");
    wrong_kind["epoch"] = 2.into();
    assert!(matches!(
        decode(&serde_json::to_vec(&wrong_kind).unwrap()),
        Err(CoordError::Codec(_))
    ));
}

#[tokio::test]
async fn a_registration_grant_can_only_reuse_a_committed_slot() {
    let store = MemoryObjectStore::default();
    let scope = ManifestScope::new(NonZeroU64::MIN, "p0").unwrap();
    let paths = Paths::new("node-a").unwrap();
    // Stored manifest grants and slots retain their original wire format.
    store
        .put(
            &paths.root,
            Bytes::from_static(br#"{"minimum_boot":0,"registered":1,"fenced":0}"#),
            PutMode::Create,
        )
        .await
        .unwrap();
    store
        .put(
            &paths.slot(1).unwrap(),
            Bytes::from_static(br#"{"boot":1,"generation":1,"partition":"p0","epoch":1}"#),
            PutMode::Create,
        )
        .await
        .unwrap();
    store
        .put(
            &parse_coord_path(format!("{}/grants/1/1/p0/1", paths.base)).unwrap(),
            Bytes::from_static(br#"{"slot":1}"#),
            PutMode::Create,
        )
        .await
        .unwrap();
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
        kind: TargetKind::Manifest(Epoch(1)),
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
        kind: TargetKind::Manifest(Epoch(1)),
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
