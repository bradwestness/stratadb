use bytes::Bytes;
use strata_node::coord::{
    ArchiveFenceRef, CoordError, HeadCasOutcome, MAX_OWNER_HISTORY, cas_update_head, liveness_path,
    reserve_boot_incarnation,
};
use strata_substrate::{
    ObjectPath, ObjectStore, PutMode, StoreError, WallTime, memory::MemoryObjectStore,
};

use super::{NODE_EPOCH, OWNER, advance, checkpoint, initial, support::CheckpointFaultStore};

#[tokio::test]
async fn reservation_survives_liveness_loss_and_truncation_at_the_same_wall_time() {
    let store = MemoryObjectStore::default();
    let wall = WallTime(NODE_EPOCH);
    let first = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    let liveness = liveness_path(OWNER).unwrap();
    store
        .put(
            &liveness,
            Bytes::from_static(b"{\"incarnation\":"),
            PutMode::Create,
        )
        .await
        .unwrap();
    let second = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    store.delete(&liveness).await.unwrap();
    let third = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    assert_eq!(
        [first.get(), second.get(), third.get()],
        [NODE_EPOCH, NODE_EPOCH + 1, NODE_EPOCH + 2]
    );
}

#[tokio::test]
async fn a_corrupt_durable_reservation_prevents_boot() {
    let store = MemoryObjectStore::default();
    let wall = WallTime(NODE_EPOCH);
    reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    let path = ObjectPath::parse(format!("cluster/node-incarnations/{OWNER}")).unwrap();
    let stored = store.get(&path, None).await.unwrap();
    let mut record: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
    record["node_epoch"] = (NODE_EPOCH - 1).into();
    store
        .put(
            &path,
            Bytes::from(record.to_string()),
            PutMode::Update(stored.token),
        )
        .await
        .unwrap();
    assert!(matches!(
        reserve_boot_incarnation(&store, OWNER, wall).await,
        Err(CoordError::Codec(msg)) if msg.contains("checksum mismatch")
    ));
}

#[tokio::test]
async fn first_reservation_uses_evicted_owner_evidence_and_requires_the_full_chain() {
    let store = CheckpointFaultStore::default();
    store.reject_recursive_partition_list();
    let orphan = ObjectPath::parse("partitions/0000000000000002/degraded/orphan").unwrap();
    store
        .put(&orphan, Bytes::from_static(b"malformed"), PutMode::Create)
        .await
        .unwrap();
    let (head, token) = initial(&store).await;
    let next = head
        .next_takeover(
            "node-b",
            3,
            Some(ArchiveFenceRef {
                survivor_node: OWNER.into(),
                next_seq: 1,
            }),
        )
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(&store, &token, &next).await.unwrap()
    else {
        panic!("takeover must commit");
    };
    let (head, _) = advance(&store, head, token, MAX_OWNER_HISTORY as u64 + 1).await;
    assert!(
        head.owner_history
            .values()
            .all(|entry| entry.node_id != OWNER)
    );
    let wall = WallTime(1);
    let reserved = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    assert_eq!(reserved.get(), NODE_EPOCH + 1);

    store.delete(&checkpoint(1)).await.unwrap();
    assert!(matches!(
        reserve_boot_incarnation(&store, "node-b", wall).await,
        Err(CoordError::Store(StoreError::NotFound(path))) if path == checkpoint(1)
    ));
}

#[tokio::test]
async fn simultaneous_boots_reserve_distinct_incarnations_and_ambiguous_writes_are_skipped() {
    let store = CheckpointFaultStore::default();
    let wall = WallTime(NODE_EPOCH);
    store.synchronize_next_boot_reservations();
    let (first, second) = tokio::join!(
        reserve_boot_incarnation(&store, OWNER, wall),
        reserve_boot_incarnation(&store, OWNER, wall),
    );
    let mut epochs = [first.unwrap().get(), second.unwrap().get()];
    epochs.sort_unstable();
    assert_eq!(epochs, [NODE_EPOCH, NODE_EPOCH + 1]);

    store.lose_next_boot_reservation_response();
    assert!(matches!(
        reserve_boot_incarnation(&store, OWNER, wall).await,
        Err(CoordError::AmbiguousWrite(_))
    ));
    let reserved = reserve_boot_incarnation(&store, OWNER, wall).await.unwrap();
    assert_eq!(reserved.get(), NODE_EPOCH + 3);
}
