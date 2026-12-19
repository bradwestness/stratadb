use strata_substrate::LogPosition;

use super::*;

#[tokio::test]
async fn checkpointed_successor_proves_a5_coverage_for_its_predecessor() {
    let store = strata_substrate::memory::MemoryObjectStore::default();
    let mut head = PartitionHead::initial("p0", "a", ["a".into(), "b".into()].into(), 1).unwrap();
    head.epoch = Epoch(3);
    head.owner_history.clear();
    let mut current = OwnerHistoryEntry::new(head.epoch, "a");
    current.first_position = Some(LogPosition(4));
    head.owner_history.insert(head.epoch.0, current);

    for (epoch, barrier, a5) in [
        (Epoch(1), LogPosition(1), false),
        (Epoch(2), LogPosition(3), true),
    ] {
        let path = checkpoint_path(&head, epoch).unwrap();
        let mut entry = OwnerHistoryEntry::new(epoch, "a");
        entry.first_position = Some(barrier);
        entry.last_position = a5.then_some(barrier);
        let payload = CheckpointPayload {
            schema_version: 1,
            generation: head.generation,
            partition_id: head.partition_id.clone(),
            previous: head.history_checkpoint.take(),
            entries: vec![entry],
        };
        let checkpoint = Checkpoint {
            checksum_crc32c: payload.checksum().unwrap(),
            payload,
        };
        create_checkpoint(&store, &head, &path, epoch, &checkpoint)
            .await
            .unwrap();
        head.history_checkpoint = Some(path);
    }

    let predecessor_write = LogPoint {
        position: LogPosition(2),
        epoch: Epoch(1),
    };
    assert_eq!(head.inline_a5_commit(predecessor_write), None);
    assert!(
        load_a5_commit(&store, &head, predecessor_write)
            .await
            .unwrap()
    );
}
