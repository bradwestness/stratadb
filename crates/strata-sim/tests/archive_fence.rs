use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceRetention, FenceStep, SegmentFence,
};
use strata_node::coord::RetentionClass;
use strata_sim::object_store::{ObjectStoreFaults, SimObjectStore};
use strata_substrate::{Epoch, ObjectStore, Redundancy};

#[tokio::test]
async fn fence_create_with_a_lost_response_recovers_the_durable_terminal_slot() {
    let store = SimObjectStore::new(28, Redundancy::MultiZone);
    store.set_faults(ObjectStoreFaults {
        indeterminate_prob: 1.0,
        ..ObjectStoreFaults::default()
    });
    let mut cursor = ArchiveFenceCursor::new(
        "p0",
        3,
        RetentionClass::Standard,
        ArchiveIncarnation {
            node_id: "node-a".into(),
            node_epoch: 9,
        },
        Epoch(2),
        100,
        &FenceRetention::Protected(&store),
    )
    .unwrap();
    let step = cursor.next().await.unwrap();
    let FenceStep::Sealed { path, fence } = &step else {
        panic!("expected durable evidence after readback");
    };
    assert_eq!(
        path.as_str(),
        "gen-3/segments/p0/standard/node-a/9/000000000001.stsg"
    );
    assert_eq!(fence.sequence, 1);
    assert_eq!(
        SegmentFence::decode(&store.get(path, None).await.unwrap().bytes).unwrap(),
        *fence
    );
    assert_eq!(cursor.next().await.unwrap(), step);
}
