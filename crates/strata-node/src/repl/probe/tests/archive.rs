use strata_substrate::{ObjectStore, PutMode};

use super::super::super::rpc::{DegradedSegment, degraded_segment_path};
use super::*;

#[tokio::test]
async fn activation_reprobes_reset_peer_after_archive_catchup() {
    let base = point(7, 2);
    let mut entries = vec![entry(point(1, 2), &LogRecord::Barrier { epoch: Epoch(2) })];
    entries.extend((2..=7).map(|position| data(position, 2)));
    let local = TestReplica::new(None, &entries[..5]).await;
    let mut env = TestEnv {
        local_log: Some(local.log),
        ..TestEnv::default()
    };
    env.transport
        .0
        .insert("a".into(), TestReplica::new(Some(base), &[]).await);
    let path = degraded_segment_path("p0", base.epoch, LogPosition(1), base.position).unwrap();
    let segment = DegradedSegment {
        partition_id: "p0".into(),
        epoch: base.epoch,
        entries: entries.clone(),
    };
    env.store
        .put(&path, encode_rpc(&segment).unwrap(), PutMode::Create)
        .await
        .unwrap();
    let mut head = activation_head(&["a"]);
    head.prev_quorum = None;
    head.owner_history.get_mut(&2).unwrap().last_position = Some(base.position);
    let mut owner = activation_owner(&env, Arc::clone(&local.state), head).await;

    let barrier = point(8, 3);
    assert_eq!(
        owner.recover_and_activate(&env).await.unwrap(),
        barrier.position
    );
    assert!(owner.head().activated);
    assert_eq!(local.state.entries_from(LogPosition(1), 7).await, entries);
    assert_eq!(env.transport.0["a"].state.last_point().await, barrier);
}
