use std::collections::BTreeSet;
use std::sync::Arc;

use bytes::Bytes;
use strata_node::coord::{PartitionHead, create_head, load_head};
use strata_node::repl::rpc::{DegradedSegment, degraded_segment_path, encode_rpc};
use strata_node::repl::{PartitionOwner, ReplError, ReplicaState};
use strata_substrate::{Env, Epoch, LogDevice, LogPosition, ObjectStore, PutMode};

use super::{NODE_EPOCH, OWNER, PARTITION, support::TestEnv};

#[tokio::test]
async fn intact_restart_resumes_an_overlapping_partial_successor_upload() {
    let env = TestEnv::new(Arc::default(), OWNER, NODE_EPOCH);
    let head = PartitionHead::initial(PARTITION, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &env.log).await.unwrap());
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    owner.recover_and_activate(&env).await.unwrap();
    for _ in 0..12 {
        owner
            .commit_batch(&env, vec![Bytes::from_static(b"data")])
            .await
            .unwrap();
    }
    let previous_tip = owner.commit_index();
    drop(owner);

    let mut restarted = TestEnv::new(Arc::clone(&env.store), OWNER, NODE_EPOCH + 1);
    restarted.log = env.log;
    let store = restarted.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let replica = Arc::new(ReplicaState::open(PARTITION, &restarted.log).await.unwrap());
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    store.fail_next_degraded_create();
    assert!(matches!(
        owner.recover_and_activate(&restarted).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    drop(owner);

    let partial_start = LogPosition(previous_tip.0 - 1);
    let partial = DegradedSegment {
        partition_id: PARTITION.into(),
        epoch: Epoch(2),
        entries: restarted.log.read(partial_start, 2).await.unwrap(),
    };
    let path = degraded_segment_path(PARTITION, Epoch(2), partial_start, previous_tip).unwrap();
    store
        .put(&path, encode_rpc(&partial).unwrap(), PutMode::Create)
        .await
        .unwrap();

    let (head, token) = load_head(store, PARTITION).await.unwrap();
    assert!(!head.activated);
    let replica = Arc::new(ReplicaState::open(PARTITION, &restarted.log).await.unwrap());
    let mut owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let barrier = owner.recover_and_activate(&restarted).await.unwrap();
    assert_eq!(barrier, LogPosition(previous_tip.0 + 1));
    assert!(owner.head().owner_history[&2].authorizes_upload(OWNER, NODE_EPOCH + 1));
}
