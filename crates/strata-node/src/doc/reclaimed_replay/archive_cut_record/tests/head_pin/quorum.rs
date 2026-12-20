use std::sync::Arc;

use strata_substrate::memory::MemoryLogDevice;

use crate::coord::pin_verified_quorum_journal_cut;
use crate::repl::{PartitionOwner, ReplicaState};

use super::*;

#[tokio::test]
async fn quorum_pin_requires_the_exact_verified_cut_before_its_barrier() {
    let store = MemoryObjectStore::default();
    let active = quorum_head();
    let token = create_head(&store, &active).await.unwrap();
    let replica = ReplicaState::open("p0", &MemoryLogDevice::new())
        .await
        .unwrap();
    let owner =
        PartitionOwner::new("node-a", active.clone(), token.clone(), Arc::new(replica)).unwrap();
    let captured = owner.capture_journal_cut_owner();
    let mut exact = replay(3);
    exact.expiration_entry = LogPoint {
        position: LogPosition(6),
        epoch: active.epoch,
    };
    let reference = publish_cut(&store, &active, &exact).await;
    assert!(matches!(
        pin_archived_journal_cut(&store, "p0", &token, reference).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let mut different = exact.clone();
    different.expiration_entry.position = LogPosition(7);
    assert!(matches!(
        pin_verified_quorum_journal_cut(&store, "p0", &token, reference, &different).await,
        Err(CoordError::InvalidTransition(_))
    ));
    let mut crosses_barrier = exact.clone();
    crosses_barrier.base = LogPoint {
        position: LogPosition(4),
        epoch: active.epoch,
    };
    let barrier_pin = publish_cut(&store, &active, &crosses_barrier).await;
    assert!(matches!(
        pin_verified_quorum_journal_cut(&store, "p0", &token, barrier_pin, &crosses_barrier).await,
        Err(CoordError::InvalidTransition(_))
    ));
    assert_eq!(
        load_head(&store, "p0").await.unwrap(),
        (active.clone(), token.clone())
    );

    let HeadCasOutcome::Committed {
        head,
        token: pinned_token,
    } = pin_verified_quorum_journal_cut(&store, "p0", &token, reference, &exact)
        .await
        .unwrap()
    else {
        panic!("expected the verified quorum cut to be pinned");
    };
    assert_ne!(pinned_token, token);
    assert_eq!(head.revision, active.revision);
    assert_eq!(head.archived_journal_cut(), Some(reference));
    assert!(!captured.accepts_local_cut_pin_head(&head, &pinned_token, false));
    assert!(captured.accepts_local_cut_pin_head(&head, &pinned_token, true));
    let shrinking = head.next_shrink_degraded("node-a", 6).unwrap();
    let (shrinking, _) = commit_head(&store, &pinned_token, &shrinking).await;
    assert_eq!(shrinking.archived_journal_cut(), Some(reference));
}

pub(super) fn quorum_head() -> PartitionHead {
    head()
        .next_add_learner("node-b", 3)
        .unwrap()
        .next_promote_regrow("node-b", 4)
        .unwrap()
        .next_activate_with_node_epoch(
            5,
            Some(LogPosition(4)),
            NonZeroU64::new(7),
            A5ArchiveMode::Legacy,
        )
        .unwrap()
}
