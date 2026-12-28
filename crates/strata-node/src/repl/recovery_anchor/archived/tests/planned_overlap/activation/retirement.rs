use strata_substrate::StoreError;

use crate::archive::{SealedPlanError, SegmentFence, TakeoverPreparationError};
use crate::coord::CoordError;
use crate::coord::liveness::liveness_path;
use crate::coord::{LivenessRenewer, head_path};
use crate::repl::MAX_PLANNED_RESTORE_SLOTS;

use super::preparation::{long_checkpoint_prefix, take_over_shared};
use super::*;

#[tokio::test]
async fn shared_reclaimed_takeover_retires_expired_uploader_and_seals_within_budget() {
    let fixture = long_checkpoint_prefix(1, true).await.0;
    let env = Arc::new(activation_env(fixture));
    let fixture = env.fixture();
    let head = &fixture.head;
    let liveness = liveness_path(&head.owner).unwrap();
    // Expired uploader has no live heartbeat; takeover must retire it and seal slot 2.
    assert!(matches!(
        fixture.store.head(&liveness).await,
        Err(StoreError::NotFound(_))
    ));

    // Retirement, sealing, and claim publication succeed within the replay budget.
    // `take_over_shared` initializes its dummy queue at position 0, so staging fails
    // after claim publication; full activation is exercised in the server runtime test.
    let error = take_over_shared(&env).await.err();
    assert!(
        matches!(
            error,
            Some(ProtectedTakeoverError::Restore(
                FencedRestoreError::Replica(ReplError::InvalidRequest(_))
            ))
        ),
        "{error:?}"
    );
    let retired = fixture.store.get(&liveness, None).await.unwrap();
    let retired_json: serde_json::Value = serde_json::from_slice(&retired.bytes).unwrap();
    assert!(
        retired_json["retired_through"].as_u64().unwrap_or(0) >= head.owner_node_epoch,
        "expired uploader must be durably retired: {retired_json}"
    );
    let fence_obj = fixture
        .store
        .get(&slot_path(fixture, 2), None)
        .await
        .unwrap();
    let fence = SegmentFence::decode(&fence_obj.bytes).unwrap();
    assert_eq!(fence.sequence, 2);
    assert_eq!(fence.fenced_node_epoch, head.owner_node_epoch);
    let (claimed, _) = load_head(&fixture.store, PARTITION).await.unwrap();
    assert_eq!(claimed.owner, "node-b");
    assert!(claimed.sealed_recovery_required);
}

#[tokio::test]
async fn shared_reclaimed_takeover_rebudgets_after_retiring_expired_uploader_on_racing_segment() {
    let fixture = long_checkpoint_prefix(1, true).await.0;
    let env = Arc::new(activation_env(fixture));
    let fixture = env.fixture();
    let original = load_head(&fixture.store, PARTITION).await.unwrap();
    let head = &fixture.head;
    let liveness = liveness_path(&head.owner).unwrap();
    assert!(matches!(
        fixture.store.head(&liveness).await,
        Err(StoreError::NotFound(_))
    ));
    *env.store.segment_at_fence_create.lock().unwrap() =
        Some((2, fixture.entries.last().unwrap().clone()));

    assert!(matches!(
        take_over_shared(&env).await,
        Err(ProtectedTakeoverError::RetryFence { sequence: 2, .. })
    ));
    // The expired uploader is now durably retired even though slot 2 was occupied.
    let retired = fixture.store.get(&liveness, None).await.unwrap();
    let retired_json: serde_json::Value = serde_json::from_slice(&retired.bytes).unwrap();
    assert!(retired_json["retired_through"].as_u64().unwrap_or(0) >= head.owner_node_epoch);

    // The retry sees the newly landed slot 2 and rejects before sealing slot 3.
    assert!(matches!(
        take_over_shared(&env).await,
        Err(ProtectedTakeoverError::Preparation(TakeoverPreparationError::Plan(
            SealedPlanError::SlotLimit {
                required,
                limit: MAX_PLANNED_RESTORE_SLOTS,
            }
        ))) if required > MAX_PLANNED_RESTORE_SLOTS
    ));
    assert_eq!(
        load_head(&fixture.store, PARTITION).await.unwrap(),
        original
    );
    assert!(fixture.store.head(&slot_path(fixture, 2)).await.is_ok());
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 3)).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn shared_reclaimed_takeover_rejects_live_uploader_without_retiring_or_sealing() {
    let fixture = long_checkpoint_prefix(1, true).await.0;
    let env = Arc::new(activation_env(fixture));
    let fixture = env.fixture();
    let head = &fixture.head;
    LivenessRenewer::new(
        &head.owner,
        "local",
        "http://127.0.0.1:9000",
        head.owner_node_epoch,
    )
    .unwrap()
    .renew(env.as_ref())
    .await
    .unwrap();
    let liveness = liveness_path(&head.owner).unwrap();
    let live_token = fixture.store.head(&liveness).await.unwrap().token;
    let head_token = fixture
        .store
        .head(&head_path(PARTITION).unwrap())
        .await
        .unwrap()
        .token;

    let error = take_over_shared(&env).await.err();
    assert!(
        matches!(
            error,
            Some(ProtectedTakeoverError::Restore(
                FencedRestoreError::Replica(ReplError::Coord(CoordError::OwnerStillLive {
                    ref owner,
                }))
            )) if owner == &head.owner
        ),
        "{error:?}"
    );
    assert_eq!(
        fixture.store.head(&liveness).await.unwrap().token,
        live_token
    );
    assert_eq!(
        fixture
            .store
            .head(&head_path(PARTITION).unwrap())
            .await
            .unwrap()
            .token,
        head_token
    );
    assert!(matches!(
        fixture.store.head(&slot_path(fixture, 2)).await,
        Err(StoreError::NotFound(_))
    ));
}
