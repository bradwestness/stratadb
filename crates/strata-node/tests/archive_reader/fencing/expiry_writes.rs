use super::*;
use strata_node::coord::ArchiveFenceRef;

#[tokio::test]
async fn ambiguous_retirement_and_fence_writes_require_readback() {
    for (interruption, applied) in [
        (Interruption::RetirementNotApplied, false),
        (Interruption::RetirementApplied, true),
        (Interruption::FenceNotApplied, false),
        (Interruption::FenceApplied, true),
    ] {
        let store = InterruptedStore::new(interruption);
        protected_head(&store).await;
        heartbeat(&store.store, NODE_EPOCH, 1).await;
        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
        let (mut tracker, clock) = observe_expired(&store).await;
        let mut storm_guard = StormGuard::default();
        store.armed.store(true, Ordering::SeqCst);

        let first = cursor
            .next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock)
            .await
            .unwrap();
        if applied {
            assert!(matches!(first, FenceStep::Sealed { fence, .. } if fence.sequence == 1));
        } else {
            assert_eq!(first, FenceStep::Retry { sequence: 1 });
            assert!(matches!(
                store.head(&slot(1)).await,
                Err(StoreError::NotFound(_))
            ));
        }
        assert!(matches!(
            cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock).await.unwrap(),
            FenceStep::Sealed { fence, .. } if fence.sequence == 1
        ));
    }
}

#[tokio::test]
async fn promotion_at_the_slot_create_cannot_reuse_the_retired_stream() {
    let store = InterruptedStore::new(Interruption::PromoteBeforeFence);
    let (head, token) = protected_head(&store).await;
    let next = head.next_add_learner("node-b", 5).unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &next).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    heartbeat(&store.store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    store.armed.store(true, Ordering::SeqCst);

    assert!(matches!(
        cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut StormGuard::default(), &clock)
            .await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == 1
    ));
    assert!(!store.armed.load(Ordering::SeqCst));
    assert_eq!(load_head(&store, PARTITION).await.unwrap().0, next);
}

#[tokio::test]
async fn successor_completes_the_slot_create_after_cursor_cancellation() {
    let store = InterruptedStore::new(Interruption::CancelBeforeFence);
    let (head, token) = protected_head(&store).await;
    heartbeat(&store.store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    let mut guard = StormGuard::default();
    store.armed.store(true, Ordering::SeqCst);

    {
        let attempt = cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut guard, &clock);
        tokio::pin!(attempt);
        tokio::select! {
            biased;
            step = &mut attempt => panic!("expected cancelled write, got {step:?}"),
            () = std::future::ready(()) => {}
        }
    }
    assert!(!store.armed.load(Ordering::SeqCst));
    assert!(matches!(
        store.head(&slot(1)).await,
        Err(StoreError::NotFound(_))
    ));
    let successor = head
        .next_takeover_with_node_epoch(
            "node-b",
            20,
            6,
            Some(ArchiveFenceRef {
                survivor_node: NODE.into(),
                next_seq: 1,
            }),
        )
        .unwrap();
    assert!(matches!(
        cas_update_head(&store, &token, &successor).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let object = store.get(&slot(1), None).await.unwrap();
    assert_eq!(
        SegmentFence::decode(&object.bytes)
            .unwrap()
            .fenced_node_epoch,
        NODE_EPOCH
    );
}

#[tokio::test]
async fn cancelled_seal_reuses_the_durable_slot() {
    let store = InterruptedStore::new(Interruption::CancelAfterFence);
    protected_head(&store).await;
    heartbeat(&store.store, NODE_EPOCH, 1).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let mut cursor = fence_cursor(2, &FenceRetention::Protected(&store)).unwrap();
    let (mut tracker, clock) = observe_expired(&store).await;
    let mut storm_guard = StormGuard::default();
    store.armed.store(true, Ordering::SeqCst);

    {
        let attempt =
            cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock);
        tokio::pin!(attempt);
        tokio::select! {
            biased;
            step = &mut attempt => panic!("expected cancelled write, got {step:?}"),
            () = std::future::ready(()) => {}
        }
    }

    let token = store.head(&slot(1)).await.unwrap().token;
    assert!(matches!(
        cursor.next_if_expired(&snapshot, Epoch(1), &mut tracker, &mut storm_guard, &clock).await.unwrap(),
        FenceStep::Sealed { fence, .. } if fence.sequence == 1
    ));
    assert_eq!(store.head(&slot(1)).await.unwrap().token, token);
}
