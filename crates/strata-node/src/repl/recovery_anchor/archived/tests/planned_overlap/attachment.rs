use std::time::Duration;

use tokio::sync::Notify;

use crate::coord::head::head_path;
use crate::repl::recovery_anchor::verify_pinned;

use super::*;

#[tokio::test]
async fn planned_restore_reports_handoff_during_final_attachment_before_appending() {
    Box::pin(handoff_during_final_attachment(false, false)).await;
    Box::pin(handoff_during_final_attachment(true, false)).await;
}

#[tokio::test]
async fn planned_restore_reports_handoff_during_pinned_checkpoint_attachment() {
    Box::pin(handoff_during_final_attachment(true, true)).await;
}

#[tokio::test]
async fn planned_restore_reports_handoff_at_the_exact_cut_checkpoint() {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    publish_claim(&fixture, 3, Some(&fixture.cut)).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let head = snapshot.head();
    fixture
        .local
        .fence_epoch(&fixture.log, head.epoch)
        .await
        .unwrap();
    let mut successor = head
        .next_takeover_with_node_epoch(
            "node-c",
            11,
            head.write_nonce + 1,
            Some(outgoing_fence(head)),
        )
        .unwrap();
    successor.sealed_recovery_required = true;
    head.record_abandoned_predecessor(&mut successor).unwrap();
    let locked = Notify::new();
    let handoff_done = Notify::new();
    let hold_attachment = fixture.install_checked(head, async {
        locked.notify_one();
        handoff_done.notified().await;
        Ok(())
    });
    let handoff = async {
        locked.notified().await;
        commit_head(&fixture.store, snapshot.token(), &successor).await;
        let mut meta = fixture.log.load_meta().await.unwrap().unwrap();
        meta.promised_epoch = successor.epoch;
        fixture.log.save_meta(&meta).await.unwrap();
        handoff_done.notify_one();
    };
    let verify = verify_pinned(
        &fixture.log,
        &fixture.local,
        &snapshot,
        None,
        point(&fixture.entries[3]),
        &[],
        None,
    );
    let (attachment, result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(biased; hold_attachment, verify, handoff)
    })
    .await
    .unwrap();
    assert!(matches!(attachment, Err(ReplError::ReplayAnchorChanged)));
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn planned_restore_rejects_resets_before_the_suffix_or_barrier() {
    reset_during_head_read(2, false).await;
    reset_during_head_read(3, true).await;
    reset_during_head_read(4, true).await;
}

async fn reset_during_head_read(head_reads_before_attachment: u64, preserve_suffix_point: bool) {
    let fixture = Fixture::new().await;
    prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    claim(&fixture, 3).await;
    let hook = FinalAttachment {
        head_reads_before_attachment,
        ..FinalAttachment::default()
    };
    let store = CatalogRead {
        store: &fixture.store,
        path: slot_path(&fixture, 3),
        action: ReadAction::FinalAttachment(&hook),
    };
    let cursor = seal(&fixture, &store, 3).await;
    hook.trigger_reads.store(0, Ordering::Relaxed);
    let mut replacement = vec![write(4, b"other history at the same point and epoch")];
    if preserve_suffix_point {
        replacement.push(write(5, b"restored"));
    }
    let reset = async {
        hook.head_read.notified().await;
        fixture.log.reset(fixture.cut.point).await.unwrap();
        fixture.log.append(None, &replacement).await.unwrap();
        hook.locked.notify_one();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(biased; restore_planned(&fixture, &store, &cursor), reset)
    })
    .await
    .expect("restore must reach the selected head read");
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replica(ReplError::ReplayAnchorChanged))
        ),
        "{result:?}"
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        replacement
    );
}

async fn handoff_during_final_attachment(advance_promise: bool, validate_pinned: bool) {
    let fixture = Fixture::new().await;
    let catalog = prepare_overlap(&fixture, fixture.entries[1].clone()).await;
    publish_claim(&fixture, 3, validate_pinned.then_some(&fixture.older)).await;
    let (head, token) = load_head(&fixture.store, PARTITION).await.unwrap();
    let mut successor = head
        .next_takeover_with_node_epoch(
            "node-c",
            11,
            head.write_nonce + 1,
            Some(outgoing_fence(&head)),
        )
        .unwrap();
    if validate_pinned {
        successor.sealed_recovery_required = true;
        head.record_abandoned_predecessor(&mut successor).unwrap();
    }
    let hook = FinalAttachment {
        head_reads_before_attachment: u64::from(!validate_pinned),
        ..FinalAttachment::default()
    };
    let store = CatalogRead {
        store: &fixture.store,
        path: if validate_pinned {
            catalog
        } else {
            slot_path(&fixture, 3)
        },
        action: ReadAction::FinalAttachment(&hook),
    };
    let cursor = seal(&fixture, &store, 3).await;
    hook.trigger_reads.store(0, Ordering::Relaxed);

    let hold_replica_lock = async {
        hook.head_read.notified().await;
        fixture
            .install_checked(&head, async {
                hook.locked.notify_one();
                hook.handoff_done.notified().await;
                Ok(())
            })
            .await
    };
    let handoff = async {
        hook.check_attachment.notified().await;
        commit_head(&fixture.store, &token, &successor).await;
        if advance_promise {
            let mut meta = fixture.log.load_meta().await.unwrap().unwrap();
            meta.promised_epoch = successor.epoch;
            fixture.log.save_meta(&meta).await.unwrap();
        }
        hook.handoff_done.notify_one();
    };
    let (result, attachment, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        // Poll restore first so it blocks on the replica lock before publishing the handoff.
        tokio::join!(
            biased;
            restore_planned(&fixture, &store, &cursor),
            hold_replica_lock,
            handoff,
        )
    })
    .await
    .expect("the handoff must run during final attachment");

    assert_eq!(attachment.is_err(), advance_promise);
    assert!(
        matches!(
            result,
            Err(FencedRestoreError::Replay(FencedReplayError::HeadChanged))
        ),
        "{result:?}"
    );
    assert_eq!(
        fixture.log.read(LogPosition(1), 8).await.unwrap(),
        fixture.entries[3..]
    );
}

#[derive(Default)]
pub(in super::super) struct FinalAttachment {
    trigger_reads: AtomicU64,
    head_reads: AtomicU64,
    head_reads_before_attachment: u64,
    head_read: Notify,
    locked: Notify,
    check_attachment: Notify,
    handoff_done: Notify,
}

impl FinalAttachment {
    pub(in super::super) async fn after_read(&self, path: &ObjectPath, trigger: &ObjectPath) {
        if path == trigger {
            self.trigger_reads.fetch_add(1, Ordering::Relaxed);
        } else if self.trigger_reads.load(Ordering::Relaxed) == 2
            && path == &head_path(PARTITION).unwrap()
        {
            // Sealed replay checks the head once before the overlap completion check.
            // A pinned checkpoint's catalog scan goes straight to the attachment check.
            if self.head_reads.fetch_add(1, Ordering::Relaxed) == self.head_reads_before_attachment
            {
                self.head_read.notify_one();
                self.locked.notified().await;
                self.check_attachment.notify_one();
            }
        }
    }
}
