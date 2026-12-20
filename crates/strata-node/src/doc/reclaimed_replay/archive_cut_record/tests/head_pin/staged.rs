use crate::coord::pin_verified_staged_journal_cut;

use super::*;

#[tokio::test]
async fn staged_cut_pin_preserves_the_activation_barrier_and_acknowledgements() {
    assert_protected_cut_pin(A5ArchiveMode::Staged).await;
}

#[tokio::test]
async fn shared_cut_pin_preserves_the_activation_barrier_and_acknowledgements() {
    assert_protected_cut_pin(A5ArchiveMode::Shared).await;
}

fn protected_head(mode: A5ArchiveMode) -> PartitionHead {
    let staged = head()
        .next_takeover_with_node_epoch(
            "node-b",
            8,
            3,
            Some(ArchiveFenceRef {
                survivor_node: "node-a".into(),
                next_seq: 2,
            }),
        )
        .unwrap()
        .next_activate_with_node_epoch(
            4,
            Some(LogPosition(4)),
            NonZeroU64::new(8),
            A5ArchiveMode::Staged,
        )
        .unwrap()
        .next_acknowledge_a5(5, LogPosition(9))
        .unwrap();
    if mode == A5ArchiveMode::Shared {
        staged.next_enable_shared_a5(6).unwrap()
    } else {
        staged
    }
}

async fn assert_protected_cut_pin(mode: A5ArchiveMode) {
    let store = MemoryObjectStore::default();
    let active = protected_head(mode);
    let token = create_head(&store, &active).await.unwrap();
    for position in [4, 5] {
        let replay = replay(position);
        let reference = ArchivedJournalCut::new(&active, &replay, None)
            .unwrap()
            .publish(&store, &replay.scope)
            .await
            .unwrap();
        let result = pin_archived_journal_cut(&store, "p0", &token, reference).await;
        assert!(
            matches!(result, Err(CoordError::InvalidTransition(message)) if message.contains("activation barrier"))
        );
        assert_eq!(
            load_head(&store, "p0").await.unwrap(),
            (active.clone(), token.clone())
        );
    }

    let replay = replay(3);
    let reference = ArchivedJournalCut::new(&active, &replay, None)
        .unwrap()
        .publish(&store, &replay.scope)
        .await
        .unwrap();
    let HeadCasOutcome::Committed { head, token } =
        pin_archived_journal_cut(&store, "p0", &token, reference)
            .await
            .unwrap()
    else {
        panic!("the cut below the activation barrier must commit");
    };
    assert_eq!(head.revision, active.revision);
    assert_eq!(head.a5_archive_mode(), mode);
    let advanced = head.next_acknowledge_a5(7, LogPosition(10)).unwrap();
    let (advanced, _) = commit_head(&store, &token, &advanced).await;
    assert_eq!(advanced.archived_journal_cut(), Some(reference));
    assert_eq!(
        advanced.owner_history[&advanced.epoch.0].first_position,
        Some(LogPosition(4))
    );
}

#[tokio::test]
async fn pin_through_a_current_barrier_requires_the_exact_verified_staged_cut() {
    for mode in [A5ArchiveMode::Staged, A5ArchiveMode::Shared] {
        let store = MemoryObjectStore::default();
        let active = protected_head(mode);
        let token = create_head(&store, &active).await.unwrap();
        let mut replay = replay(5);
        replay.base.epoch = active.epoch;
        replay.expiration_entry.epoch = active.epoch;
        let reference = publish_cut(&store, &active, &replay).await;
        assert!(matches!(
            pin_verified_staged_journal_cut(
                &store,
                "p0",
                &token,
                reference,
                replay.expiration_entry
            )
            .await,
            Err(CoordError::InvalidTransition(_))
        ));
        assert_eq!(
            load_head(&store, "p0").await.unwrap(),
            (active.clone(), token.clone())
        );
        let observed =
            pin_verified_staged_journal_cut(&store, "p0", &token, reference, replay.cut_point())
                .await;
        if mode == A5ArchiveMode::Staged {
            assert!(matches!(
                observed,
                Ok(HeadCasOutcome::Committed { head, .. })
                    if head.revision == active.revision && head.archived_journal_cut() == Some(reference)
            ));
        } else {
            assert!(matches!(observed, Err(CoordError::InvalidTransition(_))));
            assert_eq!(load_head(&store, "p0").await.unwrap(), (active, token));
        }
    }
}
