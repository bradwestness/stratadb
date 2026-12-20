use super::*;

#[tokio::test]
async fn staged_cut_pin_preserves_the_activation_barrier_and_acknowledgements() {
    assert_protected_cut_pin(A5ArchiveMode::Staged).await;
}

#[tokio::test]
async fn shared_cut_pin_preserves_the_activation_barrier_and_acknowledgements() {
    assert_protected_cut_pin(A5ArchiveMode::Shared).await;
}

async fn assert_protected_cut_pin(mode: A5ArchiveMode) {
    let store = MemoryObjectStore::default();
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
    let active = if mode == A5ArchiveMode::Shared {
        staged.next_enable_shared_a5(6).unwrap()
    } else {
        staged
    };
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
