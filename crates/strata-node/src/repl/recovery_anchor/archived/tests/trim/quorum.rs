use crate::archive::{SealedPlanError, TakeoverPreparationError};
use crate::repl::{MAX_PLANNED_RESTORE_SLOTS, PLANNED_RESTORE_PASSES};

use super::*;

#[tokio::test]
async fn shared_quorum_trim_reserves_protected_prefix_and_suffix_reads() {
    let prefix_slots = MAX_PLANNED_RESTORE_SLOTS / (2 * PLANNED_RESTORE_PASSES) + 1;
    let mut legacy = initial_head();
    legacy.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(prefix_slots));
    let legacy_end = usize::try_from(prefix_slots).unwrap();
    let mut shared = super::next_owner(&legacy, "node-b", prefix_slots + 1);
    let history = shared.owner_history.get_mut(&shared.epoch.0).unwrap();
    history.a5_archive_mode = A5ArchiveMode::Shared;
    history.last_position = history.first_position;
    shared.shared_a5_since_epoch = std::num::NonZeroU64::new(shared.epoch.0);
    let quorum_barrier = LogPosition(prefix_slots + 2);
    let head = shared
        .next_add_learner("node-c", 7)
        .unwrap()
        .next_promote_regrow("node-c", 8)
        .unwrap()
        .next_activate_at(9, Some(quorum_barrier))
        .unwrap();
    let mut entries = vec![barrier(1, 1)];
    entries.extend((2..=prefix_slots).map(|position| write(position, b"legacy")));
    entries.push(barrier(prefix_slots + 1, shared.epoch.0));
    entries.push(barrier(quorum_barrier.0, head.epoch.0));
    entries.extend((1..=2).map(|offset| LogEntry {
        epoch: head.epoch,
        ..write(quorum_barrier.0 + offset, b"quorum")
    }));

    let fixture = Fixture::with_history(head, entries).await;
    let (log, local) = open_committed(&fixture.head, &fixture.entries).await;
    let windows: Vec<_> = fixture.entries[..legacy_end]
        .iter()
        .map(|entry| {
            (
                legacy.retention_class,
                entry.position.0,
                std::slice::from_ref(entry),
            )
        })
        .collect();
    fixture.publish_windows(&legacy, 60_000, &windows).await;
    let retention =
        CheckpointRetentionPolicy::new([legacy.retention_class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));
    let retained = point(fixture.entries.last().unwrap());
    let verify = async |index: usize| {
        verify_archived_trim_prefix(
            &log,
            &local,
            &snapshot,
            None,
            ArchiveTrimRange::new(point(&fixture.entries[index]), retained),
            BTreeMap::new(),
        )
        .await
    };

    let over_limit = verify(legacy_end - 1).await;
    assert!(matches!(
        over_limit,
        Err(FencedRestoreError::TrimPreparation(TakeoverPreparationError::Plan(
            SealedPlanError::SlotLimit { required, limit }
        ))) if required == (prefix_slots * 2 + 1) * PLANNED_RESTORE_PASSES
            && limit == MAX_PLANNED_RESTORE_SLOTS
    ));
    // The two prefix rereads fit, but leave no room for the suffix.
    assert!(matches!(
        verify(legacy_end - 2).await,
        Err(FencedRestoreError::TrimPreparation(
            TakeoverPreparationError::Plan(SealedPlanError::SlotLimit { .. })
        ))
    ));
    let quorum = &fixture.entries[legacy_end + 1..];
    fixture
        .persist_slot(&fixture.head, fixture.head.retention_class, 1, &quorum[..1])
        .await;
    // The shrink barrier and terminal fit, but the two queued records can land
    // in separate slots. Waiting for durable coverage keeps this cut unpublished.
    assert!(matches!(
        verify(legacy_end - 4).await,
        Err(FencedRestoreError::UnarchivedQuorumTip(tip)) if tip == retained
    ));
    for (index, entry) in quorum.iter().enumerate().skip(1) {
        fixture
            .persist_slot(
                &fixture.head,
                fixture.head.retention_class,
                index as u64 + 1,
                std::slice::from_ref(entry),
            )
            .await;
    }
    assert!(matches!(
        verify(legacy_end - 4).await,
        Err(FencedRestoreError::TrimPreparation(
            TakeoverPreparationError::Plan(SealedPlanError::SlotLimit { .. })
        ))
    ));
    assert_eq!(
        verify(legacy_end - 5).await.unwrap().quorum_tip,
        Some(retained)
    );
}
