use super::*;

#[tokio::test]
async fn an_older_sealed_anchor_preserves_the_local_committed_suffix() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(1);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    for sources in [&fixture.sources()[..], planned.sources()] {
        let log = MemoryLogDevice::default();
        log.append(None, &fixture.entries[..3]).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        replica.advance_commit_index(LogPosition(3)).await;

        let restored = restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor)
            .await
            .unwrap();
        assert_eq!(restored.barrier, LogPosition(5));
        assert_eq!(replica.commit_index().await, LogPosition(3));
        assert_eq!(log.read(LogPosition(1), 4).await.unwrap(), fixture.entries);
    }
}

#[tokio::test]
async fn sealed_replay_rejects_a_divergent_committed_entry_before_staging() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(1);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    let mut local = fixture.entries[..3].to_vec();
    local[1].payload = different_write();
    for sources in [&fixture.sources()[..], planned.sources()] {
        let log = MemoryLogDevice::default();
        log.append(None, &local).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        replica.advance_commit_index(LogPosition(3)).await;

        let result =
            restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
        assert!(matches!(
            result,
            Err(FencedRestoreError::CommittedOverlap(LogPosition(2)))
        ));
        assert_eq!(replica.commit_index().await, LogPosition(3));
        assert_eq!(log.read(LogPosition(1), 8).await.unwrap(), local);
    }
}

#[tokio::test]
async fn sealed_replay_checks_durable_overlap_even_when_the_replica_cache_matches() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(1);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    let mut divergent = fixture.entries[1..3].to_vec();
    divergent[0].payload = different_write();
    for sources in [&fixture.sources()[..], planned.sources()] {
        for replacement in [&divergent[..], &[]] {
            let log = MemoryLogDevice::default();
            log.append(None, &fixture.entries[..3]).await.unwrap();
            let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
            replica.advance_commit_index(LogPosition(3)).await;
            log.append(Some(anchor.position), replacement)
                .await
                .unwrap();
            let expected = log.read(LogPosition(1), 8).await.unwrap();

            let result =
                restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
            assert!(
                matches!(
                    result,
                    Err(FencedRestoreError::CommittedOverlap(LogPosition(2)))
                ),
                "restore returned {result:?}"
            );
            assert_eq!(replica.commit_index().await, LogPosition(3));
            assert_eq!(log.read(LogPosition(1), 8).await.unwrap(), expected);
        }
    }
}

#[tokio::test]
async fn sealed_restore_checks_confirmed_bytes_at_and_before_the_anchor() {
    assert_restore_rejects_divergent_cached_duplicates(&[1, 2]).await;
}

#[tokio::test]
async fn sealed_restore_checks_confirmed_bytes_in_the_uncommitted_tail() {
    assert_restore_rejects_divergent_cached_duplicates(&[4]).await;
}

#[tokio::test]
async fn sealed_restore_retry_checks_the_durable_activation_barrier() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(2);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    for sources in [&fixture.sources()[..], planned.sources()] {
        let log = MemoryLogDevice::default();
        log.append(None, &fixture.entries).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let staged = restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor)
            .await
            .unwrap();
        let original = log.read(staged.barrier, 1).await.unwrap();
        let mut replacement = original.clone();
        replacement[0].payload = different_write();
        for tail in [&[][..], &replacement[..]] {
            log.append(Some(staged.archived_through.position), tail)
                .await
                .unwrap();
            let retry =
                restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
            assert!(
                matches!(
                    retry,
                    Err(FencedRestoreError::Replica(ReplError::ReplayEntryMismatch(position)))
                        if position == staged.barrier
                ),
                "restore retry returned {retry:?}"
            );
            assert_eq!(log.read(staged.barrier, 2).await.unwrap(), tail);
        }

        let trailing = stle_to_log_entry(&write_frame(6, 3, 3)).unwrap().1;
        let tail = [original[0].clone(), trailing];
        log.append(Some(staged.archived_through.position), &tail)
            .await
            .unwrap();
        let retry =
            restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
        assert!(matches!(retry, Err(FencedRestoreError::TipChanged)));
        assert_eq!(log.read(staged.barrier, 3).await.unwrap(), tail);
    }
}

#[tokio::test]
async fn sealed_restore_rejects_a_durable_conflict_after_the_first_cached_difference() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(2);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    let stale_tail: Vec<_> = (3..=40)
        .map(|position| stle_to_log_entry(&write_frame(position, 1, 1)).unwrap().1)
        .collect();

    for sources in [&fixture.sources()[..], planned.sources()] {
        for position in [40, 41] {
            let log = MemoryLogDevice::default();
            log.append(None, &fixture.entries[..2]).await.unwrap();
            log.append(None, &stale_tail).await.unwrap();
            let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
            replica.advance_commit_index(anchor.position).await;
            let mut durable_conflict = stle_to_log_entry(&write_frame(position, 2, 2)).unwrap().1;
            durable_conflict.payload = different_write();
            log.append(Some(LogPosition(position - 1)), &[durable_conflict])
                .await
                .unwrap();
            let entire_journal = log.read(LogPosition(1), 42).await.unwrap();

            let result =
                restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
            assert!(
                matches!(
                    result,
                    Err(FencedRestoreError::Replica(ReplError::ReplayEntryMismatch(found)))
                        if found == LogPosition(position)
                ),
                "restore returned {result:?}"
            );
            assert_eq!(log.read(LogPosition(1), 42).await.unwrap(), entire_journal);
            assert_eq!(replica.commit_index().await, anchor.position);
        }
    }
}

async fn assert_restore_rejects_divergent_cached_duplicates(positions: &[usize]) {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(2);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    for sources in [&fixture.sources()[..], planned.sources()] {
        for &position in positions {
            let log = MemoryLogDevice::default();
            log.append(None, &fixture.entries).await.unwrap();
            let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
            replica.advance_commit_index(LogPosition(3)).await;

            let mut divergent = fixture.entries.clone();
            divergent[position - 1].payload = different_write();
            let before = LogPosition(u64::try_from(position - 1).unwrap());
            log.append(Some(before), &divergent[position - 1..])
                .await
                .unwrap();

            let result =
                restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor).await;
            assert!(
                matches!(result, Err(FencedRestoreError::Replica(ReplError::ReplayEntryMismatch(found)))
                    if found == LogPosition(u64::try_from(position).unwrap())),
                "restore returned {result:?}"
            );
            assert_eq!(replica.commit_index().await, LogPosition(3));
            assert_eq!(log.read(LogPosition(1), 8).await.unwrap(), divergent);
        }
    }
}

#[tokio::test]
async fn sealed_restore_replaces_a_conflicting_uncommitted_predecessor_tail() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let anchor = point(2);
    let planned = plan_sealed_recovery(
        &fixture.snapshot,
        anchor,
        &[&fixture.first, &fixture.second],
    )
    .await
    .unwrap();
    let mut predecessor = fixture.entries[..2].to_vec();
    predecessor
        .extend([3, 4].map(|position| stle_to_log_entry(&write_frame(position, 1, 1)).unwrap().1));

    for sources in [&fixture.sources()[..], planned.sources()] {
        let log = MemoryLogDevice::default();
        log.append(None, &predecessor).await.unwrap();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        replica.advance_commit_index(anchor.position).await;
        let restored = restore_fenced_journal(&fixture.snapshot, sources, &replica, &log, anchor)
            .await
            .unwrap();

        assert_eq!(restored.barrier, LogPosition(5));
        assert_eq!(replica.commit_index().await, anchor.position);
        assert_eq!(log.read(LogPosition(1), 4).await.unwrap(), fixture.entries);
    }
}

#[tokio::test]
async fn sealed_replay_must_extend_through_the_local_commit() {
    let store = MemoryObjectStore::default();
    let fixture = fixture(&store).await;
    let mut local = fixture.entries.clone();
    local.push(stle_to_log_entry(&write_frame(5, 2, 2)).unwrap().1);
    let log = MemoryLogDevice::default();
    log.append(None, &local).await.unwrap();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    replica.advance_commit_index(LogPosition(5)).await;

    let result = restore_fenced_journal(
        &fixture.snapshot,
        &fixture.sources(),
        &replica,
        &log,
        point(1),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::IncompleteRange {
            required: LogPosition(5),
            actual: LogPosition(4)
        })
    ));
    assert_eq!(replica.commit_index().await, LogPosition(5));
    assert_eq!(log.read(LogPosition(1), 8).await.unwrap(), local);
}

fn different_write() -> Bytes {
    let payload = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(b"different-key"),
        }],
    }
    .encode()
    .unwrap();
    LogRecord::Data { payload }.encode().unwrap()
}
