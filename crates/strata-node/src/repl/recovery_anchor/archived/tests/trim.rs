use std::collections::BTreeMap;

use bytes::Bytes;
use strata_substrate::{Epoch, LogReplayBase, PutMode};

use crate::archive::CheckpointRetentionPolicy;
use crate::coord::A5ArchiveMode;
use crate::doc::{
    ArchiveJournal, CommittedMutation, DocLogRecord, DocRecordKind, MAX_DOCUMENT_BYTES,
};
use crate::repl::recovery_anchor::{prepare_checkpoint, verify_archived_trim_prefix};
use crate::repl::{
    AppendRequest, ArchiveTrimRange, DegradedSegment, LogRecord, MAX_ENTRIES_PER_RPC,
    MAX_FENCED_RESTORE_ENTRIES, VerifiedLiveCut, degraded_segment_path, encode_rpc,
};

use super::*;

mod quorum;

#[tokio::test]
async fn trim_requires_catalog_coverage_even_when_the_protected_slot_is_present() {
    let fixture = Fixture::new().await;
    let (log, local) = open_committed(&fixture.head, &fixture.entries).await;
    fixture.publish(&fixture.entries[..1]).await;
    fixture
        .persist_slot(
            &fixture.head,
            RetentionClass::Standard,
            2,
            &fixture.entries[1..],
        )
        .await;
    let retention =
        CheckpointRetentionPolicy::new([RetentionClass::Standard].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    assert!(matches!(
        verify_archived_trim_prefix(
            &log,
            &local,
            &snapshot,
            None,
            crate::repl::ArchiveTrimRange {
                cut: fixture.cut.point,
                restart_floor: point(fixture.entries.last().unwrap()),
                staged_barrier: None,
            },
            BTreeMap::new(),
        )
        .await,
        Err(FencedRestoreError::Anchor(point)) if point == fixture.cut.point
    ));
    assert_eq!(log.live_anchor().base.point, LogPoint::default());
}

#[tokio::test]
async fn trim_enforces_the_protected_suffix_byte_budget_after_the_restart_floor() {
    let mut head = initial_head();
    head.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(11));
    let payload = large_batch_payload();
    let entries = [barrier(1, 1), write(2, b"witness")]
        .into_iter()
        .chain((3..=11).map(|position| LogEntry {
            position: LogPosition(position),
            epoch: Epoch(1),
            payload: payload.clone(),
        }))
        .collect();
    let fixture = Fixture::with_history(head, entries).await;
    let (log, local) = open_committed(&fixture.head, &fixture.entries).await;
    let windows: Vec<_> = fixture
        .entries
        .iter()
        .enumerate()
        .map(|(index, entry)| {
            (
                fixture.head.retention_class,
                index as u64 + 1,
                std::slice::from_ref(entry),
            )
        })
        .collect();
    fixture
        .publish_windows(&fixture.head, 60_000, &windows)
        .await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let verify = async |witness| {
        verify_archived_trim_prefix(
            &log,
            &local,
            &snapshot,
            None,
            crate::repl::ArchiveTrimRange {
                cut: fixture.older.point,
                restart_floor: witness,
                staged_barrier: None,
            },
            BTreeMap::new(),
        )
        .await
    };
    assert!(matches!(
        verify(point(&fixture.entries[1])).await,
        Err(FencedRestoreError::ReplayBudgetExceeded { .. })
    ));
    assert_eq!(
        verify(point(&fixture.entries[2])).await.unwrap().digest,
        fixture.older.digest
    );
}

pub(super) fn large_batch_payload() -> Bytes {
    // Three documents make each record about 7.5 MiB on the replay wire.
    let json = Bytes::from(format!(
        "\"{}\"",
        "x".repeat(MAX_DOCUMENT_BYTES - 128 * 1024 - 2)
    ));
    let record = DocLogRecord {
        kind: DocRecordKind::Batch,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: [b"a", b"b", b"c"]
            .into_iter()
            .map(|key| CommittedMutation::Put {
                key: Bytes::from_static(key),
                new_json: json.clone(),
                previous: None,
                expiry: crate::doc::DocumentExpiry::default(),
            })
            .collect(),
    };
    LogRecord::Data {
        payload: record.encode().unwrap(),
    }
    .encode()
    .unwrap()
}

#[tokio::test]
async fn protected_preparation_accepts_two_consecutive_live_trims() {
    let (fixture, log, local) = published_history(3).await;
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let witness = point(fixture.entries.last().unwrap());
    verify_successive_trims(
        &log,
        &local,
        &snapshot,
        witness,
        &fixture.entries[..2],
        None,
    )
    .await;
}

#[tokio::test]
async fn staged_reads_adopt_successive_protected_cuts_in_one_epoch() {
    let entries = vec![
        barrier(1, 1),
        write(2, b"a"),
        write(3, b"b"),
        write(4, b"c"),
    ];
    let position = point(&entries[0]);
    let witness = point(entries.last().unwrap());
    let mut head = initial_head();
    let history = head.owner_history.get_mut(&head.epoch.0).unwrap();
    history.a5_archive_mode = A5ArchiveMode::Staged;
    history.last_position = Some(witness.position);
    let fixture = Fixture::with_history(head.clone(), entries)
        .await
        .with_staged_frames();
    fixture.publish(&fixture.entries).await;
    let (log, local) = open_committed(&head, &fixture.entries).await;
    local
        .protect_staged_archive_barrier(&head, head.epoch)
        .await
        .unwrap();
    let retention = CheckpointRetentionPolicy::new([head.retention_class].into(), BTreeMap::new());
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap()
        .with_checkpoint_retention(Some(&retention));

    let data = point(&fixture.entries[1]);
    assert!(matches!(
        verify_archived_trim_prefix(
            &log,
            &local,
            &snapshot,
            None,
            crate::repl::ArchiveTrimRange {
                cut: data,
                restart_floor: witness,
                staged_barrier: Some(data),
            },
            BTreeMap::new(),
        )
        .await,
        Err(FencedRestoreError::Anchor(point)) if point == data
    ));
    verify_successive_trims(
        &log,
        &local,
        &snapshot,
        witness,
        &fixture.entries[1..3],
        Some(position),
    )
    .await;
}

async fn verify_successive_trims(
    log: &CutLog,
    local: &ReplicaState,
    snapshot: &TakeoverSnapshot<'_, MemoryObjectStore>,
    witness: LogPoint,
    cuts: &[LogEntry],
    staged_barrier: Option<LogPoint>,
) {
    let mut previous = None;
    for entry in cuts {
        let point = point(entry);
        let context = Bytes::copy_from_slice(&point.position.0.to_le_bytes());
        let verified = verify_archived_trim_prefix(
            log,
            local,
            snapshot,
            previous.as_ref(),
            crate::repl::ArchiveTrimRange {
                cut: point,
                restart_floor: witness,
                staged_barrier,
            },
            BTreeMap::new(),
        )
        .await
        .unwrap();
        let cut = SealedRecoveryAnchor {
            point,
            digest: verified.digest,
        };
        local
            .stage_verified_live_cut(
                log,
                snapshot.head(),
                &log.live_anchor(),
                VerifiedLiveCut {
                    cut: cut.clone(),
                    context: context.clone(),
                    witness,
                    staged_barrier,
                    attempt: None,
                },
                staged_barrier.is_some(),
            )
            .await
            .unwrap();
        log.trim(LogReplayBase {
            point,
            context: Some(context),
        })
        .await;

        assert_eq!(log.live_anchor().base.point, point);
        if let Some(barrier) = staged_barrier {
            let journal =
                ArchiveJournal::staged(snapshot.head(), barrier.position, witness).unwrap();
            let frames = journal.read(log, local, point).await.unwrap();
            assert_eq!(frames.first().unwrap().after, point);
            assert_eq!(frames.last().unwrap().point, witness);
        } else {
            let epoch = local.sync_promised_epoch(log).await.unwrap();
            let prepared = prepare_checkpoint(log, local, snapshot, epoch)
                .await
                .unwrap();
            assert_eq!(prepared.anchor.unwrap().point, witness);
        }
        previous = Some(cut);
    }
}

#[tokio::test]
async fn successive_archived_trims_cross_the_retained_replay_entry_limit() {
    let limit = u64::try_from(MAX_FENCED_RESTORE_ENTRIES).unwrap();
    let (fixture, log, local) = published_history(limit + 1).await;
    for entries in fixture.entries[..=MAX_FENCED_RESTORE_ENTRIES].chunks(MAX_ENTRIES_PER_RPC) {
        let epoch = Epoch(1);
        let path = degraded_segment_path(
            PARTITION,
            epoch,
            entries[0].position,
            entries.last().unwrap().position,
        )
        .unwrap();
        let upload = DegradedSegment {
            partition_id: PARTITION.to_owned(),
            epoch,
            entries: entries.to_vec(),
        };
        fixture
            .store
            .put(&path, encode_rpc(&upload).unwrap(), PutMode::Create)
            .await
            .unwrap();
    }
    let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
        .await
        .unwrap();
    let witness = point(fixture.entries.last().unwrap());
    verify_successive_trims(
        &log,
        &local,
        &snapshot,
        witness,
        &fixture.entries[MAX_FENCED_RESTORE_ENTRIES - 1..=MAX_FENCED_RESTORE_ENTRIES],
        None,
    )
    .await;
}

#[tokio::test]
async fn live_trim_evidence_cannot_verify_altered_context_or_a_reset_history() {
    let (fixture, _, _) = published_history(3).await;
    let witness = point(fixture.entries.last().unwrap());
    for reset in [false, true] {
        let (log, local) = open_committed(&fixture.head, &fixture.entries).await;
        let cut = checkpoint(&log, &fixture.head, point(&fixture.entries[0])).await;
        let context = Bytes::from_static(b"verified cut context");
        local
            .stage_verified_live_cut(
                &log,
                &fixture.head,
                &log.live_anchor(),
                VerifiedLiveCut {
                    cut: cut.clone(),
                    context: context.clone(),
                    witness,
                    staged_barrier: None,
                    attempt: None,
                },
                false,
            )
            .await
            .unwrap();
        let context = if reset {
            context
        } else {
            Bytes::from_static(b"different cut context")
        };
        log.trim(LogReplayBase {
            point: cut.point,
            context: Some(context),
        })
        .await;
        if reset {
            log.reset(cut.point).await.unwrap();
        }
        let epoch = local.sync_promised_epoch(&log).await.unwrap();
        let snapshot = TakeoverSnapshot::load(&fixture.store, PARTITION)
            .await
            .unwrap();
        assert!(matches!(
            prepare_checkpoint(&log, &local, &snapshot, epoch).await,
            Err(FencedRestoreError::Anchor(point)) if point == cut.point
        ));
    }
}

async fn published_history(through: u64) -> (Fixture, CutLog, ReplicaState) {
    let mut first = initial_head();
    first.owner_history.get_mut(&1).unwrap().last_position = Some(LogPosition(through));
    let mut head = super::next_owner(&first, "node-b", through + 1);
    head.owner_history.get_mut(&2).unwrap().last_position = Some(LogPosition(through + 1));
    let mut entries = vec![barrier(1, 1)];
    entries.extend((2..=through).map(|position| write(position, b"small")));
    entries.push(barrier(through + 1, 2));
    let (log, local) = open_committed(&head, &entries).await;
    let fixture = Fixture::with_history(head, entries).await;
    let (last, prefix) = fixture.entries.split_last().unwrap();
    fixture.publish_for(&first, prefix).await;
    fixture.publish(std::slice::from_ref(last)).await;
    (fixture, log, local)
}

async fn open_committed(head: &PartitionHead, entries: &[LogEntry]) -> (CutLog, ReplicaState) {
    let log = CutLog::new(LogPoint::default(), head.epoch, entries).await;
    let local = ReplicaState::open(PARTITION, &log).await.unwrap();
    let tip = point(entries.last().unwrap());
    local
        .handle_append(
            &log,
            &AppendRequest {
                partition_id: PARTITION.to_owned(),
                epoch: head.epoch,
                prev: tip,
                entries: Vec::new(),
                leader_commit: tip.position,
                catchup_target: None,
            },
        )
        .await
        .unwrap();
    (log, local)
}
