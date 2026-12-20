mod faults;
mod fold_targets;
mod guarded;

use bytes::Bytes;
use strata_node::doc::{CommittedMutation, DocLogRecord, DocRecordKind};
use strata_node::repl::LogRecord;
use strata_substrate::{
    Epoch, LogDevice, LogEntry, LogRecoveryCheckpoint, LogReplayBase, ReplicaMeta,
};
use tempfile::TempDir;

use crate::journal::JournalConfig;
use crate::journal::shared_format::CheckpointRecord;
use crate::journal::shared_segment::{
    JournalEntry, NodeJournal, PartitionJournal, PartitionJournals, SegmentRecord, segment_path,
    write_sealed_segment,
};

use super::*;

const FIRST: NonZeroU64 = NonZeroU64::MIN;
const SECOND: NonZeroU64 = FIRST.saturating_add(1);
const LIMIT: u64 = 1024;

fn point(position: u64) -> LogPoint {
    LogPoint {
        position: LogPosition(position),
        epoch: Epoch(1),
    }
}

fn entry(position: u64, payload: &'static [u8]) -> LogEntry {
    let record = DocLogRecord {
        kind: DocRecordKind::Delete,
        updated_at_micros: 1,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::NoopDelete {
            key: Bytes::from_static(payload),
        }],
    };
    LogEntry {
        position: LogPosition(position),
        epoch: Epoch(1),
        payload: LogRecord::Data {
            payload: record.encode().unwrap(),
        }
        .encode()
        .unwrap(),
    }
}

fn record(partition_id: u64, position: u64) -> SegmentRecord {
    SegmentRecord::Entry(JournalEntry {
        partition_id,
        prev_epoch: Epoch(u64::from(position > 1)),
        entry: entry(position, b"sealed"),
    })
}

const CHECKPOINT: LogRecoveryCheckpoint = LogRecoveryCheckpoint {
    point: LogPoint {
        position: LogPosition(1),
        epoch: Epoch(1),
    },
    digest: [7; 32],
};

fn prepare(dir: &TempDir) -> JournalConfig {
    prepare_with_second(dir, [record(7, 2)])
}

fn prepare_with_second(
    dir: &TempDir,
    second: impl IntoIterator<Item = SegmentRecord>,
) -> JournalConfig {
    let checkpoint = SegmentRecord::Checkpoint(CheckpointRecord {
        partition_id: 7,
        checkpoint: CHECKPOINT,
    });
    write_sealed_segment(
        dir.path(),
        FIRST,
        [record(7, 1), record(9, 1), checkpoint],
        LIMIT,
    )
    .unwrap();
    write_sealed_segment(dir.path(), SECOND, second, LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    for id in [7, 9] {
        journal
            .save_replica_meta(
                id,
                &ReplicaMeta {
                    promised_epoch: Epoch(1),
                    ..ReplicaMeta::default()
                },
            )
            .unwrap();
    }
    JournalConfig {
        max_segment_bytes: LIMIT,
        ..JournalConfig::default()
    }
}

async fn assert_view(
    log: &PartitionJournal,
    base: LogPoint,
    context: Option<&'static [u8]>,
    suffix: &[LogEntry],
) {
    let page = log.read_replay_view(LogPosition(0), 10).await.unwrap();
    assert_eq!(
        page.base,
        Some(LogReplayBase {
            point: base,
            context: context.map(Bytes::from_static),
        })
    );
    assert_eq!(page.entries, suffix);
}

#[tokio::test]
async fn cut_updates_attached_views_and_orders_later_appends() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = right.trimmer();
    let frontiers = BTreeMap::from([(7, point(2)), (9, point(2))]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(1), b"left").unwrap();
    plan.set_replay_context(9, point(1), b"right").unwrap();
    // The verified frontier needs the right partition's subsequent append.
    right.append(None, &[entry(2, b"active")]).await.unwrap();
    let retired = trimmer.reclaim_oldest(frontiers, plan).await.unwrap();
    assert_eq!(retired, Some(FIRST));
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert_eq!(
        left.load_recovery_checkpoint().await.unwrap(),
        Some(CHECKPOINT)
    );
    assert_view(&left, point(1), Some(b"left"), &[entry(2, b"sealed")]).await;
    assert_view(&right, point(1), Some(b"right"), &[entry(2, b"active")]).await;
    assert!(matches!(
        left.append(Some(LogPosition(0)), &[entry(1, b"reclaimed")])
            .await,
        Err(LogError::OutOfOrder {
            expected: 2,
            actual: 1
        })
    ));
    left.append(None, &[entry(3, b"after cut")]).await.unwrap();
    drop((trimmer, left, right, pool));

    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    assert_eq!(
        left.load_recovery_checkpoint().await.unwrap(),
        Some(CHECKPOINT)
    );
    assert_view(
        &left,
        point(1),
        Some(b"left"),
        &[entry(2, b"sealed"), entry(3, b"after cut")],
    )
    .await;
    assert_view(
        &pool.partition(9).await.unwrap(),
        point(1),
        Some(b"right"),
        &[entry(2, b"active")],
    )
    .await;
}

#[tokio::test]
async fn attach_faults_existing_handles_when_the_committed_base_file_is_lost() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(FIRST)
    );
    std::fs::remove_file(dir.path().join(crate::journal::segment_names::BASES_FILE)).unwrap();

    assert!(matches!(
        pool.partition(7).await,
        Err(LogError::Corrupt(reason)) if reason.contains("bases: file changed")
    ));
    faults::assert_faulted(&right, 3).await;
}

#[tokio::test]
async fn retained_resets_win_over_touched_and_carried_cut_contexts() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let left = pool.partition(7).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let frontiers = BTreeMap::from([(7, point(3)), (9, point(2))]);
    left.append(None, &[entry(3, b"left before reset")])
        .await
        .unwrap();
    right
        .append(None, &[entry(2, b"right before reset")])
        .await
        .unwrap();
    let mut first = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    first
        .set_replay_context(7, point(1), b"first left")
        .unwrap();
    first
        .set_replay_context(9, point(1), b"first right")
        .unwrap();
    assert_eq!(
        trimmer
            .reclaim_oldest(frontiers.clone(), first)
            .await
            .unwrap(),
        Some(FIRST)
    );

    let mut second = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    second
        .set_replay_context(7, point(2), b"second left")
        .unwrap();
    let mut replaced = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    replaced
        .set_replay_context(7, point(2), b"second left")
        .unwrap();
    replaced
        .set_replay_context(9, point(1), b"replaced right")
        .unwrap();
    assert_eq!(
        trimmer
            .reclaim_oldest(frontiers.clone(), replaced)
            .await
            .unwrap(),
        None
    );
    assert!(segment_path(dir.path(), SECOND).exists());
    left.reset(point(2)).await.unwrap();
    left.append(None, &[entry(3, b"new left")]).await.unwrap();
    right.reset(point(1)).await.unwrap();
    right.append(None, &[entry(2, b"new right")]).await.unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, second).await.unwrap(),
        Some(SECOND)
    );

    assert_view(&left, point(2), None, &[entry(3, b"new left")]).await;
    assert_view(&right, point(1), None, &[entry(2, b"new right")]).await;
    drop((trimmer, left, right, pool));
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    assert_view(
        &pool.partition(7).await.unwrap(),
        point(2),
        None,
        &[entry(3, b"new left")],
    )
    .await;
    assert_view(
        &pool.partition(9).await.unwrap(),
        point(1),
        None,
        &[entry(2, b"new right")],
    )
    .await;
}

async fn first_cut(
    trimmer: &JournalTrimmer,
    right: &PartitionJournal,
) -> (Frontiers, JournalTrimPlan) {
    right.append(None, &[entry(2, b"active")]).await.unwrap();
    plan_first_cut(trimmer).await
}

async fn plan_first_cut(trimmer: &JournalTrimmer) -> (Frontiers, JournalTrimPlan) {
    let frontiers = BTreeMap::from([(7, point(2)), (9, point(2))]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(1), b"left").unwrap();
    plan.set_replay_context(9, point(1), b"right").unwrap();
    (frontiers, plan)
}

#[tokio::test]
async fn trim_budget_rejects_a_backlog_that_grows_after_planning() {
    let dir = TempDir::new().unwrap();
    let first = record(7, 1);
    let limit = first.encode().unwrap().len() as u64;
    write_sealed_segment(dir.path(), FIRST, [first], limit).unwrap();
    let mut journal = NodeJournal::open(dir.path(), limit).unwrap();
    journal
        .save_replica_meta(
            7,
            &ReplicaMeta {
                promised_epoch: Epoch(1),
                ..ReplicaMeta::default()
            },
        )
        .unwrap();
    drop(journal);

    let config = JournalConfig {
        max_segment_bytes: limit,
        ..JournalConfig::default()
    };
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(7).await.unwrap();
    let trimmer = pool.trimmer().with_max_retained_segments(0);
    let frontiers = BTreeMap::from([(7, point(2))]);
    log.append(None, &[entry(2, b"active")]).await.unwrap();
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(1), b"first").unwrap();

    log.append(None, &[entry(3, b"active")]).await.unwrap();
    assert!(segment_path(dir.path(), SECOND).is_file());
    assert!(matches!(
        trimmer.reclaim_oldest(frontiers.clone(), plan).await,
        Err(LogError::Io(reason)) if reason.contains("retained-segment budget exceeded")
    ));
    assert!(matches!(
        trimmer.plan_oldest_trim(frontiers.clone()).await,
        Err(LogError::Io(reason)) if reason.contains("retained-segment budget exceeded")
    ));
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert!(
        !dir.path()
            .join(crate::journal::segment_names::BASES_FILE)
            .exists()
    );

    let trimmer = trimmer.with_max_retained_segments(1);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(1), b"first").unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(FIRST)
    );
    log.append(None, &[entry(4, b"active")]).await.unwrap();
    assert_view(
        &log,
        point(1),
        Some(b"first"),
        &[
            entry(2, b"active"),
            entry(3, b"active"),
            entry(4, b"active"),
        ],
    )
    .await;
}

#[tokio::test]
async fn cut_checks_the_durable_promise_of_an_idle_carried_slot() {
    use std::fs;

    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let left = pool.partition(7).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, first) = first_cut(&trimmer, &right).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, first).await.unwrap(),
        Some(FIRST)
    );
    drop(right);
    left.append(None, &[entry(3, b"left only")]).await.unwrap();

    let frontiers = BTreeMap::from([(7, point(3))]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(2), b"second left")
        .unwrap();
    let idle_promise = dir.path().join("promises").join(format!("{:020}.bin", 9));
    let saved = fs::read(&idle_promise).unwrap();
    fs::remove_file(&idle_promise).unwrap();
    assert!(matches!(
        trimmer.reclaim_oldest(frontiers.clone(), plan).await,
        Err(LogError::Corrupt(reason)) if reason.contains("trimmed partition 9")
    ));
    assert!(segment_path(dir.path(), SECOND).exists());
    faults::assert_faulted(&left, 4).await;
    drop((trimmer, left, pool));

    fs::write(idle_promise, saved).unwrap();
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let trimmer = pool.trimmer();
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(7, point(2), b"second left")
        .unwrap();
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(SECOND)
    );
    drop((trimmer, pool));

    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    assert_view(
        &pool.partition(9).await.unwrap(),
        point(1),
        Some(b"right"),
        &[entry(2, b"active")],
    )
    .await;
}

#[tokio::test]
async fn writer_advances_during_verification_and_rejects_the_stale_cut() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let right = pool.partition(9).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, plan) = first_cut(&trimmer, &right).await;
    let (scanned, ready) = oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let worker = trimmer.clone();
    let trim = tokio::spawn(async move {
        worker
            .verify(
                frontiers,
                move |snapshot, frontiers, check| {
                    let cut = snapshot.prepare_cut(frontiers, Some(&plan), check)?;
                    assert!(cut.is_some());
                    scanned.send(()).unwrap();
                    paused.recv().unwrap();
                    Ok(cut)
                },
                |writer, prepared, check| writer.reclaim_trim(prepared, None, check),
            )
            .await
    });
    ready.await.unwrap();
    assert!(matches!(
        trimmer.plan_oldest_trim(BTreeMap::new()).await,
        Err(LogError::Io(reason)) if reason.contains("already running")
    ));
    right.reset(point(1)).await.unwrap();
    right
        .append(None, &[entry(2, b"after reset")])
        .await
        .unwrap();
    resume.send(()).unwrap();
    assert!(matches!(trim.await.unwrap().unwrap(), ScanOutcome::Changed));
    assert!(segment_path(dir.path(), FIRST).exists());
    assert_view(&right, point(1), None, &[entry(2, b"after reset")]).await;
}
