use crate::journal::segment_names::BASES_FILE;

use super::*;
use strata_substrate::LogReplayAnchor;

const SLOT: u64 = 7;
const CARRIED_SLOT: u64 = 9;

async fn open_partition(dir: &TempDir) -> (PartitionJournals, PartitionJournal) {
    write_sealed_segment(dir.path(), FIRST, [record(SLOT, 1)], LIMIT).unwrap();
    let mut journal = NodeJournal::open(dir.path(), LIMIT).unwrap();
    journal.save_replica_meta(SLOT, &promise(1)).unwrap();
    drop(journal);
    let config = JournalConfig {
        max_segment_bytes: LIMIT,
        ..JournalConfig::default()
    };
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(SLOT).await.unwrap();
    log.append(None, &[entry(2, b"retained")]).await.unwrap();
    (pool, log)
}

fn promise(epoch: u64) -> ReplicaMeta {
    ReplicaMeta {
        promised_epoch: Epoch(epoch),
        ..ReplicaMeta::default()
    }
}

fn anchor(log: &PartitionJournal) -> LogReplayAnchor {
    log.with_replay_anchor(|anchor| anchor.unwrap())
        .unwrap()
        .unwrap()
}

fn guard(log: &PartitionJournal) -> JournalTrimGuard {
    log.capture_trim_guard(Epoch(1)).unwrap().unwrap()
}

async fn plan(log: &PartitionJournal) -> JournalTrimPlan {
    let mut plan = log
        .trimmer()
        .plan_oldest_trim(BTreeMap::from([(SLOT, point(2))]))
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(SLOT, point(1), b"verified")
        .unwrap();
    plan
}

fn assert_unpublished(dir: &TempDir) {
    assert!(segment_path(dir.path(), FIRST).is_file());
    assert!(!dir.path().join(BASES_FILE).exists());
}

#[tokio::test]
async fn guarded_cut_accepts_the_same_authority_after_a_suffix_append() {
    let dir = TempDir::new().unwrap();
    let (_, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    log.append(Some(point(2).position), &[entry(3, b"later")])
        .await
        .unwrap();

    assert_eq!(
        log.reclaim_oldest_guarded(point(2), plan, &guard)
            .await
            .unwrap(),
        Some(FIRST)
    );
    assert!(!segment_path(dir.path(), FIRST).exists());
    assert_view(
        &log,
        point(1),
        Some(b"verified"),
        &[entry(2, b"retained"), entry(3, b"later")],
    )
    .await;
}

#[tokio::test]
async fn guarded_cut_rejects_a_rewritten_expiration_record() {
    let dir = TempDir::new().unwrap();
    let (pool, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    let other = pool.partition(SLOT).await.unwrap();
    let replacement = entry(2, b"substituted expiration");
    other
        .append(Some(point(1).position), std::slice::from_ref(&replacement))
        .await
        .unwrap();
    assert_eq!(&anchor(&log), guard.replay_anchor());

    assert_eq!(
        log.reclaim_oldest_guarded(point(2), plan, &guard)
            .await
            .unwrap(),
        None
    );
    assert_unpublished(&dir);
    assert_view(
        &log,
        LogPoint::default(),
        None,
        &[entry(1, b"sealed"), replacement],
    )
    .await;
}

#[tokio::test]
async fn guarded_cut_rejects_a_newer_durable_promise() {
    let dir = TempDir::new().unwrap();
    let (_, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let plan = plan(&log).await;
    log.save_meta(&promise(2)).await.unwrap();
    assert_eq!(&anchor(&log), guard.replay_anchor());

    assert_eq!(
        log.reclaim_oldest_guarded(point(2), plan, &guard)
            .await
            .unwrap(),
        None
    );
    assert_unpublished(&dir);
    assert_eq!(log.load_meta().await.unwrap(), Some(promise(2)));
    assert_view(
        &log,
        LogPoint::default(),
        None,
        &[entry(1, b"sealed"), entry(2, b"retained")],
    )
    .await;
}

#[tokio::test]
async fn guarded_cut_rejects_replacement_attachment_with_the_same_base_and_promise() {
    let dir = TempDir::new().unwrap();
    let (pool, log) = open_partition(&dir).await;
    let guard = guard(&log);
    let expected = guard.replay_anchor();
    let plan = plan(&log).await;
    drop(log);

    let log = pool.partition(SLOT).await.unwrap();
    let replacement = anchor(&log);
    assert_eq!(replacement.base, expected.base);
    assert_eq!(replacement.reset_count, expected.reset_count);
    assert_ne!(replacement.incarnation, expected.incarnation);
    assert_eq!(
        log.reclaim_oldest_guarded(point(2), plan, &guard)
            .await
            .unwrap(),
        None
    );
    assert_unpublished(&dir);
}

#[tokio::test]
async fn guarded_cut_leaves_a_segment_that_needs_another_partition() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(SLOT).await.unwrap();
    let right = pool.partition(9).await.unwrap();
    let guard = guard(&log);
    let (_, plan) = first_cut(&pool.trimmer(), &right).await;
    assert_eq!(
        log.reclaim_oldest_guarded(point(2), plan, &guard)
            .await
            .unwrap(),
        None
    );
    assert_unpublished(&dir);
}

fn prepare_legacy_cut(dir: &TempDir) -> JournalConfig {
    let config = prepare(dir);
    let mut journal = NodeJournal::open(dir.path(), config.max_segment_bytes).unwrap();
    journal
        .append(&[record(SLOT, 3), record(CARRIED_SLOT, 2)])
        .unwrap();
    let frontiers = BTreeMap::from([(SLOT, point(2)), (CARRIED_SLOT, point(2))]);
    assert_eq!(journal.reclaim_oldest(&frontiers).unwrap(), Some(FIRST));
    config
}

async fn plan_second_cut(log: &PartitionJournal) -> JournalTrimPlan {
    let mut plan = log
        .trimmer()
        .plan_oldest_trim(BTreeMap::from([(SLOT, point(3))]))
        .await
        .unwrap()
        .unwrap();
    plan.set_replay_context(SLOT, point(2), b"verified")
        .unwrap();
    plan
}

#[tokio::test]
async fn guarded_cut_cannot_add_context_to_a_carried_legacy_base() {
    let dir = TempDir::new().unwrap();
    let config = prepare_legacy_cut(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(SLOT).await.unwrap();
    let carried = pool.partition(CARRIED_SLOT).await.unwrap();
    let guard = guard(&log);
    let mut plan = plan_second_cut(&log).await;
    plan.set_replay_context(CARRIED_SLOT, point(1), b"old observation")
        .unwrap();
    carried.save_meta(&promise(2)).await.unwrap();
    let base_path = dir.path().join(BASES_FILE);
    let before = std::fs::read(&base_path).unwrap();

    assert_eq!(
        log.reclaim_oldest_guarded(point(3), plan, &guard)
            .await
            .unwrap(),
        None
    );
    assert!(segment_path(dir.path(), SECOND).is_file());
    assert_eq!(std::fs::read(base_path).unwrap(), before);
    assert_view(&carried, point(1), None, &[entry(2, b"sealed")]).await;
    drop((carried, log, pool));

    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(SLOT).await.unwrap();
    let carried = pool.partition(CARRIED_SLOT).await.unwrap();
    assert_view(&carried, point(1), None, &[entry(2, b"sealed")]).await;
    assert_eq!(carried.load_meta().await.unwrap(), Some(promise(2)));

    let mut plan = plan_second_cut(&log).await;
    plan.set_replay_context(CARRIED_SLOT, point(1), b"maintenance evidence")
        .unwrap();
    assert_eq!(
        pool.trimmer()
            .reclaim_oldest(BTreeMap::from([(SLOT, point(3))]), plan)
            .await
            .unwrap(),
        Some(SECOND)
    );
    assert_view(
        &carried,
        point(1),
        Some(b"maintenance evidence"),
        &[entry(2, b"sealed")],
    )
    .await;
}

#[tokio::test]
async fn guarded_cut_preserves_committed_context_for_a_carried_partition() {
    let dir = TempDir::new().unwrap();
    let config = prepare(&dir);
    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let log = pool.partition(SLOT).await.unwrap();
    let carried = pool.partition(CARRIED_SLOT).await.unwrap();
    let trimmer = pool.trimmer();
    let (frontiers, first) = first_cut(&trimmer, &carried).await;
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, first).await.unwrap(),
        Some(FIRST)
    );
    log.append(None, &[entry(3, b"retained")]).await.unwrap();
    let guard = guard(&log);
    let plan = plan_second_cut(&log).await;
    carried.save_meta(&promise(2)).await.unwrap();
    let carried_anchor = anchor(&carried);

    assert_eq!(
        log.reclaim_oldest_guarded(point(3), plan, &guard)
            .await
            .unwrap(),
        Some(SECOND)
    );
    assert_eq!(anchor(&carried), carried_anchor);
    assert_view(&log, point(2), Some(b"verified"), &[entry(3, b"retained")]).await;
    drop((log, carried, trimmer, pool));

    let pool = PartitionJournals::open(dir.path(), config).unwrap();
    let carried = pool.partition(CARRIED_SLOT).await.unwrap();
    assert_view(&carried, point(1), Some(b"right"), &[entry(2, b"active")]).await;
}
