use strata_node::archive::CheckpointRetentionPolicy;
use strata_node::coord::RetentionClass;
use strata_node::doc::{ArchiveJournal, ArchiveJournalFrame};
use strata_node::repl::{STLE_FLAG_STAGED_A5, decode_stle};

use super::*;

#[path = "archive_read/racing_log.rs"]
mod racing_log;

use racing_log::{BusyGuard, JournalChange, ReadRaceJournal};

struct ReadFixture {
    env: ScopedJournalEnv,
    head: PartitionHead,
    cut: LogPoint,
    replica: ReplicaState,
}

impl ReadFixture {
    async fn open(dir: &Path) -> Self {
        let (env, head, cut) = build_covered_staged_barrier(dir, false).await;
        let replica = ReplicaState::open(PARTITION, &env.env.log).await.unwrap();
        Self {
            env,
            head,
            cut,
            replica,
        }
    }

    async fn install_archived_barrier(&self) {
        let record = load_head(self.env.primary_store(), PARTITION)
            .await
            .unwrap();
        let policy =
            CheckpointRetentionPolicy::new([self.head.retention_class].into(), BTreeMap::new());
        ReclaimedJournalStartup::prepare_staged_owner_with_archived_barrier(
            &self.env,
            &self.replica,
            OWNER,
            record,
            &policy,
        )
        .await
        .unwrap()
        .unwrap()
        .install_for_owner(&self.env, &self.replica)
        .await
        .unwrap();
    }

    async fn read(
        &self,
        head: &PartitionHead,
        after: LogPoint,
    ) -> Result<Vec<ArchiveJournalFrame>, DocError> {
        self.read_from(&self.env.env.log, head, after).await
    }

    async fn read_from(
        &self,
        log: &impl LogDevice,
        head: &PartitionHead,
        after: LogPoint,
    ) -> Result<Vec<ArchiveJournalFrame>, DocError> {
        let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
        let target = self.replica.last_point().await;
        ArchiveJournal::staged(head, barrier, target)?
            .read(log, &self.replica, after)
            .await
    }
}

#[tokio::test]
async fn staged_archive_reads_the_reclaimed_suffix_only_after_protected_owner_admission() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    let ordinary = ReclaimedJournalStartup::prepare_for_node(&fixture.env, &fixture.replica, OWNER)
        .await
        .unwrap()
        .unwrap();
    ordinary
        .install(&fixture.env, &fixture.replica)
        .await
        .unwrap();
    assert!(fixture.replica.commit_index().await > fixture.cut.position);
    assert!(matches!(
        fixture.read(&fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::InvalidRequest(message)))
            if message.contains("missing its barrier")
    ));

    fixture.install_archived_barrier().await;
    let frames = fixture.read(&fixture.head, fixture.cut).await.unwrap();
    let [frame] = frames.as_slice() else {
        panic!("expected the retained expiration entry");
    };
    assert_eq!(frame.after, fixture.cut);
    assert_eq!(frame.point, fixture.replica.last_point().await);
    let decoded = decode_stle(&frame.bytes).unwrap();
    assert_eq!(decoded.header.flags, STLE_FLAG_STAGED_A5);
    assert_eq!(decoded.header.position, frame.point.position);
    let retained = fixture
        .env
        .env
        .log
        .read(frame.point.position, 1)
        .await
        .unwrap();
    assert_eq!(decoded.payload, retained[0].payload);
}

#[tokio::test]
async fn staged_archive_checks_the_stream_watermark_and_exact_range() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let mut wrong_generation = fixture.head.clone();
    wrong_generation.generation += 1;
    let mut wrong_class = fixture.head.clone();
    wrong_class.retention_class = RetentionClass::Archive;
    let mut wrong_boot = fixture.head.clone();
    wrong_boot.owner_node_epoch += 1;
    wrong_boot
        .owner_history
        .get_mut(&wrong_boot.epoch.0)
        .unwrap()
        .node_epoch = wrong_boot.owner_node_epoch;
    let mut short_watermark = fixture.head.clone();
    let history = short_watermark
        .owner_history
        .get_mut(&short_watermark.epoch.0)
        .unwrap();
    history.last_position = history.first_position;
    for head in [wrong_generation, wrong_class, wrong_boot, short_watermark] {
        assert!(matches!(
            fixture.read(&head, fixture.cut).await,
            Err(DocError::Repl(ReplError::InvalidRequest(message)))
                if message.contains("missing its barrier")
        ));
    }
    let wrong_predecessor = LogPoint {
        epoch: Epoch(fixture.cut.epoch.0 - 1),
        ..fixture.cut
    };
    assert!(matches!(
        fixture.read(&fixture.head, wrong_predecessor).await,
        Err(DocError::Repl(ReplError::InvalidRequest(message)))
            if message.contains("archive predecessor")
    ));
    let barrier = fixture.head.owner_history[&fixture.head.epoch.0]
        .first_position
        .unwrap();
    let tip = fixture.replica.last_point().await;
    let missing_target = LogPoint {
        position: LogPosition(tip.position.0 + 1),
        ..tip
    };
    assert!(matches!(
        ArchiveJournal::staged(&fixture.head, barrier, missing_target)
            .unwrap()
            .read(&fixture.env.env.log, &fixture.replica, fixture.cut)
            .await,
        Err(DocError::Repl(ReplError::InvalidRequest(message)))
            if message.contains("staged archive target")
    ));
}

#[tokio::test]
async fn staged_archive_rejects_a_reset_that_reuses_the_verified_replay_point() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = &fixture.env.env.log;
    let retained = log
        .read(LogPosition(fixture.cut.position.0 + 1), 2)
        .await
        .unwrap();
    log.reset(fixture.cut).await.unwrap();
    log.append(None, &retained).await.unwrap();
    assert!(matches!(
        fixture.read(&fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(live_anchor(log).base.point, fixture.cut);
    fixture.replica.resync(log).await.unwrap();
    assert!(matches!(
        fixture.read(&fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::InvalidRequest(message)))
            if message.contains("missing its barrier")
    ));
}

#[tokio::test]
async fn staged_archive_rejects_foreign_promise_without_fencing_the_verified_journal() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let other_dir = tempfile::tempdir().unwrap();
    let other = quorum_env(&journal_path(other_dir.path(), OWNER)).await;
    let foreign = &other.env.log;
    let successor = Epoch(fixture.head.epoch.0 + 1);
    foreign
        .save_meta(&ReplicaMeta {
            promised_epoch: successor,
            min_witness_point: LogPoint {
                epoch: successor,
                position: fixture.cut.position,
            },
        })
        .await
        .unwrap();
    let promise = fixture.replica.watch_promise();
    assert!(matches!(
        fixture.read_from(foreign, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    let busy = ReadRaceJournal {
        log: foreign,
        change: Mutex::new(Some(JournalChange::Fence(Epoch(successor.0 + 1)))),
        busy: Some(BusyGuard::Initial),
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&busy, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert!(busy.change.lock().unwrap().is_none());
    assert_eq!(*promise.borrow(), fixture.head.epoch);
    assert_eq!(
        fixture
            .read(&fixture.head, fixture.cut)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn staged_archive_preserves_a_confirmed_reset_when_a_later_guard_would_be_busy() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = &fixture.env.env.log;
    log.reset(fixture.cut).await.unwrap();
    let racing = ReadRaceJournal {
        log,
        change: Mutex::new(Some(JournalChange::Reset(fixture.cut))),
        busy: Some(BusyGuard::AfterChange),
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&racing, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert!(racing.change.lock().unwrap().is_none());

    let successor = Epoch(fixture.head.epoch.0 + 1);
    let mut meta = log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = successor;
    log.save_meta(&meta).await.unwrap();
    *racing.change.lock().unwrap() = Some(JournalChange::Reset(fixture.cut));
    assert!(matches!(
        fixture.read_from(&racing, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor
    ));
    assert_eq!(*fixture.replica.watch_promise().borrow(), successor);
}

#[tokio::test]
async fn staged_archive_reports_a_fence_published_after_the_promise_read() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let successor = Epoch(fixture.head.epoch.0 + 1);
    let log = ReadRaceJournal {
        log: &fixture.env.env.log,
        change: Mutex::new(Some(JournalChange::Fence(successor))),
        busy: None,
        reset_before_replay: None,
    };
    let promise = fixture.replica.watch_promise();
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor
    ));
    assert_eq!(*promise.borrow(), successor);
}

#[tokio::test]
async fn staged_archive_refreshes_the_promise_when_the_guard_is_busy() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = ReadRaceJournal {
        log: &fixture.env.env.log,
        change: Mutex::new(None),
        busy: Some(BusyGuard::Combined),
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorUnavailable))
    ));
    assert_eq!(
        fixture
            .read(&fixture.head, fixture.cut)
            .await
            .unwrap()
            .len(),
        1
    );

    let successor = Epoch(fixture.head.epoch.0 + 1);
    *log.change.lock().unwrap() = Some(JournalChange::Fence(successor));
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor
    ));
}

#[tokio::test]
async fn staged_archive_retries_initial_replay_contention_and_refreshes_the_promise() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = ReadRaceJournal {
        log: &fixture.env.env.log,
        change: Mutex::new(None),
        busy: Some(BusyGuard::Initial),
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorUnavailable))
    ));
    assert_eq!(
        fixture
            .read(&fixture.head, fixture.cut)
            .await
            .unwrap()
            .len(),
        1
    );

    let promise = fixture.replica.watch_promise();
    let successor = Epoch(fixture.head.epoch.0 + 1);
    let mut meta = log.log.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = successor;
    log.log.save_meta(&meta).await.unwrap();
    assert_eq!(*promise.borrow(), fixture.head.epoch);
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor
    ));
    assert_eq!(*promise.borrow(), successor);
}

#[tokio::test]
async fn staged_archive_fences_at_the_latest_promise_after_initial_replay_contention() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let journal = &fixture.env.env.log;
    let mut meta = journal.load_meta().await.unwrap().unwrap();
    meta.promised_epoch = Epoch(fixture.head.epoch.0 + 1);
    journal.save_meta(&meta).await.unwrap();
    let latest = Epoch(meta.promised_epoch.0 + 1);
    let log = ReadRaceJournal {
        log: journal,
        change: Mutex::new(Some(JournalChange::Fence(latest))),
        busy: Some(BusyGuard::Initial),
        reset_before_replay: None,
    };
    let promise = fixture.replica.watch_promise();
    assert_eq!(*promise.borrow(), fixture.head.epoch);
    let Err(error) = fixture.read_from(&log, &fixture.head, fixture.cut).await else {
        panic!("staged archive read succeeded after a successor promise");
    };
    assert!(log.change.lock().unwrap().is_none());
    assert!(
        matches!(error, DocError::Repl(ReplError::Fenced { promised_epoch })
            if promised_epoch == latest),
        "{error:?}"
    );
    assert_eq!(*promise.borrow(), latest);
}

#[tokio::test]
async fn staged_archive_reports_a_reset_confirmed_after_initial_contention() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = ReadRaceJournal {
        log: &fixture.env.env.log,
        change: Mutex::new(Some(JournalChange::Reset(fixture.cut))),
        busy: Some(BusyGuard::Initial),
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
}

#[tokio::test]
async fn staged_archive_reports_a_reset_after_the_promise_read() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = ReadRaceJournal {
        log: &fixture.env.env.log,
        change: Mutex::new(Some(JournalChange::Reset(fixture.cut))),
        busy: None,
        reset_before_replay: None,
    };
    assert!(matches!(
        fixture.read_from(&log, &fixture.head, fixture.cut).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert_eq!(live_anchor(log.log).base.point, fixture.cut);
}

#[tokio::test]
async fn staged_archive_reports_a_same_point_reset_during_tail_resync() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = ReadFixture::open(dir.path()).await;
    fixture.install_archived_barrier().await;
    let log = &fixture.env.env.log;
    let epoch = fixture.head.epoch;
    with_pending_replica_append(log, &fixture.replica, epoch, std::future::ready(())).await;

    let initial = live_anchor(log);
    let racing = ReadRaceJournal {
        log,
        change: Mutex::new(None),
        busy: None,
        reset_before_replay: Some(fixture.cut),
    };
    let Err(error) = fixture.read_from(&racing, &fixture.head, fixture.cut).await else {
        panic!("staged read accepted a reset attachment");
    };
    let reset = live_anchor(log);
    assert_eq!(reset.base.point, initial.base.point);
    assert!(initial.base.context.is_some());
    assert!(reset.base.context.is_none());
    assert!(reset.reset_count > initial.reset_count);
    assert_eq!(
        log.load_meta().await.unwrap().unwrap().promised_epoch,
        epoch
    );
    assert!(
        matches!(error, DocError::Repl(ReplError::ReplayAnchorChanged)),
        "{error:?}"
    );
}
