use std::collections::BTreeMap;

use strata_node::coord::head::SealedRecoveryAnchor;
use strata_node::coord::{HeadCasOutcome, cas_update_head, load_head_for_readback};
use strata_node::doc::ReclaimedJournalStartup;

use super::*;

#[tokio::test]
async fn sealed_recovery_digest_survives_live_reclaim_and_reopen() {
    let fixture = Fixture::legacy_a5().await;
    let dir = tempfile::tempdir().unwrap();
    assert!(fixture.context.sealed_recovery_anchor().is_none());
    let (head, checkpoint) = reclaim_with_sealed_checkpoint(&fixture, dir.path()).await;

    let reopened = fixture.open_trimmed_log(dir.path()).await;
    let replica = ReplicaState::open(PARTITION, &reopened.log).await.unwrap();
    assert_eq!(replica.replay_base().await, fixture.cut);
    let proof = ReclaimedJournalStartup::prepare_for_node(&reopened, &replica, OWNER)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.sealed_recovery_anchor(), Some(checkpoint.clone()));
    assert!(
        replica
            .verified_reclaimed_checkpoint(&reopened.log, &head, fixture.cut)
            .await
            .unwrap()
            .is_none()
    );
    let (installed, _) = proof.install(&reopened, &replica).await.unwrap();
    assert_eq!(installed, head);
    assert!(replica.commit_index().await >= fixture.expiration.position);
    assert_eq!(
        replica
            .verified_reclaimed_checkpoint(&reopened.log, &head, fixture.cut)
            .await
            .unwrap(),
        Some(checkpoint)
    );
    assert!(
        replica
            .verified_reclaimed_checkpoint(&reopened.log, &head, fixture.expiration)
            .await
            .unwrap()
            .is_none()
    );
    let mut different_generation = head.clone();
    different_generation.generation += 1;
    let mut different_partition = head.clone();
    different_partition.partition_id = "another-partition".into();
    for scope in [&different_generation, &different_partition] {
        assert!(
            replica
                .verified_reclaimed_checkpoint(&reopened.log, scope, fixture.cut)
                .await
                .unwrap()
                .is_none()
        );
    }

    let original_anchor = journal_anchor(&reopened.log);
    drop(reopened);
    let new_attachment = fixture.open_trimmed_log(dir.path()).await;
    let new_anchor = journal_anchor(&new_attachment.log);
    assert_eq!(new_anchor.base, original_anchor.base);
    assert_eq!(new_anchor.reset_count, original_anchor.reset_count);
    assert!(matches!(
        replica
            .verified_reclaimed_checkpoint(&new_attachment.log, &head, fixture.cut)
            .await,
        Err(ReplError::ReplayAnchorChanged)
    ));

    let new_replica = ReplicaState::open(PARTITION, &new_attachment.log)
        .await
        .unwrap();
    let new_proof = ReclaimedJournalStartup::prepare_for_node(&new_attachment, &new_replica, OWNER)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        new_proof.install(&new_attachment, &replica).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
}

#[tokio::test]
async fn sealed_startup_rejects_a_replacement_missing_the_published_barrier() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let (head, checkpoint) = reclaim_with_sealed_checkpoint(&fixture, dir.path()).await;
    let original = fixture.open_trimmed_log(dir.path()).await;
    let replica = ReplicaState::open(PARTITION, &original.log).await.unwrap();
    let barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert!(barrier > fixture.expiration.position);
    assert_eq!(replica.last_point().await.position, barrier);
    let proof = ReclaimedJournalStartup::prepare(&original, &replica)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.sealed_recovery_anchor(), Some(checkpoint));
    let original_anchor = journal_anchor(&original.log);
    let original_meta = original.log.load_meta().await.unwrap();
    drop(original);

    let replacement = fixture.open_trimmed_log(dir.path()).await;
    replacement
        .log
        .append(Some(fixture.expiration.position), &[])
        .await
        .unwrap();
    assert_eq!(replacement.log.read(barrier, 1).await.unwrap(), []);
    let replacement_anchor = journal_anchor(&replacement.log);
    assert_eq!(replacement_anchor.base, original_anchor.base);
    assert_eq!(replacement_anchor.reset_count, original_anchor.reset_count);
    assert_ne!(replacement_anchor.incarnation, original_anchor.incarnation);
    assert_eq!(replacement.log.load_meta().await.unwrap(), original_meta);
    assert!(matches!(
        proof.install(&replacement, &replica).await,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));

    let prepared = ReclaimedJournalStartup::prepare(&replacement, &replica).await;
    assert!(matches!(
        prepared,
        Err(DocError::Repl(ReplError::ReplayAnchorChanged))
    ));
    assert!(matches!(
        replica.resync(&replacement.log).await,
        Err(ReplError::ReplayAnchorChanged)
    ));
    assert_eq!(replica.commit_index().await, LogPosition(0));
    assert!(
        replica
            .verified_reclaimed_checkpoint(&replacement.log, &head, fixture.cut)
            .await
            .unwrap()
            .is_none()
    );
}

async fn reclaim_with_sealed_checkpoint(
    fixture: &Fixture,
    path: &Path,
) -> (PartitionHead, SealedRecoveryAnchor) {
    fixture.write_journal(path).await;
    reclaim_sealed_journal(fixture, path).await
}

pub(super) async fn reclaim_sealed_journal(
    fixture: &Fixture,
    path: &Path,
) -> (PartitionHead, SealedRecoveryAnchor) {
    let (env, owner) = fixture.open_trimmed(path).await;
    let env = ScopedJournalEnv {
        env,
        partition: PARTITION,
    };
    let captured = fixture
        .context
        .clone()
        .capture_sealed_recovery_prefix(&owner, &env)
        .await
        .unwrap();

    let trimmer = env.env.log.trimmer();
    let frontiers = BTreeMap::from([(0, fixture.expiration)]);
    let mut plan = trimmer
        .plan_oldest_trim(frontiers.clone())
        .await
        .unwrap()
        .unwrap();
    // This fixture controls the sole writer and head for the entire cut.
    let (head, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert_eq!(head, *owner.head());
    let context = captured
        .into_context(&token, &journal_anchor(&env.env.log))
        .unwrap();
    let checkpoint = context.sealed_recovery_anchor().unwrap();
    assert_eq!(checkpoint.point, fixture.cut);
    plan.set_replay_context(0, fixture.cut, &context.encode())
        .unwrap();
    drop(owner);
    assert_eq!(
        trimmer.reclaim_oldest(frontiers, plan).await.unwrap(),
        Some(NonZeroU64::MIN)
    );
    drop(trimmer);
    drop(env);

    (head, checkpoint)
}

#[tokio::test]
async fn sealed_capture_rejects_another_partitions_journal() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let other = tempfile::tempdir().unwrap();
    let journal = divergent_journal(&env.log, &fixture, other.path(), "p1").await;
    let env = ScopedJournalEnv {
        env: env.replace_log(journal),
        partition: "p1",
    };

    assert!(matches!(
        fixture
            .context
            .capture_sealed_recovery_prefix(&owner, &env)
            .await,
        Err(DocError::Repl(ReplError::MissingLogDevice))
    ));
}

#[tokio::test]
async fn sealed_capture_rejects_divergent_bytes_from_a_same_scope_journal() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let other = tempfile::tempdir().unwrap();
    let journal = divergent_journal(&env.log, &fixture, other.path(), PARTITION).await;
    let env = ScopedJournalEnv {
        env: env.replace_log(journal),
        partition: PARTITION,
    };

    assert!(matches!(
        fixture
            .context
            .capture_sealed_recovery_prefix(&owner, &env)
            .await,
        Err(DocError::ReclaimedReplay(ReclaimedReplayError::Invalid(_)))
    ));
}

#[tokio::test]
async fn sealed_handoff_rejects_a_divergent_replacement_journal() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let env = ScopedJournalEnv {
        env,
        partition: PARTITION,
    };
    let capture = fixture
        .context
        .clone()
        .capture_sealed_recovery_prefix(&owner, &env)
        .await
        .unwrap();
    let other = tempfile::tempdir().unwrap();
    let replacement = divergent_journal(&env.env.log, &fixture, other.path(), PARTITION).await;
    let (_, token) = load_head(env.primary_store(), PARTITION).await.unwrap();
    assert!(
        capture
            .into_context(&token, &journal_anchor(&replacement))
            .is_err()
    );
}

#[tokio::test]
async fn sealed_handoff_rejects_a_reopened_journal_with_the_same_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let env = ScopedJournalEnv {
        env,
        partition: PARTITION,
    };
    let original = journal_anchor(&env.env.log);
    let capture = fixture
        .context
        .clone()
        .capture_sealed_recovery_prefix(&owner, &env)
        .await
        .unwrap();
    drop(env);

    let reopened = fixture.open_trimmed_log(dir.path()).await;
    let anchor = journal_anchor(&reopened.log);
    assert_eq!(anchor.base, original.base);
    assert_eq!(anchor.reset_count, original.reset_count);
    let (_, token) = load_head(reopened.primary_store(), PARTITION)
        .await
        .unwrap();
    assert_eq!(&token, owner.head_token());
    assert!(capture.into_context(&token, &anchor).is_err());
}

#[tokio::test]
async fn delayed_planner_observation_requires_the_current_head_at_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let env = ScopedJournalEnv {
        env,
        partition: PARTITION,
    };
    let capture = fixture
        .context
        .capture_sealed_recovery_prefix(&owner, &env)
        .await
        .unwrap();
    let env = env.env.pause_head_readback(1);
    let anchor = journal_anchor(&env.log);
    let store = env.primary_store();
    let mut read = std::pin::pin!(load_head_for_readback(store, PARTITION));
    tokio::select! {
        biased;
        result = &mut read => panic!("planner observation finished before being paused: {result:?}"),
        () = store.captured.notified() => {}
    }
    let successor = claim_successor(store, &owner).await;
    store.resume.notify_one();

    let (observed, stale_token) = read.await.unwrap();
    assert_eq!(&observed, owner.head());
    assert_eq!(&stale_token, owner.head_token());
    let (head, token) = load_head_for_readback(store, PARTITION).await.unwrap();
    assert_eq!(head, successor);
    let live_anchor = journal_anchor(&env.log);
    assert_eq!(live_anchor, anchor);
    assert!(capture.into_context(&token, &live_anchor).is_err());
    assert_eq!(
        env.log.read(LogPosition(1), 1).await.unwrap()[0].position,
        LogPosition(1)
    );
}

#[tokio::test]
async fn sealed_capture_rejects_a_stale_head_at_trim_after_delayed_readback() {
    for read_number in [1, 2] {
        check_takeover_during_head_readback(read_number).await;
    }
}

async fn check_takeover_during_head_readback(read_number: usize) {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let env = ScopedJournalEnv {
        env: env.pause_head_readback(read_number),
        partition: PARTITION,
    };
    let store = env.primary_store();
    let mut capture = std::pin::pin!(fixture.context.capture_sealed_recovery_prefix(&owner, &env));
    tokio::select! {
        biased;
        result = &mut capture => panic!("capture finished before the head response was paused: {result:?}"),
        () = store.captured.notified() => {}
    }
    let successor = claim_successor(store, &owner).await;
    assert_eq!(
        env.env
            .log
            .load_meta()
            .await
            .unwrap()
            .unwrap()
            .promised_epoch,
        owner.head().epoch
    );
    store.resume.notify_one();

    let result = capture.await;
    if read_number == 1 {
        assert!(matches!(
            result,
            Err(DocError::Repl(ReplError::Fenced { promised_epoch })) if promised_epoch == successor.epoch
        ));
    } else {
        let (current, token) = load_head(store, PARTITION).await.unwrap();
        assert_eq!(current, successor);
        assert!(
            result
                .unwrap()
                .into_context(&token, &journal_anchor(&env.env.log))
                .is_err()
        );
    }
}

async fn claim_successor(store: &impl ObjectStore, owner: &PartitionOwner) -> PartitionHead {
    let head = owner.head();
    let successor = head
        .next_takeover(PEER, head.write_nonce.wrapping_add(1), None)
        .unwrap();
    assert!(matches!(
        cas_update_head(store, owner.head_token(), &successor)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    successor
}

#[tokio::test]
async fn sealed_capture_rejects_a_journal_reset_at_the_same_replay_point() {
    let dir = tempfile::tempdir().unwrap();
    let (fixture, env, owner) = open_capture_fixture(dir.path()).await;
    let env = ScopedJournalEnv {
        env,
        partition: PARTITION,
    };
    let original = journal_anchor(&env.env.log);
    let capture = fixture
        .context
        .capture_sealed_recovery_prefix(&owner, &env)
        .await
        .unwrap();
    env.env.log.reset(original.base.point).await.unwrap();
    let changed = journal_anchor(&env.env.log);
    assert_eq!(changed.base, original.base);
    assert_ne!(changed.reset_count, original.reset_count);
    assert!(capture.into_context(owner.head_token(), &changed).is_err());
}

fn journal_anchor(log: &PartitionJournal) -> strata_substrate::LogReplayAnchor {
    log.with_replay_anchor(std::convert::identity)
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn open_capture_fixture(path: &Path) -> (Fixture, TestEnv<PartitionJournal>, PartitionOwner) {
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), false, false).await;
    fixture.write_journal(path).await;
    let (env, owner) = fixture.open_trimmed(path).await;
    (fixture, env, owner)
}

async fn divergent_journal(
    source: &PartitionJournal,
    fixture: &Fixture,
    path: &Path,
    partition: &str,
) -> PartitionJournal {
    let log = PartitionJournal::open_bound(path, JournalConfig::default(), 0, partition).unwrap();
    let mut entries = source.read(LogPosition(1), 10).await.unwrap();
    let later = entries
        .iter()
        .find(|entry| entry.position == fixture.expiration.position)
        .unwrap()
        .payload
        .clone();
    let cut = entries
        .iter_mut()
        .find(|entry| entry.position == fixture.cut.position)
        .unwrap();
    assert_eq!(cut.epoch, fixture.cut.epoch);
    assert_ne!(cut.payload, later);
    cut.payload = later;
    log.save_meta(&source.load_meta().await.unwrap().unwrap())
        .await
        .unwrap();
    log.append(None, &entries).await.unwrap();
    let original = journal_anchor(source);
    let replacement = journal_anchor(&log);
    assert_eq!(original.base, replacement.base);
    assert_eq!(original.reset_count, replacement.reset_count);
    log
}

struct ScopedJournalEnv<S = MemoryObjectStore> {
    env: TestEnv<PartitionJournal, MemoryLogDevice, S>,
    partition: &'static str,
}

impl<S: ObjectStore + 'static> Env for ScopedJournalEnv<S> {
    type PrimaryStore = S;
    type Log = PartitionJournal;
    type PeerTransport = TestPeer<MemoryLogDevice>;
    type EnvClock = ManualClock;
    type Rng = SmallRng;

    fn primary_store(&self) -> &S {
        self.env.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.env.log_device()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (partition_id == self.partition).then_some(&self.env.log)
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.env.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.env.clock()
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.env.with_rng(f)
    }
}
