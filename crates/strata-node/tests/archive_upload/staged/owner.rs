use std::num::NonZeroUsize;

use strata_node::archive::{
    ArchivePartition, ArchiveReader, ArchiveStep, SegmentRun, UploadHandle,
};
use strata_node::coord::load_head;
use strata_node::doc::JournalUploadQueue;
use strata_node::repl::{PartitionOwner, ReconfigPolicy, degraded_segment_path};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use super::*;

#[path = "owner/races.rs"]
mod races;
#[path = "owner/recovery_errors.rs"]
mod recovery_errors;
#[path = "owner/resume.rs"]
mod resume;

fn full_env(behavior: Behavior) -> (Arc<TestEnv>, mpsc::UnboundedReceiver<Event>) {
    let (mut env, events) = setup(behavior);
    let config = config(1);
    let inner = Arc::get_mut(&mut env).unwrap();
    inner.log = Some(MemoryLogDevice::default());
    inner.boot = NonZeroU64::new(config.node_epoch);
    (env, events)
}

async fn initial_owner(env: &TestEnv) -> PartitionOwner {
    let head = initial_head(BTreeSet::from([config(1).node_id]));
    let token = create_head(&env.store, &head).await.unwrap();
    open_owner(env, head, token).await
}

fn initial_head(replicas: BTreeSet<String>) -> PartitionHead {
    let config = config(1);
    let mut head = PartitionHead::initial(PARTITION, &config.node_id, replicas, 1).unwrap();
    head.generation = config.generation;
    head
}

async fn open_owner(
    env: &TestEnv,
    head: PartitionHead,
    token: strata_substrate::VersionToken,
) -> PartitionOwner {
    let replica = ReplicaState::open(PARTITION, env.log_device().unwrap())
        .await
        .unwrap();
    PartitionOwner::new(head.owner.clone(), head, token, Arc::new(replica)).unwrap()
}

async fn with_uploader(
    env: &Arc<TestEnv>,
    owner: PartitionOwner,
) -> (PartitionOwner, JoinHandle<()>) {
    with_uploader_from(env, owner, config(1), LogPoint::default()).await
}

async fn with_uploader_from(
    env: &Arc<TestEnv>,
    owner: PartitionOwner,
    config: UploaderConfig,
    after: LogPoint,
) -> (PartitionOwner, JoinHandle<()>) {
    let (handle, uploader) = SegmentUploader::new(Arc::clone(env), config).unwrap();
    let (queue, worker) = run_queue(handle, uploader, after);
    (owner.with_staged_archive(queue).await.unwrap(), worker)
}

fn run_queue(
    handle: UploadHandle,
    uploader: SegmentUploader<TestEnv>,
    after: LogPoint,
) -> (Arc<Mutex<JournalUploadQueue>>, JoinHandle<()>) {
    let (queue, mut receipts) = JournalUploadQueue::new(
        handle,
        ArchivePartition::Canonical(5),
        after,
        NonZeroUsize::new(8).unwrap(),
    )
    .unwrap();
    let worker = tokio::spawn(async move {
        let read = async { while receipts.next().await.unwrap().is_some() {} };
        let (result, ()) = tokio::join!(uploader.run(), read);
        result.unwrap();
    });
    (Arc::new(Mutex::new(queue)), worker)
}

fn start_activation(
    env: &Arc<TestEnv>,
    mut owner: PartitionOwner,
) -> JoinHandle<(PartitionOwner, Result<LogPosition, ReplError>)> {
    let env = Arc::clone(env);
    tokio::spawn(async move {
        let result = owner.recover_and_activate(env.as_ref()).await;
        (owner, result)
    })
}

fn start_write(
    env: &Arc<TestEnv>,
    mut owner: PartitionOwner,
) -> JoinHandle<(PartitionOwner, Result<Vec<LogPosition>, ReplError>)> {
    let env = Arc::clone(env);
    tokio::spawn(async move {
        let result = owner.commit_batch(env.as_ref(), vec![mutation()]).await;
        (owner, result)
    })
}

fn watermark(head: &PartitionHead) -> Option<LogPosition> {
    head.owner_history[&head.epoch.0].last_position
}

fn mutation() -> Bytes {
    let LogRecord::Data { payload } = data() else {
        unreachable!("expected a document mutation")
    };
    payload
}

async fn emit_flush(env: &TestEnv) {
    bounded(env.clock.upload_sleeping.notified()).await;
    env.clock.clock.advance(TICK);
}

async fn land_slot(env: &TestEnv, events: &mut mpsc::UnboundedReceiver<Event>, sequence: u64) {
    emit_flush(env).await;
    assert_eq!(next_event(events).await, Event::Create(slot(sequence)));
    assert_eq!(next_event(events).await, Event::Land(slot(sequence)));
}

async fn assert_legacy_copy_absent(env: &TestEnv, position: LogPosition) {
    let legacy = degraded_segment_path(PARTITION, Epoch(1), position, position).unwrap();
    assert!(matches!(
        env.store.get(&legacy, None).await,
        Err(StoreError::NotFound(_))
    ));
}

#[tokio::test]
async fn degraded_activation_and_commit_wait_for_shared_receipts_before_publishing() {
    let (env, mut events) = full_env(Behavior::HoldFirstResponse);
    let (mut owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
    let activation_env = Arc::clone(&env);
    let activation = tokio::spawn(async move {
        let position = owner
            .recover_and_activate(activation_env.as_ref())
            .await
            .unwrap();
        assert_eq!(position, LogPosition(1));
        owner
    });
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let (pending, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert!(!pending.activated);
    assert_eq!(
        pending.a5_archive_mode(),
        strata_node::coord::A5ArchiveMode::Legacy
    );
    assert_eq!(pending.owner_node_epoch, 0);
    assert_legacy_copy_absent(&env, LogPosition(1)).await;
    env.store.first_gate.add_permits(1);
    let mut owner = bounded(activation).await.unwrap();
    assert_eq!(owner.head().owner_node_epoch, config(1).node_epoch);
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
    assert_eq!(
        owner.head().a5_archive_mode(),
        strata_node::coord::A5ArchiveMode::Staged
    );
    let mut unconfigured = open_owner(&env, owner.head().clone(), owner.head_token().clone()).await;
    assert!(matches!(
        unconfigured.recover_and_activate(env.as_ref()).await,
        Err(ReplError::StagedArchiveRequired { epoch: Epoch(1) })
    ));

    let mutation_env = Arc::clone(&env);
    let committed = tokio::spawn(async move {
        let positions = owner
            .commit_batch(mutation_env.as_ref(), vec![mutation()])
            .await
            .unwrap();
        assert_eq!(positions, vec![LogPosition(2)]);
        owner
    });
    bounded(env.clock.upload_sleeping.notified()).await;
    let (before, _) = load_head(&env.store, PARTITION).await.unwrap();
    assert_eq!(watermark(&before), Some(LogPosition(1)));
    assert_legacy_copy_absent(&env, LogPosition(2)).await;
    env.clock.clock.advance(TICK);
    assert_eq!(next_event(&mut events).await, Event::Create(slot(2)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(2)));
    let owner = bounded(committed).await.unwrap();
    assert_eq!(watermark(owner.head()), Some(LogPosition(2)));
    let mut reader = ArchiveReader::open(
        &env.store.inner,
        PARTITION,
        RetentionClass::Standard,
        &owner.head().owner,
        owner.head().owner_node_epoch,
    )
    .await
    .unwrap();
    let expected = [
        super::entry(point(1, Epoch(1)), &LogRecord::Barrier { epoch: Epoch(1) }),
        super::entry(point(2, Epoch(1)), &data()),
    ];
    for expected in expected {
        let ArchiveStep::Segment(segment) = reader.next().await.unwrap() else {
            panic!("published segment")
        };
        let frames = segment.runs().iter().flat_map(SegmentRun::frames);
        assert_eq!(
            frames
                .map(|frame| stle_to_log_entry(&frame).unwrap().1)
                .collect::<Vec<_>>(),
            [expected]
        );
    }
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_owner_rehydrates_at_the_verified_archive_start() {
    let (env, mut events) = full_env(Behavior::Normal);
    let (owner, worker) = with_uploader(&env, initial_owner(&env).await).await;
    let activation = start_activation(&env, owner);
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let (owner, result) = bounded(activation).await.unwrap();
    let position = result.unwrap();
    assert_eq!(watermark(owner.head()), Some(position));
    drop(owner);
    bounded(worker).await.unwrap();

    let (head, token) = load_head(&env.store, PARTITION).await.unwrap();
    let after = LogPoint {
        epoch: head.epoch,
        position,
    };
    let restarted = open_owner(&env, head, token.clone()).await;
    let (mut restarted, fresh_worker) = with_uploader_from(&env, restarted, config(1), after).await;
    assert!(matches!(
        bounded(restarted.recover_and_activate(env.as_ref())).await,
        Err(ReplError::QuorumFailed { .. })
    ));
    assert!(matches!(
        restarted.read_index(env.as_ref()).await,
        Err(ReplError::EpochNotActivated { .. })
    ));

    let (handle, uploader) = SegmentUploader::resume(Arc::clone(&env), config(1), None)
        .await
        .unwrap();
    assert_eq!(uploader.subscribe_landed().borrow().sequence, 1);
    let (queue, worker) = run_queue(handle, uploader, after);
    let mut restarted = restarted.with_staged_archive(queue).await.unwrap();
    bounded(fresh_worker).await.unwrap();
    assert_eq!(
        bounded(restarted.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        position
    );
    assert_eq!(restarted.head_token(), &token);
    assert_eq!(restarted.read_index(env.as_ref()).await.unwrap(), position);
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
    let write = start_write(&env, restarted);
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(2)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(2)));
    let (restarted, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);
    assert_eq!(watermark(restarted.head()), Some(LogPosition(2)));
    drop(restarted);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_shrink_requires_the_winning_activation_to_publish_a5() {
    let (env, mut events) = full_env(Behavior::HoldFirstResponse);
    let uploader = config(1);
    let mut head = initial_head(BTreeSet::from([uploader.node_id.clone(), "node-b".into()]));
    head.owner_node_epoch = uploader.node_epoch;
    head.owner_history.insert(
        1,
        OwnerHistoryEntry::with_node_epoch(Epoch(1), &head.owner, uploader.node_epoch),
    );
    let head = head.next_activate_at(2, Some(LogPosition(1))).unwrap();
    let token = create_head(&env.store, &head).await.unwrap();
    let prior_barrier = entry(point(1, Epoch(1)), &LogRecord::Barrier { epoch: Epoch(1) });
    env.log_device()
        .unwrap()
        .append(None, &[prior_barrier])
        .await
        .unwrap();
    let (mut owner, worker) = with_uploader(&env, open_owner(&env, head, token).await).await;
    let shrink_env = Arc::clone(&env);
    let shrink = tokio::spawn(async move {
        let result = owner.shrink_to_degraded(shrink_env.as_ref()).await;
        (owner, result)
    });
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let (pending, token) = load_head(&env.store, PARTITION).await.unwrap();
    let barrier = LogPosition(2);
    let competing = pending.next_activate_at(4, Some(barrier)).unwrap();
    assert_eq!(watermark(&competing), None);
    assert!(matches!(
        cas_update_head(&env.store, &token, &competing)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    env.store.first_gate.add_permits(1);

    let (mut owner, result) = bounded(shrink).await.unwrap();
    assert!(matches!(result, Err(ReplError::QuorumFailed { position, .. }) if position == barrier));
    assert!(matches!(
        owner.read_index(env.as_ref()).await,
        Err(ReplError::EpochNotActivated { .. })
    ));
    assert_eq!(owner.head(), &competing);
    assert_eq!(
        bounded(owner.recover_and_activate(env.as_ref()))
            .await
            .unwrap(),
        barrier
    );
    assert_eq!(watermark(owner.head()), Some(barrier));
    assert_eq!(owner.read_index(env.as_ref()).await.unwrap(), barrier);
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_batches_reject_unencodable_records_before_append() {
    let (env, mut events) = full_env(Behavior::Normal);
    let mut owner = initial_owner(&env).await;
    let barrier = owner.recover_and_activate(env.as_ref()).await.unwrap();
    let (mut owner, worker) = with_uploader(&env, owner).await;

    assert!(matches!(
        owner
            .commit_batch(
                env.as_ref(),
                vec![mutation(), Bytes::from_static(b"opaque")]
            )
            .await,
        Err(ReplError::InvalidRequest(_))
    ));
    let mut invalid = DocLogRecord::decode(&mutation()).unwrap();
    invalid.updated_at_micros = -1;
    assert!(matches!(
        owner
            .commit_batch_with_shrink(
                env.as_ref(),
                vec![invalid.encode().unwrap()],
                &ReconfigPolicy::default()
            )
            .await,
        Err(ReplError::InvalidRequest(_))
    ));
    assert_eq!(owner.local_replica().last_point().await.position, barrier);
    assert_eq!(
        owner.commit_pending(env.as_ref(), None).await.unwrap(),
        barrier
    );

    let write_env = Arc::clone(&env);
    let write = tokio::spawn(async move {
        let result = owner
            .commit_batch(write_env.as_ref(), vec![mutation()])
            .await;
        (owner, result)
    });
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    let (owner, result) = bounded(write).await.unwrap();
    assert_eq!(result.unwrap(), [LogPosition(2)]);
    assert_eq!(watermark(owner.head()), Some(LogPosition(2)));
    drop(owner);
    bounded(worker).await.unwrap();
}

#[tokio::test]
async fn staged_timeout_leaves_a5_unpublished_and_retries_without_an_extra_append() {
    let (env, mut events) = full_env(Behavior::HoldFirstResponse);
    let mut owner = initial_owner(&env).await;
    owner.recover_and_activate(env.as_ref()).await.unwrap();
    let (mut owner, worker) = with_uploader(&env, owner).await;
    let write_env = Arc::clone(&env);
    let first = tokio::spawn(async move {
        let result = owner
            .commit_batch(write_env.as_ref(), vec![mutation()])
            .await;
        (owner, result)
    });
    emit_flush(&env).await;
    assert_eq!(next_event(&mut events).await, Event::Create(slot(1)));
    assert_eq!(next_event(&mut events).await, Event::Land(slot(1)));
    env.clock.clock.advance(Duration::from_secs(2));
    let (mut owner, result) = bounded(first).await.unwrap();
    assert!(matches!(
        result,
        Err(ReplError::StagedArchiveTimeout {
            position: LogPosition(2)
        })
    ));
    assert_eq!(watermark(owner.head()), Some(LogPosition(1)));
    assert_eq!(owner.commit_index(), LogPosition(1));
    assert_legacy_copy_absent(&env, LogPosition(2)).await;
    let blocked = owner.commit_batch(env.as_ref(), vec![mutation()]).await;
    assert!(matches!(
        blocked,
        Err(ReplError::QuorumFailed {
            position: LogPosition(2),
            ..
        })
    ));
    assert_eq!(
        owner.local_replica().last_point().await.position,
        LogPosition(2)
    );

    env.store.first_gate.add_permits(1);
    let reconciled = bounded(owner.commit_pending(env.as_ref(), None))
        .await
        .unwrap();
    assert_eq!(reconciled, LogPosition(2));
    assert_eq!(watermark(owner.head()), Some(LogPosition(2)));
    assert_eq!(env.store.attempts.load(Ordering::SeqCst), 1);
    drop(owner);
    bounded(worker).await.unwrap();
}
