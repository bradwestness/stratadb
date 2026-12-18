use strata_node::archive::{
    ArchiveFenceCursor, ArchiveIncarnation, FenceRetention, FenceStep, FencedReplayError,
    TakeoverSnapshot,
};
use strata_node::coord::{ArchiveFenceRef, HeadCasOutcome, cas_update_head};
use strata_node::repl::{
    DegradedSegment, FencedRecoverySource, FencedRestoreError, ReplError, ReplicaState,
    degraded_segment_path, encode_rpc, restore_fenced_journal, stle_to_log_entry,
};
use strata_substrate::memory::MemoryLogDevice;
use strata_substrate::{LogDevice, LogEntry, ReplicaMeta, VersionToken};

use super::*;

#[path = "restore/activation.rs"]
mod activation;
#[path = "restore/interrupted.rs"]
mod interrupted;
#[path = "restore/preflight.rs"]
mod preflight;
#[path = "restore/ranges.rs"]
mod ranges;
#[path = "restore/upgrade.rs"]
mod upgrade;

const SECOND: &str = "node-b";
const SECOND_STAMP: u64 = NODE_EPOCH + 1;

struct Fixture<'a> {
    snapshot: TakeoverSnapshot<'a, MemoryObjectStore>,
    first: ArchiveFenceCursor<'a, MemoryObjectStore>,
    second: ArchiveFenceCursor<'a, MemoryObjectStore>,
    entries: Vec<LogEntry>,
}

impl Fixture<'_> {
    fn sources(&self) -> [FencedRecoverySource<'_, MemoryObjectStore>; 2] {
        [
            FencedRecoverySource {
                cursor: &self.first,
                retention_class: CLASS,
                through: None,
                incarnation: ArchiveIncarnation {
                    node_id: NODE.into(),
                    node_epoch: NODE_EPOCH,
                },
            },
            FencedRecoverySource {
                cursor: &self.second,
                retention_class: CLASS,
                through: None,
                incarnation: ArchiveIncarnation {
                    node_id: SECOND.into(),
                    node_epoch: SECOND_STAMP,
                },
            },
        ]
    }
}

async fn claim(
    store: &MemoryObjectStore,
    old: &PartitionHead,
    token: &VersionToken,
    owner: &str,
    stamp: u64,
) -> (PartitionHead, VersionToken) {
    let mut next = next_claim(old, owner, stamp);
    if !old.activated {
        old.record_abandoned_predecessor(&mut next).unwrap();
    }
    let HeadCasOutcome::Committed { head, token } =
        cas_update_head(store, token, &next).await.unwrap()
    else {
        panic!("expected takeover claim");
    };
    (head, token)
}

fn next_claim(old: &PartitionHead, owner: &str, stamp: u64) -> PartitionHead {
    old.next_takeover_with_node_epoch(
        owner,
        stamp,
        old.revision + 1,
        Some(ArchiveFenceRef {
            survivor_node: old.owner.clone(),
            next_seq: 2,
        }),
    )
    .unwrap()
}

async fn write_and_seal<'a>(
    store: &'a MemoryObjectStore,
    owner: &PartitionHead,
    frames: &[Bytes],
) -> ArchiveFenceCursor<'a, MemoryObjectStore> {
    let mut segment = SegmentBuilder::new(SegmentHeader {
        sequence: 1,
        node_epoch: owner.owner_node_epoch,
        created_at_ms: 60_000,
    })
    .unwrap();
    for frame in frames {
        segment.push(owner.epoch, frame).unwrap();
    }
    let slot = segment_path(GENERATION, CLASS, &owner.owner, owner.owner_node_epoch, 1).unwrap();
    store
        .put(&slot, segment.finish(), PutMode::Create)
        .await
        .unwrap();
    let mut cursor = ArchiveFenceCursor::new(
        PARTITION,
        GENERATION,
        CLASS,
        ArchiveIncarnation {
            node_id: owner.owner.clone(),
            node_epoch: owner.owner_node_epoch,
        },
        Epoch(owner.epoch.0 + 1),
        120_000,
        &FenceRetention::Protected(store),
    )
    .unwrap();
    assert_eq!(
        cursor.next().await.unwrap(),
        FenceStep::Occupied { sequence: 1 }
    );
    assert!(matches!(
        cursor.next().await.unwrap(),
        FenceStep::Sealed { .. }
    ));
    cursor
}

async fn fixture(store: &MemoryObjectStore) -> Fixture<'_> {
    let first_owner = initial_head();
    let initial_token = create_head(store, &first_owner).await.unwrap();
    let prefix = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
    let first = write_and_seal(store, &first_owner, &prefix).await;

    let (second, token) = claim(store, &first_owner, &initial_token, SECOND, SECOND_STAMP).await;
    let active = activate_a5(&second, 5, LogPosition(3));
    let HeadCasOutcome::Committed {
        head: active,
        token,
    } = cas_update_head(store, &token, &active).await.unwrap()
    else {
        panic!("expected activated second owner");
    };
    let suffix = [barrier_frame(3, 2, 1), write_frame(4, 2, 2)];
    let second = write_and_seal(store, &active, &suffix).await;
    claim(store, &active, &token, "node-c", SECOND_STAMP + 1).await;
    let snapshot = TakeoverSnapshot::load(store, PARTITION).await.unwrap();
    let entries = prefix
        .iter()
        .chain(&suffix)
        .map(|bytes| stle_to_log_entry(bytes).unwrap().1)
        .collect();
    Fixture {
        snapshot,
        first,
        second,
        entries,
    }
}

#[tokio::test]
async fn restores_two_incarnations_and_stages_the_successor_barrier() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    for stale_tail in [false, true] {
        let log = MemoryLogDevice::default();
        if stale_tail {
            log.append(None, &plan.entries).await.unwrap();
            let (_, stale) = stle_to_log_entry(&write_frame(5, 2, 2)).unwrap();
            log.append(None, &[stale]).await.unwrap();
        }
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let anchor = if stale_tail {
            point(2)
        } else {
            LogPoint::default()
        };
        replica.advance_commit_index(anchor.position).await;
        let sources = plan.sources();
        for _ in 0..2 {
            let outcome = restore_fenced_journal(&plan.snapshot, &sources, &replica, &log, anchor)
                .await
                .unwrap();
            assert_eq!(
                outcome.archived_through,
                LogPoint {
                    position: LogPosition(4),
                    epoch: Epoch(2)
                }
            );
            assert_eq!(outcome.barrier, LogPosition(5));
        }
        let restored = log.read(LogPosition(1), 10).await.unwrap();
        assert_eq!(&restored[..4], plan.entries.as_slice());
        assert_eq!(restored.len(), 5);
        assert_eq!(
            LogRecord::decode(&restored[4].payload).unwrap(),
            LogRecord::Barrier { epoch: Epoch(3) }
        );
        assert_eq!(replica.commit_index().await, anchor.position);
        assert!(
            !strata_node::coord::load_head(&store, PARTITION)
                .await
                .unwrap()
                .0
                .activated
        );
    }
}

#[tokio::test]
async fn a_gap_in_the_later_stream_leaves_the_local_journal_untouched() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    let missing = segment_path(GENERATION, CLASS, SECOND, SECOND_STAMP, 1).unwrap();
    store.delete(&missing).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &plan.snapshot,
        &plan.sources(),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::Replay(FencedReplayError::MissingSlot {
            sequence: 1
        }))
    ));
    assert_eq!(
        log.read(LogPosition(1), 10).await.unwrap(),
        Vec::<LogEntry>::new()
    );
    assert!(log.load_meta().await.unwrap().is_none());
}

#[tokio::test]
async fn an_older_sealed_stream_cannot_stand_in_for_the_last_activated_owner() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let [older, _] = plan.sources();
    let result = restore_fenced_journal(
        &plan.snapshot,
        &[older],
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(FencedRestoreError::MissingPreviousStream)
    ));
    assert_eq!(
        log.read(LogPosition(1), 10).await.unwrap(),
        Vec::<LogEntry>::new()
    );
    assert!(log.load_meta().await.unwrap().is_none());
}

#[tokio::test]
async fn restores_more_entries_than_fit_in_one_append() {
    let store = MemoryObjectStore::default();
    let owner = initial_head();
    let token = create_head(&store, &owner).await.unwrap();
    let position = u64::try_from(strata_node::repl::MAX_ENTRIES_PER_RPC).unwrap() + 2;
    let mut frames = vec![barrier_frame(1, 1, 0)];
    frames.extend((2..=position).map(|index| write_frame(index, 1, 1)));
    let sealed = write_and_seal(&store, &owner, &frames).await;
    claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(&sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.archived_through, point(position));
    assert_eq!(result.barrier, LogPosition(position + 1));
    let expected: Vec<_> = frames
        .iter()
        .map(|raw| stle_to_log_entry(raw).unwrap().1)
        .collect();
    assert_eq!(
        log.read(LogPosition(1), expected.len()).await.unwrap(),
        expected
    );
}

fn first_source<'a>(
    sealed: &'a ArchiveFenceCursor<'a, MemoryObjectStore>,
) -> [FencedRecoverySource<'a, MemoryObjectStore>; 1] {
    [FencedRecoverySource {
        cursor: sealed,
        retention_class: CLASS,
        through: None,
        incarnation: ArchiveIncarnation {
            node_id: NODE.into(),
            node_epoch: NODE_EPOCH,
        },
    }]
}

async fn assert_empty_journal(log: &MemoryLogDevice) {
    let reopened = ReplicaState::open(PARTITION, log).await.unwrap();
    assert_eq!(reopened.last_point().await, LogPoint::default());
    assert!(log.load_meta().await.unwrap().is_none());
}

#[tokio::test]
async fn pending_prior_quorum_leaves_no_durable_successor_barrier() {
    let store = MemoryObjectStore::default();
    let mut owner = initial_head();
    owner.replicas.insert("peer".into());
    owner.degraded = false;
    let token = create_head(&store, &owner).await.unwrap();
    let sealed = write_and_seal(&store, &owner, &[barrier_frame(1, 1, 0)]).await;
    claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert_eq!(
        snapshot.head().prev_quorum.as_ref().unwrap().epoch,
        Epoch(1)
    );
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    assert!(matches!(
        restore_fenced_journal(
            &snapshot,
            &first_source(&sealed),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await,
        Err(FencedRestoreError::PendingPriorQuorum)
    ));
    assert_empty_journal(&log).await;
}

async fn upload_degraded(store: &MemoryObjectStore, frames: &[Bytes]) {
    let entries: Vec<_> = frames
        .iter()
        .map(|raw| stle_to_log_entry(raw).unwrap().1)
        .collect();
    let start = entries.first().unwrap().position;
    let end = entries.last().unwrap().position;
    let path = degraded_segment_path(PARTITION, Epoch(1), start, end).unwrap();
    let segment = DegradedSegment {
        partition_id: PARTITION.into(),
        epoch: Epoch(1),
        entries,
    };
    store
        .put(&path, encode_rpc(&segment).unwrap(), PutMode::Create)
        .await
        .unwrap();
}

#[tokio::test]
async fn restore_requires_the_acknowledgeable_degraded_tip_in_the_sealed_prefix() {
    for covered in [false, true] {
        let store = MemoryObjectStore::default();
        let owner = initial_head();
        let token = create_head(&store, &owner).await.unwrap();
        let durable = [barrier_frame(1, 1, 0), write_frame(2, 1, 1)];
        upload_degraded(&store, &durable).await;
        let sealed = write_and_seal(&store, &owner, &durable[..=usize::from(covered)]).await;
        claim(&store, &owner, &token, SECOND, SECOND_STAMP).await;
        let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
        let log = MemoryLogDevice::default();
        let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
        let result = restore_fenced_journal(
            &snapshot,
            &first_source(&sealed),
            &replica,
            &log,
            LogPoint::default(),
        )
        .await;
        if covered {
            assert_eq!(result.unwrap().barrier, LogPosition(3));
        } else {
            assert!(
                matches!(result, Err(FencedRestoreError::DegradedCoverage(tip)) if tip == point(2))
            );
            assert_empty_journal(&log).await;
        }
    }
}

#[tokio::test]
async fn restore_reaches_the_activation_on_the_sixty_fifth_checkpoint() {
    let store = MemoryObjectStore::default();
    let mut head = initial_head();
    let mut token = create_head(&store, &head).await.unwrap();
    let sealed = write_and_seal(&store, &head, &[barrier_frame(1, 1, 0)]).await;
    while head.epoch < Epoch(129) {
        (head, token) = claim(&store, &head, &token, SECOND, SECOND_STAMP).await;
    }
    let snapshot = TakeoverSnapshot::load(&store, PARTITION).await.unwrap();
    assert_eq!(
        snapshot.head().owner_history.first_key_value().unwrap().0,
        &66
    );
    let abandoned = strata_node::coord::load_owner_history_entry(&store, snapshot.head(), Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert!(abandoned.is_abandoned());
    let log = MemoryLogDevice::default();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &snapshot,
        &first_source(&sealed),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await
    .unwrap();
    assert_eq!(result.archived_through, point(1));
    assert_eq!(result.barrier, LogPosition(2));
}

#[tokio::test]
async fn successor_cannot_satisfy_an_uncovered_witness_by_epoch_alone() {
    let store = MemoryObjectStore::default();
    let plan = fixture(&store).await;
    let log = MemoryLogDevice::default();
    let witness = LogPoint {
        position: LogPosition(6),
        epoch: Epoch(2),
    };
    let meta = ReplicaMeta {
        promised_epoch: Epoch(2),
        min_witness_point: witness,
    };
    log.save_meta(&meta).await.unwrap();
    let replica = ReplicaState::open(PARTITION, &log).await.unwrap();
    let result = restore_fenced_journal(
        &plan.snapshot,
        &plan.sources(),
        &replica,
        &log,
        LogPoint::default(),
    )
    .await;
    assert!(matches!(result, Err(FencedRestoreError::Witness(point)) if point == witness));
    assert_eq!(
        log.load_meta().await.unwrap(),
        Some(ReplicaMeta {
            promised_epoch: Epoch(3),
            ..meta
        })
    );
    assert_eq!(log.read(LogPosition(1), 1).await.unwrap(), []);
}
