use std::num::NonZeroU64;

use strata_node::repl::LogRecord;
use tempfile::TempDir;

use super::*;
use crate::journal::shared_format::CheckpointRecord;
use crate::journal::shared_segment::{SealedSegment, SegmentRecord};

fn checkpoint(position: u64, digest: u8) -> LogRecoveryCheckpoint {
    LogRecoveryCheckpoint {
        point: LogPoint {
            position: LogPosition(position),
            epoch: Epoch(4),
        },
        digest: [digest; 32],
    }
}

fn entry(position: u64) -> LogEntry {
    LogEntry {
        position: LogPosition(position),
        epoch: Epoch(4),
        payload: LogRecord::Barrier { epoch: Epoch(4) }.encode().unwrap(),
    }
}

#[tokio::test]
async fn guarded_checkpoint_requires_the_same_attachment_and_promise() {
    let dir = TempDir::new().unwrap();
    let logs = PartitionJournals::open(dir.path(), JournalConfig::default()).unwrap();
    let partition = logs.partition(7).await.unwrap();
    let save = checkpoint(1, 0x42);
    let epoch = save.point.epoch;
    partition
        .save_meta(&ReplicaMeta {
            promised_epoch: epoch,
            ..ReplicaMeta::default()
        })
        .await
        .unwrap();
    partition.reset(save.point).await.unwrap();
    let anchor = partition
        .with_replay_anchor(|anchor| anchor)
        .unwrap()
        .unwrap()
        .unwrap();
    let (reset, write) = tokio::join!(
        biased;
        partition.reset(save.point),
        partition.save_recovery_checkpoint_with_replay_anchor(&anchor, epoch, save),
    );
    reset.unwrap();
    assert!(matches!(write, Err(LogError::ReplayAnchorChanged)));
    assert_eq!(partition.load_recovery_checkpoint().await.unwrap(), None);

    let current = partition
        .with_replay_anchor(|anchor| anchor)
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        partition
            .save_recovery_checkpoint_with_replay_anchor(&current, Epoch(3), save)
            .await,
        Err(LogError::ReplayAnchorChanged)
    ));
    partition
        .save_recovery_checkpoint_with_replay_anchor(&current, epoch, save)
        .await
        .unwrap();
    assert_eq!(
        partition.load_recovery_checkpoint().await.unwrap(),
        Some(save)
    );
}

#[tokio::test]
async fn checkpoint_survives_sealing_and_restart_and_reset_clears_it() {
    let dir = TempDir::new().unwrap();
    let config = JournalConfig {
        max_segment_bytes: 192,
        ..JournalConfig::default()
    };
    let logs = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = logs.partition(7).await.unwrap();
    let saved = checkpoint(1, 0x42);
    let meta = ReplicaMeta {
        promised_epoch: Epoch(4),
        ..ReplicaMeta::default()
    };
    partition.save_meta(&meta).await.unwrap();
    partition.append(None, &[entry(1)]).await.unwrap();
    partition.save_recovery_checkpoint(saved).await.unwrap();
    partition.save_recovery_checkpoint(saved).await.unwrap();
    partition.append(None, &[entry(2)]).await.unwrap();
    assert_eq!(
        partition.load_recovery_checkpoint().await.unwrap(),
        Some(saved)
    );
    drop((partition, logs));

    let mut first = SealedSegment::open(dir.path(), NonZeroU64::MIN).unwrap();
    let mut checkpoints = Vec::new();
    first
        .visit_partition(7, |record| {
            if let SegmentRecord::Checkpoint(checkpoint) = record {
                checkpoints.push(checkpoint);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        checkpoints,
        [CheckpointRecord {
            partition_id: 7,
            checkpoint: saved
        }]
    );

    let logs = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = logs.partition(7).await.unwrap();
    let other = logs.partition(8).await.unwrap();
    assert_eq!(
        partition.load_recovery_checkpoint().await.unwrap(),
        Some(saved)
    );
    assert_eq!(other.load_recovery_checkpoint().await.unwrap(), None);
    assert_eq!(
        partition.read(LogPosition(1), 5).await.unwrap(),
        [entry(1), entry(2)]
    );
    partition
        .reset(LogPoint {
            position: LogPosition(2),
            epoch: Epoch(4),
        })
        .await
        .unwrap();
    assert_eq!(partition.load_recovery_checkpoint().await.unwrap(), None);
    assert_eq!(partition.load_meta().await.unwrap(), Some(meta.clone()));
    drop((other, partition, logs));

    let logs = PartitionJournals::open(dir.path(), config).unwrap();
    let partition = logs.partition(7).await.unwrap();
    assert_eq!(partition.load_recovery_checkpoint().await.unwrap(), None);
    assert_eq!(partition.load_meta().await.unwrap(), Some(meta));
    partition.append(None, &[entry(3)]).await.unwrap();
    assert_eq!(partition.read(LogPosition(1), 5).await.unwrap(), [entry(3)]);
}

#[test]
fn reset_breaks_checkpoint_deduplication_within_a_batch() {
    let saved = checkpoint(1, 0x42);
    let state = JournalState {
        meta: Some(ReplicaMeta {
            promised_epoch: Epoch(4),
            ..ReplicaMeta::default()
        }),
        checkpoint: Some(saved),
        ..JournalState::default()
    };
    let mut tail = state::PartitionTail::new(&state).unwrap();
    let mut records = Vec::new();
    for (operation, changed) in [
        (JournalOp::RecoveryCheckpoint(saved), false),
        (JournalOp::Reset(LogPoint::default()), true),
        (JournalOp::RecoveryCheckpoint(saved), true),
        (JournalOp::RecoveryCheckpoint(saved), false),
    ] {
        assert!(
            matches!(tail.stage(14, &operation, &mut records), Ok(actual) if actual == changed)
        );
    }
    assert_eq!(records.len(), 2);
    assert_eq!(
        records[1],
        SegmentRecord::Checkpoint(CheckpointRecord {
            partition_id: 14,
            checkpoint: saved
        })
    );
}
