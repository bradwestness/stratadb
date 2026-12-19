//! Creates the activation barrier under the replica's append serialization.

use std::collections::BTreeSet;

use strata_substrate::{Epoch, LogDevice, LogPoint, LogPosition};

use crate::coord::PartitionHead;
use crate::repl::quorum_recovery::epoch_barrier_entry;
use crate::repl::rpc::{AppendRequest, AppendResponse, validate_append_request};

use super::append::AppendMode;
use super::{ReplError, ReplicaInner, ReplicaState, resync_from_log_inner, sync_meta_inner};

impl ReplicaState {
    pub(in crate::repl) async fn ensure_activation_barrier<L: LogDevice>(
        &self,
        log: &L,
        head: &PartitionHead,
        abandoned: &BTreeSet<Epoch>,
    ) -> Result<LogPosition, ReplError> {
        self.check_partition_id(&head.partition_id)?;
        let mut guard = self.inner.lock().await;
        resync_from_log_inner(log, &mut guard).await?;
        let promised_epoch = sync_meta_inner(log, &mut guard).await?;
        if promised_epoch > head.epoch {
            return Err(ReplError::Fenced { promised_epoch });
        }
        if let Some(position) = guard.barrier_position_for_epoch(head.epoch) {
            head.require_archive_barrier(position)?;
            return Ok(position);
        }

        let prev = barrier_predecessor(&guard, abandoned)?;
        let entry = epoch_barrier_entry(head, prev)?;
        let position = entry.position;
        let req = AppendRequest {
            partition_id: head.partition_id.clone(),
            epoch: head.epoch,
            prev,
            entries: vec![entry],
            leader_commit: guard.commit_index,
            catchup_target: None,
        };
        validate_append_request(&req)?;
        match Self::append_locked(log, &mut guard, &req, AppendMode::Regular).await? {
            AppendResponse::Accepted { .. } => Ok(position),
            AppendResponse::Fenced { promised_epoch } => Err(ReplError::Fenced { promised_epoch }),
            AppendResponse::LogMismatch { last_point, .. } => Err(ReplError::LogMismatch {
                prev,
                replica_last: last_point,
            }),
        }
    }
}

fn barrier_predecessor(
    replica: &ReplicaInner,
    abandoned: &BTreeSet<Epoch>,
) -> Result<LogPoint, ReplError> {
    let first = abandoned.first().and_then(|oldest| {
        replica
            .entries
            .values()
            .rev()
            .take_while(|entry| entry.epoch >= *oldest)
            .filter(|entry| abandoned.contains(&entry.epoch))
            .last()
    });
    let Some(first) = first else {
        return Ok(replica.last_point());
    };
    replica
        .point_at(LogPosition(first.position.0 - 1))
        .ok_or_else(|| {
            ReplError::InvalidRequest(format!(
                "missing local point before abandoned entry at position {}",
                first.position.0
            ))
        })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use strata_substrate::memory::MemoryLogDevice;

    use crate::repl::LogRecord;

    use super::*;

    #[tokio::test]
    async fn activation_retry_reuses_barrier_before_same_epoch_data() {
        let log = MemoryLogDevice::default();
        let replica = ReplicaState::open("p0", &log).await.unwrap();
        let head =
            PartitionHead::initial("p0", "node", BTreeSet::from(["node".into()]), 1).unwrap();
        let abandoned = BTreeSet::new();
        let (first, concurrent) = tokio::join!(
            replica.ensure_activation_barrier(&log, &head, &abandoned),
            replica.ensure_activation_barrier(&log, &head, &abandoned),
        );
        let barrier = LogPosition(1);
        assert_eq!(first.unwrap(), barrier);
        assert_eq!(concurrent.unwrap(), barrier);

        let prev = replica.last_point().await;
        let data = strata_substrate::LogEntry {
            position: LogPosition(2),
            epoch: head.epoch,
            payload: LogRecord::Data {
                payload: Bytes::from_static(b"mutation"),
            }
            .encode()
            .unwrap(),
        };
        replica
            .append_as_owner(&log, "p0", head.epoch, prev, std::slice::from_ref(&data))
            .await
            .unwrap();
        assert_eq!(
            replica
                .ensure_activation_barrier(&log, &head, &abandoned)
                .await
                .unwrap(),
            barrier
        );
        assert_eq!(log.read(LogPosition(2), 2).await.unwrap(), [data]);
    }
}
