//! Confirmation-aware feed batch buffer aligned with `FeedSubscription` deferred positions.

use std::collections::BTreeMap;

use stratadb_client::FeedItemEvent;

use crate::record::ExportRecord;

/// Normalized feed event consumed by [`FeedBatchBuffer`].
#[derive(Clone, Debug)]
pub(crate) enum FeedBufferEvent {
    /// One mutation belonging to `(partition_id, epoch, position)`.
    Change {
        partition_id: String,
        epoch: u64,
        position: u64,
        record: Box<ExportRecord>,
    },
    /// Partition heartbeat confirming all mutations up to `position`.
    Heartbeat {
        partition_id: String,
        epoch: u64,
        position: u64,
    },
    /// Partition split seal confirming all parent mutations and retiring the parent partition.
    Lineage { partition_id: String },
    /// Future/ignored event variant.
    Other,
}

impl FeedBufferEvent {
    /// Converts a [`FeedItemEvent`] emitted by `FeedSubscription::next_event`.
    #[must_use]
    pub(crate) fn from_feed_item(
        namespace: &str,
        keyspace: &str,
        include_previous: bool,
        item: FeedItemEvent,
    ) -> Self {
        match item {
            FeedItemEvent::Change(ch) => Self::Change {
                partition_id: ch.partition_id.clone(),
                epoch: ch.epoch,
                position: ch.position,
                record: Box::new(ExportRecord::from_feed_change(
                    namespace,
                    keyspace,
                    &ch,
                    include_previous,
                )),
            },
            FeedItemEvent::Heartbeat {
                partition_id,
                epoch,
                position,
            } => Self::Heartbeat {
                partition_id,
                epoch,
                position,
            },
            FeedItemEvent::Lineage { partition_id, .. } => Self::Lineage { partition_id },
            _ => Self::Other,
        }
    }
}

#[derive(Clone, Debug)]
struct PendingPartitionBatch {
    position: u64,
    epoch: u64,
    records: Vec<ExportRecord>,
}

/// Buffers incoming change-feed records into `confirmed` (safe to commit alongside
/// `FeedSubscription::cursor_token`) and per-partition `pending` (awaiting confirmation by a
/// strictly greater position, `Heartbeat`, `Lineage`, or stream close).
///
/// Also tracks exact `(epoch, position)` pairs for confirmed positions so checkpoint mirroring
/// never fabricates `epoch = 1` or pairs a post-failover epoch with a pre-failover position.
#[derive(Default)]
pub(crate) struct FeedBatchBuffer {
    confirmed: Vec<ExportRecord>,
    pending: BTreeMap<String, PendingPartitionBatch>,
    confirmed_checkpoints: BTreeMap<String, (u64, u64)>,
}

impl FeedBatchBuffer {
    /// Creates an empty [`FeedBatchBuffer`].
    #[must_use]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Processes one normalized [`FeedBufferEvent`].
    pub(crate) fn push_event(&mut self, ev: FeedBufferEvent) {
        match ev {
            FeedBufferEvent::Change {
                partition_id,
                epoch,
                position,
                record,
            } => self.push_change(&partition_id, epoch, position, *record),
            FeedBufferEvent::Heartbeat {
                partition_id,
                epoch,
                position,
            } => {
                if self
                    .pending
                    .get(&partition_id)
                    .is_some_and(|p| p.position <= position)
                    && let Some(done) = self.pending.remove(&partition_id)
                {
                    self.confirm_batch(&partition_id, done);
                }
                if epoch > 0 && position > 0 {
                    self.record_confirmed_checkpoint(&partition_id, epoch, position);
                }
            }
            FeedBufferEvent::Lineage { partition_id } => {
                if let Some(done) = self.pending.remove(&partition_id) {
                    self.confirmed.extend(done.records);
                }
                self.confirmed_checkpoints.remove(&partition_id);
            }
            FeedBufferEvent::Other => {}
        }
    }

    /// Promotes any pending partition batch whose position is now `<= positions[pid]` (e.g.
    /// after a handoff-filtered change or partition stream close advanced `CursorSet`).
    pub(crate) fn reconcile_with_positions(&mut self, positions: &BTreeMap<String, u64>) {
        let ready: Vec<String> = self
            .pending
            .iter()
            .filter(|(pid, batch)| {
                positions
                    .get(*pid)
                    .is_some_and(|&committed| committed >= batch.position)
            })
            .map(|(pid, _)| pid.clone())
            .collect();
        for pid in ready {
            if let Some(done) = self.pending.remove(&pid) {
                self.confirm_batch(&pid, done);
            }
        }
    }

    /// Returns the number of confirmed records ready to flush.
    #[must_use]
    pub(crate) fn confirmed_len(&self) -> usize {
        self.confirmed.len()
    }

    /// Returns the slice of confirmed records ready to flush.
    #[must_use]
    pub(crate) fn confirmed_slice(&self) -> &[ExportRecord] {
        &self.confirmed
    }

    /// Clears confirmed records after they have been durably committed to the object store.
    pub(crate) fn clear_confirmed(&mut self) {
        self.confirmed.clear();
    }

    /// Returns `true` when at least one partition still holds an unconfirmed tail batch.
    #[must_use]
    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Captures the currently pending `(partition_id -> position)` snapshot so a bounded
    /// confirmation drain can exit as soon as those positions are confirmed.
    #[must_use]
    pub(crate) fn pending_targets(&self) -> BTreeMap<String, u64> {
        self.pending
            .iter()
            .map(|(pid, batch)| (pid.clone(), batch.position))
            .collect()
    }

    /// Returns `true` once every `(partition_id, target_position)` in `targets` has been
    /// confirmed (either cleared from `pending` or superseded by a strictly greater position).
    #[must_use]
    pub(crate) fn all_targets_confirmed(&self, targets: &BTreeMap<String, u64>) -> bool {
        targets.iter().all(|(pid, &target_pos)| {
            self.pending
                .get(pid)
                .is_none_or(|cur| cur.position > target_pos)
        })
    }

    /// Returns `(partition_id, epoch, position)` tuples safe to mirror via `StrataClient::checkpoint`.
    ///
    /// Only includes partitions with an observed `epoch > 0` paired with a confirmed `position > 0`
    /// that does not exceed `positions[pid]`.
    #[must_use]
    pub(crate) fn checkpoint_cursors(
        &self,
        positions: &BTreeMap<String, u64>,
    ) -> Vec<(String, u64, u64)> {
        self.confirmed_checkpoints
            .iter()
            .filter_map(|(pid, &(epoch, pos))| {
                let committed = positions.get(pid).copied()?;
                let safe_pos = pos.min(committed);
                (epoch > 0 && safe_pos > 0).then(|| (pid.clone(), epoch, safe_pos))
            })
            .collect()
    }

    fn push_change(&mut self, partition_id: &str, epoch: u64, position: u64, rec: ExportRecord) {
        match self.pending.get_mut(partition_id) {
            Some(prev) if position == prev.position => {
                if epoch > 0 {
                    prev.epoch = prev.epoch.max(epoch);
                }
                prev.records.push(rec);
            }
            Some(prev) if position > prev.position => {
                let completed = std::mem::replace(
                    prev,
                    PendingPartitionBatch {
                        position,
                        epoch,
                        records: vec![rec],
                    },
                );
                self.confirm_batch(partition_id, completed);
            }
            Some(_) => {
                if let Some(prev) = self.pending.insert(
                    partition_id.to_owned(),
                    PendingPartitionBatch {
                        position,
                        epoch,
                        records: vec![rec],
                    },
                ) {
                    self.confirmed.extend(prev.records);
                }
            }
            None => {
                self.pending.insert(
                    partition_id.to_owned(),
                    PendingPartitionBatch {
                        position,
                        epoch,
                        records: vec![rec],
                    },
                );
            }
        }
    }

    fn confirm_batch(&mut self, partition_id: &str, batch: PendingPartitionBatch) {
        self.confirmed.extend(batch.records);
        if batch.epoch > 0 && batch.position > 0 {
            self.record_confirmed_checkpoint(partition_id, batch.epoch, batch.position);
        }
    }

    fn record_confirmed_checkpoint(&mut self, partition_id: &str, epoch: u64, position: u64) {
        match self.confirmed_checkpoints.get_mut(partition_id) {
            Some(cur) if (epoch, position) > *cur => *cur = (epoch, position),
            Some(_) => {}
            None => {
                self.confirmed_checkpoints
                    .insert(partition_id.to_owned(), (epoch, position));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use strata_keys::KeyElement;

    use super::*;
    use crate::record::ExportOp;

    fn make_change(pid: &str, epoch: u64, position: u64, id: &str) -> FeedBufferEvent {
        FeedBufferEvent::Change {
            partition_id: pid.to_owned(),
            epoch,
            position,
            record: Box::new(ExportRecord {
                key: vec![KeyElement::String(id.to_owned())],
                key_json: format!("[\"{id}\"]"),
                namespace: "ns".to_owned(),
                keyspace: "ks".to_owned(),
                partition_id: pid.to_owned(),
                op: ExportOp::Upsert,
                epoch: i64::try_from(epoch).unwrap_or(i64::MAX),
                position: i64::try_from(position).unwrap_or(i64::MAX),
                committed_at_micros: 1_798_761_600_000_000,
                delete_reason: None,
                document_json: Some(r#"{"v":1}"#.to_owned()),
                previous_json: None,
            }),
        }
    }

    #[test]
    fn atomic_multi_op_batch_stays_pending_until_superseded_or_heartbeat() {
        let mut buf = FeedBatchBuffer::new();
        buf.push_event(make_change("p0", 2, 11, "k1"));
        buf.push_event(make_change("p0", 2, 11, "k2"));
        assert_eq!(buf.confirmed_len(), 0);
        assert!(buf.has_pending());

        let targets = buf.pending_targets();
        assert!(!buf.all_targets_confirmed(&targets));

        buf.push_event(make_change("p0", 2, 12, "k3"));
        assert_eq!(buf.confirmed_len(), 2);
        assert!(buf.all_targets_confirmed(&targets));
        assert!(buf.has_pending());

        buf.push_event(FeedBufferEvent::Heartbeat {
            partition_id: "p0".to_owned(),
            epoch: 2,
            position: 12,
        });
        assert_eq!(buf.confirmed_len(), 3);
        assert!(!buf.has_pending());
    }

    #[test]
    fn failover_epoch_is_not_paired_with_prior_position_and_unknown_epoch_not_fabricated() {
        let mut buf = FeedBatchBuffer::new();
        buf.push_event(make_change("p0", 5, 100, "k1"));
        buf.push_event(make_change("p0", 6, 101, "k2"));

        let positions = BTreeMap::from([("p0".to_owned(), 100), ("p1".to_owned(), 200)]);
        let cursors = buf.checkpoint_cursors(&positions);
        assert_eq!(cursors, vec![("p0".to_owned(), 5, 100)]);
    }

    #[test]
    fn lineage_confirms_parent_records_and_drops_parent_checkpoint() {
        let mut buf = FeedBatchBuffer::new();
        buf.push_event(make_change("p0", 3, 50, "k1"));
        buf.push_event(FeedBufferEvent::Lineage {
            partition_id: "p0".to_owned(),
        });
        assert_eq!(buf.confirmed_len(), 1);
        assert!(!buf.has_pending());
        let positions = BTreeMap::from([("p0_l".to_owned(), 0), ("p0_r".to_owned(), 0)]);
        assert_eq!(buf.checkpoint_cursors(&positions).len(), 0);
    }
}
