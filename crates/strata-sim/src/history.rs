//! Online/offline consensus, durability, archive, linearizability, and idempotency
//! invariant checkers (`I1`–`I6`).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPosition};

use crate::invariants::{InvariantId, InvariantViolation};

/// One committed log entry observed in a partition's history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedRecord {
    pub position: LogPosition,
    pub epoch: Epoch,
    pub owner: String,
    pub payload: Bytes,
    pub idempotency_key: Option<String>,
}

/// One client read interval verified for linearizability (`I5`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadObservation {
    /// Highest acknowledged position across the cluster *before* this read was invoked.
    pub min_required_position: LogPosition,
    /// Highest position ever started before this read returned.
    pub max_allowed_position: LogPosition,
    /// Position actually reflected by the owner's read response.
    pub observed_position: LogPosition,
}

/// Oracle verifying core storage invariants `I1`–`I6` across partitions, restarts, and archives.
#[derive(Clone, Debug, Default)]
pub struct HistoryOracle {
    /// Authoritative committed record at each position (`I3`, `I4`).
    committed: BTreeMap<LogPosition, CommittedRecord>,
    /// Unique owner observed committing in each epoch (`I4`).
    epoch_owners: BTreeMap<Epoch, String>,
    /// All acknowledged client writes (`position -> set of acked payloads`) checked by `I1`.
    acknowledged: BTreeMap<LogPosition, BTreeSet<Bytes>>,
    /// Seen committed idempotency keys (`key -> first position`) checked by `I6`.
    idempotency_keys: BTreeMap<String, LogPosition>,
    /// Archived entries in object storage (`position -> set of archived payloads`) checked by `I2`.
    archived: BTreeMap<LogPosition, BTreeSet<Bytes>>,
    /// Recorded owner read observations checked by `I5`.
    reads: Vec<ReadObservation>,
}

impl HistoryOracle {
    /// Records a committed entry and immediately checks `I3` (prefix consistency),
    /// `I4` (single owner/entry per `(epoch, pos)`), and `I6` (idempotency at-most-once).
    pub fn record_commit(&mut self, record: CommittedRecord) -> Result<(), InvariantViolation> {
        if let Some(existing) = self.committed.get(&record.position) {
            if existing.epoch == record.epoch
                && (existing.owner != record.owner || existing.payload != record.payload)
            {
                return Err(InvariantViolation::new(
                    InvariantId::I4,
                    format!(
                        "conflicting commits in epoch {} at pos {}: owner {} vs {}",
                        record.epoch.0, record.position.0, existing.owner, record.owner
                    ),
                )
                .with_ctx("epoch", record.epoch.0.to_string())
                .with_ctx("position", record.position.0.to_string()));
            }
            if existing.payload != record.payload || existing.epoch != record.epoch {
                return Err(InvariantViolation::new(
                    InvariantId::I3,
                    format!(
                        "committed history diverged at pos {}: epoch {} vs {}",
                        record.position.0, existing.epoch.0, record.epoch.0
                    ),
                )
                .with_ctx("position", record.position.0.to_string()));
            }
            return Ok(());
        }

        if let Some(existing_owner) = self.epoch_owners.get(&record.epoch)
            && existing_owner != &record.owner
        {
            return Err(InvariantViolation::new(
                InvariantId::I4,
                format!(
                    "multiple owners committed in epoch {}: {} vs {} (pos {})",
                    record.epoch.0, existing_owner, record.owner, record.position.0
                ),
            )
            .with_ctx("epoch", record.epoch.0.to_string())
            .with_ctx("position", record.position.0.to_string())
            .with_ctx("owner_a", existing_owner.clone())
            .with_ctx("owner_b", record.owner));
        }

        self.check_epoch_monotonicity(record.position, record.epoch)?;

        if let Some(key) = &record.idempotency_key {
            if let Some(&first_pos) = self.idempotency_keys.get(key)
                && first_pos != record.position
            {
                return Err(InvariantViolation::new(
                    InvariantId::I6,
                    format!(
                        "idempotency key {key:?} committed twice at pos {} and pos {}",
                        first_pos.0, record.position.0
                    ),
                )
                .with_ctx("idempotency_key", key.clone())
                .with_ctx("first_pos", first_pos.0.to_string())
                .with_ctx("second_pos", record.position.0.to_string()));
            }
            self.idempotency_keys.insert(key.clone(), record.position);
        }

        self.epoch_owners
            .entry(record.epoch)
            .or_insert_with(|| record.owner.clone());
        self.committed.insert(record.position, record);
        Ok(())
    }

    fn check_epoch_monotonicity(
        &self,
        position: LogPosition,
        epoch: Epoch,
    ) -> Result<(), InvariantViolation> {
        if let Some((&prev_pos, prev)) = self.committed.range(..position).next_back()
            && epoch < prev.epoch
        {
            return Err(InvariantViolation::new(
                InvariantId::I3,
                format!(
                    "committed epoch regressed at pos {} (epoch {}) after pos {} (epoch {})",
                    position.0, epoch.0, prev_pos.0, prev.epoch.0
                ),
            )
            .with_ctx("position", position.0.to_string())
            .with_ctx("prev_position", prev_pos.0.to_string())
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("prev_epoch", prev.epoch.0.to_string()));
        }
        if let Some((&next_pos, next)) = self
            .committed
            .range((Bound::Excluded(position), Bound::Unbounded))
            .next()
            && epoch > next.epoch
        {
            return Err(InvariantViolation::new(
                InvariantId::I3,
                format!(
                    "committed epoch {} at pos {} exceeds later pos {} (epoch {})",
                    epoch.0, position.0, next_pos.0, next.epoch.0
                ),
            )
            .with_ctx("position", position.0.to_string())
            .with_ctx("next_position", next_pos.0.to_string())
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("next_epoch", next.epoch.0.to_string()));
        }
        Ok(())
    }

    /// Records that the write at `position` with `payload` was acknowledged to a client (`I1`).
    pub fn record_ack(&mut self, position: LogPosition, payload: Bytes) {
        self.acknowledged
            .entry(position)
            .or_default()
            .insert(payload);
    }

    /// Records an entry verified readable from object-store archived segments (`I2`).
    pub fn record_archived(&mut self, position: LogPosition, payload: Bytes) {
        self.archived.entry(position).or_default().insert(payload);
    }

    /// Records and checks an owner linearizable read observation (`I5`).
    pub fn check_read(&mut self, obs: ReadObservation) -> Result<(), InvariantViolation> {
        if obs.observed_position < obs.min_required_position {
            return Err(InvariantViolation::new(
                InvariantId::I5,
                format!(
                    "stale owner read: observed pos {} < min acknowledged pos {}",
                    obs.observed_position.0, obs.min_required_position.0
                ),
            )
            .with_ctx("observed", obs.observed_position.0.to_string())
            .with_ctx("min_required", obs.min_required_position.0.to_string()));
        }
        if obs.observed_position > obs.max_allowed_position {
            return Err(InvariantViolation::new(
                InvariantId::I5,
                format!(
                    "future owner read: observed pos {} > max started pos {}",
                    obs.observed_position.0, obs.max_allowed_position.0
                ),
            )
            .with_ctx("observed", obs.observed_position.0.to_string())
            .with_ctx("max_allowed", obs.max_allowed_position.0.to_string()));
        }
        self.reads.push(obs);
        Ok(())
    }

    /// Offline check for `I1`: every acknowledged write must exist verbatim in `final_log`.
    pub fn verify_durability(
        &self,
        final_log: &BTreeMap<LogPosition, Bytes>,
    ) -> Result<(), InvariantViolation> {
        for (pos, expected_payloads) in &self.acknowledged {
            match final_log.get(pos) {
                Some(actual)
                    if expected_payloads.len() == 1 && expected_payloads.contains(actual) => {}
                Some(_) => {
                    return Err(InvariantViolation::new(
                        InvariantId::I1,
                        format!(
                            "acknowledged write at pos {} has corrupted or conflicting payload",
                            pos.0
                        ),
                    )
                    .with_ctx("position", pos.0.to_string())
                    .with_ctx("acked_variants", expected_payloads.len().to_string()));
                }
                None => {
                    return Err(InvariantViolation::new(
                        InvariantId::I1,
                        format!("acknowledged write at pos {} was lost", pos.0),
                    )
                    .with_ctx("position", pos.0.to_string()));
                }
            }
        }
        Ok(())
    }

    /// Offline check for `I2`: every committed/acknowledged entry `<= archive_watermark`
    /// (and `archive_watermark` itself when `> 0`) must be readable from object storage
    /// with identical bytes.
    pub fn verify_archive_completeness(
        &self,
        archive_watermark: LogPosition,
    ) -> Result<(), InvariantViolation> {
        if archive_watermark.0 > 0 && !self.archived.contains_key(&archive_watermark) {
            return Err(InvariantViolation::new(
                InvariantId::I2,
                format!(
                    "archive watermark pos {} is missing from object-store archive",
                    archive_watermark.0
                ),
            )
            .with_ctx("watermark", archive_watermark.0.to_string()));
        }
        for (pos, archived_payloads) in self.archived.range(..=archive_watermark) {
            if archived_payloads.len() != 1 {
                return Err(InvariantViolation::new(
                    InvariantId::I2,
                    format!(
                        "conflicting archived payloads observed at pos {} ({} variants)",
                        pos.0,
                        archived_payloads.len()
                    ),
                )
                .with_ctx("position", pos.0.to_string())
                .with_ctx("archived_variants", archived_payloads.len().to_string()));
            }
        }
        for (pos, record) in self.committed.range(..=archive_watermark) {
            match self.archived.get(pos) {
                Some(archived_payloads)
                    if archived_payloads.len() == 1
                        && archived_payloads.contains(&record.payload) => {}
                Some(_) => {
                    return Err(InvariantViolation::new(
                        InvariantId::I2,
                        format!("archived entry at pos {} differs from committed log", pos.0),
                    )
                    .with_ctx("position", pos.0.to_string()));
                }
                None => {
                    return Err(InvariantViolation::new(
                        InvariantId::I2,
                        format!(
                            "committed entry at pos {} (<= watermark {}) missing from archive",
                            pos.0, archive_watermark.0
                        ),
                    )
                    .with_ctx("position", pos.0.to_string())
                    .with_ctx("watermark", archive_watermark.0.to_string()));
                }
            }
        }
        for (pos, expected_payloads) in self.acknowledged.range(..=archive_watermark) {
            match self.archived.get(pos) {
                Some(archived_payloads)
                    if expected_payloads.len() == 1
                        && archived_payloads.len() == 1
                        && expected_payloads == archived_payloads => {}
                Some(_) => {
                    return Err(InvariantViolation::new(
                        InvariantId::I2,
                        format!(
                            "archived entry at pos {} differs from acknowledged payload",
                            pos.0
                        ),
                    )
                    .with_ctx("position", pos.0.to_string()));
                }
                None => {
                    return Err(InvariantViolation::new(
                        InvariantId::I2,
                        format!(
                            "acknowledged entry at pos {} (<= watermark {}) missing from archive",
                            pos.0, archive_watermark.0
                        ),
                    )
                    .with_ctx("position", pos.0.to_string())
                    .with_ctx("watermark", archive_watermark.0.to_string()));
                }
            }
        }
        Ok(())
    }

    /// Verifies `I3` across multiple replica snapshots: every pair of replicas must agree on
    /// every position up to `min(len_a, len_b)` within the committed prefix `<= commit_index`.
    pub fn verify_replica_prefix_agreement(
        replica_logs: &BTreeMap<String, BTreeMap<LogPosition, (Epoch, Bytes)>>,
        commit_index: LogPosition,
    ) -> Result<(), InvariantViolation> {
        let mut canonical: BTreeMap<LogPosition, (Epoch, Bytes, String)> = BTreeMap::new();
        for (node_id, log) in replica_logs {
            for (&pos, (epoch, payload)) in log.range(..=commit_index) {
                if let Some((exp_epoch, exp_payload, first_node)) = canonical.get(&pos) {
                    if exp_epoch != epoch || exp_payload != payload {
                        return Err(InvariantViolation::new(
                            InvariantId::I3,
                            format!(
                                "replica divergence at committed pos {}: {} (epoch {}) vs {} (epoch {})",
                                pos.0, first_node, exp_epoch.0, node_id, epoch.0
                            ),
                        )
                        .with_ctx("position", pos.0.to_string())
                        .with_ctx("node_a", first_node.clone())
                        .with_ctx("node_b", node_id.clone()));
                    }
                } else {
                    canonical.insert(pos, (*epoch, payload.clone(), node_id.clone()));
                }
            }
        }
        Ok(())
    }

    /// Returns all committed positions tracked by this oracle.
    #[must_use]
    pub fn committed_positions(&self) -> BTreeSet<LogPosition> {
        self.committed.keys().copied().collect()
    }
}
