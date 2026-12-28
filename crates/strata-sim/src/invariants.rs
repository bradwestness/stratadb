//! Named online/offline invariant checkers (`A1`–`A6`, `I13`–`I14`, `L1`–`L2`) and
//! failure replay artifact builders.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use bytes::Bytes;
use strata_substrate::{Epoch, LogPoint, LogPosition};
use thiserror::Error;

use crate::faults::{FailureArtifact, FaultSchedule, SimTrace};

/// Named StrataDB invariants from `docs/simulation.md`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InvariantId {
    /// Replica `promised_epoch` is strictly non-decreasing on every node.
    A1,
    /// Appends match prior `(epoch, position)` prefix before extending the log.
    A2,
    /// Commit index never exceeds the quorum durable position of active replicas.
    A3,
    /// No entry commits in an epoch before that epoch's barrier is activated.
    A4,
    /// Degraded RF-1 acknowledgements occur only after a matching-epoch object-store upload.
    A5,
    /// Archive takeover places a create-only fence at the dead survivor's next sequence before activation.
    A6,
    /// Durability: no acknowledged write is ever lost.
    I1,
    /// Archive completeness: every entry at or below archive watermark is readable from object storage.
    I2,
    /// Consensus prefix matching: committed logs never diverge across replicas or epochs.
    I3,
    /// Single active owner per epoch: no two owners commit conflicting entries at the same `(epoch, pos)`.
    I4,
    /// Linearizable owner reads: owner reads reflect all previously acknowledged writes.
    I5,
    /// Idempotency: retried mutations with the same idempotency key commit at most once.
    I6,
    /// Metadata-only split atomicity: zero lost, duplicated, or misrouted keys across all crash points.
    I7,
    /// Change-feed completeness & lineage: zero gaps or duplicates across splits, archives, and handoffs.
    I8,
    /// Base-store fidelity: memtable + SST manifest reads match replaying the log from position 1.
    I9,
    /// Compaction & GC safety: never drops live keys, snapshots, or pinned split lineage.
    I10,
    /// Secondary index convergence: active local and global indexes match the source keyspace.
    I11,
    /// Backpressure & resource bounds: memory and retained journal remain bounded with `RetryAfter`.
    I12,
    /// Patch splicing fidelity: spliced JSON bytes equal reference JSON evaluation.
    I13,
    /// Delete before-image fidelity: deleting an existing document records its exact prior bytes.
    I14,
    /// Liveness: partition recovers an active writer after failover within budget.
    L1,
    /// Liveness: degraded RF-1 partition regrows back to RF 2 after zone heal within budget.
    L2,
    /// Stateless `oblog` safety: parallel puts commit in contiguous `seq` prefix order with first-gap fencing.
    O1,
    /// Warm follower consistency: `memory-object` followers apply strictly committed frames in order.
    O2,
    /// Scan & skip-scan equivalence: routed scans match full-scan oracle across single and split partitions.
    S1,
    /// CEL filter oracle: server-side CEL pushdown filters match reference evaluation and error counts.
    S2,
    /// TTL & expiry oracle: immediate read hiding, `IfNotExists` over expired docs, and `EXPIRED` tombstones.
    T1,
    /// Online index build & verification: backfill + feed loses no writes; verified scans never return stale docs.
    X1,
}

impl fmt::Display for InvariantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Structured failure returned by any invariant checker.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
#[error("invariant {id} violated: {message}")]
pub struct InvariantViolation {
    pub id: InvariantId,
    pub message: String,
    pub context: BTreeMap<String, String>,
}

impl InvariantViolation {
    /// Creates a new [`InvariantViolation`] with empty structured context.
    #[must_use]
    pub fn new(id: InvariantId, message: impl Into<String>) -> Self {
        Self {
            id,
            message: message.into(),
            context: BTreeMap::new(),
        }
    }

    /// Attaches a deterministic key/value diagnostic field.
    #[must_use]
    pub fn with_ctx(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.context.insert(key.into(), value.into());
        self
    }

    /// Packages this violation with the simulation seed, schedule, and trace for exact replay.
    #[must_use]
    pub fn into_artifact(self, schedule: FaultSchedule, trace: SimTrace) -> FailureArtifact {
        FailureArtifact {
            seed: schedule.seed,
            profile: schedule.profile,
            trace_hash: format!("{:#018x}", trace.hash()),
            invariant: self.id.to_string(),
            message: self.message,
            context: self.context,
            schedule,
            trace,
        }
    }
}

/// Configuration of an epoch tracked by [`ProtocolOracle`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EpochConfig {
    pub epoch: Epoch,
    pub owner: String,
    pub replicas: BTreeSet<String>,
    pub degraded: bool,
    /// When `Some((survivor, next_seq))`, this epoch was an archive takeover requiring fence `A6`.
    pub archive_takeover_fence: Option<(String, u64)>,
}

/// Online checker enforcing protocol and reconfiguration safety invariants `A1`–`A6`.
#[derive(Clone, Debug, Default)]
pub struct ProtocolOracle {
    promised_epochs: BTreeMap<String, Epoch>,
    replica_logs: BTreeMap<String, BTreeMap<LogPosition, Epoch>>,
    epochs: BTreeMap<Epoch, EpochConfig>,
    activated_epochs: BTreeSet<Epoch>,
    degraded_uploads: BTreeMap<Epoch, LogPosition>,
    placed_fences: BTreeSet<(String, u64)>,
}

impl ProtocolOracle {
    /// Registers an epoch configuration (`I4`: conflicting configs for the same epoch are rejected).
    pub fn register_epoch(&mut self, cfg: EpochConfig) -> Result<(), InvariantViolation> {
        if let Some(existing) = self.epochs.get(&cfg.epoch) {
            if existing != &cfg {
                return Err(InvariantViolation::new(
                    InvariantId::I4,
                    format!(
                        "conflicting epoch {} configuration (owner {} vs {})",
                        cfg.epoch.0, existing.owner, cfg.owner
                    ),
                )
                .with_ctx("epoch", cfg.epoch.0.to_string())
                .with_ctx("existing_owner", existing.owner.clone())
                .with_ctx("new_owner", cfg.owner));
            }
            return Ok(());
        }
        self.epochs.insert(cfg.epoch, cfg);
        Ok(())
    }

    /// Records a replica promise (`A1`: `promised_epoch` must never decrease).
    pub fn observe_promise(
        &mut self,
        node_id: &str,
        promised: Epoch,
    ) -> Result<(), InvariantViolation> {
        if let Some(&prev) = self.promised_epochs.get(node_id)
            && promised < prev
        {
            return Err(InvariantViolation::new(
                InvariantId::A1,
                format!(
                    "node {node_id} regressed promised_epoch from {} to {}",
                    prev.0, promised.0
                ),
            )
            .with_ctx("node_id", node_id)
            .with_ctx("prev_epoch", prev.0.to_string())
            .with_ctx("new_epoch", promised.0.to_string()));
        }
        self.promised_epochs.insert(node_id.to_owned(), promised);
        Ok(())
    }

    /// Records a replica append after verifying its `prev` log point matches the replica log (`A2`).
    pub fn observe_replica_append(
        &mut self,
        node_id: &str,
        prev: LogPoint,
        entry_point: LogPoint,
    ) -> Result<(), InvariantViolation> {
        let log = self.replica_logs.entry(node_id.to_owned()).or_default();
        if prev.position.0 > 0 {
            match log.get(&prev.position) {
                Some(&actual_epoch) if actual_epoch == prev.epoch => {}
                other => {
                    return Err(InvariantViolation::new(
                        InvariantId::A2,
                        format!(
                            "node {node_id} appended at pos {} without matching prev ({}, {}): found {other:?}",
                            entry_point.position.0, prev.position.0, prev.epoch.0
                        ),
                    )
                    .with_ctx("node_id", node_id)
                    .with_ctx("prev_pos", prev.position.0.to_string())
                    .with_ctx("entry_pos", entry_point.position.0.to_string()));
                }
            }
        }
        if prev.position.0.checked_add(1) != Some(entry_point.position.0) {
            return Err(InvariantViolation::new(
                InvariantId::A2,
                format!(
                    "non-consecutive append on {node_id}: prev={} entry={}",
                    prev.position.0, entry_point.position.0
                ),
            )
            .with_ctx("node_id", node_id));
        }
        if entry_point.epoch < prev.epoch {
            return Err(InvariantViolation::new(
                InvariantId::A2,
                format!(
                    "epoch regression on {node_id}: prev ({}, {}) -> entry ({}, {})",
                    prev.position.0, prev.epoch.0, entry_point.position.0, entry_point.epoch.0
                ),
            )
            .with_ctx("node_id", node_id)
            .with_ctx("prev_epoch", prev.epoch.0.to_string())
            .with_ctx("entry_epoch", entry_point.epoch.0.to_string()));
        }
        log.retain(|pos, _| *pos <= prev.position);
        log.insert(entry_point.position, entry_point.epoch);
        Ok(())
    }

    /// Records a create-only archive fence object placed for `(survivor_node, next_seq)` (`A6`).
    pub fn observe_archive_fence(&mut self, survivor_node: &str, next_seq: u64) {
        self.placed_fences
            .insert((survivor_node.to_owned(), next_seq));
    }

    /// Records activation of `epoch`, verifying registration and `A6` if `epoch` is an archive takeover.
    pub fn observe_epoch_activated(&mut self, epoch: Epoch) -> Result<(), InvariantViolation> {
        let cfg = self.epochs.get(&epoch).ok_or_else(|| {
            InvariantViolation::new(
                InvariantId::A4,
                format!("cannot activate unregistered epoch {}", epoch.0),
            )
            .with_ctx("epoch", epoch.0.to_string())
        })?;
        if let Some((survivor, seq)) = &cfg.archive_takeover_fence
            && !self.placed_fences.contains(&(survivor.clone(), *seq))
        {
            return Err(InvariantViolation::new(
                InvariantId::A6,
                format!(
                    "archive takeover epoch {} activated without fence ({survivor}, seq={seq})",
                    epoch.0
                ),
            )
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("survivor", survivor.clone())
            .with_ctx("fence_seq", seq.to_string()));
        }
        self.activated_epochs.insert(epoch);
        Ok(())
    }

    /// Records an object-store segment upload completing up to `position` in `epoch` (`A5`).
    pub fn observe_degraded_upload(&mut self, epoch: Epoch, position: LogPosition) {
        let entry = self.degraded_uploads.entry(epoch).or_insert(LogPosition(0));
        if position > *entry {
            *entry = position;
        }
    }

    /// Verifies `A3` (quorum durability), `A4` (epoch activated), and `A5` (degraded upload)
    /// when a write at `(epoch, position)` is committed/acknowledged.
    pub fn check_commit(
        &self,
        epoch: Epoch,
        position: LogPosition,
    ) -> Result<(), InvariantViolation> {
        if !self.activated_epochs.contains(&epoch) {
            return Err(InvariantViolation::new(
                InvariantId::A4,
                format!(
                    "commit at pos {} in epoch {} before epoch barrier activation",
                    position.0, epoch.0
                ),
            )
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("position", position.0.to_string()));
        }

        let cfg = self.epochs.get(&epoch).ok_or_else(|| {
            InvariantViolation::new(
                InvariantId::A3,
                format!("commit in unregistered epoch {}", epoch.0),
            )
        })?;

        let Some((owner_log, &entry_epoch)) = self
            .replica_logs
            .get(&cfg.owner)
            .and_then(|log| log.get(&position).map(|ep| (log, ep)))
        else {
            return Err(InvariantViolation::new(
                InvariantId::A3,
                format!(
                    "commit at pos {} in epoch {} missing on owner {}",
                    position.0, epoch.0, cfg.owner
                ),
            )
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("position", position.0.to_string())
            .with_ctx("owner", cfg.owner.clone()));
        };
        if entry_epoch > epoch {
            return Err(InvariantViolation::new(
                InvariantId::A3,
                format!(
                    "commit at pos {} in epoch {} references future entry epoch {}",
                    position.0, epoch.0, entry_epoch.0
                ),
            )
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("position", position.0.to_string())
            .with_ctx("entry_epoch", entry_epoch.0.to_string()));
        }

        let acked_replicas = cfg
            .replicas
            .iter()
            .filter(|node| {
                self.replica_logs
                    .get(*node)
                    .is_some_and(|log| log.range(..=position).eq(owner_log.range(..=position)))
            })
            .count();
        let required = if cfg.degraded {
            1
        } else {
            cfg.replicas.len().max(1)
        };
        if acked_replicas < required {
            return Err(InvariantViolation::new(
                InvariantId::A3,
                format!(
                    "commit at pos {} in epoch {} exceeded durable quorum ({acked_replicas} < {required})",
                    position.0, epoch.0
                ),
            )
            .with_ctx("epoch", epoch.0.to_string())
            .with_ctx("position", position.0.to_string()));
        }

        if cfg.degraded {
            let uploaded = self
                .degraded_uploads
                .get(&epoch)
                .copied()
                .unwrap_or(LogPosition(0));
            if uploaded < position {
                return Err(InvariantViolation::new(
                    InvariantId::A5,
                    format!(
                        "degraded commit at pos {} in epoch {} before matching-epoch upload (uploaded={})",
                        position.0, epoch.0, uploaded.0
                    ),
                )
                .with_ctx("epoch", epoch.0.to_string())
                .with_ctx("position", position.0.to_string())
                .with_ctx("uploaded", uploaded.0.to_string()));
            }
        }
        Ok(())
    }
}

/// Online checker for document mutation fidelity invariants `I13` (Patch) and `I14` (Deletes).
#[derive(Clone, Debug, Default)]
pub struct MutationOracle {
    live_docs: BTreeMap<Bytes, Bytes>,
}

impl MutationOracle {
    /// Records a committed `Put` document for `key`.
    pub fn apply_put(&mut self, key: Bytes, value: Bytes) {
        self.live_docs.insert(key, value);
    }

    /// Checks `I13`: spliced patch result bytes must match the reference evaluation bytes.
    pub fn check_patch(
        &mut self,
        key: Bytes,
        spliced: &Bytes,
        reference: &Bytes,
    ) -> Result<(), InvariantViolation> {
        if spliced != reference {
            return Err(InvariantViolation::new(
                InvariantId::I13,
                format!(
                    "patch splice diverged from reference evaluation ({} bytes vs {} bytes)",
                    spliced.len(),
                    reference.len()
                ),
            ));
        }
        self.live_docs.insert(key, spliced.clone());
        Ok(())
    }

    /// Checks `I14`: deleting an existing key must emit the exact prior committed document.
    pub fn check_delete(
        &mut self,
        key: &Bytes,
        recorded_before_image: Option<&Bytes>,
    ) -> Result<(), InvariantViolation> {
        let expected = self.live_docs.remove(key);
        if expected.as_ref() != recorded_before_image {
            return Err(InvariantViolation::new(
                InvariantId::I14,
                "delete before-image did not match previously committed document",
            )
            .with_ctx("expected_present", expected.is_some().to_string())
            .with_ctx(
                "actual_present",
                recorded_before_image.is_some().to_string(),
            ));
        }
        Ok(())
    }
}

/// Offline/online checker for liveness invariants `L1` (failover recovery) and `L2` (RF-2 regrow).
#[derive(Clone, Debug, Default)]
pub struct LivenessOracle;

impl LivenessOracle {
    /// Checks `L1`: after `fault_healed_at_ms`, a writer must commit a new entry within `budget_ms`.
    pub fn check_writer_recovery(
        fault_healed_at_ms: u64,
        first_commit_at_ms: Option<u64>,
        budget_ms: u64,
    ) -> Result<(), InvariantViolation> {
        let Some(commit_ms) = first_commit_at_ms else {
            return Err(InvariantViolation::new(
                InvariantId::L1,
                format!(
                    "partition failed to recover a writer within {budget_ms}ms after t={fault_healed_at_ms}ms"
                ),
            ));
        };
        let elapsed = commit_ms.saturating_sub(fault_healed_at_ms);
        if elapsed > budget_ms {
            return Err(InvariantViolation::new(
                InvariantId::L1,
                format!("writer recovery took {elapsed}ms, exceeding budget {budget_ms}ms"),
            )
            .with_ctx("elapsed_ms", elapsed.to_string())
            .with_ctx("budget_ms", budget_ms.to_string()));
        }
        Ok(())
    }

    /// Checks `L2`: after `zone_healed_at_ms`, a degraded RF-1 partition must regrow to RF 2 within `budget_ms`.
    pub fn check_rf2_regrow(
        zone_healed_at_ms: u64,
        regrown_at_ms: Option<u64>,
        budget_ms: u64,
    ) -> Result<(), InvariantViolation> {
        let Some(regrow_ms) = regrown_at_ms else {
            return Err(InvariantViolation::new(
                InvariantId::L2,
                format!(
                    "degraded partition failed to regrow to RF 2 within {budget_ms}ms after zone heal at t={zone_healed_at_ms}ms"
                ),
            ));
        };
        let elapsed = regrow_ms.saturating_sub(zone_healed_at_ms);
        if elapsed > budget_ms {
            return Err(InvariantViolation::new(
                InvariantId::L2,
                format!("RF-2 regrow took {elapsed}ms, exceeding budget {budget_ms}ms"),
            )
            .with_ctx("elapsed_ms", elapsed.to_string())
            .with_ctx("budget_ms", budget_ms.to_string()));
        }
        Ok(())
    }
}
