//! Partition owner state machine: epoch recovery with activation barriers (`A4`),
//! owner group commit (`A3`, `A5`, `A6`), peer log-matching backtrack (`A2`), and linearizable
//! read-index owner reads (`I5`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, MonoTime, VersionToken,
};
use tokio::sync::watch;

use crate::coord::{CoordError, PartitionHead};

use super::archive_commit::StagedArchiveScope;
use super::degraded::verify_degraded_authority;
use super::error::ReplError;
use super::hysteresis::RegrowHysteresis;
use super::quorum_recovery::{
    ActivationProposal, PeerProbeOutcome, probe_current_peers, validate_owner_head,
};
use super::reconfig::PendingReconfig;
use super::replica::ReplicaState;
use super::rpc::{MAX_ENTRIES_PER_RPC, build_data_entries};
use super::staged_authority::StagedArchive;
use super::transport::{ReplicationContext, confirm_read_index_peers, replicate_to_peer};

mod activation;
mod journal_cut;
mod progress;
pub use journal_cut::JournalCutOwner;
pub use progress::OwnerProgress;

use self::activation::PreparedActivation;

/// Partition owner driving epoch recovery, replicated group commit, and read-index reads.
pub struct PartitionOwner {
    pub(super) node_id: String,
    pub(super) head: PartitionHead,
    pub(super) head_token: VersionToken,
    pub(super) local_replica: Arc<ReplicaState>,
    pub(super) peer_next_pos: BTreeMap<String, LogPosition>,
    pub(super) peer_first_failure_at: BTreeMap<String, MonoTime>,
    pub(super) learner_next_pos: BTreeMap<String, LogPosition>,
    pub(super) learner_durable: BTreeMap<String, (Epoch, LogPosition)>,
    pub(super) regrow_hysteresis: Box<RegrowHysteresis>,
    pub(super) commit_index: LogPosition,
    pub(super) degraded_uploaded_pos: LogPosition,
    pub(super) degraded_committed_uploaded_pos: LogPosition,
    pub(super) staged_archive: Option<StagedArchive>,
    pub(super) cutover_retention: Option<Arc<crate::archive::CheckpointRetentionPolicy>>,
    pub(super) staged_archive_min_epoch: Epoch,
    pub(super) a5_attempt: Option<(LogPoint, MonoTime)>,
    pub(super) pending_reconfig: Option<PendingReconfig>,
    prepared_activation: Option<PreparedActivation>,
    ambiguous_activation: Option<Box<ActivationProposal>>,
    pub(super) ready: bool,
    pub(super) stepped_down: bool,
    progress: watch::Sender<OwnerProgress>,
}

impl PartitionOwner {
    /// Creates an owner controller for `head` (must already list `node_id` as `head.owner`).
    ///
    /// Call [`Self::recover_and_activate`] before invoking [`Self::commit_batch`] or
    /// [`Self::read_index`] — even when `head.activated` is already `true` (e.g. after a restart)
    /// so `commit_index` and fencing authority are durably rehydrated first.
    pub fn new(
        node_id: impl Into<String>,
        head: PartitionHead,
        head_token: VersionToken,
        local_replica: Arc<ReplicaState>,
    ) -> Result<Self, ReplError> {
        let node_id = node_id.into();
        validate_owner_head(&node_id, &head, local_replica.partition_id())?;
        let mut peer_next_pos = BTreeMap::new();
        for replica in &head.replicas {
            if replica != &node_id {
                peer_next_pos.insert(replica.clone(), LogPosition(1));
            }
        }
        let progress = watch::Sender::new(OwnerProgress::new(&head, &node_id));
        Ok(Self {
            node_id,
            head,
            head_token,
            local_replica,
            peer_next_pos,
            peer_first_failure_at: BTreeMap::new(),
            learner_next_pos: BTreeMap::new(),
            learner_durable: BTreeMap::new(),
            regrow_hysteresis: Box::default(),
            commit_index: LogPosition(0),
            degraded_uploaded_pos: LogPosition(0),
            degraded_committed_uploaded_pos: LogPosition(0),
            staged_archive: None,
            cutover_retention: None,
            staged_archive_min_epoch: Epoch(0),
            a5_attempt: None,
            pending_reconfig: None,
            prepared_activation: None,
            ambiguous_activation: None,
            ready: false,
            stepped_down: false,
            progress,
        })
    }

    /// Returns the authoritative partition head currently held by this owner.
    #[must_use]
    pub fn head(&self) -> &PartitionHead {
        &self.head
    }

    /// Returns the latest CAS [`VersionToken`] of the partition head.
    #[must_use]
    pub fn head_token(&self) -> &VersionToken {
        &self.head_token
    }

    /// Returns the owner's current committed log position.
    #[must_use]
    pub const fn commit_index(&self) -> LogPosition {
        self.commit_index
    }

    /// Returns `true` if this owner has been fenced or stepped down.
    #[must_use]
    pub const fn is_stepped_down(&self) -> bool {
        self.stepped_down
    }

    /// Returns the worst-case elapsed time since an active peer started failing acknowledgements.
    #[must_use]
    pub fn replica_lag(&self, now: MonoTime) -> Duration {
        self.peer_first_failure_at
            .values()
            .map(|first| Duration::from_nanos(now.0.saturating_sub(first.0)))
            .max()
            .unwrap_or(Duration::ZERO)
    }

    /// Runs epoch recovery (`A1`, `A2`, `A4`, `A5`, `A6`):
    /// 1. Fences local `promised_epoch >= head.epoch` (synchronized with `LogDevice::load_meta`).
    /// 2. Probes active peer replicas (with full pagination) and adopts any higher-epoch suffix.
    /// 3. Appends (or reuses on retry) an epoch-start `Barrier` entry and replicates it to full
    ///    quorum (or uploads all un-uploaded local entries to object storage when `head.degraded`).
    /// 4. CAS-activates the partition head record (`head.activated = true`).
    ///
    /// An already activated owner verifies its intact activation barrier before rehydrating.
    /// A different local boot incarnation recovers and activates a successor epoch.
    pub async fn recover_and_activate<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<LogPosition, ReplError> {
        let position = self.recover_activation(env).await?;
        self.enable_configured_shared_a5(env).await?;
        Ok(position)
    }

    async fn recover_activation<E: Env>(&mut self, env: &E) -> Result<LogPosition, ReplError> {
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        if self.head.activated && self.ready {
            // Retried installation can reuse verified recovery state, but a
            // replica may have promised a newer epoch since activation.
            self.check_local_not_fenced(log).await?;
            return Ok(self.commit_index);
        }
        if self.pending_reconfig.is_some() || self.head.activated || self.staged_archive.is_some() {
            self.reconcile_head_from_store(env, true).await?;
        }

        self.prepare_recovery_epoch(env, log).await?;
        self.require_staged_archive_mode()?;
        if !self.head.activated
            && let Some(barrier) = self.activate_unactivated(env, log).await?
        {
            return Ok(barrier);
        }
        self.rehydrate_activated(env, log).await
    }

    /// Commits a group-commit batch of application mutation payloads (`A3`, `A4`, `A5`, `A6`).
    pub async fn commit_batch<E: Env>(
        &mut self,
        env: &E,
        payloads: Vec<Bytes>,
    ) -> Result<Vec<LogPosition>, ReplError> {
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        if !self.head.activated || !self.ready {
            return Err(ReplError::EpochNotActivated {
                epoch: self.head.epoch,
            });
        }
        if payloads.is_empty() {
            return Err(ReplError::InvalidRequest(
                "commit_batch requires at least one payload".to_owned(),
            ));
        }
        if payloads.len() > MAX_ENTRIES_PER_RPC {
            return Err(ReplError::InvalidRequest(format!(
                "commit_batch size {} exceeds max {MAX_ENTRIES_PER_RPC}",
                payloads.len()
            )));
        }

        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.check_local_not_fenced(log).await?;

        let prev = self.local_replica.last_point().await;
        let (entries, positions) = build_data_entries(self.head.epoch, prev.position, payloads)?;
        let _ = self
            .commit_prepared_entries(env, log, prev, &entries)
            .await?;
        Ok(positions)
    }

    /// Commits a single replicated control [`super::LogRecord`] (such as `LogRecord::Seal`).
    pub async fn commit_control_record<E: Env>(
        &mut self,
        env: &E,
        record: super::LogRecord,
    ) -> Result<LogPosition, ReplError> {
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        if !self.head.activated || !self.ready {
            return Err(ReplError::EpochNotActivated {
                epoch: self.head.epoch,
            });
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.check_local_not_fenced(log).await?;
        let prev = self.local_replica.last_point().await;
        let pos = LogPosition(prev.position.0.saturating_add(1));
        let entry = LogEntry {
            position: pos,
            epoch: self.head.epoch,
            payload: record.encode()?,
        };
        self.commit_prepared_entries(env, log, prev, &[entry]).await
    }

    /// Updates this owner's cached head and CAS token after a same-epoch split head CAS.
    pub(crate) fn adopt_head_update(&mut self, head: PartitionHead, token: VersionToken) {
        if head.state != crate::coord::PartitionState::Active {
            self.stepped_down = true;
        }
        self.set_head(head, token);
    }

    async fn commit_prepared_entries<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        prev: LogPoint,
        entries: &[LogEntry],
    ) -> Result<LogPosition, ReplError> {
        let end_pos = entries.last().expect("non-empty batch").position;
        if self.head.degraded {
            let pre = verify_degraded_authority(env, &self.head, &self.node_id, end_pos).await;
            self.map_fenced(pre)?;
        }
        self.append_local_as_owner(log, prev, entries).await?;
        if self.head.degraded {
            self.upload_and_acknowledge_degraded(env, end_pos).await?;
        } else {
            let peers = self.peer_ids();
            self.replicate_all_peers(env, &peers, end_pos).await?;
        }
        self.commit_index = self.commit_index.max(end_pos);
        if self.head.degraded {
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
        }
        self.publish_commit().await;
        Ok(end_pos)
    }

    /// Confirms linearizable read-index authority (`I5`), stepping down if fenced.
    pub async fn read_index<E: Env>(&mut self, env: &E) -> Result<LogPosition, ReplError> {
        self.require_ready_not_fenced(env).await?;

        if self.head.degraded {
            return self.degraded_read_index(env).await;
        }

        let target = self.commit_index;
        let peers = self.peer_ids();
        let res = confirm_read_index_peers(
            env,
            &self.head.partition_id,
            self.head.epoch,
            target,
            &peers,
        )
        .await;
        self.map_fenced(res)?;
        Ok(target)
    }

    async fn rehydrate_activated<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<LogPosition, ReplError> {
        // Recovery has synchronized the durable promise and checked the activation
        // barrier. Rehydration checks authority and the shared receipt again.
        self.discard_unconfirmed_activation_uploads();
        let peers = self.peer_ids();
        let recovered_commit = if self.head.degraded {
            let res = self.verify_recovery_authority(env).await;
            self.map_fenced(res)?;
            self.recover_reclaimed_upload_progress(env, log).await?;
            self.local_replica.commit_index().await
        } else {
            self.probe_and_reconcile_peers(env, log, &peers)
                .await?
                .commit_index
        };

        let local_tip = self.local_replica.last_point().await.position;
        let stage_scope = if self.head.degraded {
            if self
                .head
                .acknowledged_a5_position()
                .is_some_and(|pos| pos > local_tip)
            {
                return Err(ReplError::InvalidRequest(
                    "local log ends before the acknowledged A5 watermark".into(),
                ));
            }
            let stage_scope = self.upload_and_acknowledge_degraded(env, local_tip).await?;
            if self.head.acknowledged_a5_position() > Some(local_tip) {
                return Err(ReplError::QuorumFailed {
                    position: local_tip,
                    reason: "A5 watermark advanced during rehydration".into(),
                });
            }
            stage_scope
        } else {
            self.replicate_all_peers(env, &peers, local_tip).await?;
            None
        };

        self.commit_index = self
            .commit_index
            .max(recovered_commit.min(local_tip))
            .max(local_tip);
        if self.head.degraded {
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
        }
        self.publish_commit().await;
        StagedArchiveScope::verify_boot(stage_scope, env, &self.node_id).await?;
        self.prepared_activation = None;
        self.ambiguous_activation = None;
        self.set_ready(true);
        Ok(self.commit_index)
    }

    async fn probe_and_reconcile_peers<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        peers: &[String],
    ) -> Result<PeerProbeOutcome, ReplError> {
        let res = probe_current_peers(
            env,
            log,
            &self.head,
            &self.local_replica,
            peers,
            self.commit_index,
            &mut self.peer_next_pos,
        )
        .await;
        self.map_fenced(res)
    }

    pub(super) async fn finish_activation(
        &mut self,
        barrier_pos: LogPosition,
        recovered_commit: LogPosition,
    ) {
        self.commit_index = self
            .commit_index
            .max(recovered_commit.min(barrier_pos))
            .max(barrier_pos);
        if self.head.degraded {
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
        }
        self.publish_commit().await;
        self.set_ready(true);
    }

    pub(super) fn peer_ids(&self) -> Vec<String> {
        self.head
            .replicas
            .iter()
            .filter(|id| *id != &self.node_id)
            .cloned()
            .collect()
    }

    pub(super) fn map_fenced<T>(&mut self, res: Result<T, ReplError>) -> Result<T, ReplError> {
        if matches!(
            res,
            Err(ReplError::Fenced { .. } | ReplError::Coord(CoordError::SupersededBoot { .. }))
        ) {
            self.step_down();
        }
        res
    }

    pub(super) async fn check_local_not_fenced<L: LogDevice>(
        &mut self,
        log: &L,
    ) -> Result<(), ReplError> {
        let promised = self.local_replica.sync_promised_epoch(log).await?;
        if promised > self.head.epoch {
            self.step_down();
            return Err(ReplError::Fenced {
                promised_epoch: promised,
            });
        }
        Ok(())
    }

    pub(super) async fn append_local_as_owner<L: LogDevice>(
        &mut self,
        log: &L,
        prev: LogPoint,
        entries: &[LogEntry],
    ) -> Result<LogPoint, ReplError> {
        self.require_staged_archive_admission(prev.position, entries)?;
        let res = self
            .local_replica
            .append_as_owner(log, &self.head.partition_id, self.head.epoch, prev, entries)
            .await;
        self.map_fenced(res)
    }

    pub(super) fn transition_to_reconfig_head(
        &mut self,
        next_head: PartitionHead,
        next_token: VersionToken,
    ) {
        self.peer_next_pos.clear();
        for replica in &next_head.replicas {
            if replica != &self.node_id {
                self.peer_next_pos.insert(replica.clone(), LogPosition(1));
            }
        }
        self.peer_first_failure_at.clear();
        self.learner_next_pos.clear();
        self.learner_durable.clear();
        self.degraded_uploaded_pos = self.degraded_committed_uploaded_pos;
        self.set_ready(false);
        self.set_head(next_head, next_token);
        self.pending_reconfig = None;
    }

    pub(super) async fn replicate_all_peers<E: Env>(
        &mut self,
        env: &E,
        peers: &[String],
        target_pos: LogPosition,
    ) -> Result<(), ReplError> {
        for peer in peers {
            let ctx = ReplicationContext {
                partition_id: &self.head.partition_id,
                epoch: self.head.epoch,
                commit_index: self.commit_index,
            };
            let res = replicate_to_peer(
                env,
                ctx,
                &self.local_replica,
                peer,
                target_pos,
                &mut self.peer_next_pos,
            )
            .await;
            self.map_fenced(res)?;
        }
        Ok(())
    }
}
