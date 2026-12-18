//! Partition owner state machine: epoch recovery with activation barriers (`A4`),
//! owner group commit (`A3`, `A5`, `A6`), peer log-matching backtrack (`A2`), and linearizable
//! read-index owner reads (`I5`).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::{
    Env, Epoch, LogDevice, LogEntry, LogPoint, LogPosition, MonoTime, VersionToken,
};

use crate::coord::PartitionHead;
use crate::coord::takeover::confirm_takeover_fence;

use super::degraded::{upload_degraded_range, verify_degraded_authority};
use super::degraded_recovery::recover_degraded_segments;
use super::error::ReplError;
use super::quorum_recovery::{
    PeerProbeOutcome, activate_head_record, ensure_epoch_barrier, probe_current_peers,
    reconcile_prev_quorum_if_needed, validate_owner_head,
};
use super::reconfig::PendingReconfig;
use super::replica::ReplicaState;
use super::rpc::{MAX_ENTRIES_PER_RPC, build_data_entries};
use super::transport::{ReplicationContext, confirm_read_index_peers, replicate_to_peer};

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
    pub(super) commit_index: LogPosition,
    pub(super) degraded_uploaded_pos: LogPosition,
    pub(super) degraded_committed_uploaded_pos: LogPosition,
    pub(super) pending_reconfig: Option<PendingReconfig>,
    pub(super) ready: bool,
    pub(super) stepped_down: bool,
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
        Ok(Self {
            node_id,
            head,
            head_token,
            local_replica,
            peer_next_pos,
            peer_first_failure_at: BTreeMap::new(),
            learner_next_pos: BTreeMap::new(),
            learner_durable: BTreeMap::new(),
            commit_index: LogPosition(0),
            degraded_uploaded_pos: LogPosition(0),
            degraded_committed_uploaded_pos: LogPosition(0),
            pending_reconfig: None,
            ready: false,
            stepped_down: false,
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
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        if self.head.activated && self.ready {
            return Ok(self.commit_index);
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        if self.pending_reconfig.is_some() || self.head.activated {
            self.reconcile_head_from_store(env).await?;
        }

        self.fence_recovery_epoch(log).await?;
        if self.head.activated {
            self.prepare_activated_restart(env).await?;
            if self.head.activated {
                return self.rehydrate_activated(env, log).await;
            }
            self.fence_recovery_epoch(log).await?;
        }
        self.activate_unactivated(env, log).await
    }

    async fn activate_unactivated<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
    ) -> Result<LogPosition, ReplError> {
        let peers = self.peer_ids();
        let probed = self.probe_and_reconcile_peers(env, log, &peers).await?;
        let mut recovered_commit = probed.commit_index;

        if self.head.degraded {
            let res =
                verify_degraded_authority(env, &self.head, &self.node_id, self.commit_index).await;
            self.map_fenced(res)?;
        }
        confirm_takeover_fence(env.primary_store(), &self.head).await?;
        let res = recover_degraded_segments(env, log, &self.head, &self.local_replica).await;
        let degraded_res = self.map_fenced(res)?;
        recovered_commit = recovered_commit.max(degraded_res.recovered_pos);
        self.degraded_uploaded_pos = self
            .degraded_uploaded_pos
            .max(degraded_res.verified_uploaded_pos);

        let prev_res = reconcile_prev_quorum_if_needed(
            env,
            log,
            &self.node_id,
            &self.head,
            &self.local_replica,
            &probed,
        )
        .await;
        let prev_commit = self.map_fenced(prev_res)?;
        recovered_commit = recovered_commit.max(prev_commit);

        let barrier_res = ensure_epoch_barrier(log, &self.head, &self.local_replica).await;
        let barrier_pos = self.map_fenced(barrier_res)?;
        self.replicate_all_peers(env, &peers, barrier_pos).await?;
        if self.head.degraded {
            self.upload_and_verify_degraded(env, barrier_pos).await?;
        }

        let cas_res = activate_head_record(
            env,
            &self.node_id,
            &mut self.head,
            &mut self.head_token,
            barrier_pos,
        )
        .await;
        self.map_fenced(cas_res)?;
        self.finish_activation(barrier_pos, recovered_commit).await;
        Ok(barrier_pos)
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
        let end_pos = *positions.last().expect("non-empty batch");

        if self.head.degraded {
            let pre = verify_degraded_authority(env, &self.head, &self.node_id, end_pos).await;
            self.map_fenced(pre)?;
        }

        self.append_local_as_owner(log, prev, &entries).await?;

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
        self.local_replica
            .advance_commit_index(self.commit_index)
            .await;
        Ok(positions)
    }

    /// Confirms linearizable read-index authority (`I5`), stepping down if fenced.
    pub async fn read_index<E: Env>(&mut self, env: &E) -> Result<LogPosition, ReplError> {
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

        let target = self.commit_index;
        if self.head.degraded {
            let res = verify_degraded_authority(env, &self.head, &self.node_id, target).await;
            self.map_fenced(res)?;
            return Ok(target);
        }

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
        let peers = self.peer_ids();
        let recovered_commit = if self.head.degraded {
            let res =
                verify_degraded_authority(env, &self.head, &self.node_id, self.commit_index).await;
            self.map_fenced(res)?;
            self.local_replica.commit_index().await
        } else {
            self.probe_and_reconcile_peers(env, log, &peers)
                .await?
                .commit_index
        };

        let local_tip = self.local_replica.last_point().await.position;
        if self.head.degraded {
            if self
                .head
                .acknowledged_a5_position()
                .is_some_and(|pos| pos > local_tip)
            {
                return Err(ReplError::InvalidRequest(
                    "local log ends before the acknowledged A5 watermark".into(),
                ));
            }
            self.upload_and_acknowledge_degraded(env, local_tip).await?;
        } else {
            self.replicate_all_peers(env, &peers, local_tip).await?;
        }

        self.commit_index = self
            .commit_index
            .max(recovered_commit.min(local_tip))
            .max(local_tip);
        if self.head.degraded {
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
        }
        self.local_replica
            .advance_commit_index(self.commit_index)
            .await;
        self.ready = true;
        Ok(self.commit_index)
    }

    async fn fence_recovery_epoch<L: LogDevice>(&mut self, log: &L) -> Result<(), ReplError> {
        let promised_epoch = self.local_replica.fence_epoch(log, self.head.epoch).await?;
        if promised_epoch > self.head.epoch {
            self.stepped_down = true;
            return Err(ReplError::Fenced { promised_epoch });
        }
        Ok(())
    }

    async fn probe_and_reconcile_peers<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        peers: &[String],
    ) -> Result<PeerProbeOutcome, ReplError> {
        let ctx = ReplicationContext {
            partition_id: &self.head.partition_id,
            epoch: self.head.epoch,
            commit_index: self.commit_index,
        };
        let res = probe_current_peers(
            env,
            log,
            ctx,
            &self.local_replica,
            peers,
            self.head.prev_quorum.as_ref(),
            &mut self.peer_next_pos,
        )
        .await;
        self.map_fenced(res)
    }

    async fn finish_activation(&mut self, barrier_pos: LogPosition, recovered_commit: LogPosition) {
        self.commit_index = self
            .commit_index
            .max(recovered_commit.min(barrier_pos))
            .max(barrier_pos);
        if self.head.degraded {
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
        }
        self.local_replica
            .advance_commit_index(self.commit_index)
            .await;
        self.ready = true;
    }

    pub(super) async fn upload_and_verify_degraded<E: Env>(
        &mut self,
        env: &E,
        target_pos: LogPosition,
    ) -> Result<(), ReplError> {
        let upload_res = upload_degraded_range(
            env,
            &self.head.partition_id,
            self.head.epoch,
            &self.local_replica,
            &mut self.degraded_uploaded_pos,
            target_pos,
        )
        .await;
        self.map_fenced(upload_res)?;
        let post = verify_degraded_authority(env, &self.head, &self.node_id, target_pos).await;
        self.map_fenced(post)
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
        if matches!(res, Err(ReplError::Fenced { .. })) {
            self.stepped_down = true;
        }
        res
    }

    pub(super) async fn check_local_not_fenced<L: LogDevice>(
        &mut self,
        log: &L,
    ) -> Result<(), ReplError> {
        let promised = self.local_replica.sync_promised_epoch(log).await?;
        if promised > self.head.epoch {
            self.stepped_down = true;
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
        self.head = next_head;
        self.head_token = next_token;
        self.pending_reconfig = None;
        self.ready = false;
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
