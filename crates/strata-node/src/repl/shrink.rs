//! Automatic shrink from RF 2 to degraded RF 1 with upload-before-acknowledge (`A4`, `A5`, `RPO 0`).

use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{Clock, Env, LogPosition, MonoTime};

use super::degraded::verify_degraded_authority;
use super::error::ReplError;
use super::owner::PartitionOwner;
use super::reconfig::{CommitOutcome, ReconfigPolicy};
use super::rpc::{MAX_ENTRIES_PER_RPC, build_data_entries};
use super::transport::{
    ReplicationContext, confirm_read_index_peer_with_timeout, replicate_to_peer_with_timeout,
};

/// Maximum `Append` RPCs per active-quorum replication attempt.
const MAX_ACTIVE_REPLICATE_RPCS: usize = 1024;

enum PeerAckStatus {
    AllAcked,
    TimedOut,
}

impl PartitionOwner {
    /// Shrinks this partition to degraded RF 1 (`epoch + 1`, `degraded = true`), uploads the
    /// locally durable prefix and new epoch-start `Barrier` to object storage (`A4`, `A5`, `RPO 0`),
    /// and CAS-activates the degraded epoch.
    pub async fn shrink_to_degraded<E: Env>(&mut self, env: &E) -> Result<LogPosition, ReplError> {
        self.shrink_with_protection(env, |_| async {}).await
    }

    pub(crate) async fn shrink_with_protection<E: Env, F: Future<Output = ()> + Send>(
        &mut self,
        env: &E,
        set_protected: impl Fn(bool) -> F + Sync,
    ) -> Result<LogPosition, ReplError> {
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.check_local_not_fenced(log).await?;

        if self.pending_reconfig.is_some() {
            self.reconcile_head_from_store(env).await?;
        }

        if self.head.degraded {
            if self.head.activated && self.ready {
                return Ok(self.commit_index);
            }
            return self.recover_and_activate(env).await;
        }
        if self.head.activated
            && !self.ready
            && !self
                .local_replica
                .has_intact_barrier_for_epoch(self.head.epoch)
                .await
        {
            return Err(ReplError::EpochNotActivated {
                epoch: self.head.epoch,
            });
        }

        let owner_id = self.node_id.clone();
        self.cas_epoch_reconfig_head(
            env,
            |head, nonce| head.next_shrink_degraded(&owner_id, nonce),
            set_protected,
        )
        .await?;
        self.verify_owner_boot(env, self.head.owner_node_epoch)
            .await?;
        self.recover_and_activate(env).await
    }

    /// Commits a batch of payloads, automatically shrinking to degraded RF 1 (`RPO 0`, `A5`) if an
    /// active peer fails to acknowledge within `policy.peer_ack_timeout`.
    pub async fn commit_batch_with_shrink<E: Env>(
        &mut self,
        env: &E,
        payloads: Vec<Bytes>,
        policy: &ReconfigPolicy,
    ) -> Result<CommitOutcome, ReplError> {
        policy.validate()?;
        self.require_ready_not_fenced(env).await?;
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
        let prev = self.local_replica.last_point().await;
        let (entries, positions) = build_data_entries(self.head.epoch, prev.position, payloads)?;
        let end_pos = *positions.last().expect("non-empty batch");

        if self.head.degraded {
            let pre = verify_degraded_authority(env, &self.head, &self.node_id, end_pos).await;
            self.map_fenced(pre)?;
            self.append_local_as_owner(log, prev, &entries).await?;
            self.upload_and_acknowledge_degraded(env, end_pos).await?;
            self.commit_index = self.commit_index.max(end_pos);
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
            self.local_replica
                .advance_commit_index(self.commit_index)
                .await;
            return Ok(CommitOutcome::Committed { positions });
        }

        self.append_local_as_owner(log, prev, &entries).await?;

        let peers = self.peer_ids();
        match self
            .replicate_peers_until_ack_or_timeout(env, log, &peers, end_pos, policy)
            .await?
        {
            PeerAckStatus::AllAcked => {
                self.commit_index = self.commit_index.max(end_pos);
                self.local_replica
                    .advance_commit_index(self.commit_index)
                    .await;
                Ok(CommitOutcome::Committed { positions })
            }
            PeerAckStatus::TimedOut => {
                let barrier_pos = self.shrink_to_degraded(env).await?;
                Ok(CommitOutcome::ShrunkAndCommitted {
                    new_epoch: self.head.epoch,
                    barrier_pos,
                    positions,
                })
            }
        }
    }

    /// Replicates or uploads any locally durable uncommitted tail entries (`commit_index + 1 ..= local_tip`)
    /// so subsequent owner mutations see an exact, gap-free committed prefix before appending.
    ///
    /// When `policy` is `Some`, automatically shrinks to degraded RF 1 if an active peer stalls
    /// past `policy.peer_ack_timeout`.
    pub async fn commit_pending<E: Env>(
        &mut self,
        env: &E,
        policy: Option<&ReconfigPolicy>,
    ) -> Result<LogPosition, ReplError> {
        if let Some(p) = policy {
            p.validate()?;
        }
        self.require_ready_not_fenced(env).await?;
        let local_tip = self.local_replica.last_point().await.position;
        if local_tip <= self.commit_index {
            // A previous commit may have been canceled after quorum but before
            // publishing its index to the replica's committed readers.
            self.local_replica
                .advance_commit_index(self.commit_index)
                .await;
            return Ok(self.commit_index);
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;

        if self.head.degraded {
            let pre = verify_degraded_authority(env, &self.head, &self.node_id, local_tip).await;
            self.map_fenced(pre)?;
            self.upload_and_acknowledge_degraded(env, local_tip).await?;
            self.commit_index = self.commit_index.max(local_tip);
            self.degraded_committed_uploaded_pos = self
                .degraded_committed_uploaded_pos
                .max(self.degraded_uploaded_pos.min(self.commit_index));
            self.local_replica
                .advance_commit_index(self.commit_index)
                .await;
            return Ok(self.commit_index);
        }

        let peers = self.peer_ids();
        if let Some(p) = policy {
            match self
                .replicate_peers_until_ack_or_timeout(env, log, &peers, local_tip, p)
                .await?
            {
                PeerAckStatus::AllAcked => {
                    self.commit_index = self.commit_index.max(local_tip);
                    self.local_replica
                        .advance_commit_index(self.commit_index)
                        .await;
                    Ok(self.commit_index)
                }
                PeerAckStatus::TimedOut => self.shrink_to_degraded(env).await,
            }
        } else {
            self.replicate_all_peers(env, &peers, local_tip).await?;
            self.commit_index = self.commit_index.max(local_tip);
            self.local_replica
                .advance_commit_index(self.commit_index)
                .await;
            Ok(self.commit_index)
        }
    }

    /// Confirms linearizable read-index authority (`I5`), automatically shrinking to degraded RF 1
    /// if an active peer fails to respond within `policy.peer_ack_timeout`.
    pub async fn read_index_with_shrink<E: Env>(
        &mut self,
        env: &E,
        policy: &ReconfigPolicy,
    ) -> Result<LogPosition, ReplError> {
        if let Some(position) = self.read_index_or_peer_timeout(env, policy).await? {
            return Ok(position);
        }
        self.shrink_to_degraded(env).await?;
        self.read_index(env).await
    }

    pub(crate) async fn read_index_or_peer_timeout<E: Env>(
        &mut self,
        env: &E,
        policy: &ReconfigPolicy,
    ) -> Result<Option<LogPosition>, ReplError> {
        policy.validate()?;
        self.require_ready_not_fenced(env).await?;
        if self.head.degraded {
            return self.degraded_read_index(env).await.map(Some);
        }

        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        let target = self.commit_index;
        let peers = self.peer_ids();
        match self
            .confirm_read_index_until_ack_or_timeout(env, log, &peers, target, policy)
            .await?
        {
            PeerAckStatus::AllAcked => Ok(Some(target)),
            PeerAckStatus::TimedOut => Ok(None),
        }
    }

    fn attempt_timeout(
        &self,
        peer: &str,
        now: MonoTime,
        policy: &ReconfigPolicy,
        attempted_in_call: bool,
    ) -> Option<Duration> {
        match self.peer_first_failure_at.get(peer).copied() {
            Some(first_at) => {
                let elapsed = Duration::from_nanos(now.0.saturating_sub(first_at.0));
                if elapsed < policy.peer_ack_timeout {
                    Some(policy.peer_ack_timeout.saturating_sub(elapsed))
                } else if !attempted_in_call {
                    // Always probe a previously failing peer at least once per call so a
                    // peer that healed after a failed shrink resumes RF-2 immediately.
                    Some(policy.retry_backoff.min(policy.peer_ack_timeout))
                } else {
                    None
                }
            }
            None => Some(policy.peer_ack_timeout),
        }
    }

    async fn backoff_or_timeout<C: Clock>(
        &mut self,
        clock: &C,
        peer: &str,
        attempt_started_at: MonoTime,
        policy: &ReconfigPolicy,
    ) -> bool {
        let after = clock.now();
        let first_at = *self
            .peer_first_failure_at
            .entry(peer.to_owned())
            .or_insert(attempt_started_at);
        let elapsed = Duration::from_nanos(after.0.saturating_sub(first_at.0));
        if elapsed >= policy.peer_ack_timeout {
            return true;
        }
        let sleep_for = policy
            .retry_backoff
            .min(policy.peer_ack_timeout.saturating_sub(elapsed));
        clock.sleep(sleep_for).await;
        false
    }

    async fn replicate_peers_until_ack_or_timeout<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        peers: &[String],
        target_pos: LogPosition,
        policy: &ReconfigPolicy,
    ) -> Result<PeerAckStatus, ReplError> {
        let clock = env.clock();
        for peer in peers {
            let mut attempted_in_call = false;
            loop {
                self.check_local_not_fenced(log).await?;
                let now = clock.now();
                let Some(remaining) = self.attempt_timeout(peer, now, policy, attempted_in_call)
                else {
                    return Ok(PeerAckStatus::TimedOut);
                };
                attempted_in_call = true;
                let ctx = ReplicationContext {
                    partition_id: &self.head.partition_id,
                    epoch: self.head.epoch,
                    commit_index: self.commit_index,
                };
                let res = replicate_to_peer_with_timeout(
                    env,
                    ctx,
                    &self.local_replica,
                    peer,
                    target_pos,
                    &mut self.peer_next_pos,
                    MAX_ACTIVE_REPLICATE_RPCS,
                    true,
                    remaining,
                )
                .await;
                match res {
                    Ok(_) => {
                        self.peer_first_failure_at.remove(peer);
                        break;
                    }
                    Err(ReplError::QuorumFailed { .. }) => {
                        if self.backoff_or_timeout(clock, peer, now, policy).await {
                            return Ok(PeerAckStatus::TimedOut);
                        }
                    }
                    Err(err) => return self.map_fenced(Err(err)),
                }
            }
        }
        Ok(PeerAckStatus::AllAcked)
    }

    async fn confirm_read_index_until_ack_or_timeout<E: Env>(
        &mut self,
        env: &E,
        log: &E::Log,
        peers: &[String],
        target: LogPosition,
        policy: &ReconfigPolicy,
    ) -> Result<PeerAckStatus, ReplError> {
        let clock = env.clock();
        for peer in peers {
            let mut attempted_in_call = false;
            loop {
                self.check_local_not_fenced(log).await?;
                let now = clock.now();
                let Some(remaining) = self.attempt_timeout(peer, now, policy, attempted_in_call)
                else {
                    return Ok(PeerAckStatus::TimedOut);
                };
                attempted_in_call = true;
                let res = confirm_read_index_peer_with_timeout(
                    env,
                    &self.head.partition_id,
                    self.head.epoch,
                    target,
                    peer,
                    remaining,
                )
                .await;
                match res {
                    Ok(()) => {
                        self.peer_first_failure_at.remove(peer);
                        break;
                    }
                    Err(ReplError::QuorumFailed { .. }) => {
                        if self.backoff_or_timeout(clock, peer, now, policy).await {
                            return Ok(PeerAckStatus::TimedOut);
                        }
                    }
                    Err(err) => return self.map_fenced(Err(err)),
                }
            }
        }
        Ok(PeerAckStatus::AllAcked)
    }
}
