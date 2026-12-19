//! Shared partition reconfiguration policy, outcomes, and CAS transition helpers (`A4`, `A5`, `L2`).

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use rand::RngCore;
use strata_substrate::{Env, Epoch, LogPosition, StoreError};

use crate::coord::head_store::cas_update_head_checked;
use crate::coord::{
    CoordError, HeadCasOutcome, PartitionHead, PartitionState, TierProfile, load_head,
};

use super::error::ReplError;
use super::owner::PartitionOwner;
use super::quorum_recovery::is_active_full_same_epoch_owner;
use super::replica::ReplicaState;
use super::staged_authority::{self, StagedArchive};

mod recovery;

/// Default peer acknowledgement timeout before automatic shrink to degraded RF 1 (`docs/design.md`).
pub const DEFAULT_PEER_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Default retry backoff while waiting for a failing peer before `peer_ack_timeout` elapses.
pub const DEFAULT_PEER_RETRY_BACKOFF: Duration = Duration::from_millis(100);

/// Default target replication factor when healing from degraded RF 1.
pub const DEFAULT_TARGET_RF: usize = 2;

/// Default maximum committed-entry lag permitted before promoting a catching-up learner to RF 2.
pub const DEFAULT_LEARNER_CATCHUP_LAG: u64 = 64;

/// Default maximum `Append` RPC chunks streamed per [`PartitionOwner::catch_up_learner`] step.
pub const DEFAULT_MAX_CATCHUP_CHUNKS_PER_TICK: usize = 64;

/// Maximum same-epoch CAS retries when racing concurrent head updates.
const MAX_RECONFIG_CAS_ATTEMPTS: usize = 4;

type MembershipTransition<'a> =
    dyn Fn(&PartitionHead, u64) -> Result<PartitionHead, CoordError> + Sync + 'a;

#[derive(Clone, Copy)]
enum EpochHeadTransition<'a> {
    Restart(NonZeroU64),
    Membership(&'a MembershipTransition<'a>),
}

/// Tracks an ambiguous epoch-reconfiguration head CAS (`StoreError::Indeterminate`) until
/// object storage is reconciled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendingReconfig {
    pub epoch: Epoch,
    pub write_nonce: u64,
    pub was_ready: bool,
}

/// Policy governing automatic shrink to degraded RF 1, learner catch-up, and regrow to RF 2.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReconfigPolicy {
    /// Duration an active peer may fail to acknowledge before automatic shrink to degraded RF 1.
    pub peer_ack_timeout: Duration,
    /// Backoff between peer retry attempts prior to `peer_ack_timeout`.
    pub retry_backoff: Duration,
    /// Target active replica count when healing from degraded RF 1 (typically `2`).
    pub target_rf: usize,
    /// Maximum entry lag (`commit_index - learner_durable`) allowed before promotion.
    pub learner_catchup_lag: u64,
    /// Upper bound on bounded RPC chunks streamed in a single [`PartitionOwner::catch_up_learner`] call.
    pub max_catchup_chunks_per_tick: usize,
    /// When `true`, automatic learner selection and promotion require a zone distinct from active replicas.
    pub require_distinct_zone: bool,
}

impl Default for ReconfigPolicy {
    fn default() -> Self {
        Self {
            peer_ack_timeout: DEFAULT_PEER_ACK_TIMEOUT,
            retry_backoff: DEFAULT_PEER_RETRY_BACKOFF,
            target_rf: DEFAULT_TARGET_RF,
            learner_catchup_lag: DEFAULT_LEARNER_CATCHUP_LAG,
            max_catchup_chunks_per_tick: DEFAULT_MAX_CATCHUP_CHUNKS_PER_TICK,
            require_distinct_zone: true,
        }
    }
}

impl ReconfigPolicy {
    /// Validates all durations and bounds before use.
    pub fn validate(&self) -> Result<(), ReplError> {
        if self.peer_ack_timeout.is_zero() {
            return Err(ReplError::InvalidRequest(
                "peer_ack_timeout must be non-zero".to_owned(),
            ));
        }
        if self.retry_backoff.is_zero() {
            return Err(ReplError::InvalidRequest(
                "retry_backoff must be non-zero".to_owned(),
            ));
        }
        if self.target_rf < 2 {
            return Err(ReplError::InvalidRequest(
                "target_rf must be >= 2".to_owned(),
            ));
        }
        if self.max_catchup_chunks_per_tick == 0 {
            return Err(ReplError::InvalidRequest(
                "max_catchup_chunks_per_tick must be >= 1".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Outcome of [`PartitionOwner::commit_batch_with_shrink`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    /// Committed in the existing epoch (either RF 2+ quorum or already degraded RF 1).
    Committed { positions: Vec<LogPosition> },
    /// Peer stalled beyond `peer_ack_timeout`; shrunk to degraded RF 1 at `new_epoch`,
    /// uploaded prefix + `Barrier(new_epoch)` to object storage (`RPO 0`), and committed `positions`.
    ShrunkAndCommitted {
        new_epoch: Epoch,
        barrier_pos: LogPosition,
        positions: Vec<LogPosition>,
    },
}

/// Progress snapshot returned by [`PartitionOwner::catch_up_learner`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LearnerProgress {
    pub node_id: String,
    pub durable_position: LogPosition,
    pub lag: u64,
    pub ready_to_promote: bool,
}

/// Action performed by a single [`PartitionOwner::reconcile_membership`] tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReconfigAction {
    /// Membership is already healthy or no eligible candidate is currently live.
    NoChange,
    /// Removed an expired/unhealthy learner from `head.learners`.
    RemovedStaleLearner { learner: String },
    /// Registered a new candidate node in `head.learners` for catch-up.
    AddedLearner { learner: String },
    /// Streamed catch-up entries to a learner that is not yet within promotion lag.
    LearnerCatchingUp(LearnerProgress),
    /// Promoted a caught-up learner into `head.replicas` at `new_epoch` and activated RF 2 (`L2`).
    PromotedToRf2 {
        learner: String,
        new_epoch: Epoch,
        barrier_pos: LogPosition,
    },
}

impl PartitionOwner {
    /// Returns a shared reference to the owner's local [`ReplicaState`].
    #[must_use]
    pub fn local_replica(&self) -> &Arc<ReplicaState> {
        &self.local_replica
    }

    /// Returns `true` when this owner is activated and ready to serve reads and writes.
    #[must_use]
    pub const fn is_ready(&self) -> bool {
        !self.stepped_down && self.head.activated && self.ready
    }

    /// Resumes an interrupted reconfiguration or activation so a previously active owner
    /// (such as [`crate::doc::PartitionDocumentStore`]) recovers cleanly after a transient
    /// object-store fault instead of remaining stuck in [`ReplError::EpochNotActivated`].
    pub async fn resume_reconfig_if_needed<E: Env>(
        &mut self,
        env: &E,
        policy: Option<&ReconfigPolicy>,
    ) -> Result<(), ReplError> {
        if self.stepped_down || (self.head.activated && self.ready) {
            return Ok(());
        }
        if let Some(p) = policy {
            p.validate()?;
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.check_local_not_fenced(log).await?;
        if self.pending_reconfig.is_some() {
            self.reconcile_head_from_store(env, false).await?;
            if self.head.activated && self.ready {
                return Ok(());
            }
        }
        match self.recover_and_activate(env).await {
            Ok(_) => Ok(()),
            Err(ReplError::QuorumFailed { .. })
                if policy.is_some()
                    && self.pending_reconfig.is_none()
                    && !self.head.degraded
                    && !self.stepped_down =>
            {
                let _ = self.shrink_to_degraded(env).await?;
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    pub(super) async fn require_ready_not_fenced<E: Env>(
        &mut self,
        env: &E,
    ) -> Result<(), ReplError> {
        if self.stepped_down {
            return Err(ReplError::SteppedDown);
        }
        if !self.head.activated || !self.ready {
            return Err(ReplError::EpochNotActivated {
                epoch: self.head.epoch,
            });
        }
        let log = env.log_device().ok_or(ReplError::MissingLogDevice)?;
        self.check_local_not_fenced(log).await
    }

    pub(super) async fn cas_same_epoch_head_update<E: Env, F, B, A>(
        &mut self,
        env: &E,
        already_satisfied: F,
        build_next: B,
        before_submit: impl Fn() -> A,
    ) -> Result<bool, ReplError>
    where
        F: Fn(&PartitionHead) -> bool,
        B: Fn(&PartitionHead, u64) -> Result<PartitionHead, CoordError>,
        A: Future<Output = Result<(), CoordError>> + Send,
    {
        for _ in 0..MAX_RECONFIG_CAS_ATTEMPTS {
            if already_satisfied(&self.head) {
                return Ok(false);
            }
            let nonce = env.with_rng(RngCore::next_u64);
            let proposed = build_next(&self.head, nonce)?;
            match cas_update_head_checked(
                env.primary_store(),
                &self.head_token,
                &proposed,
                async || before_submit().await,
            )
            .await
            {
                Ok(HeadCasOutcome::Committed { head, token }) => {
                    self.set_head(head, token);
                    return Ok(true);
                }
                Ok(HeadCasOutcome::Conflict { current, token }) => {
                    if is_active_full_same_epoch_owner(&current, self.head.epoch, &self.node_id) {
                        self.set_head(current, token);
                        continue;
                    }
                    self.step_down();
                    return Err(ReplError::Fenced {
                        promised_epoch: current.epoch.max(self.head.epoch),
                    });
                }
                Err(CoordError::Store(err)) => {
                    return Err(self.store_check().store_error(
                        err,
                        self.commit_index,
                        "head update failed",
                    ));
                }
                Err(err) => return Err(ReplError::Coord(err)),
            }
        }
        Err(ReplError::QuorumFailed {
            position: self.commit_index,
            reason: "exceeded same-epoch head CAS retry limit".to_owned(),
        })
    }

    pub(super) async fn reconcile_head_from_store<E: Env>(
        &mut self,
        env: &E,
        activating: bool,
    ) -> Result<(), ReplError> {
        let (current, token) = match load_head(env.primary_store(), &self.head.partition_id).await {
            Ok(loaded) => loaded,
            Err(CoordError::Store(err @ StoreError::Unavailable(_))) if activating => {
                return Err(err.into());
            }
            Err(CoordError::Store(err)) => {
                return Err(self.store_check().store_error(
                    err,
                    self.commit_index,
                    "head reconciliation failed",
                ));
            }
            Err(err) => return Err(ReplError::Coord(err)),
        };
        if current.owner != self.node_id
            || current.epoch < self.head.epoch
            || current.state != PartitionState::Active
            || current.tier_profile != TierProfile::Full
        {
            self.pending_reconfig = None;
            self.step_down();
            return Err(ReplError::Fenced {
                promised_epoch: current.epoch.max(self.head.epoch),
            });
        }
        if current.epoch > self.head.epoch {
            if self
                .pending_reconfig
                .is_some_and(|p| p.epoch == current.epoch && p.write_nonce == current.write_nonce)
            {
                self.transition_to_reconfig_head(current, token);
                return Ok(());
            }
            self.pending_reconfig = None;
            self.step_down();
            return Err(ReplError::Fenced {
                promised_epoch: current.epoch,
            });
        }
        let restore_ready = self
            .pending_reconfig
            .take()
            .is_some_and(|p| p.was_ready && current.activated);
        self.set_head(current, token);
        if restore_ready {
            self.set_ready(true);
        }
        Ok(())
    }

    pub(super) async fn cas_epoch_reconfig_head<E: Env, B, F: Future<Output = ()> + Send>(
        &mut self,
        env: &E,
        build_next: B,
        set_protected: impl Fn(bool) -> F + Sync,
    ) -> Result<(), ReplError>
    where
        B: Fn(&PartitionHead, u64) -> Result<PartitionHead, CoordError> + Sync,
    {
        match self
            .try_epoch_reconfig_head(
                env,
                EpochHeadTransition::Membership(&build_next),
                set_protected,
            )
            .await
        {
            Ok(true) => Ok(()),
            Ok(false) => Err(ReplError::QuorumFailed {
                position: self.commit_index,
                reason: "exceeded epoch reconfiguration head CAS retry limit".to_owned(),
            }),
            Err(ReplError::Coord(CoordError::Store(err)))
                if !matches!(err, StoreError::Indeterminate(_)) =>
            {
                Err(ReplError::QuorumFailed {
                    position: self.commit_index,
                    reason: format!("reconfig head CAS failed: {err}"),
                })
            }
            Err(err) => Err(err),
        }
    }

    /// Returns false after exhausting retries against concurrent updates by the same epoch owner.
    async fn try_epoch_reconfig_head<E: Env, F: Future<Output = ()> + Send>(
        &mut self,
        env: &E,
        transition: EpochHeadTransition<'_>,
        set_protected: impl Fn(bool) -> F + Sync,
    ) -> Result<bool, ReplError> {
        let was_ready = self.ready;
        for _ in 0..MAX_RECONFIG_CAS_ATTEMPTS {
            let nonce = env.with_rng(RngCore::next_u64);
            let proposed = match transition {
                EpochHeadTransition::Restart(stamp) => {
                    self.build_restart_head(env, stamp, nonce).await
                }
                EpochHeadTransition::Membership(build_next) => {
                    build_next(&self.head, nonce).map_err(ReplError::from)
                }
            };
            let proposed = match proposed {
                Ok(head) => head,
                Err(err) => {
                    self.pending_reconfig = None;
                    self.set_ready(was_ready);
                    return self.map_fenced(Err(err));
                }
            };
            match self
                .submit_epoch_reconfig(env, transition, &proposed, was_ready, &set_protected)
                .await
            {
                Ok(HeadCasOutcome::Committed { head, token }) => {
                    self.transition_to_reconfig_head(head, token);
                    return Ok(true);
                }
                Ok(HeadCasOutcome::Conflict { current, token }) => {
                    self.pending_reconfig = None;
                    if is_active_full_same_epoch_owner(&current, self.head.epoch, &self.node_id) {
                        self.set_head(current, token);
                        self.set_ready(was_ready);
                        set_protected(false).await;
                        continue;
                    }
                    self.step_down();
                    return Err(ReplError::Fenced {
                        promised_epoch: current.epoch.max(self.head.epoch),
                    });
                }
                Err(err) => {
                    // Ambiguous writes retain pending_reconfig for head reconciliation.
                    if self.pending_reconfig.is_none()
                        || matches!(&err, ReplError::Coord(CoordError::Store(e))
                            if !matches!(e, StoreError::Indeterminate(_)))
                    {
                        self.pending_reconfig = None;
                        self.set_ready(was_ready);
                    }
                    return Err(err);
                }
            }
        }
        self.pending_reconfig = None;
        self.set_ready(was_ready);
        Ok(false)
    }

    async fn submit_epoch_reconfig<E: Env, F: Future<Output = ()> + Send>(
        &mut self,
        env: &E,
        transition: EpochHeadTransition<'_>,
        proposed: &PartitionHead,
        was_ready: bool,
        set_protected: impl Fn(bool) -> F + Sync,
    ) -> Result<HeadCasOutcome, ReplError> {
        let expected = self.head_token.clone();
        let outcome =
            cas_update_head_checked(env.primary_store(), &expected, proposed, async || {
                self.verify_epoch_reconfig(env, transition, proposed)
                    .await?;
                if proposed.degraded && !self.head.degraded {
                    self.verify_owner_boot(env, proposed.owner_node_epoch)
                        .await?;
                }
                // Preflight can be dropped without leaving an unsubmitted CAS pending.
                set_protected(true).await;
                self.set_ready(false);
                self.pending_reconfig = Some(PendingReconfig {
                    epoch: proposed.epoch,
                    write_nonce: proposed.write_nonce,
                    was_ready,
                });
                Ok(())
            })
            .await;
        self.map_fenced(outcome)
    }

    async fn verify_epoch_reconfig<E: Env>(
        &self,
        env: &E,
        transition: EpochHeadTransition<'_>,
        proposed: &PartitionHead,
    ) -> Result<(), ReplError> {
        if proposed.degraded
            && let Some(watermark) = self.head.shared_regrow_watermark()
        {
            return self
                .verify_shared_regrow_fallback(env, proposed, watermark)
                .await;
        }
        if proposed.uses_shared_a5() {
            return self.verify_shared_successor(env, proposed).await;
        }
        let queue = self
            .staged_archive
            .as_ref()
            .and_then(StagedArchive::protected_queue);
        if let (EpochHeadTransition::Restart(boot), Some(queue), true) =
            (transition, queue, proposed.degraded)
        {
            staged_authority::verify_admission(
                env,
                queue,
                proposed,
                &proposed.owner,
                boot,
                Some(proposed.epoch),
            )
            .await?;
        }
        Ok(())
    }
}
