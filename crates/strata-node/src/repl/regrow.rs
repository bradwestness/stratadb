//! Cross-zone learner selection, bounded log catch-up, and promotion regrow back to RF 2 (`A4`, `L2`).

use std::collections::{BTreeMap, BTreeSet};

use strata_substrate::{Clock, Env, LogPosition};

use crate::coord::{LivenessRecord, PartitionHead};

use super::degraded::verify_degraded_authority;
use super::error::ReplError;
use super::owner::PartitionOwner;
use super::reconfig::{LearnerProgress, ReconfigAction, ReconfigPolicy};
use super::transport::{ReplicationContext, replicate_to_peer_with_timeout};

/// Deterministically selects the best healthy learner candidate from `live_peers`.
///
/// Prefers a live peer in a zone distinct from all currently active replicas. When
/// `require_distinct_zone` is `false`, falls back to the first lexicographical same-zone peer.
#[must_use]
pub fn select_learner_candidate(
    self_node_id: &str,
    self_zone: &str,
    head: &PartitionHead,
    live_peers: &BTreeMap<String, LivenessRecord>,
    require_distinct_zone: bool,
) -> Option<String> {
    let occupied_zones = occupied_replica_zones(self_node_id, self_zone, head, live_peers);
    let mut same_zone_fallback = None;
    for (node_id, rec) in live_peers {
        if node_id == self_node_id
            || head.replicas.contains(node_id)
            || head.learners.contains(node_id)
            || head
                .prev_quorum
                .as_ref()
                .is_some_and(|prev| prev.replicas.contains(node_id))
        {
            continue;
        }
        if !occupied_zones.contains(rec.zone.as_str()) {
            return Some(node_id.clone());
        }
        if same_zone_fallback.is_none() {
            same_zone_fallback = Some(node_id.clone());
        }
    }
    if require_distinct_zone {
        None
    } else {
        same_zone_fallback
    }
}

fn occupied_replica_zones<'a>(
    self_node_id: &str,
    self_zone: &'a str,
    head: &PartitionHead,
    live_peers: &'a BTreeMap<String, LivenessRecord>,
) -> BTreeSet<&'a str> {
    let mut zones = BTreeSet::new();
    zones.insert(self_zone);
    for replica in &head.replicas {
        if replica != self_node_id
            && let Some(rec) = live_peers.get(replica)
        {
            zones.insert(rec.zone.as_str());
        }
    }
    zones
}

impl PartitionOwner {
    /// Registers `learner_node` in `head.learners` (same-epoch CAS, idempotent if already present).
    ///
    /// Returns `Ok(true)` if newly added, `Ok(false)` if already registered.
    pub async fn add_learner<E: Env>(
        &mut self,
        env: &E,
        learner_node: &str,
    ) -> Result<bool, ReplError> {
        self.require_ready_not_fenced(env).await?;
        if self.head.learners.contains(learner_node) {
            return Ok(false);
        }
        let changed = self
            .cas_same_epoch_head_update(
                env,
                |head| head.learners.contains(learner_node),
                |head, nonce| head.next_add_learner(learner_node, nonce),
                || async { Ok(()) },
            )
            .await?;
        if changed {
            let start_pos = self.commit_index.max(LogPosition(1));
            self.learner_next_pos
                .insert(learner_node.to_owned(), start_pos);
            self.learner_durable.remove(learner_node);
        }
        Ok(changed)
    }

    /// Removes `learner_node` from `head.learners` (same-epoch CAS, idempotent if already absent).
    ///
    /// Returns `Ok(true)` if removed, `Ok(false)` if already absent.
    pub async fn remove_learner<E: Env>(
        &mut self,
        env: &E,
        learner_node: &str,
    ) -> Result<bool, ReplError> {
        self.require_ready_not_fenced(env).await?;
        if !self.head.learners.contains(learner_node) {
            self.learner_next_pos.remove(learner_node);
            self.learner_durable.remove(learner_node);
            self.regrow_hysteresis.clear_learner(learner_node);
            return Ok(false);
        }
        let changed = self
            .cas_same_epoch_head_update(
                env,
                |head| !head.learners.contains(learner_node),
                |head, nonce| head.next_remove_learner(learner_node, nonce),
                || async { Ok(()) },
            )
            .await?;
        if !self.head.learners.contains(learner_node) {
            self.learner_next_pos.remove(learner_node);
            self.learner_durable.remove(learner_node);
            self.regrow_hysteresis.clear_learner(learner_node);
        }
        Ok(changed)
    }

    /// Streams bounded log catch-up chunks from the owner's committed log to a registered learner.
    pub async fn catch_up_learner<E: Env>(
        &mut self,
        env: &E,
        learner_node: &str,
        policy: &ReconfigPolicy,
    ) -> Result<LearnerProgress, ReplError> {
        policy.validate()?;
        self.require_ready_not_fenced(env).await?;
        if !self.head.learners.contains(learner_node) {
            return Err(ReplError::InvalidRequest(format!(
                "cannot catch up {learner_node:?}: not a registered learner"
            )));
        }

        let target = self.commit_index;
        self.learner_next_pos
            .entry(learner_node.to_owned())
            .or_insert_with(|| target.max(LogPosition(1)));

        let ctx = ReplicationContext {
            partition_id: &self.head.partition_id,
            epoch: self.head.epoch,
            commit_index: target,
        };
        let res = replicate_to_peer_with_timeout(
            env,
            ctx,
            &self.local_replica,
            learner_node,
            target,
            &mut self.learner_next_pos,
            policy.max_catchup_chunks_per_tick,
            false,
            policy.peer_ack_timeout,
        )
        .await;
        let maybe_durable = self.map_fenced(res)?;
        match maybe_durable {
            Some(pos) => {
                self.learner_durable
                    .insert(learner_node.to_owned(), (self.head.epoch, pos));
            }
            None => {
                self.learner_durable.remove(learner_node);
            }
        }

        let (confirmed_this_epoch, durable_position) = match self.learner_durable.get(learner_node)
        {
            Some(&(ep, pos)) if ep == self.head.epoch => (true, pos),
            _ => (false, LogPosition(0)),
        };
        let lag = target.0.saturating_sub(durable_position.0);
        let ready_to_promote = confirmed_this_epoch
            && lag <= policy.learner_catchup_lag
            && (target.0 == 0 || durable_position.0 > 0);
        let stability_remaining = self.regrow_hysteresis.observe_learner(
            learner_node,
            ready_to_promote,
            env.clock().now(),
            &policy.hysteresis,
        );
        Ok(LearnerProgress {
            node_id: learner_node.to_owned(),
            durable_position,
            lag,
            ready_to_promote,
            stability_remaining,
        })
    }

    /// Promotes a registered learner into `head.replicas` at `epoch + 1` (regrowing to RF 2),
    /// replicates any remaining tail and the new epoch-start `Barrier` across the quorum (`A4`),
    /// and CAS-activates the new epoch (`L2`).
    pub async fn promote_learner<E: Env>(
        &mut self,
        env: &E,
        learner_node: &str,
    ) -> Result<LogPosition, ReplError> {
        self.require_ready_not_fenced(env).await?;
        if !self.head.learners.contains(learner_node) {
            return Err(ReplError::InvalidRequest(format!(
                "cannot promote {learner_node:?}: not a registered learner"
            )));
        }
        if self.head.degraded {
            let auth =
                verify_degraded_authority(env, &self.head, &self.node_id, self.commit_index).await;
            self.map_fenced(auth)?;
        }

        self.cas_epoch_reconfig_head(
            env,
            |head, nonce| head.next_promote_regrow(learner_node, nonce),
            |_| async {},
        )
        .await?;
        self.regrow_hysteresis.clear_learner(learner_node);
        self.recover_and_activate(env).await
    }

    /// Drives one deterministic membership-healing step: prunes expired learners, registers a
    /// healthy cross-zone learner when below `policy.target_rf`, streams bounded catch-up, and
    /// promotes the learner to RF 2 once within `policy.learner_catchup_lag` (`L2`).
    pub async fn reconcile_membership<E: Env>(
        &mut self,
        env: &E,
        self_zone: &str,
        live_peers: &BTreeMap<String, LivenessRecord>,
        policy: &ReconfigPolicy,
    ) -> Result<ReconfigAction, ReplError> {
        policy.validate()?;
        self.require_ready_not_fenced(env).await?;

        if let Some(dead_learner) = self
            .head
            .learners
            .iter()
            .find(|id| !live_peers.contains_key(*id))
            .cloned()
        {
            self.remove_learner(env, &dead_learner).await?;
            return Ok(ReconfigAction::RemovedStaleLearner {
                learner: dead_learner,
            });
        }

        if self.head.replicas.len() >= policy.target_rf {
            return Ok(ReconfigAction::NoChange);
        }

        let occupied = occupied_replica_zones(&self.node_id, self_zone, &self.head, live_peers);
        let eligible_learner = self
            .head
            .learners
            .iter()
            .find(|id| {
                live_peers.get(*id).is_some_and(|rec| {
                    !policy.require_distinct_zone || !occupied.contains(rec.zone.as_str())
                })
            })
            .cloned();

        if let Some(learner) = eligible_learner {
            let progress = self.catch_up_learner(env, &learner, policy).await?;
            if progress.ready_to_promote && progress.stability_remaining.is_zero() {
                let barrier_pos = self.promote_learner(env, &learner).await?;
                return Ok(ReconfigAction::PromotedToRf2 {
                    learner,
                    new_epoch: self.head.epoch,
                    barrier_pos,
                });
            }
            return Ok(ReconfigAction::LearnerCatchingUp(progress));
        }

        if let Some(candidate) = select_learner_candidate(
            &self.node_id,
            self_zone,
            &self.head,
            live_peers,
            policy.require_distinct_zone,
        ) {
            self.add_learner(env, &candidate).await?;
            return Ok(ReconfigAction::AddedLearner { learner: candidate });
        }

        Ok(ReconfigAction::NoChange)
    }
}
