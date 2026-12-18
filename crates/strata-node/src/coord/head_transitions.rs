//! Pure state-transition methods for [`PartitionHead`]: activation, RF shrink,
//! takeover, learner registration/removal, and promotion regrow.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use strata_substrate::{Epoch, LogPosition};

use super::error::{CoordError, validate_segment_id};
use super::head::{ArchiveFenceRef, MAX_OWNER_HISTORY, MAX_STANDBY, PartitionHead, PrevQuorumRef};
use super::metadata::{OwnerHistoryEntry, PartitionState, TierProfile};

impl PartitionHead {
    /// Rejects state transitions on terminal (`Split` / `Dropped`) partitions (`I7`).
    pub(crate) fn require_active_state(&self) -> Result<(), CoordError> {
        if self.state != PartitionState::Active {
            return Err(CoordError::InvalidTransition(format!(
                "cannot transition partition {:?} in terminal state {:?}",
                self.partition_id, self.state
            )));
        }
        Ok(())
    }
    /// Returns a transition marking the current epoch activated after barrier commit (`A4`).
    pub fn next_activate(&self, write_nonce: u64) -> Result<Self, CoordError> {
        self.next_activate_at(write_nonce, None)
    }

    /// Returns a transition marking the current epoch activated and recording `first_position`
    /// on `owner_history[epoch]` (`specs/formats.md` §5.2).
    pub fn next_activate_at(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
    ) -> Result<Self, CoordError> {
        self.next_activate_with_node_epoch(write_nonce, barrier_pos, None)
    }

    pub(crate) fn next_activate_with_node_epoch(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
        node_epoch: Option<NonZeroU64>,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if self.activated {
            return Err(CoordError::InvalidTransition(format!(
                "epoch {} is already activated",
                self.epoch.0
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.activated = true;
        next.prev_quorum = None;
        if let Some(pos) = barrier_pos
            && let Some(entry) = next.owner_history.get_mut(&next.epoch.0)
        {
            entry.first_position = Some(pos);
            if let Some(node_epoch) = node_epoch {
                entry.node_epoch = node_epoch.get();
                next.owner_node_epoch = node_epoch.get();
            }
        }
        next.validate()?;
        Ok(next)
    }

    /// Advances an intact restarted owner's epoch while keeping its replica configuration.
    pub(crate) fn next_restart_owner(
        &self,
        node_epoch: NonZeroU64,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if !self.activated {
            return Err(CoordError::InvalidTransition(
                "owner restart requires an activated epoch".into(),
            ));
        }
        let mut next = self.clone();
        next.epoch = next_epoch(self.epoch)?;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.owner_node_epoch = node_epoch.get();
        next.activated = false;
        next.archive_fence = None;
        next.prev_quorum = carry_prev_quorum(self);
        record_owner_history(
            &mut next.owner_history,
            next.epoch,
            &next.owner,
            next.owner_node_epoch,
        );
        next.validate()?;
        Ok(next)
    }

    /// Returns a transition shrinking the partition to degraded RF 1 at `epoch + 1`.
    ///
    /// Preserves `owner_node_epoch` when `survivor` is the current owner; resets it to `0`
    /// when ownership transfers so the previous owner's incarnation is never misattributed.
    pub fn next_shrink_degraded(
        &self,
        survivor: impl Into<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let survivor = survivor.into();
        let node_epoch = if survivor == self.owner {
            self.owner_node_epoch
        } else {
            0
        };
        self.next_shrink_degraded_with_node_epoch(survivor, node_epoch, write_nonce)
    }

    /// Returns a transition shrinking the partition to RF 1 at `epoch + 1` with an explicit
    /// `owner_node_epoch` stamped for `survivor`.
    pub fn next_shrink_degraded_with_node_epoch(
        &self,
        survivor: impl Into<String>,
        owner_node_epoch: u64,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let survivor = survivor.into();
        if !self.replicas.contains(&survivor) {
            return Err(CoordError::InvalidTransition(format!(
                "shrink survivor {survivor:?} is not an active replica"
            )));
        }
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        for removed in self.replicas.iter().filter(|id| *id != &survivor) {
            next.standby.insert(removed.clone());
        }
        next.standby.remove(&survivor);
        cap_standby(&mut next.standby, &self.replicas, &survivor);
        next.owner.clone_from(&survivor);
        next.owner_node_epoch = owner_node_epoch;
        next.replicas = BTreeSet::from([survivor]);
        next.learners.clear();
        next.fresh_members.clear();
        next.degraded = next.tier_profile == TierProfile::Full;
        next.activated = false;
        next.archive_fence = None;
        next.prev_quorum = carry_prev_quorum(self);
        record_owner_history(
            &mut next.owner_history,
            next_epoch,
            &next.owner,
            next.owner_node_epoch,
        );
        next.validate()?;
        Ok(next)
    }

    /// Returns a takeover transition claiming `epoch + 1` as RF 1 for `new_owner`.
    ///
    /// Preserves `owner_node_epoch` only when `new_owner` is already the current owner; resets
    /// it to `0` on owner change so the deposed owner's incarnation is never misattributed.
    pub fn next_takeover(
        &self,
        new_owner: impl Into<String>,
        write_nonce: u64,
        archive_fence: Option<ArchiveFenceRef>,
    ) -> Result<Self, CoordError> {
        let new_owner = new_owner.into();
        let node_epoch = if new_owner == self.owner {
            self.owner_node_epoch
        } else {
            0
        };
        self.next_takeover_with_node_epoch(new_owner, node_epoch, write_nonce, archive_fence)
    }

    /// Returns a takeover transition claiming `epoch + 1` as RF 1 for `new_owner` with an
    /// explicit `owner_node_epoch` stamped for `new_owner`.
    pub fn next_takeover_with_node_epoch(
        &self,
        new_owner: impl Into<String>,
        owner_node_epoch: u64,
        write_nonce: u64,
        archive_fence: Option<ArchiveFenceRef>,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let new_owner = new_owner.into();
        validate_segment_id(&new_owner)?;
        validate_takeover_fence(self, archive_fence.as_ref())?;
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        for removed in self.replicas.iter().filter(|id| *id != &new_owner) {
            next.standby.insert(removed.clone());
        }
        next.standby.remove(&new_owner);
        cap_standby(&mut next.standby, &self.replicas, &new_owner);
        next.owner.clone_from(&new_owner);
        next.owner_node_epoch = owner_node_epoch;
        next.replicas = BTreeSet::from([new_owner]);
        next.learners.clear();
        next.fresh_members.clear();
        next.degraded = next.tier_profile == TierProfile::Full;
        next.activated = false;
        next.archive_fence = archive_fence;
        next.prev_quorum = carry_prev_quorum(self);
        record_owner_history(
            &mut next.owner_history,
            next_epoch,
            &next.owner,
            next.owner_node_epoch,
        );
        next.validate()?;
        Ok(next)
    }

    /// Returns a same-epoch transition registering `learner` for catch-up before promotion.
    pub fn next_add_learner(
        &self,
        learner: impl Into<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let learner = learner.into();
        validate_segment_id(&learner)?;
        if self.tier_profile != TierProfile::Full {
            return Err(CoordError::InvalidTransition(format!(
                "cannot add learner {learner:?} on {:?} tier profile",
                self.tier_profile
            )));
        }
        if self.replicas.contains(&learner) {
            return Err(CoordError::InvalidTransition(format!(
                "node {learner:?} is already an active replica"
            )));
        }
        if self.learners.contains(&learner) {
            return Err(CoordError::InvalidTransition(format!(
                "node {learner:?} is already a registered learner"
            )));
        }
        if let Some(prev) = &self.prev_quorum
            && prev.replicas.contains(&learner)
        {
            return Err(CoordError::InvalidTransition(format!(
                "cannot add prior-quorum replica {learner:?} as learner while prev_quorum epoch {} is pending activation",
                prev.epoch.0
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.learners.insert(learner);
        next.validate()?;
        Ok(next)
    }

    /// Returns a same-epoch transition removing an unresponsive or superseded `learner`.
    pub fn next_remove_learner(&self, learner: &str, write_nonce: u64) -> Result<Self, CoordError> {
        self.require_active_state()?;
        validate_segment_id(learner)?;
        if !self.learners.contains(learner) {
            return Err(CoordError::InvalidTransition(format!(
                "cannot remove {learner:?}: not in learners"
            )));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.learners.remove(learner);
        next.fresh_members.retain(|m| m.node_id != learner);
        next.validate()?;
        Ok(next)
    }

    /// Returns a promotion regrow transition moving `learner` into `replicas` at `epoch + 1`.
    pub fn next_promote_regrow(&self, learner: &str, write_nonce: u64) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if self.tier_profile != TierProfile::Full {
            return Err(CoordError::InvalidTransition(format!(
                "cannot promote learner {learner:?} on {:?} tier profile",
                self.tier_profile
            )));
        }
        if !self.learners.contains(learner) {
            return Err(CoordError::InvalidTransition(format!(
                "cannot promote {learner:?}: not in learners"
            )));
        }
        if let Some(prev) = &self.prev_quorum
            && prev.replicas.contains(learner)
        {
            return Err(CoordError::InvalidTransition(format!(
                "cannot promote prior-quorum replica {learner:?} while prev_quorum epoch {} is pending activation",
                prev.epoch.0
            )));
        }
        let next_epoch = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_epoch;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.learners.remove(learner);
        next.standby.remove(learner);
        next.fresh_members.retain(|m| m.node_id != learner);
        next.replicas.insert(learner.to_owned());
        next.degraded = next.tier_profile == TierProfile::Full && next.replicas.len() < 2;
        next.activated = false;
        next.archive_fence = None;
        next.prev_quorum = carry_prev_quorum(self);
        record_owner_history(
            &mut next.owner_history,
            next_epoch,
            &next.owner,
            next.owner_node_epoch,
        );
        next.validate()?;
        Ok(next)
    }
}

/// Enforces `A6` archive-fence requirements for taking over `head`.
pub(crate) fn validate_takeover_fence(
    head: &PartitionHead,
    archive_fence: Option<&ArchiveFenceRef>,
) -> Result<(), CoordError> {
    if (head.degraded || head.replicas.len() == 1) && archive_fence.is_none() {
        return Err(CoordError::InvalidTransition(format!(
            "taking over single-replica partition {:?} requires an A6 archive fence for owner {:?}",
            head.partition_id, head.owner
        )));
    }
    if let Some(fence) = archive_fence {
        validate_segment_id(&fence.survivor_node)?;
        if fence.survivor_node != head.owner {
            return Err(CoordError::InvalidTransition(format!(
                "archive fence survivor_node {:?} does not match current owner {:?}",
                fence.survivor_node, head.owner
            )));
        }
    }
    Ok(())
}

fn next_epoch(cur: Epoch) -> Result<Epoch, CoordError> {
    cur.0
        .checked_add(1)
        .map(Epoch)
        .ok_or_else(|| CoordError::InvalidTransition("epoch overflow".to_owned()))
}

fn next_revision(cur: u64) -> Result<u64, CoordError> {
    cur.checked_add(1)
        .ok_or_else(|| CoordError::InvalidTransition("revision overflow".to_owned()))
}

fn carry_prev_quorum(head: &PartitionHead) -> Option<PrevQuorumRef> {
    if head.activated {
        if head.degraded || head.replicas.len() < 2 {
            None
        } else {
            Some(PrevQuorumRef {
                epoch: head.epoch,
                replicas: head.replicas.clone(),
            })
        }
    } else {
        head.prev_quorum.clone()
    }
}

fn cap_standby(standby: &mut BTreeSet<String>, just_removed: &BTreeSet<String>, owner: &str) {
    while standby.len() > MAX_STANDBY {
        let victim = standby
            .iter()
            .find(|id| *id != owner && !just_removed.contains(*id))
            .or_else(|| standby.iter().next())
            .cloned();
        let Some(victim) = victim else {
            break;
        };
        standby.remove(&victim);
    }
}

fn record_owner_history(
    history: &mut BTreeMap<u64, OwnerHistoryEntry>,
    epoch: Epoch,
    owner: &str,
    node_epoch: u64,
) {
    history.insert(
        epoch.0,
        OwnerHistoryEntry::with_node_epoch(epoch, owner, node_epoch),
    );
    while history.len() > MAX_OWNER_HISTORY {
        let Some(&oldest) = history.keys().next() else {
            break;
        };
        history.remove(&oldest);
    }
}
