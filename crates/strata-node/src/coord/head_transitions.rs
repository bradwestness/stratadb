//! Pure state-transition methods for [`PartitionHead`]: activation, RF shrink,
//! takeover, learner registration/removal, and promotion regrow.

use std::collections::BTreeSet;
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
        self.activate(write_nonce, barrier_pos, None, false)
    }

    pub(crate) fn next_activate_with_node_epoch(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
        node_epoch: Option<NonZeroU64>,
    ) -> Result<Self, CoordError> {
        self.activate(write_nonce, barrier_pos, node_epoch, self.degraded)
    }

    fn activate(
        &self,
        write_nonce: u64,
        barrier_pos: Option<LogPosition>,
        node_epoch: Option<NonZeroU64>,
        track_a5: bool,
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
            if track_a5 {
                entry.last_position = Some(pos);
            }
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
        next.archive_fence = self.carry_archive_fence()?;
        next.prev_quorum = carry_prev_quorum(self);
        Self::record_successor(&mut next);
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
        next.archive_fence = self.carry_archive_fence()?;
        next.prev_quorum = carry_prev_quorum(self);
        Self::record_successor(&mut next);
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
        mut archive_fence: Option<ArchiveFenceRef>,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        let new_owner = new_owner.into();
        validate_segment_id(&new_owner)?;
        validate_takeover_fence(self, archive_fence.as_ref())?;
        let carried_fence = self.carry_archive_fence()?;
        if let (Some(fence), Some(carried)) = (&mut archive_fence, &carried_fence) {
            fence.next_seq = fence.next_seq.max(carried.next_seq);
        }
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
        next.archive_fence = archive_fence.or(carried_fence);
        next.prev_quorum = carry_prev_quorum(self);
        Self::record_successor(&mut next);
        next.validate()?;
        Ok(next)
    }

    pub(crate) fn pending_archive_next_seq(&self) -> u64 {
        // The A5 watermark is a partition log position. An unactivated claim
        // can change the fence's survivor identity without satisfying that floor.
        self.archive_fence
            .as_ref()
            .filter(|_| !self.activated && self.tier_profile == TierProfile::Full)
            .map_or(0, |fence| fence.next_seq)
    }

    pub(crate) fn acknowledged_a5_position(&self) -> Option<LogPosition> {
        if self.tier_profile != TierProfile::Full || !self.degraded || !self.activated {
            return None;
        }
        let entry = self.owner_history.get(&self.epoch.0)?;
        entry.first_position.and(entry.last_position)
    }

    pub(super) fn carry_archive_fence(&self) -> Result<Option<ArchiveFenceRef>, CoordError> {
        if let Some(position) = self.acknowledged_a5_position() {
            let next_seq = position.0.checked_add(1).ok_or_else(|| {
                CoordError::InvalidTransition("A5 archive watermark overflow".into())
            })?;
            return Ok(Some(ArchiveFenceRef {
                survivor_node: self.owner.clone(),
                next_seq,
            }));
        }
        Ok(self
            .archive_fence
            .as_ref()
            .filter(|_| self.pending_archive_next_seq() > 1)
            .cloned())
    }

    pub(crate) fn next_acknowledge_a5(
        &self,
        write_nonce: u64,
        position: LogPosition,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if self.tier_profile != TierProfile::Full || !self.degraded || !self.activated {
            return Err(CoordError::InvalidTransition(
                "A5 acknowledgement requires an activated full-profile RF-1 owner".into(),
            ));
        }
        let mut next = self.clone();
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        let entry = next
            .owner_history
            .get_mut(&next.epoch.0)
            .ok_or_else(|| CoordError::InvalidTransition("missing A5 owner history".into()))?;
        entry.last_position = Some(position);
        next.validate()?;
        Ok(next)
    }

    pub(crate) fn require_archive_barrier(&self, position: LogPosition) -> Result<(), CoordError> {
        if position.0 < self.pending_archive_next_seq().max(1) {
            return Err(CoordError::InvalidTransition(
                "activation barrier must follow the pending A5 archive watermark".into(),
            ));
        }
        Ok(())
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
        next.archive_fence = self.carry_archive_fence()?;
        next.prev_quorum = carry_prev_quorum(self);
        Self::record_successor(&mut next);
        next.validate()?;
        Ok(next)
    }

    /// Records that this unactivated epoch was superseded. Use only after all
    /// eligible nodes support abandonment in checkpointed owner history.
    /// The head CAS still checks that the predecessor version remains current.
    pub fn record_abandoned_predecessor(&self, successor: &mut Self) -> Result<(), CoordError> {
        if self.activated
            || successor.partition_id != self.partition_id
            || successor.generation != self.generation
            || successor.epoch != next_epoch(self.epoch)?
            || successor.activated
        {
            return Err(CoordError::InvalidTransition(
                "abandonment requires an unactivated predecessor and its successor".into(),
            ));
        }
        let entry = successor
            .owner_history
            .get_mut(&self.epoch.0)
            .ok_or_else(|| {
                CoordError::InvalidTransition("successor is missing its predecessor history".into())
            })?;
        entry.mark_abandoned();
        if !entry.is_abandoned() {
            return Err(CoordError::InvalidTransition(
                "abandoned predecessor has recorded log positions".into(),
            ));
        }
        Ok(())
    }

    fn record_successor(next: &mut Self) {
        next.owner_history.insert(
            next.epoch.0,
            OwnerHistoryEntry::with_node_epoch(next.epoch, &next.owner, next.owner_node_epoch),
        );
        while next.owner_history.len() > MAX_OWNER_HISTORY {
            next.owner_history.pop_first();
        }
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
