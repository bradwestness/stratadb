//! Graceful partition ownership handoff transition for [`PartitionHead`].

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use crate::coord::error::{CoordError, validate_segment_id};
use crate::coord::head::PartitionHead;
use crate::coord::metadata::TierProfile;

use super::{carry_prev_quorum, next_epoch, next_revision};

impl PartitionHead {
    /// Returns an `epoch + 1` ownership transfer to an active replica `target_owner` in
    /// `self.replicas`, preserving membership and key range for graceful partition handoff.
    pub fn next_handoff(
        &self,
        target_owner: impl Into<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if !self.activated {
            return Err(CoordError::InvalidTransition(
                "cannot hand off an unactivated partition epoch".to_owned(),
            ));
        }
        let target_owner = target_owner.into();
        if target_owner == self.owner {
            return Err(CoordError::InvalidTransition(format!(
                "handoff target {target_owner:?} is already the active owner"
            )));
        }
        if !self.replicas.contains(&target_owner) {
            return Err(CoordError::InvalidTransition(format!(
                "handoff target {target_owner:?} is not an active replica"
            )));
        }
        let next_ep = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_ep;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.owner = target_owner;
        next.owner_node_epoch = 0;
        next.activated = false;
        next.archive_fence = self.carry_archive_fence()?;
        next.prev_quorum = carry_prev_quorum(self);
        self.record_successor(&mut next)?;
        next.validate()?;
        Ok(next)
    }

    /// Returns a cooperative, owner-initiated `epoch + 1` ownership transfer for a stateless
    /// `object` or `memory-object` partition after the current owner has folded its dirty overlay
    /// to SST and fenced itself locally.
    ///
    /// Records `folded_handoff_epoch = max(prev, self.epoch)` so later involuntary takeovers skip
    /// `STFN`-fencing the cooperatively folded source incarnation's shared canonical stream.
    pub fn next_stateless_handoff(
        &self,
        target_owner: impl Into<String>,
        target_node_epoch: NonZeroU64,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if !matches!(
            self.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) {
            return Err(CoordError::InvalidTransition(format!(
                "stateless handoff requires Object or MemoryObject profile, got {:?}",
                self.tier_profile
            )));
        }
        if !self.activated {
            return Err(CoordError::InvalidTransition(
                "cannot hand off an unactivated stateless partition epoch".to_owned(),
            ));
        }
        let target_owner = target_owner.into();
        validate_segment_id(&target_owner)?;
        if target_owner == self.owner {
            return Err(CoordError::InvalidTransition(format!(
                "handoff target {target_owner:?} is already the active owner"
            )));
        }
        let next_ep = next_epoch(self.epoch)?;
        let mut next = self.clone();
        next.epoch = next_ep;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.owner.clone_from(&target_owner);
        next.owner_node_epoch = target_node_epoch.get();
        next.replicas = BTreeSet::from([target_owner.clone()]);
        next.standby.remove(&target_owner);
        next.followers.retain(|f| f != &target_owner);
        next.learners.clear();
        next.fresh_members.clear();
        next.degraded = false;
        next.activated = false;
        next.archive_fence = None;
        next.prev_quorum = None;
        next.folded_handoff_epoch = Some(
            self.folded_handoff_epoch
                .map_or(self.epoch, |prev| prev.max(self.epoch)),
        );
        self.record_successor(&mut next)?;
        next.validate()?;
        Ok(next)
    }
}
