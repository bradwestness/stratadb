//! [`PartitionHead`] transition for in-place tier-profile migration (`R1`, `specs/protocol.md` §6.4).

use std::collections::BTreeSet;

use crate::coord::error::{CoordError, validate_segment_id};
use crate::coord::head::PartitionHead;
use crate::coord::metadata::TierProfile;

use super::{carry_prev_quorum, next_epoch, next_revision};

impl PartitionHead {
    /// Returns an unactivated successor head at `epoch + 1` migrating this partition in-place
    /// to `target_profile` while preserving its `partition_id`, `generation`, and key `range`.
    ///
    /// Callers must have already committed [`crate::repl::LogRecord::ProfileSeal`] and folded
    /// committed state through the seal position before publishing this CAS transition (`R1`).
    #[allow(clippy::too_many_arguments)]
    pub fn next_switch_profile(
        &self,
        target_profile: TierProfile,
        target_rf: u8,
        new_owner: impl Into<String>,
        owner_node_epoch: u64,
        new_replicas: BTreeSet<String>,
        followers: Vec<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if target_profile == self.tier_profile {
            return Err(CoordError::InvalidTransition(format!(
                "partition {:?} is already on tier profile {target_profile:?}",
                self.partition_id
            )));
        }
        if !(1..=3).contains(&target_rf) {
            return Err(CoordError::InvalidTransition(format!(
                "invalid target_rf {target_rf} for profile switch"
            )));
        }
        let new_owner = new_owner.into();
        validate_segment_id(&new_owner)?;
        validate_target_replicas(target_profile, &new_owner, &new_replicas, &followers)?;

        let mut next = self.clone();
        next.epoch = next_epoch(self.epoch)?;
        next.revision = next_revision(self.revision)?;
        next.write_nonce = write_nonce;
        next.tier_profile = target_profile;
        next.target_rf = match target_profile {
            TierProfile::Object | TierProfile::MemoryObject => 1,
            TierProfile::Full => target_rf,
        };
        next.owner = new_owner;
        next.owner_node_epoch = owner_node_epoch;
        next.degraded = target_profile == TierProfile::Full && new_replicas.len() == 1;
        next.replicas = new_replicas;
        next.learners.clear();
        next.standby.clear();
        next.fresh_members.clear();
        next.followers = if target_profile == TierProfile::MemoryObject {
            followers
        } else {
            Vec::new()
        };
        next.activated = false;
        next.archive_fence = if target_profile == TierProfile::Full {
            self.carry_archive_fence()?
        } else {
            None
        };
        next.prev_quorum = carry_prev_quorum(self);
        self.record_successor(&mut next)?;
        next.validate()?;
        Ok(next)
    }
}

fn validate_target_replicas(
    target_profile: TierProfile,
    new_owner: &str,
    new_replicas: &BTreeSet<String>,
    followers: &[String],
) -> Result<(), CoordError> {
    if !new_replicas.contains(new_owner) {
        return Err(CoordError::InvalidTransition(format!(
            "profile switch owner {new_owner:?} must be in replicas"
        )));
    }
    if matches!(
        target_profile,
        TierProfile::Object | TierProfile::MemoryObject
    ) && new_replicas.len() != 1
    {
        return Err(CoordError::InvalidTransition(format!(
            "stateless profile {target_profile:?} requires exactly 1 replica, got {}",
            new_replicas.len()
        )));
    }
    if target_profile != TierProfile::MemoryObject && !followers.is_empty() {
        return Err(CoordError::InvalidTransition(format!(
            "warm followers are only valid for memory-object profile, got {target_profile:?}"
        )));
    }
    Ok(())
}
