//! The irreversible switch from dual writes to the protected shared A5 archive.

use std::num::NonZeroU64;

use strata_substrate::{Epoch, LogPoint};

use crate::coord::{A5ArchiveMode, OwnerHistoryEntry, PartitionState, TierProfile};

use super::{CoordError, PartitionHead, next_revision};

impl PartitionHead {
    /// Whether this degraded partition requires the shared archive as its A5 commit path.
    #[must_use]
    pub const fn uses_shared_a5(&self) -> bool {
        self.degraded && self.shared_a5_since_epoch.is_some()
    }

    /// Identifies the quorum epoch whose retained barrier can admit an earlier shared cut,
    /// including when an unactivated shrink still carries the prior quorum.
    #[must_use]
    pub fn shared_quorum_replay_epoch(&self, base: LogPoint) -> Option<Epoch> {
        if self.sealed_recovery_required
            || self.shared_a5_since_epoch.is_none()
            || self.state != PartitionState::Active
            || self.tier_profile != TierProfile::Full
        {
            return None;
        }
        if self.activated {
            if self.degraded {
                return None;
            }
            return self
                .owner_history
                .get(&self.epoch.0)
                .and_then(|entry| entry.first_position)
                .filter(|position| *position > base.position)
                .map(|_| self.epoch);
        }
        self.prev_quorum
            .as_ref()
            .filter(|prior| prior.replicas.contains(&self.owner) && prior.epoch > base.epoch)
            .map(|prior| prior.epoch)
    }

    /// Whether a new boot must recover an A5 prefix through protected seals.
    #[must_use]
    pub fn requires_protected_a5_recovery(&self) -> bool {
        self.shared_a5_since_epoch.is_some()
            && self.prev_quorum.is_none()
            && (self.degraded || self.pending_archive_next_seq() > 1)
    }

    pub(crate) fn validate_shared_a5(&self) -> Result<(), CoordError> {
        for entry in self.owner_history.values() {
            self.validate_a5_history_mode(entry)?;
        }
        if self.shared_a5_since_epoch.is_some_and(|first| {
            first.get() > self.epoch.0 || self.tier_profile != TierProfile::Full
        }) || (self.uses_shared_a5()
            && self.activated
            && self.a5_archive_mode() != A5ArchiveMode::Shared)
        {
            return Err(CoordError::Codec("invalid shared archive cutover".into()));
        }
        Ok(())
    }

    pub(crate) fn validate_a5_history_mode(
        &self,
        entry: &OwnerHistoryEntry,
    ) -> Result<(), CoordError> {
        let after_cutover = self
            .shared_a5_since_epoch
            .is_some_and(|first| entry.partition_epoch.0 >= first.get());
        match (after_cutover, entry.a5_archive_mode) {
            (true, A5ArchiveMode::Shared)
            | (false, A5ArchiveMode::Staged)
            | (_, A5ArchiveMode::Legacy) => Ok(()),
            _ => Err(CoordError::Codec(
                "A5 history disagrees with shared archive cutover".into(),
            )),
        }
    }

    pub(crate) fn allows_a5_promotion(
        &self,
        next: &Self,
        entry: &OwnerHistoryEntry,
        proposed: &OwnerHistoryEntry,
    ) -> bool {
        let mut shared = entry.clone();
        shared.a5_archive_mode = A5ArchiveMode::Shared;
        self.shared_a5_since_epoch.is_none()
            && next.shared_a5_since_epoch == NonZeroU64::new(self.epoch.0)
            && entry.a5_archive_mode == A5ArchiveMode::Staged
            && *proposed == shared
    }

    pub(crate) fn next_enable_shared_a5(&self, nonce: u64) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if !self.degraded || !self.activated || self.a5_archive_mode() != A5ArchiveMode::Staged {
            return Err(CoordError::InvalidTransition(
                "shared archive cutover requires an activated staged RF-1 owner".into(),
            ));
        }
        let mut next = self.clone();
        let entry = next.owner_history.get_mut(&next.epoch.0).ok_or_else(|| {
            CoordError::InvalidTransition(
                "shared archive cutover needs current owner history".into(),
            )
        })?;
        entry.a5_archive_mode = A5ArchiveMode::Shared;
        next.shared_a5_since_epoch = NonZeroU64::new(next.epoch.0);
        next.revision = next_revision(self.revision)?;
        next.write_nonce = nonce;
        next.validate()?;
        Ok(next)
    }

    pub(crate) fn validate_shared_a5_transition(&self, next: &Self) -> Result<(), CoordError> {
        if self.shared_a5_since_epoch != next.shared_a5_since_epoch {
            if self.shared_a5_since_epoch.is_none()
                && *next == self.next_enable_shared_a5(next.write_nonce)?
            {
                return Ok(());
            }
            return Err(CoordError::InvalidTransition(
                "cannot change the shared archive cutover".into(),
            ));
        }
        if self.requires_protected_a5_recovery()
            && next.epoch > self.epoch
            && !next.sealed_recovery_required
            && !self.allows_shared_regrow(next)
            && !self.allows_shared_regrow_fallback(next)
        {
            return Err(CoordError::SealedRecoveryRequired { epoch: self.epoch });
        }
        Ok(())
    }

    fn allows_shared_regrow(&self, next: &Self) -> bool {
        self.degraded
            && self.activated
            && !next.degraded
            && next
                .replicas
                .difference(&self.replicas)
                .next()
                .is_some_and(|learner| {
                    self.next_promote_regrow(learner, next.write_nonce)
                        .is_ok_and(|regrow| regrow == *next)
                })
    }

    fn allows_shared_regrow_fallback(&self, next: &Self) -> bool {
        self.shared_regrow_watermark().is_some()
            && self
                .next_shrink_degraded(&self.owner, next.write_nonce)
                .is_ok_and(|fallback| fallback == *next)
    }

    pub(crate) fn shared_regrow_watermark(&self) -> Option<LogPoint> {
        if self.activated || self.replicas.len() != 2 || !self.requires_protected_a5_recovery() {
            return None;
        }
        let previous = self.owner_history.get(&self.epoch.0.checked_sub(1)?)?;
        let position = previous.last_position?;
        (previous.a5_archive_mode == A5ArchiveMode::Shared
            && previous.node_id == self.owner
            && previous.node_epoch == self.owner_node_epoch
            && previous.node_epoch != 0
            && position.0.checked_add(1) == Some(self.pending_archive_next_seq()))
        .then_some(LogPoint {
            epoch: previous.partition_epoch,
            position,
        })
    }

    pub(crate) fn is_pending_shared_regrow_fallback(&self) -> bool {
        self.uses_shared_a5()
            && !self.activated
            && !self.sealed_recovery_required
            && self.prev_quorum.is_none()
            && self.owner_node_epoch != 0
            && self.pending_archive_next_seq() > 1
    }
}
