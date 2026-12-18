//! Ownership transitions for restarting a stamped node.

use std::num::NonZeroU64;

use super::{CoordError, PartitionHead, carry_prev_quorum, next_epoch, next_revision};

impl PartitionHead {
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
        self.restart_owner(node_epoch, write_nonce)
    }

    pub(crate) fn next_restart_unactivated_owner(
        &self,
        node_epoch: NonZeroU64,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        self.require_active_state()?;
        if self.sealed_recovery_required {
            return Err(CoordError::SealedRecoveryRequired { epoch: self.epoch });
        }
        if self.activated || self.owner_node_epoch == 0 {
            return Err(CoordError::InvalidTransition(
                "resuming an unactivated claim requires a newer boot incarnation".into(),
            ));
        }
        self.restart_owner(node_epoch, write_nonce)
    }

    fn restart_owner(&self, node_epoch: NonZeroU64, write_nonce: u64) -> Result<Self, CoordError> {
        if node_epoch.get() <= self.owner_node_epoch {
            return Err(CoordError::InvalidTransition(
                "owner restart requires a newer boot incarnation".into(),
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
}
