//! Ownership transitions for restarting a stamped node.

use std::collections::BTreeSet;
use std::num::NonZeroU64;

use strata_substrate::{Epoch, ObjectStore};

use super::{CoordError, PartitionHead, carry_prev_quorum, next_epoch, next_revision};
use crate::coord::{OwnerHistoryCursor, OwnerHistoryEntry, TierProfile};

impl PartitionHead {
    /// Returns explicitly abandoned claims after the last recorded activation.
    pub(crate) async fn abandoned_since_activation(
        &self,
        store: &impl ObjectStore,
    ) -> Result<BTreeSet<Epoch>, CoordError> {
        let mut epochs = BTreeSet::new();
        if collect_abandoned(self.owner_history.values().rev(), &mut epochs) {
            return Ok(epochs);
        }
        let mut cursor = OwnerHistoryCursor::new(self)?;
        while let Some(entries) = cursor.read_through(store, self, Epoch(1)).await? {
            if collect_abandoned(entries.iter().rev(), &mut epochs) {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(epochs)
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
        let mut next = self.restart_owner(node_epoch, write_nonce)?;
        if self.shared_a5_since_epoch.is_none()
            && self.degraded
            && self.tier_profile == TierProfile::Full
            && self.prev_quorum.is_none()
            && self.archive_fence.is_some()
            && self
                .owner_history
                .get(&self.epoch.0)
                .is_some_and(|entry| entry.last_position.is_none())
        {
            // The same CAS proves the old boot never activated this epoch.
            self.record_abandoned_predecessor(&mut next)?;
        }
        Ok(next)
    }

    fn restart_owner(&self, node_epoch: NonZeroU64, write_nonce: u64) -> Result<Self, CoordError> {
        if self.requires_protected_a5_recovery() {
            return Err(CoordError::SealedRecoveryRequired { epoch: self.epoch });
        }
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
        self.record_successor(&mut next)?;
        next.validate()?;
        Ok(next)
    }
}

fn collect_abandoned<'a>(
    newest_first: impl Iterator<Item = &'a OwnerHistoryEntry>,
    epochs: &mut BTreeSet<Epoch>,
) -> bool {
    for entry in newest_first {
        if entry.first_position.is_some() {
            return true;
        }
        if entry.is_abandoned() {
            epochs.insert(entry.partition_epoch);
        }
    }
    false
}
