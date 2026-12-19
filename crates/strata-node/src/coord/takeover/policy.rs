//! Resume and successor rules for each takeover mode.

use strata_substrate::{Epoch, VersionToken};

use super::{ArchiveFenceRef, CoordError, PartitionHead};
use crate::coord::head::validate_takeover_fence;

pub(crate) enum PrecheckFence<'a> {
    Deferred,
    Sealed(&'a VersionToken),
    Static(Option<ArchiveFenceRef>),
}

impl PrecheckFence<'_> {
    pub(super) fn sealed(&self) -> bool {
        matches!(self, Self::Sealed(_))
    }

    pub(super) fn validate_initial_fence(&self, head: &PartitionHead) -> Result<(), CoordError> {
        if let Self::Static(fence) = self {
            validate_takeover_fence(head, fence.as_ref())?;
        }
        Ok(())
    }

    pub(super) fn verify_token(&self, token: &VersionToken) -> Result<(), CoordError> {
        if let Self::Sealed(expected) = self
            && *expected != token
        {
            return Err(CoordError::SealedPlanHeadChanged);
        }
        Ok(())
    }

    pub(super) fn verify_head(
        &self,
        head: &PartitionHead,
        token: &VersionToken,
    ) -> Result<(), CoordError> {
        self.verify_token(token)?;
        head.require_active_state()?;
        if (head.sealed_recovery_required || head.requires_protected_a5_recovery())
            && !self.sealed()
        {
            return Err(CoordError::SealedRecoveryRequired { epoch: head.epoch });
        }
        Ok(())
    }

    pub(super) async fn can_resume(
        &self,
        head: &PartitionHead,
        node_id: &str,
        boot: u64,
        intact_barrier: &impl AsyncFn(Epoch) -> bool,
    ) -> bool {
        if head.owner != node_id {
            return false;
        }
        if !self.sealed() || head.owner_node_epoch == boot {
            return true;
        }
        !head.requires_protected_a5_recovery() && head.activated && intact_barrier(head.epoch).await
    }

    fn abandons(&self, head: &PartitionHead) -> bool {
        self.sealed() && !head.activated
    }

    pub(super) fn propose_successor(
        &self,
        head: &PartitionHead,
        node_id: &str,
        boot: u64,
        nonce: u64,
        archive_fence: Option<ArchiveFenceRef>,
    ) -> Result<PartitionHead, CoordError> {
        let mut next = head.next_takeover_with_node_epoch(node_id, boot, nonce, archive_fence)?;
        next.sealed_recovery_required = self.sealed();
        if self.abandons(head) {
            head.record_abandoned_predecessor(&mut next)?;
        }
        Ok(next)
    }
}
