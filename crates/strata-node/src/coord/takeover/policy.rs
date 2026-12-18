//! Resume and successor rules for each takeover mode.

use strata_substrate::Epoch;

use super::{ArchiveFenceRef, CoordError, PartitionHead};

pub(crate) enum PrecheckFence {
    Deferred { sealed: bool },
    Static(Option<ArchiveFenceRef>),
}

impl PrecheckFence {
    fn sealed(&self) -> bool {
        matches!(self, Self::Deferred { sealed: true })
    }

    pub(super) fn require_compatible_claim(&self, head: &PartitionHead) -> Result<(), CoordError> {
        if head.sealed_recovery_required && !self.sealed() {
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
        head.activated && intact_barrier(head.epoch).await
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
