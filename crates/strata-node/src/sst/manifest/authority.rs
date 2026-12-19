//! Verifies the active head and local boot for a manifest writer.

use strata_substrate::{Env, Epoch};

use crate::coord::{PartitionHead, PartitionState, liveness::require_current_boot, load_head};

use super::{ManifestError, ManifestScope, boot_fence};

pub(super) struct OwnerStamp {
    pub(super) epoch: Epoch,
    owner: String,
    boot: u64,
    generation: u64,
    partition_id: String,
}

impl OwnerStamp {
    pub(super) fn new(head: &PartitionHead) -> Self {
        Self {
            epoch: head.epoch,
            owner: head.owner.clone(),
            boot: head.owner_node_epoch,
            generation: head.generation,
            partition_id: head.partition_id.clone(),
        }
    }

    fn matches(&self, head: &PartitionHead) -> bool {
        head.state == PartitionState::Active
            && head.activated
            && head.epoch == self.epoch
            && head.owner == self.owner
            && head.owner_node_epoch == self.boot
            && head.generation == self.generation
            && head.partition_id == self.partition_id
    }
    pub(super) async fn verify(
        &self,
        env: &impl Env,
        scope: &ManifestScope,
    ) -> Result<(), ManifestError> {
        let (head, _) = load_head(env.primary_store(), scope.partition_id()).await?;
        let boot = env
            .local_node_epoch(&head.owner)
            .filter(|boot| boot.get() == head.owner_node_epoch)
            .filter(|_| head.generation == scope.generation().get() && self.matches(&head))
            .ok_or(ManifestError::Fenced(self.epoch))?;
        require_current_boot(env.primary_store(), &head.owner, boot).await?;
        Ok(())
    }

    pub(super) async fn register(
        &self,
        env: &impl Env,
        scope: &ManifestScope,
    ) -> Result<(), ManifestError> {
        boot_fence::register(
            env.primary_store(),
            &self.owner,
            self.boot,
            scope,
            self.epoch,
        )
        .await?;
        Ok(())
    }
}
