//! Verifies the active head and local boot for a manifest writer.

use strata_substrate::{Env, Epoch};

use crate::coord::{
    PartitionHead, PartitionState, head_store::load_head_with_mode, liveness::current_boot_token,
};
use crate::object_io::MetadataIo;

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
        mode: MetadataIo,
    ) -> Result<(), ManifestError> {
        let (head, _) =
            load_head_with_mode(env.primary_store(), scope.partition_id(), mode).await?;
        let boot = env
            .local_node_epoch(&head.owner)
            .filter(|boot| boot.get() == head.owner_node_epoch)
            .filter(|_| head.generation == scope.generation().get() && self.matches(&head))
            .ok_or(ManifestError::Fenced(self.epoch))?;
        current_boot_token(env.primary_store(), &head.owner, boot.get(), mode).await?;
        Ok(())
    }

    pub(super) async fn register(
        &self,
        env: &impl Env,
        scope: &ManifestScope,
        mode: MetadataIo,
    ) -> Result<(), ManifestError> {
        boot_fence::register(
            env.primary_store(),
            &self.owner,
            self.boot,
            scope,
            self.epoch,
            mode,
        )
        .await?;
        Ok(())
    }
}
