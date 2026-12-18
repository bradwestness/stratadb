//! Durable coordinates for a create-only fence and shared slot resolution.

use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use super::slot::{PhysicalSlot, read_slot};
use super::{ArchivePartition, ArchiveReadError, FenceError, SegmentFence, segment_path_in};
use crate::coord::{CoordError, PartitionHead, RetentionClass};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct StreamFenceIntent {
    pub(super) node_id: String,
    pub(super) class: RetentionClass,
    pub(super) fence: SegmentFence,
}

impl StreamFenceIntent {
    pub(crate) fn same_slot(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.class == other.class
            && self.fence.fenced_node_epoch == other.fence.fenced_node_epoch
            && self.fence.sequence == other.fence.sequence
    }

    pub(crate) fn targets_owner(&self, head: &PartitionHead) -> bool {
        self.node_id == head.owner && self.fence.fenced_node_epoch == head.owner_node_epoch
    }

    /// Resolves a published intent before its head can be replaced. A confirmed segment
    /// also consumes the create precondition, including for a delayed original request.
    pub(crate) async fn finish(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
    ) -> Result<bool, CoordError> {
        let partition = ArchivePartition::parse(&head.partition_id)
            .ok_or_else(|| CoordError::Codec("invalid archive fence partition".into()))?;
        let path = segment_path_in(
            Some(&partition),
            head.generation,
            self.class,
            &self.node_id,
            self.fence.fenced_node_epoch,
            self.fence.sequence,
        )
        .map_err(|err| CoordError::Codec(err.to_string()))?;
        self.finish_slot(store, &path).await
    }

    async fn finish_slot(
        &self,
        store: &impl ObjectStore,
        path: &ObjectPath,
    ) -> Result<bool, CoordError> {
        let mut slot = read_slot(
            store,
            path,
            self.fence.fenced_node_epoch,
            self.fence.sequence,
        )
        .await
        .map_err(|err| match err {
            ArchiveReadError::Store(err) => CoordError::from(err),
            other => CoordError::Codec(other.to_string()),
        })?;
        if matches!(slot, PhysicalSlot::Missing) {
            (slot, _) =
                create_or_resolve(store, path, self.fence)
                    .await
                    .map_err(|err| match err {
                        FenceError::Store(err) | FenceError::Read(ArchiveReadError::Store(err)) => {
                            CoordError::from(err)
                        }
                        other => CoordError::Codec(other.to_string()),
                    })?;
        }
        match slot {
            PhysicalSlot::Missing => Err(CoordError::AmbiguousWrite(format!(
                "archive fence slot {path} is still unconfirmed"
            ))),
            PhysicalSlot::Fence(_) => Ok(true),
            PhysicalSlot::Segment(_) => Ok(false),
        }
    }
}

pub(super) async fn create_or_resolve(
    store: &impl ObjectStore,
    path: &ObjectPath,
    fence: SegmentFence,
) -> Result<(PhysicalSlot, bool), FenceError> {
    match store.put(path, fence.encode()?, PutMode::Create).await {
        Ok(_) => Ok((PhysicalSlot::Fence(fence), false)),
        Err(
            err @ (StoreError::AlreadyExists(_)
            | StoreError::Precondition(_)
            | StoreError::Indeterminate(_)),
        ) => {
            let slot = read_slot(store, path, fence.fenced_node_epoch, fence.sequence).await?;
            let unconfirmed_write = matches!(err, StoreError::Indeterminate(_))
                && matches!(slot, PhysicalSlot::Missing);
            Ok((slot, unconfirmed_write))
        }
        Err(err) => Err(err.into()),
    }
}
