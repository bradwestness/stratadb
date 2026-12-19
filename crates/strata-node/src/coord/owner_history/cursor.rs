//! Validated, newest-to-oldest traversal of immutable owner-history checkpoints.

use strata_substrate::{Epoch, LogPosition, ObjectPath, ObjectStore};

use crate::object_io::MetadataIo;

use super::{
    Checkpoint, CoordError, OwnerHistoryEntry, PartitionHead, checkpoint_epoch, coord_read_range,
    validate_checkpoint_ref,
};

/// Walks one head snapshot's immutable checkpoints from newest to oldest.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct OwnerHistoryCursor {
    next: Option<ObjectPath>,
    earliest_activation: Option<LogPosition>,
}

impl OwnerHistoryCursor {
    pub(crate) fn new(head: &PartitionHead) -> Result<Self, CoordError> {
        validate_checkpoint_ref(head)?;
        Ok(Self {
            next: head.history_checkpoint.clone(),
            earliest_activation: validate_activation_order(
                head.owner_history.values().rev(),
                None,
            )?,
        })
    }

    /// Reads one checkpoint if it may contain the requested epoch or a newer one.
    /// A failed read leaves the cursor at the same checkpoint.
    pub(crate) async fn read_through<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        epoch: Epoch,
    ) -> Result<Option<Vec<OwnerHistoryEntry>>, CoordError> {
        self.read_through_with_mode(store, head, epoch, MetadataIo::Direct)
            .await
    }

    pub(crate) async fn read_through_with_mode<S: ObjectStore>(
        &mut self,
        store: &S,
        head: &PartitionHead,
        epoch: Epoch,
        mode: MetadataIo,
    ) -> Result<Option<Vec<OwnerHistoryEntry>>, CoordError> {
        let Some(path) = &self.next else {
            return Ok(None);
        };
        let latest = checkpoint_epoch(head, path)?;
        if latest < epoch {
            return Ok(None);
        }
        let object = mode.get(store, path, Some(coord_read_range())).await?;
        let checkpoint = Checkpoint::decode(&object.bytes, head, latest)?.payload;
        self.earliest_activation =
            validate_activation_order(checkpoint.entries.iter().rev(), self.earliest_activation)?;
        self.next = checkpoint.previous;
        Ok(Some(checkpoint.entries))
    }
}

// Each page is visited from newest to oldest. Carry the last recorded position
// across pages, including those that contain only epochs without activation evidence.
fn validate_activation_order<'a>(
    entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
    mut newer: Option<LogPosition>,
) -> Result<Option<LogPosition>, CoordError> {
    for older in entries.filter_map(|entry| entry.first_position) {
        if let Some(newer) = newer
            && older >= newer
        {
            return Err(CoordError::Codec(format!(
                "owner history activation positions must increase with epoch ({} >= {})",
                older.0, newer.0
            )));
        }
        newer = Some(older);
    }
    Ok(newer)
}
