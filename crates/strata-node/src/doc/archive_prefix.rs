//! Small snapshot of the activated journal prefix applied by the document store.

use strata_substrate::{Epoch, LogPosition};
use tokio::sync::watch;

use crate::TierProfile;
use crate::coord::RetentionClass;

use super::PartitionDocumentStore;

/// The full-profile owner state needed to source archive frames independently of mutations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArchivePrefix {
    pub generation: u64,
    pub retention_class: RetentionClass,
    pub node_epoch: u64,
    pub epoch: Epoch,
    pub barrier: LogPosition,
    pub applied: LogPosition,
}

impl ArchivePrefix {
    fn capture(store: &PartitionDocumentStore) -> Option<Self> {
        let owner = store.owner();
        let head = owner.head();
        if owner.is_stepped_down() || !head.activated || head.tier_profile != TierProfile::Full {
            return None;
        }
        let history = head.owner_history.get(&head.epoch.0)?;
        if !history.authorizes_upload(&head.owner, history.node_epoch) {
            return None;
        }
        Some(Self {
            generation: head.generation,
            retention_class: head.retention_class,
            node_epoch: history.node_epoch,
            epoch: head.epoch,
            barrier: history.first_position?,
            applied: store.applied_position().min(owner.commit_index()),
        })
    }
}

impl PartitionDocumentStore {
    /// Subscribes to applied activation snapshots. Readers must still check the replica promise.
    #[must_use]
    pub fn subscribe_archive_prefix(&self) -> watch::Receiver<Option<ArchivePrefix>> {
        self.archive_prefix.subscribe()
    }

    pub(super) fn publish_archive_prefix(&self) {
        let prefix = ArchivePrefix::capture(self);
        self.archive_prefix.send_if_modified(|current| {
            let changed = *current != prefix;
            *current = prefix;
            changed
        });
    }
}
