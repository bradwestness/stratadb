//! Small snapshot of the activated journal prefix applied by the document store.

use std::collections::BTreeMap;
use std::sync::Arc;

use strata_substrate::{Epoch, LogPosition, LogReplayBase};
use tokio::sync::{Mutex, watch};

use crate::TierProfile;
use crate::coord::{OwnerHistoryEntry, RetentionClass};
use crate::repl::ReplError;

use super::{JournalUploadQueue, PartitionDocumentStore};

/// The full-profile owner state needed to source archive frames independently of mutations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchivePrefix {
    pub partition_id: Arc<str>,
    pub generation: u64,
    pub retention_class: RetentionClass,
    pub node_id: Arc<str>,
    pub node_epoch: u64,
    pub epoch: Epoch,
    pub barrier: LogPosition,
    pub applied: LogPosition,
    pub owner_history: Arc<BTreeMap<u64, OwnerHistoryEntry>>,
}

impl ArchivePrefix {
    fn capture(store: &PartitionDocumentStore, previous: Option<&Self>) -> Option<Self> {
        let owner = store.owner();
        let head = owner.head();
        if owner.is_stepped_down() || !head.activated || head.tier_profile != TierProfile::Full {
            return None;
        }
        let history = head.owner_history.get(&head.epoch.0)?;
        if !history.authorizes_upload(&head.owner, head.owner_node_epoch) {
            return None;
        }
        let partition_id = previous
            .filter(|prefix| *prefix.partition_id == head.partition_id)
            .map_or_else(
                || Arc::from(head.partition_id.as_str()),
                |prefix| Arc::clone(&prefix.partition_id),
            );
        let node_id = previous
            .filter(|prefix| *prefix.node_id == head.owner)
            .map_or_else(
                || Arc::from(head.owner.as_str()),
                |prefix| Arc::clone(&prefix.node_id),
            );
        let owner_history = previous
            .filter(|prefix| *prefix.owner_history == head.owner_history)
            .map_or_else(
                || Arc::new(head.owner_history.clone()),
                |prefix| Arc::clone(&prefix.owner_history),
            );
        Some(Self {
            partition_id,
            generation: head.generation,
            retention_class: head.retention_class,
            node_id,
            node_epoch: head.owner_node_epoch,
            epoch: head.epoch,
            barrier: history.first_position?,
            applied: store.applied_position().min(owner.commit_index()),
            owner_history,
        })
    }
}

impl PartitionDocumentStore {
    /// Returns the archived cut whose replay context was verified during owner recovery.
    ///
    /// The context publisher established archive coverage before committing the cut.
    /// The uploader must check that this remains the local replay base before using it.
    #[must_use]
    pub const fn recovered_archive_base(&self) -> Option<&LogReplayBase> {
        self.recovered_archive_base.as_ref()
    }

    /// Requires shared segment confirmation for subsequent degraded commits and shrinks.
    ///
    /// # Errors
    /// Fails if the local replica cannot retain the activation barrier for staging.
    pub async fn attach_staged_archive(
        &mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<(), ReplError> {
        self.owner.attach_staged_archive(queue).await
    }

    /// Enables shared-only A5 with the partition owner's protected staged uploader.
    ///
    /// # Errors
    /// Fails if the local replica cannot retain the activation barrier for staging.
    pub async fn attach_shared_a5_archive(
        &mut self,
        queue: Arc<Mutex<JournalUploadQueue>>,
    ) -> Result<(), ReplError> {
        self.owner.attach_shared_a5_archive(queue).await
    }

    /// Subscribes to applied activation snapshots. Readers must still check the replica promise.
    #[must_use]
    pub fn subscribe_archive_prefix(&self) -> watch::Receiver<Option<ArchivePrefix>> {
        self.archive_prefix.subscribe()
    }

    pub(super) fn publish_archive_prefix(&self) {
        self.archive_prefix.send_if_modified(|current| {
            let prefix = ArchivePrefix::capture(self, current.as_ref());
            if *current == prefix {
                return false;
            }
            *current = prefix;
            true
        });
    }
}
