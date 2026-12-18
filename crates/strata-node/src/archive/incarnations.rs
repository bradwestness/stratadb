//! Prior activation evidence for archive restart discovery.

use std::collections::BTreeMap;

use strata_substrate::{Epoch, ObjectStore};

use crate::coord::{CoordError, OwnerHistoryCursor, OwnerHistoryEntry, PartitionHead};

const MAX_INCARNATIONS: usize = 64;
const MAX_CHECKPOINTS: usize = 64;

/// A node incarnation that activated the partition.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ArchiveIncarnation {
    pub node_id: String,
    pub node_epoch: u64,
}

/// Returns recent prior activated incarnations in order of observed activation.
///
/// The caller may upload any unverified prefix. This advisory search examines at
/// most 64 checkpoints and retains up to 64 incarnations.
pub async fn prior_archive_incarnations(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<Vec<ArchiveIncarnation>, CoordError> {
    let mut history = OwnerHistoryCursor::new(head)?;
    let mut found = BTreeMap::new();
    collect(head, head.owner_history.values().rev(), &mut found);
    for _ in 0..MAX_CHECKPOINTS {
        if found.len() == MAX_INCARNATIONS {
            break;
        }
        let Some(entries) = history.read_through(store, head, Epoch(1)).await? else {
            break;
        };
        collect(head, entries.iter().rev(), &mut found);
    }
    let mut ordered: Vec<_> = found.into_iter().collect();
    ordered.sort_by_key(|(_, epoch)| *epoch);
    Ok(ordered
        .into_iter()
        .map(|(incarnation, _)| incarnation)
        .collect())
}

fn collect<'a>(
    head: &PartitionHead,
    entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
    found: &mut BTreeMap<ArchiveIncarnation, Epoch>,
) {
    for entry in entries {
        if entry.first_position.is_none()
            || entry.node_epoch == 0
            || (entry.node_id == head.owner && entry.node_epoch == head.owner_node_epoch)
        {
            continue;
        }
        let incarnation = ArchiveIncarnation {
            node_id: entry.node_id.clone(),
            node_epoch: entry.node_epoch,
        };
        found.insert(incarnation, entry.partition_epoch);
        if found.len() == MAX_INCARNATIONS {
            break;
        }
    }
}
