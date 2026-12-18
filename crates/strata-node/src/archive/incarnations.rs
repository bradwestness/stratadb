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

pub(crate) async fn previous_activation(
    store: &impl ObjectStore,
    head: &PartitionHead,
) -> Result<Option<OwnerHistoryEntry>, CoordError> {
    let mut expected = head.epoch.0 - 1;
    let prior = head.owner_history.range(..head.epoch.0).rev();
    if let Some(entry) = find_activation(prior.map(|(_, entry)| entry), &mut expected)? {
        return Ok(Some(entry.clone()));
    }
    let mut history = OwnerHistoryCursor::new(head)?;
    while expected > 0 {
        let Some(entries) = history.read_through(store, head, Epoch(1)).await? else {
            return Err(missing_activation_evidence(expected));
        };
        if let Some(entry) = find_activation(entries.iter().rev(), &mut expected)? {
            return Ok(Some(entry.clone()));
        }
        tokio::task::yield_now().await;
    }
    Ok(None)
}

fn find_activation<'a>(
    entries: impl Iterator<Item = &'a OwnerHistoryEntry>,
    expected: &mut u64,
) -> Result<Option<&'a OwnerHistoryEntry>, CoordError> {
    for entry in entries {
        if entry.partition_epoch.0 != *expected {
            return Err(missing_activation_evidence(*expected));
        }
        if entry.first_position.is_some() {
            return Ok(Some(entry));
        }
        if !entry.is_abandoned() {
            return Err(missing_activation_evidence(*expected));
        }
        *expected -= 1;
    }
    Ok(None)
}

fn missing_activation_evidence(epoch: u64) -> CoordError {
    CoordError::InvalidTransition(format!(
        "missing archive activation evidence for epoch {epoch}"
    ))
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
