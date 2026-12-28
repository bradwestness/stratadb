//! Inherited parent SST compaction prioritization and sibling key-range trimming (`I7`, `I10`).

use strata_substrate::Env;

use crate::sst::manifest::{CurrentManifest, SstManifest, SstRef};
use crate::sst::{SstStore, SstStoreError};

use super::merge::TableMerge;
use super::{OutputRun, PreparedCompaction};

/// Inherited ancestor partition count above which inherited-SST rewrite compaction preempts
/// ordinary L0 compaction so cascading split read amplification stays bounded.
pub const INHERITED_FANOUT_PRIORITY_THRESHOLD: usize = 2;

/// Returns `true` when `manifest` exceeds the inherited-SST fan-out threshold and should
/// prioritize rewriting inherited parent SSTs ahead of ordinary L0 compaction.
#[must_use]
pub fn should_prioritize_inherited_compaction(manifest: &SstManifest) -> bool {
    manifest.inherited_partitions.len() > INHERITED_FANOUT_PRIORITY_THRESHOLD
        && find_first_inherited_table(manifest).is_some()
}

pub(super) async fn prepare_inherited_rewrite<E: Env>(
    store: &SstStore<'_, E>,
    current: &CurrentManifest,
    manifest: &SstManifest,
) -> Result<Option<PreparedCompaction>, SstStoreError> {
    if !manifest.is_content_bound() {
        return Ok(None);
    }
    let Some((level_idx, table_idx)) = find_first_inherited_table(manifest) else {
        return Ok(None);
    };
    let table = &manifest.levels[level_idx][table_idx];
    let reader = store.read_verified_input(manifest, table).await?;
    let merge = TableMerge::new(vec![reader])?;
    let (min_bound, max_bound) = manifest.decoded_key_range()?;
    let Some(tables) = OutputRun::prepare_in_range(store, merge, &min_bound, &max_bound)? else {
        return Ok(None);
    };
    let replacement: Vec<SstRef> = tables.iter().map(|t| t.reference().clone()).collect();
    let mut levels = manifest.levels.clone();
    levels[level_idx].splice(table_idx..=table_idx, replacement);
    while levels.last().is_some_and(Vec::is_empty) {
        levels.pop();
    }
    Ok(Some(PreparedCompaction::from_manifest(
        current, manifest, levels, tables,
    )))
}

fn find_first_inherited_table(manifest: &SstManifest) -> Option<(usize, usize)> {
    for (level_idx, level) in manifest.levels.iter().enumerate() {
        for (table_idx, table) in level.iter().enumerate() {
            if table.source_partition_id != manifest.partition_id {
                return Some((level_idx, table_idx));
            }
        }
    }
    None
}
