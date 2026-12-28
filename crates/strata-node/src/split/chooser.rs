//! Deterministic split-key selection respecting atomic transaction groups (`group_depth`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{decode_tuple, group_prefix_bytes};

use super::error::SplitError;

/// Selects a deterministic split key from sorted `(encoded_key, weight_bytes)` entries.
///
/// - When `group_depth` is `Some(depth)` with `depth >= 1`, aggregates weights per transaction
///   group (`group_prefix_bytes(&tuple, depth)`) and chooses the group boundary closest to the
///   50% cumulative byte midpoint so a split NEVER cuts through a transaction group (`I7`).
/// - When `group_depth` is `None` or `Some(0)`, picks the key closest to the 50% cumulative
///   byte midpoint strictly greater than the smallest key.
pub fn choose_split_key(
    keys_and_weights: &[(Bytes, u64)],
    group_depth: Option<usize>,
) -> Result<Bytes, SplitError> {
    if keys_and_weights.len() < 2 {
        return Err(SplitError::NoValidSplitKey(
            "partition requires at least 2 distinct keys to split".to_owned(),
        ));
    }
    let depth = group_depth.unwrap_or(0);
    if depth >= 1 {
        choose_group_aligned_split_key(keys_and_weights, depth)
    } else {
        choose_unaligned_split_key(keys_and_weights)
    }
}

/// Validates an explicit caller-supplied split key against parent range bounds and `group_depth`.
pub fn validate_explicit_split_key(
    split_key: &[u8],
    parent_min: &[u8],
    parent_max: &[u8],
    group_depth: Option<usize>,
) -> Result<Bytes, SplitError> {
    if split_key.is_empty() {
        return Err(SplitError::InvalidRequest(
            "split_key must be non-empty".to_owned(),
        ));
    }
    if split_key <= parent_min || (!parent_max.is_empty() && split_key >= parent_max) {
        return Err(SplitError::InvalidRequest(
            "split_key must lie strictly inside the parent partition key range".to_owned(),
        ));
    }
    if let Some(depth) = group_depth.filter(|&d| d >= 1) {
        let tuple = decode_tuple(split_key)?;
        if tuple.len() < depth {
            return Err(SplitError::InvalidRequest(format!(
                "split_key has {} components, fewer than group_depth {depth}",
                tuple.len()
            )));
        }
        let prefix = group_prefix_bytes(&tuple.0, depth)?;
        if split_key != prefix.as_ref() {
            return Err(SplitError::InvalidRequest(format!(
                "split_key must align on a group_depth={depth} prefix boundary"
            )));
        }
    }
    Ok(Bytes::copy_from_slice(split_key))
}

fn choose_group_aligned_split_key(
    keys_and_weights: &[(Bytes, u64)],
    depth: usize,
) -> Result<Bytes, SplitError> {
    let mut groups: BTreeMap<Bytes, u64> = BTreeMap::new();
    for (key, weight) in keys_and_weights {
        let tuple = decode_tuple(key)?;
        let prefix = group_prefix_bytes(&tuple.0, depth)?;
        let entry = groups.entry(prefix).or_insert(0);
        *entry = entry.saturating_add((*weight).max(1));
    }
    if groups.len() < 2 {
        return Err(SplitError::NoValidSplitKey(format!(
            "cannot split a single transaction group (group_depth={depth})"
        )));
    }
    let ordered: Vec<(Bytes, u64)> = groups.into_iter().collect();
    Ok(choose_midpoint(&ordered))
}

fn choose_unaligned_split_key(keys_and_weights: &[(Bytes, u64)]) -> Result<Bytes, SplitError> {
    let mut dedup: BTreeMap<Bytes, u64> = BTreeMap::new();
    for (key, weight) in keys_and_weights {
        let entry = dedup.entry(key.clone()).or_insert(0);
        *entry = entry.saturating_add((*weight).max(1));
    }
    if dedup.len() < 2 {
        return Err(SplitError::NoValidSplitKey(
            "partition requires at least 2 distinct keys to split".to_owned(),
        ));
    }
    let ordered: Vec<(Bytes, u64)> = dedup.into_iter().collect();
    Ok(choose_midpoint(&ordered))
}

fn choose_midpoint(ordered: &[(Bytes, u64)]) -> Bytes {
    let total: u64 = ordered.iter().map(|(_, w)| *w).sum();
    let target = total / 2;
    let mut cumulative: u64 = 0;
    let mut best_idx = 1usize;
    let mut best_diff = u64::MAX;

    for (idx, (_, weight)) in ordered.iter().enumerate() {
        if idx > 0 {
            let diff = cumulative.abs_diff(target);
            if diff < best_diff {
                best_diff = diff;
                best_idx = idx;
            }
        }
        cumulative = cumulative.saturating_add(*weight);
    }
    ordered[best_idx].0.clone()
}
