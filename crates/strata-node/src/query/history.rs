//! Deterministic time-travel `History` and point-in-time `as_of` reader backed by archived
//! object-store segments and live partition commit logs.

use std::collections::VecDeque;

use bytes::Bytes;
use strata_substrate::{Env, Epoch, LogPosition};

use crate::catalog::FeedImagePolicy;
use crate::coord::PartitionHead;
use crate::doc::{DeleteReason, DocumentExpiry};
use crate::feed::{
    FeedChange, FeedChangeKind, FeedError, FeedItem, FeedReadRequest, read_feed_batch,
};
use crate::repl::ReplicaState;

/// Default maximum history entries returned when caller leaves `limit == 0`.
pub const DEFAULT_HISTORY_LIMIT: usize = 100;
/// Hard ceiling on history entries returned per RPC.
pub const MAX_HISTORY_LIMIT: usize = 1_000;
/// Safety bound on log batches scanned during a single `History` / `as_of` lookup.
const MAX_HISTORY_BATCH_SCANS: usize = 2_048;
const HISTORY_SCAN_BATCH_SIZE: usize = 512;

/// Query options for reading a document key's committed version history.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistoryQuery {
    pub as_of_micros: Option<i64>,
    pub since_micros: Option<i64>,
    pub limit: usize,
    pub reverse: bool,
}

/// One committed historical version or tombstone for an exact key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryVersionEntry {
    pub epoch: Epoch,
    pub position: LogPosition,
    pub committed_at_micros: i64,
    pub deleted: bool,
    pub json: Option<Bytes>,
    pub expiry: DocumentExpiry,
    pub delete_reason: Option<DeleteReason>,
}

/// Result of a `History` query over archived segments and live commit log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryResult {
    pub entries: Vec<HistoryVersionEntry>,
    pub read_position: LogPosition,
}

/// Reconstructs ordered version history for `encoded_key` by scanning archived segments and
/// the live partition replica log from earliest retained position through `commit_index`.
pub async fn read_key_history<E: Env>(
    env: &E,
    head: Option<&PartitionHead>,
    replica: Option<&ReplicaState>,
    partition_id: &str,
    encoded_key: &[u8],
    query: HistoryQuery,
) -> Result<HistoryResult, FeedError> {
    let limit = effective_history_limit(query.limit);
    let mut ring = VecDeque::with_capacity(limit.min(64));
    let read_position = scan_key_history_batches_bounded(
        env,
        head,
        replica,
        partition_id,
        encoded_key,
        MAX_HISTORY_BATCH_SCANS,
        HISTORY_SCAN_BATCH_SIZE,
        |entry| {
            if !entry_matches_query(&entry, query) {
                return;
            }
            if query.reverse {
                if ring.len() == limit {
                    ring.pop_front();
                }
                ring.push_back(entry);
            } else if ring.len() < limit {
                ring.push_back(entry);
            }
        },
    )
    .await?;

    let mut entries: Vec<HistoryVersionEntry> = ring.into_iter().collect();
    if query.reverse {
        entries.reverse();
    }
    Ok(HistoryResult {
        entries,
        read_position,
    })
}

/// Resolves the live document state of `encoded_key` at `as_of_micros` in O(1) memory across
/// archived segments and the live partition commit log.
pub async fn read_key_as_of<E: Env>(
    env: &E,
    head: Option<&PartitionHead>,
    replica: Option<&ReplicaState>,
    partition_id: &str,
    encoded_key: &[u8],
    as_of_micros: i64,
) -> Result<(Option<HistoryVersionEntry>, LogPosition), FeedError> {
    let mut best: Option<HistoryVersionEntry> = None;
    let read_position = scan_key_history_batches_bounded(
        env,
        head,
        replica,
        partition_id,
        encoded_key,
        MAX_HISTORY_BATCH_SCANS,
        HISTORY_SCAN_BATCH_SIZE,
        |entry| {
            update_as_of_candidate(&mut best, entry, as_of_micros);
        },
    )
    .await?;

    let resolved = best.filter(|entry| is_live_as_of(entry, as_of_micros));
    Ok((resolved, read_position))
}

#[allow(clippy::too_many_arguments)]
async fn scan_key_history_batches_bounded<E: Env, F>(
    env: &E,
    head: Option<&PartitionHead>,
    replica: Option<&ReplicaState>,
    partition_id: &str,
    encoded_key: &[u8],
    max_batch_scans: usize,
    batch_size: usize,
    mut on_entry: F,
) -> Result<LogPosition, FeedError>
where
    F: FnMut(HistoryVersionEntry),
{
    let mut after = LogPosition(0);
    let mut read_position = match replica {
        Some(rep) => rep.commit_index().await,
        None => LogPosition(0),
    };
    let mut reached_end = false;

    for _ in 0..max_batch_scans {
        let req = FeedReadRequest {
            partition_id,
            after_position: after,
            max_entries: batch_size,
            feed_images: FeedImagePolicy::NewAndOld,
        };
        let batch = read_feed_batch(env, head, replica, &req).await?;
        read_position = read_position.max(batch.last_position);
        emit_matching_entries(&batch.items, encoded_key, &mut on_entry);

        if batch.last_position <= after || batch.sealed {
            reached_end = true;
            break;
        }
        after = batch.last_position;
    }

    if !reached_end {
        return Err(FeedError::ScanLimitExceeded {
            max_entries: (max_batch_scans as u64).saturating_mul(batch_size as u64),
        });
    }
    Ok(read_position)
}

/// Extracts the exact live document state at `as_of_micros` from history entries for one key
/// (`None` if not yet created, deleted, or expired via TTL as of `as_of_micros`).
#[must_use]
pub fn resolve_as_of_entry(
    entries: &[HistoryVersionEntry],
    as_of_micros: i64,
) -> Option<&HistoryVersionEntry> {
    let latest = entries
        .iter()
        .filter(|e| e.committed_at_micros <= as_of_micros)
        .max_by_key(|e| (e.committed_at_micros, e.position.0))?;
    is_live_as_of(latest, as_of_micros).then_some(latest)
}

/// Updates an O(1) running candidate for `as_of_micros` using `(committed_at_micros, position)`.
pub fn update_as_of_candidate(
    best: &mut Option<HistoryVersionEntry>,
    candidate: HistoryVersionEntry,
    as_of_micros: i64,
) {
    if candidate.committed_at_micros > as_of_micros {
        return;
    }
    let candidate_key = (candidate.committed_at_micros, candidate.position.0);
    let replaces = best
        .as_ref()
        .is_none_or(|prev| candidate_key >= (prev.committed_at_micros, prev.position.0));
    if replaces {
        *best = Some(candidate);
    }
}

/// Returns whether a chosen `as_of` version is live (not a tombstone and not TTL-expired).
#[must_use]
pub fn is_live_as_of(entry: &HistoryVersionEntry, as_of_micros: i64) -> bool {
    if entry.deleted {
        return false;
    }
    let as_of_us = u64::try_from(as_of_micros).unwrap_or(0);
    !entry.expiry.is_expired(as_of_us)
}

fn emit_matching_entries<F>(items: &[FeedItem], encoded_key: &[u8], on_entry: &mut F)
where
    F: FnMut(HistoryVersionEntry),
{
    for item in items {
        let FeedItem::Change(change) = item else {
            continue;
        };
        if change.key.as_ref() != encoded_key {
            continue;
        }
        on_entry(history_entry_from_change(change));
    }
}

fn history_entry_from_change(change: &FeedChange) -> HistoryVersionEntry {
    match &change.kind {
        FeedChangeKind::Upsert {
            new_json,
            version,
            expiry,
            ..
        } => HistoryVersionEntry {
            epoch: version.epoch,
            position: version.position,
            committed_at_micros: change.committed_at_micros,
            deleted: false,
            json: Some(new_json.clone()),
            expiry: *expiry,
            delete_reason: None,
        },
        FeedChangeKind::Delete {
            old_json,
            version,
            reason,
        } => HistoryVersionEntry {
            epoch: version.epoch,
            position: version.position,
            committed_at_micros: change.committed_at_micros,
            deleted: true,
            json: Some(old_json.clone()),
            expiry: DocumentExpiry::NEVER,
            delete_reason: Some(*reason),
        },
    }
}

/// Filters chronological history entries by `[since_micros, as_of_micros]`, applies ordering,
/// and enforces the bounded `limit`.
#[must_use]
pub fn filter_and_limit_history(
    mut entries: Vec<HistoryVersionEntry>,
    query: HistoryQuery,
) -> Vec<HistoryVersionEntry> {
    entries.retain(|entry| entry_matches_query(entry, query));
    if query.reverse {
        entries.reverse();
    }
    entries.truncate(effective_history_limit(query.limit));
    entries
}

const fn effective_history_limit(requested: usize) -> usize {
    if requested == 0 {
        DEFAULT_HISTORY_LIMIT
    } else if requested > MAX_HISTORY_LIMIT {
        MAX_HISTORY_LIMIT
    } else {
        requested
    }
}

const fn entry_matches_query(entry: &HistoryVersionEntry, query: HistoryQuery) -> bool {
    let ge_since = match query.since_micros {
        Some(since) => entry.committed_at_micros >= since,
        None => true,
    };
    let le_as_of = match query.as_of_micros {
        Some(as_of) => entry.committed_at_micros <= as_of,
        None => true,
    };
    ge_since && le_as_of
}

#[cfg(test)]
mod tests;
