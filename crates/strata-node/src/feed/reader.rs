//! Ordered change-feed reader stitching archived object-store segments and live commit logs (`I8`).

use std::collections::BTreeMap;

use strata_substrate::{Env, Epoch, LogEntry, LogPosition, ObjectStore};

use crate::archive::{ArchiveIncarnation, ArchiveReader, ArchiveStep, prior_archive_incarnations};
use crate::catalog::FeedImagePolicy;
use crate::coord::PartitionHead;
use crate::repl::{ReplicaState, stle_to_log_entry};

use super::decode::{DecodedFeedEntry, decode_log_entry};
use super::{
    DEFAULT_FEED_BATCH_SIZE, FeedError, FeedItem, FeedReadBatch, FeedStart, MAX_FEED_BATCH_SIZE,
};

/// Parameters for reading one bounded change-feed batch from a partition.
#[derive(Clone, Debug)]
pub struct FeedReadRequest<'a> {
    pub partition_id: &'a str,
    pub after_position: LogPosition,
    pub max_entries: usize,
    pub feed_images: FeedImagePolicy,
}

/// Resolves a [`FeedStart`] directive against `replica`'s current `commit_index`.
pub async fn resolve_start_position(
    replica: Option<&ReplicaState>,
    start: FeedStart,
) -> LogPosition {
    match start {
        FeedStart::Beginning => LogPosition(0),
        FeedStart::AfterPosition(pos) => pos,
        FeedStart::Latest => match replica {
            Some(rep) => rep.commit_index().await,
            None => LogPosition(0),
        },
    }
}

/// Reads one bounded batch of strictly committed change-feed items after `req.after_position`.
///
/// Seamlessly reads from archived object-store segments when `req.after_position + 1` precedes
/// the live replica's retained log prefix (or when `replica` is `None` for non-replica historical
/// serving), then continues from the live replica through `commit_index`.
///
/// Returns [`FeedError::PositionExpired`] if `req.after_position + 1` is missing from both
/// archived segments and the live replica while newer committed positions exist.
pub async fn read_feed_batch<E: Env>(
    env: &E,
    head: Option<&PartitionHead>,
    replica: Option<&ReplicaState>,
    req: &FeedReadRequest<'_>,
) -> Result<FeedReadBatch, FeedError> {
    let limit = clamp_batch_limit(req.max_entries);
    let next_pos = LogPosition(req.after_position.0.saturating_add(1));

    let (live_commit, live_entries, live_first) = read_live_window(replica, next_pos, limit).await;
    let needs_archive = live_first.is_none_or(|first| first > next_pos);

    let mut entries = if needs_archive {
        if let Some(head) = head {
            let max_pos = live_first
                .map(|p| LogPosition(p.0.saturating_sub(1)))
                .or_else(|| (live_commit.0 > 0).then_some(live_commit));
            load_archived_entries_after(
                env.primary_store(),
                head,
                req.after_position,
                max_pos,
                limit,
            )
            .await?
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    append_contiguous_live(&mut entries, live_entries, next_pos, limit);

    if entries.is_empty() {
        return check_empty_or_expired(req.after_position, live_commit, live_first, head);
    }

    if entries[0].position > next_pos {
        return Err(FeedError::PositionExpired {
            earliest_available: entries[0].position,
        });
    }
    truncate_at_gap(&mut entries, next_pos);

    build_feed_batch(req, &entries)
}

fn truncate_at_gap(entries: &mut Vec<LogEntry>, start_pos: LogPosition) {
    let mut expected = start_pos;
    let mut keep = 0;
    for entry in entries.iter() {
        if entry.position != expected {
            break;
        }
        expected = LogPosition(expected.0.saturating_add(1));
        keep += 1;
    }
    entries.truncate(keep);
}

/// Loads activation-verified archived [`LogEntry`] records strictly after `after_position`
/// (and at or below `max_position` when set) across all authorized incarnations in `head`.
pub async fn load_archived_entries_after<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    after_position: LogPosition,
    max_position: Option<LogPosition>,
    limit: usize,
) -> Result<Vec<LogEntry>, FeedError> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let incarnations = authorized_incarnations(store, head).await?;
    let mut by_pos: BTreeMap<LogPosition, LogEntry> = BTreeMap::new();
    for inc in incarnations {
        collect_incarnation_entries(store, head, &inc, after_position, max_position, &mut by_pos)
            .await?;
    }
    Ok(by_pos.into_values().take(limit).collect())
}

async fn authorized_incarnations<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
) -> Result<Vec<ArchiveIncarnation>, FeedError> {
    let mut list = prior_archive_incarnations(store, head).await?;
    if head.activated
        && head.owner_node_epoch > 0
        && head
            .owner_history
            .get(&head.epoch.0)
            .is_some_and(|e| e.authorizes_upload(&head.owner, head.owner_node_epoch))
    {
        let current = ArchiveIncarnation {
            node_id: head.owner.clone(),
            node_epoch: head.owner_node_epoch,
        };
        if !list.contains(&current) {
            list.push(current);
        }
    }
    Ok(list)
}

async fn collect_incarnation_entries<S: ObjectStore>(
    store: &S,
    head: &PartitionHead,
    inc: &ArchiveIncarnation,
    after_position: LogPosition,
    max_position: Option<LogPosition>,
    by_pos: &mut BTreeMap<LogPosition, LogEntry>,
) -> Result<(), FeedError> {
    let mut reader = ArchiveReader::open_pinned(
        store,
        head,
        head.retention_class,
        &inc.node_id,
        inc.node_epoch,
    )
    .map_err(|e| FeedError::Archive(e.to_string()))?;

    while let ArchiveStep::Segment(seg) = reader
        .next()
        .await
        .map_err(|e| FeedError::Archive(e.to_string()))?
    {
        for run in seg.runs() {
            if run.index().last_pos <= after_position {
                continue;
            }
            if max_position.is_some_and(|max| run.index().first_pos > max) {
                continue;
            }
            for frame in run.frames() {
                let (_, entry) =
                    stle_to_log_entry(&frame).map_err(|e| FeedError::Codec(e.to_string()))?;
                if entry.position > after_position
                    && max_position.is_none_or(|max| entry.position <= max)
                {
                    by_pos.entry(entry.position).or_insert(entry);
                }
            }
        }
    }
    Ok(())
}

async fn read_live_window(
    replica: Option<&ReplicaState>,
    next_pos: LogPosition,
    limit: usize,
) -> (LogPosition, Vec<LogEntry>, Option<LogPosition>) {
    let Some(rep) = replica else {
        return (LogPosition(0), Vec::new(), None);
    };
    let commit = rep.commit_index().await;
    if commit < next_pos {
        let base = rep.replay_base().await;
        let first_retained = rep
            .entries_from(LogPosition(1), 1)
            .await
            .first()
            .map(|e| e.position);
        let earliest = first_retained
            .or_else(|| (base.position.0 > 0).then_some(LogPosition(base.position.0 + 1)));
        return (commit, Vec::new(), earliest);
    }
    let raw = rep.entries_from(next_pos, limit).await;
    let committed: Vec<LogEntry> = raw.into_iter().filter(|e| e.position <= commit).collect();
    let first = committed.first().map(|e| e.position);
    (commit, committed, first)
}

fn append_contiguous_live(
    out: &mut Vec<LogEntry>,
    live: Vec<LogEntry>,
    start_pos: LogPosition,
    limit: usize,
) {
    let mut expected = out
        .last()
        .map_or(start_pos, |e| LogPosition(e.position.0.saturating_add(1)));
    for entry in live {
        if out.len() >= limit {
            break;
        }
        if entry.position < expected {
            continue;
        }
        if !out.is_empty() && entry.position > expected {
            break;
        }
        expected = LogPosition(entry.position.0.saturating_add(1));
        out.push(entry);
    }
}

fn check_empty_or_expired(
    after_position: LogPosition,
    live_commit: LogPosition,
    live_first: Option<LogPosition>,
    head: Option<&PartitionHead>,
) -> Result<FeedReadBatch, FeedError> {
    if live_commit > after_position {
        let earliest = live_first.unwrap_or(live_commit);
        if earliest > LogPosition(after_position.0.saturating_add(1)) {
            return Err(FeedError::PositionExpired {
                earliest_available: earliest,
            });
        }
    }
    let sealed = head.is_some_and(|h| {
        h.state == crate::coord::PartitionState::Split
            && h.split_result
                .as_deref()
                .is_some_and(|meta| after_position >= meta.seal_position)
    });
    Ok(FeedReadBatch {
        items: Vec::new(),
        last_position: after_position,
        last_epoch: head.map_or(Epoch(0), |h| h.epoch),
        sealed,
    })
}

fn build_feed_batch(
    req: &FeedReadRequest<'_>,
    entries: &[LogEntry],
) -> Result<FeedReadBatch, FeedError> {
    let mut items = Vec::new();
    let mut last_position = req.after_position;
    let mut last_epoch = Epoch(0);
    let mut sealed = false;

    for entry in entries {
        last_position = entry.position;
        last_epoch = entry.epoch;
        match decode_log_entry(req.partition_id, entry, req.feed_images)? {
            DecodedFeedEntry::Changes(changes) => {
                items.extend(changes.into_iter().map(FeedItem::Change));
            }
            DecodedFeedEntry::Sealed(lineage) => {
                items.push(FeedItem::Lineage(lineage));
                sealed = true;
                break;
            }
            DecodedFeedEntry::Control => {}
        }
    }

    Ok(FeedReadBatch {
        items,
        last_position,
        last_epoch,
        sealed,
    })
}

fn clamp_batch_limit(requested: usize) -> usize {
    if requested == 0 {
        DEFAULT_FEED_BATCH_SIZE
    } else {
        requested.min(MAX_FEED_BATCH_SIZE)
    }
}
