//! Key-range planning, partition-queue rebuilding, and metrics aggregation helpers for
//! [`super::StrataClient::scan_all_partitions_with_metrics`].

use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyPattern, RangePlan, plan_pattern};

use crate::error::ClientError;
use crate::routing::{
    CachedRoutingTable, MAX_IMMEDIATE_REDIRECTS, PartitionRouteEntry, compute_backoff,
};
use crate::types::{QueryMetricsSummary, ScanOptions, ScanPage};

pub(super) fn pattern_scan_bounds(
    pattern: &KeyPattern,
) -> Result<(Bytes, Option<Bytes>), ClientError> {
    match plan_pattern(pattern, 0).map_err(|e| ClientError::InvalidRequest {
        message: format!("invalid scan key pattern: {e}"),
    })? {
        RangePlan::Exact { key } => Ok((key, None)),
        RangePlan::Prefix { start, end } | RangePlan::SkipScan { start, end, .. } => {
            Ok((start, end))
        }
    }
}

pub(super) fn select_overlapping_partitions(
    table: &CachedRoutingTable,
    start: &[u8],
    end: Option<&[u8]>,
    reverse: bool,
) -> VecDeque<PartitionRouteEntry> {
    let mut parts: Vec<PartitionRouteEntry> = table
        .overlapping_partitions_range(start, end)
        .into_iter()
        .cloned()
        .collect();
    if reverse {
        parts.reverse();
    }
    parts.into()
}

pub(super) fn prune_partitions_for_page_token(
    queue: &mut VecDeque<PartitionRouteEntry>,
    page_token: &Bytes,
    reverse: bool,
) {
    if page_token.is_empty() {
        return;
    }
    queue.retain(|p| {
        if reverse {
            p.min_key.is_empty() || p.min_key.as_ref() < page_token.as_ref()
        } else {
            p.max_key.is_empty() || p.max_key.as_ref() > page_token.as_ref()
        }
    });
}

pub(super) fn rebuild_remaining_partitions(
    table: &CachedRoutingTable,
    start: &[u8],
    end: Option<&[u8]>,
    split_part: &PartitionRouteEntry,
    last_key: Option<&[u8]>,
    reverse: bool,
) -> (VecDeque<PartitionRouteEntry>, Option<Bytes>) {
    let all = select_overlapping_partitions(table, start, end, reverse);
    let in_split_part = last_key.is_some_and(|k| {
        let ge_min = split_part.min_key.is_empty() || k >= split_part.min_key.as_ref();
        let lt_max = split_part.max_key.is_empty() || k < split_part.max_key.as_ref();
        ge_min && lt_max
    });
    let clamped_token = in_split_part.then(|| Bytes::copy_from_slice(last_key.unwrap_or(&[])));
    let filtered = all
        .into_iter()
        .filter(|p| {
            if reverse {
                let bound = if in_split_part {
                    last_key
                } else {
                    (!split_part.max_key.is_empty()).then_some(split_part.max_key.as_ref())
                };
                bound.is_none_or(|b| p.min_key.as_ref() < b)
            } else {
                let bound = if in_split_part {
                    last_key.unwrap_or(split_part.min_key.as_ref())
                } else {
                    split_part.min_key.as_ref()
                };
                p.max_key.is_empty() || p.max_key.as_ref() > bound
            }
        })
        .collect();
    (filtered, clamped_token)
}

pub(super) fn doc_in_partition_and_unseen(
    key: &[u8],
    part: &PartitionRouteEntry,
    last_emitted: Option<&[u8]>,
    reverse: bool,
) -> bool {
    if !part.min_key.is_empty() && key < part.min_key.as_ref() {
        return false;
    }
    if !part.max_key.is_empty() && key >= part.max_key.as_ref() {
        return false;
    }
    if let Some(prev) = last_emitted {
        if reverse {
            if key >= prev {
                return false;
            }
        } else if key <= prev {
            return false;
        }
    }
    true
}

pub(super) fn build_next_page_options(
    base: &ScanOptions,
    page_token: &Bytes,
    max_total: Option<usize>,
    already_collected: usize,
) -> Option<ScanOptions> {
    let mut opts = base.clone();
    opts.page_token = page_token.clone();
    if let Some(lim) = max_total {
        let rem = lim.saturating_sub(already_collected);
        if rem == 0 {
            return None;
        }
        opts.limit = u32::try_from(rem).unwrap_or(u32::MAX);
    }
    Some(opts)
}

pub(super) fn merge_page_metrics(acc: &mut ScanPage, page: &ScanPage) {
    acc.filter_errors = acc.filter_errors.saturating_add(page.filter_errors);
    acc.attempts = acc.attempts.saturating_add(page.attempts);
    if let Some(pm) = &page.metrics {
        let target = acc.metrics.get_or_insert_with(QueryMetricsSummary::default);
        target.keys_examined = target.keys_examined.saturating_add(pm.keys_examined);
        target.filter_errors = target.filter_errors.saturating_add(pm.filter_errors);
        target.skip_seeks = target.skip_seeks.saturating_add(pm.skip_seeks);
        target.partial |= pm.partial;
    }
}

#[derive(Clone, Copy)]
pub(super) struct PageAppendFlags {
    pub(super) max_total: Option<usize>,
    pub(super) has_queued_partitions: bool,
    pub(super) reverse: bool,
}

pub(super) fn append_partition_page_docs(
    acc: &mut ScanPage,
    page: ScanPage,
    part: &PartitionRouteEntry,
    last_emitted: &mut Option<Bytes>,
    last_key: &mut Option<Bytes>,
    flags: PageAppendFlags,
) -> Option<Bytes> {
    merge_page_metrics(acc, &page);
    let mut page_iter = page.documents.into_iter().peekable();
    while let Some(doc) = page_iter.next() {
        if !doc_in_partition_and_unseen(
            &doc.encoded_key,
            part,
            last_emitted.as_deref(),
            flags.reverse,
        ) {
            continue;
        }
        *last_key = Some(doc.encoded_key.clone());
        last_emitted.clone_from(last_key);
        acc.documents.push(doc);
        if flags
            .max_total
            .is_some_and(|lim| acc.documents.len() >= lim)
        {
            let has_more = page_iter.peek().is_some()
                || !page.next_page_token.is_empty()
                || flags.has_queued_partitions;
            finalize_acc_metrics(acc, has_more, last_emitted.as_ref());
            return None;
        }
    }
    Some(page.next_page_token)
}

pub(super) fn finalize_acc_metrics(acc: &mut ScanPage, partial: bool, next_token: Option<&Bytes>) {
    if partial && let Some(tok) = next_token {
        acc.next_page_token = tok.clone();
    }
    if let Some(metrics) = acc.metrics.as_mut() {
        metrics.documents_returned = acc.documents.len() as u64;
        if partial {
            metrics.partial = true;
        }
    }
}

pub(super) async fn delay_redirect_or_backoff(
    attempts: u32,
    immediate_redirects: &mut u32,
    remaining: Duration,
) {
    if *immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
        *immediate_redirects += 1;
    } else {
        let delay = compute_backoff(attempts, None).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}
