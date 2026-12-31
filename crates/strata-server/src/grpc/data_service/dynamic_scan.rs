//! Multi-partition `StrataData::Scan` pagination and routing-completeness verification.

use std::collections::BTreeSet;
use std::sync::Arc;

use strata_node::catalog::{CatalogError, load_latest_routing};
use strata_node::doc::{DEFAULT_SCAN_LIMIT, MAX_SCAN_LIMIT, ScanPage, ScanRequest};
use strata_proto::v1;
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::{Response, Status};

use crate::grpc::partitions::{MountedPartition, PassiveFullReplica};
use crate::grpc::{ServerContext, map_catalog_error, map_doc_error, wait_for_shutdown};
use crate::runtime::warm_follower_runtime::MountedWarmFollower;

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::routing_guard::ensure_active_keyspace_for;
use super::run_store_op_or_cancel;
use super::scan::{build_scan_response, lookup_key_level_count, proto_pattern_to_domain};

enum ScanTarget {
    Owned(Arc<MountedPartition>),
    Passive(Arc<PassiveFullReplica>),
    Warm(Arc<MountedWarmFollower>),
}

impl ScanTarget {
    fn partition_id(&self) -> &str {
        match self {
            Self::Owned(p) => &p.partition_id,
            Self::Passive(p) => &p.partition_id,
            Self::Warm(w) => &w.partition_id,
        }
    }

    fn min_key(&self) -> &[u8] {
        match self {
            Self::Owned(p) => p.min_key.as_ref(),
            Self::Passive(p) => p.min_key.as_ref(),
            Self::Warm(w) => w.min_key.as_ref(),
        }
    }

    fn max_key(&self) -> &[u8] {
        match self {
            Self::Owned(p) => p.max_key.as_ref(),
            Self::Passive(p) => p.max_key.as_ref(),
            Self::Warm(w) => w.max_key.as_ref(),
        }
    }

    fn as_span(&self) -> RangeSpan<'_> {
        RangeSpan {
            partition_id: self.partition_id(),
            min_key: self.min_key(),
            max_key: self.max_key(),
        }
    }
}

#[derive(Clone, Copy)]
struct RangeSpan<'a> {
    partition_id: &'a str,
    min_key: &'a [u8],
    max_key: &'a [u8],
}

pub(super) async fn dynamic_scan(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let limit = normalize_dynamic_scan_limit(req.limit as usize)?;
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;
    let total_levels = lookup_key_level_count(ctx, ns, ks).await;
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let eventual = req.consistency == v1::ReadConsistency::Eventual as i32;

    let mut targets = collect_scan_targets(ctx, ns, ks, eventual).await;
    let spans: Vec<RangeSpan<'_>> = targets.iter().map(ScanTarget::as_span).collect();
    ensure_spans_complete(ctx, ns, ks, &spans, &[], &[], &mut shutdown_rx).await?;
    if req.reverse {
        targets.reverse();
    }
    let cursor = (!req.page_token.is_empty()).then_some(req.page_token);
    let eligible: Vec<ScanTarget> = targets
        .into_iter()
        .filter(|t| span_matches_cursor(t.min_key(), t.max_key(), cursor.as_deref(), req.reverse))
        .collect();

    let mut merged = ScanPage {
        documents: Vec::new(),
        next_page_token: None,
        metrics: strata_node::doc::ScanMetrics::default(),
        read_position: strata_substrate::LogPosition(0),
    };
    let mut remaining = limit;
    for (idx, target) in eligible.iter().enumerate() {
        let domain_req = ScanRequest {
            pattern: pattern.clone(),
            total_levels,
            limit: remaining,
            page_token: cursor.clone(),
            reverse: req.reverse,
            include_metrics: req.include_metrics,
            filter_cel: req.filter_cel.clone(),
        };
        let page = match target {
            ScanTarget::Owned(part) => {
                scan_single_partition(ctx, part, &domain_req, eventual, &mut shutdown_rx).await?
            }
            ScanTarget::Passive(passive) => {
                scan_passive_partition(ctx, passive, &domain_req, &mut shutdown_rx).await?
            }
            ScanTarget::Warm(wf) => {
                super::warm_follower_read::warm_scan_single_partition(ctx, wf, &domain_req).await?
            }
        };
        merge_scan_page(&mut merged, page);
        if merged.next_page_token.is_some() {
            break;
        }
        remaining = limit.saturating_sub(merged.documents.len());
        if remaining == 0 {
            if idx + 1 < eligible.len() {
                merged.next_page_token = merged.documents.last().map(|d| d.key.clone());
            }
            break;
        }
    }
    ctx.advice_collector.record_scan(
        ns,
        ks,
        req.filter_cel.as_deref(),
        &pattern.components,
        merged.metrics.keys_examined,
        merged.metrics.docs_returned,
    );
    build_scan_response(merged, req.include_metrics)
}

async fn collect_scan_targets(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    eventual: bool,
) -> Vec<ScanTarget> {
    let owned = ctx.partitions.list_for_keyspace(ns, ks).await;
    let mut covered_ids: BTreeSet<String> = owned.iter().map(|p| p.partition_id.clone()).collect();
    let mut targets: Vec<ScanTarget> = owned.into_iter().map(ScanTarget::Owned).collect();
    if eventual {
        for passive in ctx.partitions.list_passive_for_keyspace(ns, ks).await {
            if covered_ids.insert(passive.partition_id.clone()) {
                targets.push(ScanTarget::Passive(passive));
            }
        }
        for wf in ctx.warm_followers.list_for_keyspace(ns, ks).await {
            if covered_ids.insert(wf.partition_id.clone()) {
                targets.push(ScanTarget::Warm(wf));
            }
        }
        targets.sort_by(|a, b| a.min_key().cmp(b.min_key()));
    }
    targets
}

async fn scan_passive_partition(
    ctx: &ServerContext,
    passive: &PassiveFullReplica,
    domain_req: &ScanRequest,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<ScanPage, Status> {
    let log = passive
        .env
        .log_device()
        .ok_or_else(|| Status::unavailable("passive replica log unavailable"))?;
    let now_us = strata_substrate::Clock::wall(ctx.env.clock()).0;
    run_store_op_or_cancel(
        shutdown_rx,
        passive
            .view
            .scan_eventual(passive.env.as_ref(), log, domain_req, now_us),
    )
    .await?
    .map_err(|e| map_doc_error(&e))?
    .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))
}

async fn scan_single_partition(
    ctx: &ServerContext,
    part: &MountedPartition,
    domain_req: &ScanRequest,
    eventual: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<ScanPage, Status> {
    if let Some(stateless) = part.as_stateless() {
        let consistency = if eventual {
            v1::ReadConsistency::Eventual as i32
        } else {
            v1::ReadConsistency::Linearizable as i32
        };
        return super::oblog::queries::oblog_scan(ctx, stateless, domain_req, consistency).await;
    }
    let Some((env, _, _)) = part.as_full() else {
        return Err(Status::internal("unexpected dynamic partition backend"));
    };
    let mut store = lock_dynamic_store_or_shutdown(ctx, part, shutdown_rx).await?;
    let res = if eventual {
        run_store_op_or_cancel(shutdown_rx, store.scan_eventual(env.as_ref(), domain_req)).await?
    } else {
        run_store_op_or_cancel(
            shutdown_rx,
            store.scan_linearizable(env.as_ref(), domain_req),
        )
        .await?
    };
    res.map_err(|e| map_doc_error(&e))
}

pub(super) fn normalize_dynamic_scan_limit(raw: usize) -> Result<usize, Status> {
    if raw == 0 {
        return Ok(DEFAULT_SCAN_LIMIT);
    }
    if raw > MAX_SCAN_LIMIT {
        return Err(Status::invalid_argument(format!(
            "scan limit {raw} exceeds maximum {MAX_SCAN_LIMIT}"
        )));
    }
    Ok(raw)
}

fn merge_scan_page(merged: &mut ScanPage, page: ScanPage) {
    merged.metrics.keys_examined += page.metrics.keys_examined;
    merged.metrics.docs_returned += page.metrics.docs_returned;
    merged.metrics.seeks += page.metrics.seeks;
    merged.metrics.sst_blocks_read += page.metrics.sst_blocks_read;
    merged.metrics.cache_hits += page.metrics.cache_hits;
    merged.metrics.execution_micros += page.metrics.execution_micros;
    merged.metrics.filter_errors += page.metrics.filter_errors;
    merged.read_position = merged.read_position.max(page.read_position);
    merged.documents.extend(page.documents);
    if page.next_page_token.is_some() {
        merged.next_page_token = page.next_page_token;
    }
}

pub(super) fn partition_matches_cursor(
    part: &MountedPartition,
    cursor: Option<&[u8]>,
    reverse: bool,
) -> bool {
    span_matches_cursor(
        part.min_key.as_ref(),
        part.max_key.as_ref(),
        cursor,
        reverse,
    )
}

fn span_matches_cursor(
    min_key: &[u8],
    max_key: &[u8],
    cursor: Option<&[u8]>,
    reverse: bool,
) -> bool {
    let Some(tok) = cursor else {
        return true;
    };
    if reverse {
        min_key < tok
    } else if max_key.is_empty() {
        true
    } else {
        let mut next_key = Vec::with_capacity(tok.len() + 1);
        next_key.extend_from_slice(tok);
        next_key.push(0x00);
        next_key.as_slice() < max_key
    }
}

pub(super) fn partition_overlaps_range(part: &MountedPartition, start: &[u8], end: &[u8]) -> bool {
    if !end.is_empty() && start >= end {
        return false;
    }
    let starts_before_end = end.is_empty() || part.min_key.as_ref() < end;
    let ends_after_start =
        start.is_empty() || part.max_key.is_empty() || part.max_key.as_ref() > start;
    starts_before_end && ends_after_start
}

pub(super) async fn ensure_scan_parts_complete(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    parts: &[Arc<MountedPartition>],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    ensure_range_parts_complete(ctx, ns, ks, parts, &[], &[], shutdown_rx).await
}

pub(super) async fn ensure_range_parts_complete(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    parts: &[Arc<MountedPartition>],
    start: &[u8],
    end: &[u8],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    let spans: Vec<RangeSpan<'_>> = parts
        .iter()
        .map(|p| RangeSpan {
            partition_id: &p.partition_id,
            min_key: p.min_key.as_ref(),
            max_key: p.max_key.as_ref(),
        })
        .collect();
    ensure_spans_complete(ctx, ns, ks, &spans, start, end, shutdown_rx).await
}

async fn ensure_spans_complete(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    spans: &[RangeSpan<'_>],
    start: &[u8],
    end: &[u8],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if !end.is_empty() && start >= end {
        return Ok(());
    }
    if spans.is_empty() {
        return Err(moved_for_keyspace(
            ctx,
            ns,
            ks,
            format!("no local partitions mounted for {ns}/{ks} covering requested range"),
        )
        .await);
    }
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(ctx.env.primary_store(), ctx.generation(), ns, ks) => res,
    };
    match loaded {
        Ok((table, _)) => {
            let local_ids: BTreeSet<&str> = spans.iter().map(|p| p.partition_id).collect();
            let expected = table
                .overlapping_partitions(start, end)
                .map_err(|e| map_catalog_error(&e))?;
            let missing = expected
                .iter()
                .any(|p| !local_ids.contains(p.partition_id.as_str()));
            if missing || !covers_span_range(spans, start, end) {
                return Err(moved_for_keyspace(
                    ctx,
                    ns,
                    ks,
                    format!("keyspace {ns}/{ks} has active partitions not hosted on this node"),
                )
                .await);
            }
            Ok(())
        }
        Err(CatalogError::RoutingNotFound { .. }) => {
            if covers_span_range(spans, start, end) {
                Ok(())
            } else {
                Err(moved_for_keyspace(
                    ctx,
                    ns,
                    ks,
                    format!("local partitions for {ns}/{ks} do not cover requested key range"),
                )
                .await)
            }
        }
        Err(err) => Err(map_catalog_error(&err)),
    }
}

fn covers_span_range(spans: &[RangeSpan<'_>], start: &[u8], end: &[u8]) -> bool {
    if !end.is_empty() && start >= end {
        return true;
    }
    let (Some(first), Some(last)) = (spans.first(), spans.last()) else {
        return false;
    };
    if first.min_key > start {
        return false;
    }
    let covers_end = if end.is_empty() {
        last.max_key.is_empty()
    } else {
        last.max_key.is_empty() || last.max_key >= end
    };
    if !covers_end {
        return false;
    }
    spans
        .windows(2)
        .all(|pair| !pair[0].max_key.is_empty() && pair[0].max_key == pair[1].min_key)
}
