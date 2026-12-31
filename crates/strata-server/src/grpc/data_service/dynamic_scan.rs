//! Multi-partition `StrataData::Scan` pagination and routing-completeness verification.

use std::collections::BTreeSet;
use std::sync::Arc;

use strata_node::catalog::{CatalogError, load_latest_routing};
use strata_node::doc::{DEFAULT_SCAN_LIMIT, MAX_SCAN_LIMIT, ScanPage, ScanRequest};
use strata_proto::v1;
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::{Response, Status};

use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_catalog_error, map_doc_error, wait_for_shutdown};

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::routing_guard::ensure_active_keyspace_for;
use super::run_store_op_or_cancel;
use super::scan::{build_scan_response, lookup_key_level_count, proto_pattern_to_domain};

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

    let mut parts = ctx.partitions.list_for_keyspace(ns, ks).await;
    ensure_scan_parts_complete(ctx, ns, ks, &parts, &mut shutdown_rx).await?;
    if req.reverse {
        parts.reverse();
    }
    let cursor = (!req.page_token.is_empty()).then_some(req.page_token);
    let eligible: Vec<Arc<MountedPartition>> = parts
        .into_iter()
        .filter(|part| partition_matches_cursor(part, cursor.as_deref(), req.reverse))
        .collect();

    let eventual = req.consistency == v1::ReadConsistency::Eventual as i32;
    let mut merged = ScanPage {
        documents: Vec::new(),
        next_page_token: None,
        metrics: strata_node::doc::ScanMetrics::default(),
        read_position: strata_substrate::LogPosition(0),
    };
    let mut remaining = limit;
    for (idx, part) in eligible.iter().enumerate() {
        let domain_req = ScanRequest {
            pattern: pattern.clone(),
            total_levels,
            limit: remaining,
            page_token: cursor.clone(),
            reverse: req.reverse,
            include_metrics: req.include_metrics,
            filter_cel: req.filter_cel.clone(),
        };
        let page =
            scan_single_partition(ctx, part, &domain_req, eventual, &mut shutdown_rx).await?;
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
    let Some(tok) = cursor else {
        return true;
    };
    if reverse {
        part.min_key.as_ref() < tok
    } else if part.max_key.is_empty() {
        true
    } else {
        let mut next_key = Vec::with_capacity(tok.len() + 1);
        next_key.extend_from_slice(tok);
        next_key.push(0x00);
        next_key.as_slice() < part.max_key.as_ref()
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
    if !end.is_empty() && start >= end {
        return Ok(());
    }
    if parts.is_empty() {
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
            let local_ids: BTreeSet<&str> = parts.iter().map(|p| p.partition_id.as_str()).collect();
            let expected = table
                .overlapping_partitions(start, end)
                .map_err(|e| map_catalog_error(&e))?;
            let missing = expected
                .iter()
                .any(|p| !local_ids.contains(p.partition_id.as_str()));
            if missing || !covers_key_range(parts, start, end) {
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
            if covers_key_range(parts, start, end) {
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

fn covers_key_range(parts: &[Arc<MountedPartition>], start: &[u8], end: &[u8]) -> bool {
    if !end.is_empty() && start >= end {
        return true;
    }
    let (Some(first), Some(last)) = (parts.first(), parts.last()) else {
        return false;
    };
    if first.min_key.as_ref() > start {
        return false;
    }
    let covers_end = if end.is_empty() {
        last.max_key.is_empty()
    } else {
        last.max_key.is_empty() || last.max_key.as_ref() >= end
    };
    if !covers_end {
        return false;
    }
    parts
        .windows(2)
        .all(|pair| !pair[0].max_key.is_empty() && pair[0].max_key == pair[1].min_key)
}
