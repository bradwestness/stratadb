//! Multi-partition verified global secondary index scanner (`X1`).
//!
//! Enforces routing completeness across both index and source keyspaces, routes each candidate's
//! verification lookup to its exact covering source partition without nested store locks, and
//! only marks entries `dead: true` when the authoritative source partition confirms staleness.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use strata_node::catalog::{
    CatalogError, IndexDef, KeyspaceSchema, index_keyspace_name, load_latest_routing,
};
use strata_node::cel::CelProgram;
use strata_node::coord::PartitionState;
use strata_node::doc::{
    GetManyRequest, MAX_GET_MANY_KEYS, ScanPattern, ScanRequest, StoredDocument,
};
use strata_node::index::{
    CandidateVerification, GlobalIndexScanOptions, GlobalIndexScanResult, IndexEntryDoc,
    LiveCandidate, build_global_index_scan_pattern, collect_live_candidates,
    mark_index_entry_dead_if_unchanged, verify_fetched_candidate_doc,
};
use strata_proto::v1;
use strata_substrate::Env;
use tokio::sync::watch;
use tonic::{Response, Status};

use crate::grpc::partitions::MountedPartition;
use crate::grpc::{ServerContext, map_catalog_error, map_doc_error, wait_for_shutdown};

use super::super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::super::dynamic_scan::{
    ensure_scan_parts_complete, normalize_dynamic_scan_limit, partition_matches_cursor,
};
use super::super::routing_guard::{build_moved_status, head_rejects_keys};
use super::super::{lock_owner_store_or_shutdown, run_store_op_or_cancel};
use super::{DEFAULT_GENERATION, build_global_index_scan_response, map_index_error};

enum SourcePartitions {
    Primary,
    Dynamic(Vec<Arc<MountedPartition>>),
}

pub(super) async fn execute_global_index_scan(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    pattern: &ScanPattern,
    req: &v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    let limit = normalize_dynamic_scan_limit(req.limit as usize)?;
    let mut shutdown_rx = ctx.subscribe_shutdown();

    let idx_ks = index_keyspace_name(&schema.keyspace, &idx.name);
    let mut idx_parts = ctx
        .partitions
        .list_for_keyspace(&schema.namespace, &idx_ks)
        .await;
    ensure_scan_parts_complete(
        ctx,
        &schema.namespace,
        &idx_ks,
        &idx_parts,
        &mut shutdown_rx,
    )
    .await?;

    let sources = resolve_source_partitions(ctx, schema, &mut shutdown_rx).await?;
    let cel_prog = req
        .filter_cel
        .as_deref()
        .map(CelProgram::compile)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;

    let cursor = (!req.page_token.is_empty()).then_some(req.page_token.clone());
    let opts = GlobalIndexScanOptions {
        levels: pattern.components.clone(),
        filter_cel: req.filter_cel.clone(),
        limit,
        page_token: cursor.clone(),
        reverse: req.reverse,
        verify: true,
        allow_partial: false,
        mark_dead_on_stale: true,
    };

    if req.reverse {
        idx_parts.reverse();
    }
    let eligible_idx_parts: Vec<Arc<MountedPartition>> = idx_parts
        .into_iter()
        .filter(|part| partition_matches_cursor(part, cursor.as_deref(), req.reverse))
        .collect();

    let result = scan_eligible_index_partitions(
        ctx,
        schema,
        idx,
        &opts,
        &eligible_idx_parts,
        &sources,
        cel_prog.as_ref(),
        &mut shutdown_rx,
    )
    .await?;
    build_global_index_scan_response(result, &idx.name, req.include_metrics)
}

async fn resolve_source_partitions(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<SourcePartitions, Status> {
    if ctx
        .partitions
        .has_keyspace(&schema.namespace, &schema.keyspace)
        .await
    {
        let src_parts = ctx
            .partitions
            .list_for_keyspace(&schema.namespace, &schema.keyspace)
            .await;
        ensure_scan_parts_complete(
            ctx,
            &schema.namespace,
            &schema.keyspace,
            &src_parts,
            shutdown_rx,
        )
        .await?;
        return Ok(SourcePartitions::Dynamic(src_parts));
    }
    if schema.namespace != ctx.namespace || schema.keyspace != ctx.keyspace {
        return Err(moved_for_keyspace(
            ctx,
            &schema.namespace,
            &schema.keyspace,
            format!(
                "source keyspace {}/{} is not hosted on this node",
                schema.namespace, schema.keyspace
            ),
        )
        .await);
    }
    ensure_primary_routing_complete(ctx, schema, shutdown_rx).await?;
    Ok(SourcePartitions::Primary)
}

async fn ensure_primary_routing_complete(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    let loaded = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(
            ctx.env.primary_store(),
            DEFAULT_GENERATION,
            &schema.namespace,
            &schema.keyspace,
        ) => res,
    };
    match loaded {
        Ok((table, _)) => {
            let has_other_active = table
                .partitions
                .iter()
                .any(|p| !p.sealed && p.partition_id != ctx.partition_id);
            if has_other_active {
                return Err(moved_for_keyspace(
                    ctx,
                    &schema.namespace,
                    &schema.keyspace,
                    format!(
                        "source keyspace {}/{} has active partitions not hosted as primary",
                        schema.namespace, schema.keyspace
                    ),
                )
                .await);
            }
            Ok(())
        }
        Err(CatalogError::RoutingNotFound { .. }) => Ok(()),
        Err(err) => Err(map_catalog_error(&err)),
    }
}

#[allow(clippy::too_many_arguments)]
async fn scan_eligible_index_partitions(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    idx_parts: &[Arc<MountedPartition>],
    sources: &SourcePartitions,
    cel_prog: Option<&CelProgram>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<GlobalIndexScanResult, Status> {
    let index_pattern = build_global_index_scan_pattern(&opts.levels);
    let total_levels = idx.key_levels.len() + 1;
    let page_size = opts.limit.clamp(1, MAX_GET_MANY_KEYS);
    let mut result = GlobalIndexScanResult {
        documents: Vec::new(),
        next_page_token: None,
        index_entries_scanned: 0,
        dead_entries_skipped: 0,
        stale_entries_filtered: 0,
        filter_errors: 0,
    };

    for (part_idx, idx_part) in idx_parts.iter().enumerate() {
        let more_parts_after = part_idx + 1 < idx_parts.len();
        let mut page_token = if part_idx == 0 {
            opts.page_token.clone()
        } else {
            None
        };
        loop {
            let index_page = scan_one_index_page(
                ctx,
                idx_part,
                &index_pattern,
                total_levels,
                page_size,
                page_token,
                opts.reverse,
                shutdown_rx,
            )
            .await?;
            let page_has_more = index_page.next_page_token.is_some();
            let candidates = collect_live_candidates(index_page.documents, &mut result)
                .map_err(|e| map_index_error(&e))?;
            if !candidates.is_empty() {
                let stale = verify_candidate_page(
                    ctx,
                    schema,
                    idx,
                    opts,
                    sources,
                    &candidates,
                    cel_prog,
                    page_has_more || more_parts_after,
                    &mut result,
                    shutdown_rx,
                )
                .await?;
                if opts.mark_dead_on_stale && !stale.is_empty() {
                    mark_stale_entries_dead(ctx, idx_part, stale, shutdown_rx).await?;
                }
            }
            if result.documents.len() >= opts.limit {
                return Ok(result);
            }
            let Some(next_tok) = index_page.next_page_token else {
                break;
            };
            page_token = Some(next_tok);
        }
    }
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
async fn scan_one_index_page(
    ctx: &ServerContext,
    idx_part: &MountedPartition,
    pattern: &ScanPattern,
    total_levels: usize,
    limit: usize,
    page_token: Option<Bytes>,
    reverse: bool,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<strata_node::doc::ScanPage, Status> {
    let mut idx_store = lock_dynamic_store_or_shutdown(ctx, idx_part, shutdown_rx).await?;
    run_store_op_or_cancel(
        shutdown_rx,
        idx_store.scan_linearizable(
            idx_part.env.as_ref(),
            &ScanRequest {
                pattern: pattern.clone(),
                total_levels,
                limit,
                page_token,
                reverse,
                ..ScanRequest::default()
            },
        ),
    )
    .await?
    .map_err(|e| map_doc_error(&e))
}

#[allow(clippy::too_many_arguments)]
async fn verify_candidate_page(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    opts: &GlobalIndexScanOptions,
    sources: &SourcePartitions,
    candidates: &[LiveCandidate],
    cel_prog: Option<&CelProgram>,
    has_more_after_page: bool,
    result: &mut GlobalIndexScanResult,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<(Bytes, IndexEntryDoc)>, Status> {
    let fetched =
        fetch_source_docs_for_candidates(ctx, schema, sources, candidates, shutdown_rx).await?;
    let mut stale_entries = Vec::new();
    let total = candidates.len();
    for (pos, (cand, doc)) in candidates.iter().zip(fetched).enumerate() {
        let verification =
            verify_fetched_candidate_doc(schema, idx, opts, cand, doc, cel_prog, result)
                .map_err(|e| map_index_error(&e))?;
        match verification {
            CandidateVerification::Matched(doc) => {
                result.documents.push(doc);
                if result.documents.len() == opts.limit {
                    if pos + 1 < total || has_more_after_page {
                        result.next_page_token = Some(cand.index_key.clone());
                    }
                    break;
                }
            }
            CandidateVerification::Stale => {
                stale_entries.push((cand.index_key.clone(), cand.entry.clone()));
            }
            CandidateVerification::FilteredOut => {}
        }
    }
    Ok(stale_entries)
}

async fn fetch_source_docs_for_candidates(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    sources: &SourcePartitions,
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    match sources {
        SourcePartitions::Primary => fetch_from_primary(ctx, candidates, shutdown_rx).await,
        SourcePartitions::Dynamic(parts) => {
            fetch_from_dynamic_parts(ctx, schema, parts, candidates, shutdown_rx).await
        }
    }
}

async fn fetch_from_primary(
    ctx: &ServerContext,
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    let mut store = lock_owner_store_or_shutdown(ctx).await?;
    let owner = store.owner();
    let head = owner.head();
    let key_refs: Vec<&[u8]> = candidates.iter().map(|c| c.source_key.as_ref()).collect();
    if head.state == PartitionState::Split
        || owner.is_stepped_down()
        || head_rejects_keys(head, &key_refs)
    {
        let head = head.clone();
        drop(store);
        return Err(build_moved_status(ctx, &head).await);
    }
    let mut docs = Vec::with_capacity(candidates.len());
    for chunk in candidates.chunks(MAX_GET_MANY_KEYS) {
        let keys = chunk.iter().map(|c| c.source_key.clone()).collect();
        let fetched = run_store_op_or_cancel(
            shutdown_rx,
            store.get_many_linearizable(
                ctx.env.as_ref(),
                &GetManyRequest {
                    keys,
                    filter_cel: None,
                },
            ),
        )
        .await?
        .map_err(|e| map_doc_error(&e))?;
        docs.extend(fetched.entries.into_iter().map(|entry| entry.document));
    }
    Ok(docs)
}

async fn fetch_from_dynamic_parts(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    parts: &[Arc<MountedPartition>],
    candidates: &[LiveCandidate],
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<Vec<Option<StoredDocument>>, Status> {
    let mut by_part: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for (cand_idx, cand) in candidates.iter().enumerate() {
        let Some(part_idx) = parts.iter().position(|p| p.covers_key(&cand.source_key)) else {
            return Err(moved_for_keyspace(
                ctx,
                &schema.namespace,
                &schema.keyspace,
                format!(
                    "no active local source partition for {}/{} covers global index candidate",
                    schema.namespace, schema.keyspace
                ),
            )
            .await);
        };
        by_part.entry(part_idx).or_default().push(cand_idx);
    }

    let mut out = vec![None; candidates.len()];
    for (part_idx, cand_indices) in by_part {
        let part = &parts[part_idx];
        let mut store = lock_dynamic_store_or_shutdown(ctx, part, shutdown_rx).await?;
        for chunk in cand_indices.chunks(MAX_GET_MANY_KEYS) {
            let keys = chunk
                .iter()
                .map(|&idx| candidates[idx].source_key.clone())
                .collect();
            let fetched = run_store_op_or_cancel(
                shutdown_rx,
                store.get_many_linearizable(
                    part.env.as_ref(),
                    &GetManyRequest {
                        keys,
                        filter_cel: None,
                    },
                ),
            )
            .await?
            .map_err(|e| map_doc_error(&e))?;
            for (&cand_idx, item) in chunk.iter().zip(fetched.entries) {
                out[cand_idx] = item.document;
            }
        }
    }
    Ok(out)
}

async fn mark_stale_entries_dead(
    ctx: &ServerContext,
    idx_part: &MountedPartition,
    stale_entries: Vec<(Bytes, IndexEntryDoc)>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if *shutdown_rx.borrow() {
        return Ok(());
    }
    let mut force_cancel = ctx.subscribe_force_cancel();
    for (index_key, entry) in stale_entries {
        if *shutdown_rx.borrow() {
            break;
        }
        let mut idx_store = lock_dynamic_store_or_shutdown(ctx, idx_part, shutdown_rx).await?;
        let _ = run_store_op_or_cancel(
            &mut force_cancel,
            mark_index_entry_dead_if_unchanged(
                &mut idx_store,
                idx_part.env.as_ref(),
                index_key,
                entry,
            ),
        )
        .await?
        .map_err(|e| map_index_error(&e))?;
    }
    Ok(())
}
