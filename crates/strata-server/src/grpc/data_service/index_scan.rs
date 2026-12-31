//! `StrataData::Scan` and `StrataData::Explain` secondary index handlers (`Scan.index_hint`,
//! `Explain.index_hint`, local synchronous & global verified index scans, `I11`, `X1`).

mod global;

use strata_keys::{KeyElement, encode_tuple};
use strata_node::catalog::{
    IndexDef, IndexScope, KeyspaceSchema, index_keyspace_name, load_keyspace_schema,
    load_latest_routing,
};
use strata_node::coord::PartitionState;
use strata_node::doc::{ExplainMode, ScanComponent, ScanPattern, explain_scan};
use strata_node::index::{
    IndexError, LocalIndexScanOptions, LocalIndexScanPage, check_index_queryable,
    scan_local_index_page,
};
use strata_proto::v1;
use strata_substrate::Env;
use tonic::{Response, Status};

use crate::grpc::convert::stored_doc_to_proto;
use crate::grpc::{
    ServerContext, map_catalog_error, map_doc_error, map_proto_error, wait_for_shutdown,
};

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::dynamic_scan::normalize_dynamic_scan_limit;
use super::routing_guard::{build_moved_status, ensure_active_keyspace_for, head_rejects_keys};
use super::scan::proto_pattern_to_domain;
use super::{lock_owner_store_or_shutdown, run_store_op_or_cancel};

use self::global::execute_global_index_scan;

/// Maps [`IndexError`] to a canonical gRPC [`Status`].
pub(crate) fn map_index_error(err: &IndexError) -> Status {
    match err {
        IndexError::IndexNotQueryable { .. } => Status::failed_precondition(err.to_string()),
        IndexError::InvalidSourceExpr { .. } | IndexError::ScopeMismatch { .. } => {
            Status::invalid_argument(err.to_string())
        }
        IndexError::Doc(e) => map_doc_error(e),
        IndexError::Catalog(e) => map_catalog_error(e),
        IndexError::Key(e) => Status::invalid_argument(e.to_string()),
        IndexError::MalformedEntry(_) | IndexError::Feed(_) | IndexError::Json(_) => {
            Status::internal(err.to_string())
        }
    }
}

async fn load_schema_for_index(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
) -> Result<KeyspaceSchema, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let res = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_keyspace_schema(ctx.env.primary_store(), ctx.generation(), ns, ks) => res,
    };
    let (schema, _) = res.map_err(|e| map_catalog_error(&e))?;
    ctx.index_schemas.upsert(schema.clone());
    Ok(schema)
}

pub(super) async fn handle_index_hint_scan(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: v1::ScanRequest,
    index_name: &str,
) -> Result<Response<v1::ScanResponse>, Status> {
    ensure_active_keyspace_for(ctx, ns, ks).await?;
    let schema = load_schema_for_index(ctx, ns, ks).await?;
    let idx = check_index_queryable(&schema, index_name, false)
        .map_err(|e| map_index_error(&e))?
        .clone();
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;

    match idx.scope {
        IndexScope::Local => execute_local_index_scan(ctx, &schema, &idx, &pattern, &req).await,
        IndexScope::Global => execute_global_index_scan(ctx, &schema, &idx, &pattern, &req).await,
    }
}

async fn execute_local_index_scan(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    pattern: &ScanPattern,
    req: &v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    let limit = normalize_dynamic_scan_limit(req.limit as usize)?;
    let depth = schema.group_depth as usize;
    if pattern.components.len() < depth {
        return Err(Status::invalid_argument(format!(
            "local index {:?} requires exact match on the first {depth} group key level(s)",
            idx.name
        )));
    }
    let mut group_prefix = Vec::with_capacity(depth);
    for comp in pattern.components.iter().take(depth) {
        match comp {
            ScanComponent::Exact(elem) => group_prefix.push(elem.clone()),
            _ => {
                return Err(Status::invalid_argument(format!(
                    "local index {:?} requires exact match on all {depth} group key level(s)",
                    idx.name
                )));
            }
        }
    }
    let suffix = pattern.components[depth..].to_vec();
    let opts = LocalIndexScanOptions {
        group_prefix: group_prefix.clone(),
        suffix,
        filter_cel: req.filter_cel.clone(),
        limit,
        page_token: (!req.page_token.is_empty()).then_some(req.page_token.clone()),
        reverse: req.reverse,
        allow_partial: false,
    };
    let prefix_bytes = encode_tuple(&group_prefix)
        .map_err(|e| Status::invalid_argument(format!("encode local index prefix: {e}")))?;

    let page = run_local_index_scan(ctx, schema, &idx.name, &prefix_bytes, &opts).await?;
    build_local_index_scan_response(page, &idx.name, req.include_metrics)
}

async fn run_local_index_scan(
    ctx: &ServerContext,
    schema: &KeyspaceSchema,
    index_name: &str,
    prefix_bytes: &[u8],
    opts: &LocalIndexScanOptions,
) -> Result<LocalIndexScanPage, Status> {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    if ctx
        .partitions
        .has_keyspace(&schema.namespace, &schema.keyspace)
        .await
    {
        let Some(part) = ctx
            .partitions
            .find_for_key(&schema.namespace, &schema.keyspace, prefix_bytes)
            .await
        else {
            return Err(moved_for_keyspace(
                ctx,
                &schema.namespace,
                &schema.keyspace,
                format!(
                    "no active local partition for {}/{} covers requested group prefix",
                    schema.namespace, schema.keyspace
                ),
            )
            .await);
        };
        if let Some(stateless) = part.as_stateless() {
            return super::oblog::local_index::oblog_scan_local_index(
                ctx, stateless, schema, index_name, opts,
            )
            .await;
        }
        let Some((env, _, _)) = part.as_full() else {
            return Err(Status::internal("unexpected dynamic partition backend"));
        };
        let mut store = lock_dynamic_store_or_shutdown(ctx, &part, &mut shutdown_rx).await?;
        return run_store_op_or_cancel(
            &mut shutdown_rx,
            scan_local_index_page(&mut store, env.as_ref(), schema, index_name, opts),
        )
        .await?
        .map_err(|e| map_index_error(&e));
    }

    if schema.namespace != ctx.namespace || schema.keyspace != ctx.keyspace {
        return Err(moved_for_keyspace(
            ctx,
            &schema.namespace,
            &schema.keyspace,
            format!(
                "keyspace {}/{} is not hosted on this node",
                schema.namespace, schema.keyspace
            ),
        )
        .await);
    }

    if let Some(stateless) = ctx.stateless.read().await.clone() {
        return super::oblog::local_index::oblog_scan_local_index(
            ctx, &stateless, schema, index_name, opts,
        )
        .await;
    }

    let mut store = lock_owner_store_or_shutdown(ctx).await?;
    let owner = store.owner();
    let head = owner.head();
    if head.state == PartitionState::Split
        || owner.is_stepped_down()
        || head_rejects_keys(head, &[prefix_bytes])
    {
        let head = head.clone();
        drop(store);
        return Err(build_moved_status(ctx, &head).await);
    }
    run_store_op_or_cancel(
        &mut shutdown_rx,
        scan_local_index_page(&mut store, ctx.env.as_ref(), schema, index_name, opts),
    )
    .await?
    .map_err(|e| map_index_error(&e))
}

fn build_local_index_scan_response(
    page: LocalIndexScanPage,
    index_name: &str,
    include_metrics: bool,
) -> Result<Response<v1::ScanResponse>, Status> {
    let documents = page
        .documents
        .into_iter()
        .map(stored_doc_to_proto)
        .collect::<Result<Vec<_>, _>>()?;
    let metrics = include_metrics.then_some(v1::QueryMetrics {
        keys_examined: page.index_entries_scanned,
        docs_returned: documents.len() as u64,
        seeks: 0,
        sst_blocks_read: 0,
        cache_hits: 0,
        execution_micros: 0,
        used_index: true,
        index_name: index_name.to_owned(),
    });
    Ok(Response::new(v1::ScanResponse {
        documents,
        next_page_token: page.next_page_token.unwrap_or_default(),
        metrics,
    }))
}

pub(super) async fn handle_index_hint_explain(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: &v1::ExplainRequest,
    index_name: &str,
) -> Result<v1::ExplainResponse, Status> {
    let schema = load_schema_for_index(ctx, ns, ks).await?;
    let idx = check_index_queryable(&schema, index_name, false)
        .map_err(|e| map_index_error(&e))?
        .clone();
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;

    let (eff_pattern, total_levels, routing_ks) = match idx.scope {
        IndexScope::Local => {
            let depth = schema.group_depth as usize;
            let mut comps = Vec::with_capacity(pattern.components.len() + 1);
            comps.extend(pattern.components.iter().take(depth).cloned());
            comps.push(ScanComponent::Exact(KeyElement::String(format!(
                "{}{}",
                strata_node::index::LOCAL_INDEX_MARKER_PREFIX,
                idx.name
            ))));
            comps.extend(pattern.components.iter().skip(depth).cloned());
            (
                ScanPattern { components: comps },
                idx.key_levels.len() + 2,
                schema.keyspace.clone(),
            )
        }
        IndexScope::Global => (
            pattern,
            idx.key_levels.len() + 1,
            index_keyspace_name(&schema.keyspace, &idx.name),
        ),
    };

    let mut shutdown_rx = ctx.subscribe_shutdown();
    let routing = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(
            ctx.env.primary_store(),
            ctx.generation(),
            ns,
            &routing_ks,
        ) => res.ok().map(|(t, _)| t)
    };
    let plan = explain_scan(
        &eff_pattern,
        total_levels,
        req.reverse,
        routing.as_ref(),
        Some(ctx.partition_id.as_str()),
    )
    .map_err(|e| map_doc_error(&e))?;

    let mode = match plan.mode {
        ExplainMode::Exact => v1::ScanPlanMode::Exact,
        ExplainMode::Prefix => v1::ScanPlanMode::Prefix,
        ExplainMode::SkipScan => v1::ScanPlanMode::SkipScan,
        ExplainMode::Full => v1::ScanPlanMode::Full,
    };
    Ok(v1::ExplainResponse {
        mode: mode as i32,
        start_key: plan.start_key,
        end_key: plan.end_key,
        skip_levels: plan
            .skip_levels
            .into_iter()
            .filter_map(|lvl| u32::try_from(lvl).ok())
            .collect(),
        routing_version: plan.routing_version,
        pruned_partition_ids: plan.pruned_partition_ids,
        skip_scan_fallback_threshold: u32::try_from(plan.skip_scan_fallback_threshold)
            .unwrap_or(u32::MAX),
        reverse: plan.reverse,
    })
}

pub(super) fn validate_index_hint(req: &v1::ScanRequest) -> Result<(), Status> {
    if let Some(hint) = &req.index_hint {
        strata_proto::peer_codec::validate_identifier("index_hint", hint)
            .map_err(|e| map_proto_error(&e))?;
    }
    Ok(())
}

pub(super) fn build_global_index_scan_response(
    result: strata_node::index::GlobalIndexScanResult,
    index_name: &str,
    include_metrics: bool,
) -> Result<Response<v1::ScanResponse>, Status> {
    let mut docs = Vec::with_capacity(result.documents.len());
    for doc in result.documents {
        docs.push(stored_doc_to_proto(doc)?);
    }
    let metrics = include_metrics.then_some(v1::QueryMetrics {
        keys_examined: result.index_entries_scanned,
        docs_returned: docs.len() as u64,
        seeks: 0,
        sst_blocks_read: 0,
        cache_hits: 0,
        execution_micros: 0,
        used_index: true,
        index_name: index_name.to_owned(),
    });
    let mut resp = Response::new(v1::ScanResponse {
        documents: docs,
        next_page_token: result.next_page_token.unwrap_or_default(),
        metrics,
    });
    if result.filter_errors > 0
        && let Ok(val) = tonic::metadata::MetadataValue::try_from(result.filter_errors.to_string())
    {
        resp.metadata_mut().insert("strata-filter-errors", val);
    }
    Ok(resp)
}
