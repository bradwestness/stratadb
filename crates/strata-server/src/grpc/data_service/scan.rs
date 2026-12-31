//! Single-partition `Scan` and `Explain` gRPC handlers for `StrataDataService`.

use strata_node::catalog::{load_keyspace_schema, load_latest_routing};
use strata_node::coord::PartitionState;
use strata_node::doc::{ExplainMode, ScanComponent, ScanPattern, ScanRequest, explain_scan};
use strata_proto::v1;
use strata_proto::validate::{
    validate_explain_request, validate_keyspace_ref, validate_scan_request,
};
use strata_substrate::Env;
use tonic::metadata::MetadataValue;
use tonic::{Response, Status};

use crate::grpc::convert::{ensure_hosted_keyspace, key_value_to_element, stored_doc_to_proto};
use crate::grpc::{ServerContext, map_doc_error, map_proto_error, wait_for_shutdown};

use super::routing_guard::{build_moved_status, ensure_active_keyspace};
use super::{lock_owner_store_or_shutdown, run_store_op_or_cancel};

pub(super) async fn handle_scan(
    ctx: &ServerContext,
    req: v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    if ctx.is_read_replica() {
        return super::replica_ops::handle_replica_scan(ctx, req).await;
    }
    super::index_scan::validate_index_hint(&req)?;
    validate_scan_request(&req).map_err(|e| map_proto_error(&e))?;
    let (ns, ks) = {
        let (ns, ks) =
            validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
        (ns.to_owned(), ks.to_owned())
    };
    if let Some(index_name) = req.index_hint.clone() {
        return Box::pin(super::index_scan::handle_index_hint_scan(
            ctx,
            &ns,
            &ks,
            req,
            &index_name,
        ))
        .await;
    }
    if ctx.partitions.has_keyspace(&ns, &ks).await
        || ctx.partitions.has_passive_keyspace(&ns, &ks).await
        || ctx.warm_followers.has_keyspace(&ns, &ks).await
    {
        return super::dynamic_scan::dynamic_scan(ctx, &ns, &ks, req).await;
    }
    ensure_hosted_keyspace(req.keyspace.as_ref(), &ctx.namespace, &ctx.keyspace)?;
    ensure_active_keyspace(ctx).await?;
    execute_hosted_scan(ctx, &ns, &ks, req).await
}

async fn execute_hosted_scan(
    ctx: &ServerContext,
    ns: &str,
    ks: &str,
    req: v1::ScanRequest,
) -> Result<Response<v1::ScanResponse>, Status> {
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;
    let total_levels = lookup_key_level_count(ctx, ns, ks).await;
    let domain_req = ScanRequest {
        pattern,
        total_levels,
        limit: req.limit as usize,
        page_token: (!req.page_token.is_empty()).then_some(req.page_token),
        reverse: req.reverse,
        include_metrics: req.include_metrics,
        filter_cel: req.filter_cel,
    };

    let mut shutdown_rx = ctx.subscribe_shutdown();
    let page = if let Some(stateless) = ctx.stateless.read().await.clone() {
        super::oblog::queries::oblog_scan(ctx, &stateless, &domain_req, req.consistency).await?
    } else if req.consistency == v1::ReadConsistency::Eventual as i32
        && let Some(page) = try_replica_eventual_scan(ctx, &domain_req, &mut shutdown_rx).await?
    {
        page
    } else {
        run_owner_scan(
            ctx,
            &domain_req,
            req.consistency == v1::ReadConsistency::Eventual as i32,
            &mut shutdown_rx,
        )
        .await?
    };
    ctx.advice_collector.record_scan(
        ns,
        ks,
        domain_req.filter_cel.as_deref(),
        &domain_req.pattern.components,
        page.metrics.keys_examined,
        page.metrics.docs_returned,
    );
    build_scan_response(page, req.include_metrics)
}

pub(super) async fn try_replica_eventual_scan(
    ctx: &ServerContext,
    domain_req: &ScanRequest,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<Option<strata_node::doc::ScanPage>, Status> {
    if ctx
        .owner_route()
        .and_then(|route| route.serving_epoch())
        .is_some()
    {
        return Ok(None);
    }
    let (Some(view), Some(log)) = (&ctx.replica_documents, ctx.env.log_device()) else {
        return Ok(None);
    };
    let now_us = strata_substrate::Clock::wall(ctx.env.clock()).0;
    let page = run_store_op_or_cancel(
        shutdown_rx,
        view.scan_eventual(ctx.env.as_ref(), log, domain_req, now_us),
    )
    .await?
    .map_err(|e| map_doc_error(&e))?
    .ok_or_else(|| Status::unavailable("replica has not applied a committed prefix"))?;
    Ok(Some(page))
}

pub(super) async fn run_owner_scan(
    ctx: &ServerContext,
    domain_req: &ScanRequest,
    eventual: bool,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<strata_node::doc::ScanPage, Status> {
    let mut guard = lock_owner_store_or_shutdown(ctx).await?;
    if guard.owner().head().state == PartitionState::Split {
        let head = guard.owner().head().clone();
        drop(guard);
        return Err(build_moved_status(ctx, &head).await);
    }
    if eventual {
        run_store_op_or_cancel(
            shutdown_rx,
            guard.scan_eventual(ctx.env.as_ref(), domain_req),
        )
        .await?
        .map_err(|e| map_doc_error(&e))
    } else {
        run_store_op_or_cancel(
            shutdown_rx,
            guard.scan_linearizable(ctx.env.as_ref(), domain_req),
        )
        .await?
        .map_err(|e| map_doc_error(&e))
    }
}

pub(super) fn build_scan_response(
    page: strata_node::doc::ScanPage,
    include_metrics: bool,
) -> Result<Response<v1::ScanResponse>, Status> {
    let documents = page
        .documents
        .into_iter()
        .map(stored_doc_to_proto)
        .collect::<Result<Vec<_>, _>>()?;
    let metrics = include_metrics.then_some(v1::QueryMetrics {
        keys_examined: page.metrics.keys_examined,
        docs_returned: page.metrics.docs_returned,
        seeks: page.metrics.seeks,
        sst_blocks_read: page.metrics.sst_blocks_read,
        cache_hits: page.metrics.cache_hits,
        execution_micros: page.metrics.execution_micros,
        used_index: false,
        index_name: String::new(),
    });
    let mut resp = Response::new(v1::ScanResponse {
        documents,
        next_page_token: page.next_page_token.unwrap_or_default(),
        metrics,
    });
    if page.metrics.filter_errors > 0
        && let Ok(val) = MetadataValue::try_from(page.metrics.filter_errors.to_string())
    {
        resp.metadata_mut().insert("strata-filter-errors", val);
    }
    Ok(resp)
}

pub(super) async fn handle_explain(
    ctx: &ServerContext,
    req: v1::ExplainRequest,
) -> Result<v1::ExplainResponse, Status> {
    validate_explain_request(&req).map_err(|e| map_proto_error(&e))?;
    let (ns, ks) = {
        let (ns, ks) =
            validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
        (ns.to_owned(), ks.to_owned())
    };
    if let Some(index_name) = req.index_hint.clone() {
        return super::index_scan::handle_index_hint_explain(ctx, &ns, &ks, &req, &index_name)
            .await;
    }
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;

    let mut shutdown_rx = ctx.subscribe_shutdown();
    let store = ctx.env.primary_store();
    let routing = tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(store, ctx.generation(), &ns, &ks) => {
            res.ok().map(|(table, _)| table)
        }
    };
    if routing.is_none() && (ns != ctx.namespace || ks != ctx.keyspace) {
        return Err(Status::not_found(format!("keyspace {ns}/{ks} not found")));
    }
    let total_levels = lookup_key_level_count(ctx, &ns, &ks).await;
    let plan = explain_scan(
        &pattern,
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

pub(super) async fn lookup_key_level_count(ctx: &ServerContext, ns: &str, ks: &str) -> usize {
    let mut shutdown_rx = ctx.subscribe_shutdown();
    tokio::select! {
        biased;
        () = wait_for_shutdown(&mut shutdown_rx) => 0,
        res = load_keyspace_schema(ctx.env.primary_store(), ctx.generation(), ns, ks) => {
            res.map_or(0, |(schema, _)| schema.key_levels.len())
        }
    }
}

pub(crate) fn proto_pattern_to_domain(
    pattern: Option<&v1::KeyPattern>,
) -> Result<ScanPattern, Status> {
    let Some(proto_pat) = pattern else {
        return Ok(ScanPattern::new());
    };
    let mut components = Vec::with_capacity(proto_pat.components.len());
    for comp in &proto_pat.components {
        let converted = match comp.matcher.as_ref() {
            None => {
                return Err(Status::invalid_argument(
                    "missing KeyComponentMatcher oneof",
                ));
            }
            Some(v1::key_component_matcher::Matcher::Exact(kv)) => {
                ScanComponent::Exact(key_value_to_element(kv)?)
            }
            Some(v1::key_component_matcher::Matcher::Any(_)) => ScanComponent::Any,
            Some(v1::key_component_matcher::Matcher::Range(r)) => {
                let start = r
                    .start
                    .as_ref()
                    .map(|kv| Ok::<_, Status>((key_value_to_element(kv)?, r.start_inclusive)))
                    .transpose()?;
                let end = r
                    .end
                    .as_ref()
                    .map(|kv| Ok::<_, Status>((key_value_to_element(kv)?, r.end_inclusive)))
                    .transpose()?;
                ScanComponent::Range { start, end }
            }
        };
        components.push(converted);
    }
    Ok(ScanPattern { components })
}
