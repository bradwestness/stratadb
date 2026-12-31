//! Server-side `StrataData::Aggregate` pushdown handler (`COUNT`, `SUM`, `MIN`, `MAX`, `AVG`
//! with optional `GROUP BY`).

use std::collections::HashMap;

use strata_keys::decode_tuple;
use strata_node::catalog::load_latest_routing;
use strata_node::doc::{MAX_SCAN_LIMIT, ScanMetrics, ScanPage, ScanRequest};
use strata_node::query::aggregate::{
    AggregateAccumulator, AggregateError, AggregateMetricSpec, AggregateOp, AggregateValue,
    MAX_AGGREGATE_GROUPS,
};
use strata_proto::v1;
use strata_proto::validate::{MAX_CEL_EXPR_BYTES, validate_keyspace_ref};
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::{Response, Status};

use crate::grpc::convert::ensure_hosted_keyspace;
use crate::grpc::partitions::MountedPartition;
use crate::grpc::{
    ServerContext, map_doc_error, map_proto_error, not_owner_status, wait_for_shutdown,
};

use super::dynamic::{lock_dynamic_store_or_shutdown, moved_for_keyspace};
use super::dynamic_scan::{ensure_range_parts_complete, partition_overlaps_range};
use super::routing_guard::{ensure_active_keyspace, ensure_active_keyspace_for};
use super::run_store_op_or_cancel;
use super::scan::{
    lookup_key_level_count, proto_pattern_to_domain, run_owner_scan, try_replica_eventual_scan,
};

/// Upper safety bound on total matched documents scanned in one aggregate RPC.
const MAX_AGGREGATE_SCANNED_DOCS: u64 = 500_000;

struct AggregateExecCtx<'a> {
    ctx: &'a ServerContext,
    req_ks: Option<&'a v1::KeyspaceRef>,
    ns: &'a str,
    ks: &'a str,
    pattern: &'a strata_node::doc::ScanPattern,
    total_levels: usize,
    filter_cel: Option<&'a str>,
    consistency: i32,
}

pub(super) async fn handle_aggregate(
    ctx: &ServerContext,
    req: v1::AggregateRequest,
) -> Result<Response<v1::AggregateResponse>, Status> {
    let started_ns = ctx.env.clock().now().0;
    let (ns, ks) = validate_keyspace_ref(req.keyspace.as_ref()).map_err(|e| map_proto_error(&e))?;
    let (ns, ks) = (ns.to_owned(), ks.to_owned());
    if let Some(ref cel) = req.filter_cel
        && cel.len() > MAX_CEL_EXPR_BYTES
    {
        return Err(Status::invalid_argument(format!(
            "filter_cel exceeds {MAX_CEL_EXPR_BYTES} bytes"
        )));
    }
    let pattern = proto_pattern_to_domain(req.pattern.as_ref())?;
    let specs = parse_metric_specs(&req.metrics)?;
    let mut acc = AggregateAccumulator::new(&req.group_by, specs).map_err(map_aggregate_error)?;
    let total_levels = lookup_key_level_count(ctx, &ns, &ks).await;
    let mut shutdown_rx = ctx.subscribe_shutdown();
    let mut metrics = ScanMetrics::default();
    let mut scanned = 0_u64;
    let exec = AggregateExecCtx {
        ctx,
        req_ks: req.keyspace.as_ref(),
        ns: &ns,
        ks: &ks,
        pattern: &pattern,
        total_levels,
        filter_cel: req.filter_cel.as_deref(),
        consistency: req.consistency,
    };

    let target_pid = req
        .partition_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(pid) = target_pid {
        execute_partition_scoped(
            &exec,
            pid,
            &mut acc,
            &mut metrics,
            &mut scanned,
            &mut shutdown_rx,
        )
        .await?;
    } else if ctx.partitions.has_keyspace(&ns, &ks).await {
        execute_dynamic_range(
            &exec,
            &mut acc,
            &mut metrics,
            &mut scanned,
            &mut shutdown_rx,
        )
        .await?;
    } else {
        ensure_hosted_keyspace(req.keyspace.as_ref(), &ctx.namespace, &ctx.keyspace)?;
        ensure_active_keyspace(ctx).await?;
        accumulate_primary_partition(
            &exec,
            &mut acc,
            &mut metrics,
            &mut scanned,
            &mut shutdown_rx,
        )
        .await?;
    }

    metrics.execution_micros = ctx.env.clock().now().0.saturating_sub(started_ns) / 1_000;
    let (buckets, total_matched_docs) = acc.finish();
    let proto_buckets = buckets.into_iter().map(bucket_to_proto).collect();
    let proto_metrics = req.include_metrics.then_some(v1::QueryMetrics {
        keys_examined: metrics.keys_examined,
        docs_returned: total_matched_docs,
        seeks: metrics.seeks,
        sst_blocks_read: metrics.sst_blocks_read,
        cache_hits: metrics.cache_hits,
        execution_micros: metrics.execution_micros,
        used_index: false,
        index_name: String::new(),
    });
    Ok(Response::new(v1::AggregateResponse {
        buckets: proto_buckets,
        total_matched_docs,
        filter_errors: metrics.filter_errors,
        metrics: proto_metrics,
    }))
}

async fn execute_partition_scoped(
    exec: &AggregateExecCtx<'_>,
    pid: &str,
    acc: &mut AggregateAccumulator,
    metrics: &mut ScanMetrics,
    scanned: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    if let Some(part) = exec.ctx.partitions.find_by_id(pid).await {
        if part.namespace != exec.ns || part.keyspace != exec.ks {
            return Err(not_owner_status(
                String::new(),
                Vec::new(),
                format!(
                    "partition {pid:?} does not belong to {}/{}",
                    exec.ns, exec.ks
                ),
            ));
        }
        ensure_active_keyspace_for(exec.ctx, exec.ns, exec.ks).await?;
        return accumulate_dynamic_partition(exec, &part, acc, metrics, scanned, shutdown_rx).await;
    }
    if pid == exec.ctx.partition_id && exec.ns == exec.ctx.namespace && exec.ks == exec.ctx.keyspace
    {
        ensure_active_keyspace(exec.ctx).await?;
        return accumulate_primary_partition(exec, acc, metrics, scanned, shutdown_rx).await;
    }
    let has_catalog_route = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = load_latest_routing(
            exec.ctx.env.primary_store(),
            exec.ctx.generation(),
            exec.ns,
            exec.ks,
        ) => res.is_ok(),
    };
    if exec.ctx.partitions.has_keyspace(exec.ns, exec.ks).await || has_catalog_route {
        return Err(moved_for_keyspace(
            exec.ctx,
            exec.ns,
            exec.ks,
            format!(
                "partition {pid:?} in {}/{} is not hosted on this node",
                exec.ns, exec.ks
            ),
        )
        .await);
    }
    ensure_hosted_keyspace(exec.req_ks, &exec.ctx.namespace, &exec.ctx.keyspace)?;
    Err(not_owner_status(
        String::new(),
        Vec::new(),
        format!("partition {pid:?} is not hosted on this node"),
    ))
}

async fn execute_dynamic_range(
    exec: &AggregateExecCtx<'_>,
    acc: &mut AggregateAccumulator,
    metrics: &mut ScanMetrics,
    scanned: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    ensure_active_keyspace_for(exec.ctx, exec.ns, exec.ks).await?;
    let compiled = exec
        .pattern
        .plan(exec.total_levels)
        .map_err(|e| map_doc_error(&e))?;
    let end_key = compiled.end.unwrap_or_default();
    let all_parts = exec
        .ctx
        .partitions
        .list_for_keyspace(exec.ns, exec.ks)
        .await;
    let parts: Vec<_> = all_parts
        .into_iter()
        .filter(|part| partition_overlaps_range(part, &compiled.start, &end_key))
        .collect();
    ensure_range_parts_complete(
        exec.ctx,
        exec.ns,
        exec.ks,
        &parts,
        &compiled.start,
        &end_key,
        shutdown_rx,
    )
    .await?;
    for part in &parts {
        accumulate_dynamic_partition(exec, part, acc, metrics, scanned, shutdown_rx).await?;
    }
    Ok(())
}

async fn accumulate_primary_partition(
    exec: &AggregateExecCtx<'_>,
    acc: &mut AggregateAccumulator,
    metrics: &mut ScanMetrics,
    scanned: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    let eventual = exec.consistency == v1::ReadConsistency::Eventual as i32;
    let mut page_token = None;
    loop {
        let domain_req = ScanRequest {
            pattern: exec.pattern.clone(),
            total_levels: exec.total_levels,
            limit: MAX_SCAN_LIMIT,
            page_token,
            reverse: false,
            include_metrics: true,
            filter_cel: exec.filter_cel.map(str::to_owned),
        };
        let page = if let Some(stateless) = exec.ctx.stateless.read().await.clone() {
            super::oblog::queries::oblog_scan(exec.ctx, &stateless, &domain_req, exec.consistency)
                .await?
        } else if eventual
            && let Some(p) = try_replica_eventual_scan(exec.ctx, &domain_req, shutdown_rx).await?
        {
            p
        } else {
            run_owner_scan(exec.ctx, &domain_req, eventual, shutdown_rx).await?
        };
        page_token = ingest_scan_page(page, acc, metrics, scanned)?;
        if page_token.is_none() {
            break;
        }
    }
    Ok(())
}

async fn accumulate_dynamic_partition(
    exec: &AggregateExecCtx<'_>,
    part: &MountedPartition,
    acc: &mut AggregateAccumulator,
    metrics: &mut ScanMetrics,
    scanned: &mut u64,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(), Status> {
    let eventual = exec.consistency == v1::ReadConsistency::Eventual as i32;
    let mut page_token = None;
    loop {
        let domain_req = ScanRequest {
            pattern: exec.pattern.clone(),
            total_levels: exec.total_levels,
            limit: MAX_SCAN_LIMIT,
            page_token,
            reverse: false,
            include_metrics: true,
            filter_cel: exec.filter_cel.map(str::to_owned),
        };
        let page = if let Some(stateless) = part.as_stateless() {
            super::oblog::queries::oblog_scan(exec.ctx, stateless, &domain_req, exec.consistency)
                .await?
        } else {
            let Some((env, _, _)) = part.as_full() else {
                return Err(Status::internal("unexpected dynamic partition backend"));
            };
            let mut store = lock_dynamic_store_or_shutdown(exec.ctx, part, shutdown_rx).await?;
            let p = if eventual {
                run_store_op_or_cancel(shutdown_rx, store.scan_eventual(env.as_ref(), &domain_req))
                    .await?
            } else {
                run_store_op_or_cancel(
                    shutdown_rx,
                    store.scan_linearizable(env.as_ref(), &domain_req),
                )
                .await?
            }
            .map_err(|e| map_doc_error(&e))?;
            drop(store);
            p
        };
        page_token = ingest_scan_page(page, acc, metrics, scanned)?;
        if page_token.is_none() {
            break;
        }
    }
    Ok(())
}

fn ingest_scan_page(
    page: ScanPage,
    acc: &mut AggregateAccumulator,
    metrics: &mut ScanMetrics,
    scanned: &mut u64,
) -> Result<Option<bytes::Bytes>, Status> {
    metrics.keys_examined += page.metrics.keys_examined;
    metrics.seeks += page.metrics.seeks;
    metrics.sst_blocks_read += page.metrics.sst_blocks_read;
    metrics.cache_hits += page.metrics.cache_hits;
    metrics.filter_errors += page.metrics.filter_errors;
    for doc in page.documents {
        *scanned = scanned.saturating_add(1);
        if *scanned > MAX_AGGREGATE_SCANNED_DOCS {
            return Err(crate::grpc::status::limit_exceeded_status(
                "max_aggregate_scanned_docs",
                MAX_AGGREGATE_SCANNED_DOCS,
                *scanned,
                format!(
                    "aggregate query exceeded {MAX_AGGREGATE_SCANNED_DOCS} document scan limit"
                ),
            ));
        }
        let tuple = decode_tuple(&doc.key)
            .map_err(|e| Status::internal(format!("decode tuple key failed: {e}")))?;
        acc.observe(&tuple, &doc.json)
            .map_err(map_aggregate_error)?;
    }
    Ok(page.next_page_token)
}

fn parse_metric_specs(raw: &[v1::AggregateSpec]) -> Result<Vec<AggregateMetricSpec>, Status> {
    raw.iter()
        .map(|spec| {
            let op = match v1::AggregateOp::try_from(spec.op) {
                Ok(v1::AggregateOp::Count) => AggregateOp::Count,
                Ok(v1::AggregateOp::Sum) => AggregateOp::Sum,
                Ok(v1::AggregateOp::Min) => AggregateOp::Min,
                Ok(v1::AggregateOp::Max) => AggregateOp::Max,
                Ok(v1::AggregateOp::Avg) => AggregateOp::Avg,
                _ => {
                    return Err(Status::invalid_argument(format!(
                        "unsupported aggregate op {} for alias {:?}",
                        spec.op, spec.alias
                    )));
                }
            };
            Ok(AggregateMetricSpec {
                alias: spec.alias.clone(),
                op,
                field_path: spec.field_path.clone(),
            })
        })
        .collect()
}

fn bucket_to_proto(bucket: strata_node::query::aggregate::AggregateBucket) -> v1::AggregateBucket {
    let mut values = HashMap::with_capacity(bucket.values.len());
    for (alias, val) in bucket.values {
        let sample_count = bucket.sample_counts.get(&alias).copied().unwrap_or(0);
        let proto_val = match val {
            AggregateValue::Int(i) => v1::AggregateValue {
                value: Some(v1::aggregate_value::Value::IntValue(i)),
                sample_count,
            },
            AggregateValue::Float(f) => v1::AggregateValue {
                value: Some(v1::aggregate_value::Value::FloatValue(f)),
                sample_count,
            },
            AggregateValue::Null => v1::AggregateValue {
                value: Some(v1::aggregate_value::Value::IsNull(true)),
                sample_count,
            },
        };
        values.insert(alias, proto_val);
    }
    v1::AggregateBucket {
        group_values: bucket.group_values,
        values,
        matched_docs: bucket.matched_docs,
    }
}

fn map_aggregate_error(err: AggregateError) -> Status {
    match err {
        AggregateError::TooManyGroups => crate::grpc::status::limit_exceeded_status(
            "max_aggregate_groups",
            MAX_AGGREGATE_GROUPS as u64,
            (MAX_AGGREGATE_GROUPS + 1) as u64,
            err.to_string(),
        ),
        other => Status::invalid_argument(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use strata_proto::decode_error_detail;
    use tonic::Code;

    use super::*;

    #[test]
    fn too_many_groups_emits_non_retryable_limit_exceeded_detail() {
        let status = map_aggregate_error(AggregateError::TooManyGroups);
        assert_eq!(status.code(), Code::InvalidArgument);
        let detail = decode_error_detail(status.details()).expect("structured error detail");
        assert_eq!(
            detail.info.as_ref().map(|i| i.reason.as_str()),
            Some("LIMIT_EXCEEDED")
        );
        assert!(matches!(
            detail.detail,
            Some(v1::error_detail::Detail::LimitExceeded(le))
                if le.limit == "max_aggregate_groups" && le.max == MAX_AGGREGATE_GROUPS as u64
        ));
    }
}
