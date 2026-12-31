//! OpenTelemetry OTLP/HTTP JSON payload builders for `resourceSpans` and `resourceMetrics`.

use serde_json::{Value, json};

use crate::grpc::ServerContext;

use super::metrics::{
    AuthDenyReason, FailoverKind, HistogramSnapshot, LATENCY_BUCKETS_SECS, MembershipAction,
    ObjectStoreOp, RpcMethod,
};

/// One completed `tracing` span captured for OTLP trace export.
#[derive(Clone, Debug)]
pub(crate) struct FinishedSpan {
    pub(crate) trace_id: String,
    pub(crate) span_id: String,
    pub(crate) parent_span_id: Option<String>,
    pub(crate) name: String,
    pub(crate) target: String,
    pub(crate) start_time_unix_nano: u64,
    pub(crate) end_time_unix_nano: u64,
    pub(crate) attributes: Vec<(String, String)>,
    pub(crate) is_error: bool,
}

/// Static OTLP resource identity attributes attached to exported trace and metric batches.
#[derive(Clone, Debug)]
pub(crate) struct ResourceInfo {
    pub(crate) service_name: String,
    pub(crate) node_id: Option<String>,
    pub(crate) zone: Option<String>,
}

impl ResourceInfo {
    pub(crate) fn to_json(&self) -> Value {
        let mut attrs = vec![
            kv_str("service.name", &self.service_name),
            kv_str("service.version", env!("CARGO_PKG_VERSION")),
        ];
        if let Some(ref node_id) = self.node_id {
            attrs.push(kv_str("service.instance.id", node_id));
        }
        if let Some(ref zone) = self.zone {
            attrs.push(kv_str("cloud.availability_zone", zone));
        }
        json!({ "attributes": attrs })
    }
}

/// Builds an OTLP/HTTP JSON `ExportTraceServiceRequest` (`resourceSpans`) document.
#[must_use]
pub(crate) fn build_traces_payload(resource: &ResourceInfo, spans: &[FinishedSpan]) -> Value {
    let encoded_spans: Vec<Value> = spans.iter().map(encode_span).collect();
    json!({
        "resourceSpans": [{
            "resource": resource.to_json(),
            "scopeSpans": [{
                "scope": {
                    "name": "stratadb-server",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "spans": encoded_spans,
            }],
        }],
    })
}

fn encode_span(span: &FinishedSpan) -> Value {
    let mut attrs: Vec<Value> = span.attributes.iter().map(|(k, v)| kv_str(k, v)).collect();
    attrs.push(kv_str("code.namespace", &span.target));
    let mut obj = json!({
        "traceId": span.trace_id,
        "spanId": span.span_id,
        "name": span.name,
        "kind": 2,
        "startTimeUnixNano": span.start_time_unix_nano.to_string(),
        "endTimeUnixNano": span.end_time_unix_nano.to_string(),
        "attributes": attrs,
        "status": { "code": if span.is_error { 2 } else { 1 } },
    });
    if let Some(ref parent) = span.parent_span_id
        && let Some(map) = obj.as_object_mut()
    {
        map.insert("parentSpanId".to_owned(), Value::String(parent.clone()));
    }
    obj
}

/// Builds an OTLP/HTTP JSON `ExportMetricsServiceRequest` (`resourceMetrics`) document.
#[must_use]
#[allow(clippy::cast_precision_loss)]
pub(crate) fn build_metrics_payload(
    resource: &ResourceInfo,
    ctx: &ServerContext,
    start_ns: u64,
    now_ns: u64,
) -> Value {
    let mut metrics = Vec::with_capacity(20);
    let m = &ctx.metrics;
    let (upload_lag_ms, retained_bytes) = ctx.backpressure_gauges();
    let partitions = ctx.snapshot_partition_metrics_nonblocking();

    metrics.push(gauge_metric(
        "strata_node_ready",
        "Node readiness (1=ready, 0=not ready)",
        &[gauge_pt_int(
            now_ns,
            i64::from(ctx.is_ready()),
            &[kv_str("node_id", &ctx.node_id), kv_str("zone", &ctx.zone)],
        )],
    ));
    metrics.push(gauge_metric(
        "strata_in_flight_rpcs",
        "Current in-flight RPC count",
        &[gauge_pt_int(
            now_ns,
            i64::try_from(m.in_flight_rpcs()).unwrap_or(i64::MAX),
            &[kv_str("node_id", &ctx.node_id)],
        )],
    ));
    metrics.push(gauge_metric(
        "strata_archive_upload_lag_seconds",
        "Archive upload lag in seconds",
        &[gauge_pt_double(
            now_ns,
            (upload_lag_ms as f64) / 1000.0,
            &[
                kv_str("node_id", &ctx.node_id),
                kv_str("partition_id", &ctx.partition_id),
            ],
        )],
    ));
    metrics.push(gauge_metric(
        "strata_retained_journal_bytes",
        "Retained local journal bytes",
        &[gauge_pt_int(
            now_ns,
            i64::try_from(retained_bytes).unwrap_or(i64::MAX),
            &[kv_str("partition_id", &ctx.partition_id)],
        )],
    ));
    metrics.push(gauge_metric(
        "strata_dr_mirror_pending_items",
        "Pending DR secondary mirror items",
        &[gauge_pt_int(
            now_ns,
            i64::try_from(m.dr_mirror_pending()).unwrap_or(i64::MAX),
            &[kv_str("node_id", &ctx.node_id)],
        )],
    ));

    append_partition_metrics(&mut metrics, &partitions, start_ns, now_ns);
    append_histogram_metrics(&mut metrics, ctx, start_ns, now_ns);
    append_counter_metrics(&mut metrics, ctx, start_ns, now_ns);
    super::dr_metrics::append_dr_otlp_metrics(
        &mut metrics,
        &ctx.node_id,
        &m.dr.snapshot(),
        start_ns,
        now_ns,
    );
    super::consumer_metrics::append_consumer_otlp_metrics(&mut metrics, ctx, start_ns, now_ns);
    super::partition_load::append_host_elasticity_otlp(&mut metrics, ctx, now_ns);

    json!({
        "resourceMetrics": [{
            "resource": resource.to_json(),
            "scopeMetrics": [{
                "scope": {
                    "name": "stratadb-server",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "metrics": metrics,
            }],
        }],
    })
}

fn append_partition_metrics(
    metrics: &mut Vec<Value>,
    partitions: &[super::metrics::PartitionMetricsSnapshot],
    start_ns: u64,
    now_ns: u64,
) {
    let memtable_pts: Vec<Value> = partitions
        .iter()
        .map(|p| {
            gauge_pt_int(
                now_ns,
                i64::try_from(p.memtable_bytes).unwrap_or(i64::MAX),
                &[kv_str("partition_id", &p.partition_id)],
            )
        })
        .collect();
    metrics.push(gauge_metric(
        "strata_memtable_bytes",
        "Active owner memtable bytes",
        &memtable_pts,
    ));

    let degraded_pts: Vec<Value> = partitions
        .iter()
        .map(|p| {
            gauge_pt_int(
                now_ns,
                i64::from(p.degraded),
                &[kv_str("partition_id", &p.partition_id)],
            )
        })
        .collect();
    metrics.push(gauge_metric(
        "strata_partition_degraded",
        "Partition degraded RF=1 status",
        &degraded_pts,
    ));

    let fold_pts: Vec<Value> = partitions
        .iter()
        .map(|p| {
            gauge_pt_int(
                now_ns,
                i64::try_from(p.fold_lag_entries).unwrap_or(i64::MAX),
                &[kv_str("partition_id", &p.partition_id)],
            )
        })
        .collect();
    metrics.push(gauge_metric(
        "strata_fold_lag_entries",
        "Unfolded committed log entries",
        &fold_pts,
    ));

    let skew_pts: Vec<Value> = partitions
        .iter()
        .map(|p| {
            sum_pt(
                start_ns,
                now_ns,
                p.clock_skew_clamps,
                &[kv_str("partition_id", &p.partition_id)],
            )
        })
        .collect();
    metrics.push(sum_metric(
        "strata_clock_skew_clamps_total",
        "Total forward wall-clock drift clamps applied by BoundedHlc",
        &skew_pts,
    ));
}

fn append_histogram_metrics(
    metrics: &mut Vec<Value>,
    ctx: &ServerContext,
    start_ns: u64,
    now_ns: u64,
) {
    let m = &ctx.metrics;
    metrics.push(histogram_metric(
        "strata_write_duration_seconds",
        "Write RPC latency distribution in seconds",
        &m.write_duration.snapshot(),
        start_ns,
        now_ns,
    ));
    metrics.push(histogram_metric(
        "strata_read_duration_seconds",
        "Read RPC latency distribution in seconds",
        &m.read_duration.snapshot(),
        start_ns,
        now_ns,
    ));
    metrics.push(histogram_metric(
        "strata_object_store_duration_seconds",
        "Object-store operation latency distribution in seconds",
        &m.object_store_duration.snapshot(),
        start_ns,
        now_ns,
    ));
}

fn append_counter_metrics(
    metrics: &mut Vec<Value>,
    ctx: &ServerContext,
    start_ns: u64,
    now_ns: u64,
) {
    let m = &ctx.metrics;
    let mut rpc_pts = Vec::with_capacity(RpcMethod::ALL.len() * 2);
    for method in RpcMethod::ALL {
        rpc_pts.push(sum_pt(
            start_ns,
            now_ns,
            m.rpc_count(method, true),
            &[kv_str("method", method.as_str()), kv_str("status", "ok")],
        ));
        rpc_pts.push(sum_pt(
            start_ns,
            now_ns,
            m.rpc_count(method, false),
            &[kv_str("method", method.as_str()), kv_str("status", "error")],
        ));
    }
    metrics.push(sum_metric(
        "strata_rpc_requests_total",
        "Completed RPCs",
        &rpc_pts,
    ));

    let auth_pts: Vec<Value> = AuthDenyReason::ALL
        .iter()
        .map(|&reason| {
            sum_pt(
                start_ns,
                now_ns,
                m.auth_denied_count(reason),
                &[kv_str("reason", reason.as_str())],
            )
        })
        .collect();
    metrics.push(sum_metric(
        "strata_auth_denied_total",
        "Auth denials",
        &auth_pts,
    ));

    let failover_pts: Vec<Value> = FailoverKind::ALL
        .iter()
        .map(|&kind| {
            sum_pt(
                start_ns,
                now_ns,
                m.failover_count(kind),
                &[kv_str("kind", kind.as_str())],
            )
        })
        .collect();
    metrics.push(sum_metric(
        "strata_failover_takeovers_total",
        "Automatic failover takeovers",
        &failover_pts,
    ));

    let membership_pts: Vec<Value> = MembershipAction::ALL
        .iter()
        .map(|&action| {
            sum_pt(
                start_ns,
                now_ns,
                m.membership_count(action),
                &[kv_str("action", action.as_str())],
            )
        })
        .collect();
    metrics.push(sum_metric(
        "strata_membership_transitions_total",
        "Automatic membership transitions",
        &membership_pts,
    ));

    let mut store_pts = Vec::with_capacity(ObjectStoreOp::ALL.len() * 2);
    for op in ObjectStoreOp::ALL {
        store_pts.push(sum_pt(
            start_ns,
            now_ns,
            m.object_store_count(op, true),
            &[kv_str("op", op.as_str()), kv_str("status", "ok")],
        ));
        store_pts.push(sum_pt(
            start_ns,
            now_ns,
            m.object_store_count(op, false),
            &[kv_str("op", op.as_str()), kv_str("status", "error")],
        ));
    }
    metrics.push(sum_metric(
        "strata_object_store_ops_total",
        "Object-store operations",
        &store_pts,
    ));
}

pub(crate) fn kv_str(key: &str, val: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": val } })
}

fn gauge_metric(name: &str, description: &str, data_points: &[Value]) -> Value {
    json!({
        "name": name,
        "description": description,
        "gauge": { "dataPoints": data_points },
    })
}

fn gauge_pt_int(time_ns: u64, value: i64, attributes: &[Value]) -> Value {
    json!({
        "timeUnixNano": time_ns.to_string(),
        "asInt": value.to_string(),
        "attributes": attributes,
    })
}

fn gauge_pt_double(time_ns: u64, value: f64, attributes: &[Value]) -> Value {
    json!({
        "timeUnixNano": time_ns.to_string(),
        "asDouble": value,
        "attributes": attributes,
    })
}

fn sum_metric(name: &str, description: &str, data_points: &[Value]) -> Value {
    json!({
        "name": name,
        "description": description,
        "sum": {
            "aggregationTemporality": 2,
            "isMonotonic": true,
            "dataPoints": data_points,
        },
    })
}

fn sum_pt(start_ns: u64, time_ns: u64, value: u64, attributes: &[Value]) -> Value {
    json!({
        "startTimeUnixNano": start_ns.to_string(),
        "timeUnixNano": time_ns.to_string(),
        "asInt": value.to_string(),
        "attributes": attributes,
    })
}

fn histogram_metric(
    name: &str,
    description: &str,
    snap: &HistogramSnapshot,
    start_ns: u64,
    time_ns: u64,
) -> Value {
    let bucket_counts: Vec<String> = snap.bucket_counts.iter().map(ToString::to_string).collect();
    json!({
        "name": name,
        "description": description,
        "unit": "s",
        "histogram": {
            "aggregationTemporality": 2,
            "dataPoints": [{
                "startTimeUnixNano": start_ns.to_string(),
                "timeUnixNano": time_ns.to_string(),
                "count": snap.count.to_string(),
                "sum": snap.sum_secs,
                "bucketCounts": bucket_counts,
                "explicitBounds": LATENCY_BUCKETS_SECS,
            }],
        },
    })
}
