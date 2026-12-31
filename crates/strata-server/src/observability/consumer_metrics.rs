//! KEDA-ready Prometheus & OTLP metrics for brokerless competing-consumer dispatchers:
//! - `strata_consumer_lag_entries{namespace,keyspace,consumer_group,partition_id}`
//! - `strata_consumer_in_flight{namespace,keyspace,consumer_group,partition_id}`
//! - `strata_consumer_dlq_total{namespace,keyspace,consumer_group,partition_id}`

use std::fmt::Write as _;

use serde_json::{Value, json};
use strata_node::feed::DispatchMetricsSnapshot;

use crate::grpc::ServerContext;
use crate::grpc::consume_service::ingest::live_partition_tip_nonblocking;

use super::prometheus::escape_prom_label;

/// Computes live lag dynamically against the partition's current non-blocking commit tip
/// so KEDA scale-from-zero (`0 -> N`) observes new writes even with zero connected workers.
fn dynamic_lag(ctx: &ServerContext, partition_id: &str, snap: DispatchMetricsSnapshot) -> u64 {
    let live_tip = live_partition_tip_nonblocking(ctx, partition_id)
        .unwrap_or(snap.tip_position)
        .max(snap.tip_position);
    let unloaded = live_tip.saturating_sub(snap.loaded_through);
    (snap.window_buffered as u64).saturating_add(unloaded)
}

/// Renders non-blocking competing-consumer lag, in-flight, and DLQ Prometheus metrics.
pub(crate) fn render_consumer_prometheus(out: &mut String, ctx: &ServerContext) {
    let entries = ctx.dispatchers.snapshot_metrics_nonblocking();
    let _ = writeln!(
        out,
        "# HELP strata_consumer_lag_entries Unacknowledged change-feed records remaining for a competing-consumer group on a partition."
    );
    let _ = writeln!(out, "# TYPE strata_consumer_lag_entries gauge");
    for (k, s) in &entries {
        let labels = format_labels(
            &k.namespace,
            &k.keyspace,
            &k.consumer_group,
            &k.partition_id,
        );
        let lag = dynamic_lag(ctx, &k.partition_id, *s);
        let _ = writeln!(out, "strata_consumer_lag_entries{{{labels}}} {lag}");
    }

    let _ = writeln!(
        out,
        "# HELP strata_consumer_in_flight Change-feed records currently leased to workers in a competing-consumer group."
    );
    let _ = writeln!(out, "# TYPE strata_consumer_in_flight gauge");
    for (k, s) in &entries {
        let labels = format_labels(
            &k.namespace,
            &k.keyspace,
            &k.consumer_group,
            &k.partition_id,
        );
        let _ = writeln!(out, "strata_consumer_in_flight{{{labels}}} {}", s.in_flight);
    }

    let _ = writeln!(
        out,
        "# HELP strata_consumer_dlq_total Total poison records isolated to dead-letter storage by a competing-consumer group."
    );
    let _ = writeln!(out, "# TYPE strata_consumer_dlq_total counter");
    for (k, s) in &entries {
        let labels = format_labels(
            &k.namespace,
            &k.keyspace,
            &k.consumer_group,
            &k.partition_id,
        );
        let _ = writeln!(out, "strata_consumer_dlq_total{{{labels}}} {}", s.dlq_total);
    }
}

/// Appends KEDA competing-consumer lag, in-flight, and DLQ metrics to an OTLP metrics batch.
pub(crate) fn append_consumer_otlp_metrics(
    metrics: &mut Vec<Value>,
    ctx: &ServerContext,
    start_ns: u64,
    now_ns: u64,
) {
    let entries = ctx.dispatchers.snapshot_metrics_nonblocking();
    if entries.is_empty() {
        return;
    }
    let mut lag_pts = Vec::with_capacity(entries.len());
    let mut inflight_pts = Vec::with_capacity(entries.len());
    let mut dlq_pts = Vec::with_capacity(entries.len());
    for (k, s) in entries {
        let lag = dynamic_lag(ctx, &k.partition_id, s);
        let attrs = vec![
            kv("namespace", &k.namespace),
            kv("keyspace", &k.keyspace),
            kv("consumer_group", &k.consumer_group),
            kv("partition_id", &k.partition_id),
        ];
        lag_pts.push(json!({
            "attributes": attrs,
            "timeUnixNano": now_ns.to_string(),
            "asInt": i64::try_from(lag).unwrap_or(i64::MAX).to_string(),
        }));
        inflight_pts.push(json!({
            "attributes": attrs,
            "timeUnixNano": now_ns.to_string(),
            "asInt": i64::try_from(s.in_flight).unwrap_or(i64::MAX).to_string(),
        }));
        dlq_pts.push(json!({
            "attributes": attrs,
            "startTimeUnixNano": start_ns.to_string(),
            "timeUnixNano": now_ns.to_string(),
            "asInt": i64::try_from(s.dlq_total).unwrap_or(i64::MAX).to_string(),
        }));
    }
    metrics.push(json!({
        "name": "strata_consumer_lag_entries",
        "gauge": { "dataPoints": lag_pts },
    }));
    metrics.push(json!({
        "name": "strata_consumer_in_flight",
        "gauge": { "dataPoints": inflight_pts },
    }));
    metrics.push(json!({
        "name": "strata_consumer_dlq_total",
        "sum": {
            "aggregationTemporality": 2,
            "isMonotonic": true,
            "dataPoints": dlq_pts,
        },
    }));
}

fn format_labels(ns: &str, ks: &str, group: &str, pid: &str) -> String {
    format!(
        "namespace=\"{}\",keyspace=\"{}\",consumer_group=\"{}\",partition_id=\"{}\"",
        escape_prom_label(ns),
        escape_prom_label(ks),
        escape_prom_label(group),
        escape_prom_label(pid),
    )
}

fn kv(key: &str, val: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": val } })
}
