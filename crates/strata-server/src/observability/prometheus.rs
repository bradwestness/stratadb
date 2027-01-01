//! Non-blocking Prometheus text exposition (`0.0.4`) renderer for [`ServerContext`].

use std::fmt::Write as _;

use crate::grpc::ServerContext;

use super::metrics::{
    AuthDenyReason, FailoverKind, HistogramSnapshot, LATENCY_BUCKETS_SECS, MembershipAction,
    ObjectStoreOp, PartitionMetricsSnapshot, RpcMethod,
};

/// Renders all node, partition, RPC, auth, failover, backpressure, DR mirror, and object-store
/// metrics in Prometheus text exposition format (`0.0.4`) without blocking on any data-plane lock.
#[must_use]
pub fn render_prometheus(ctx: &ServerContext) -> String {
    render_prometheus_scoped(ctx, true)
}

/// Renders Prometheus metrics with optional tenant/DR redaction (`include_sensitive = false`
/// omits multi-tenant consumer/namespace/partition labels and ClusterAdmin-only DR state while
/// keeping aggregate node health, latency, RPC, and host gauges non-blocking).
#[must_use]
pub fn render_prometheus_scoped(ctx: &ServerContext, include_sensitive: bool) -> String {
    let mut out = String::with_capacity(4096);
    render_node_gauges(&mut out, ctx, include_sensitive);
    render_partition_gauges(&mut out, ctx, include_sensitive);
    render_rpc_metrics(&mut out, ctx);
    render_reliability_metrics(&mut out, ctx);
    render_object_store_metrics(&mut out, ctx);
    let node_id = escape_prom_label(&ctx.node_id);
    let live_nodes = ctx
        .peer_discovery
        .snapshot()
        .iter()
        .filter(|p| p.live)
        .count()
        .max(usize::from(ctx.is_ready()));
    write_header(
        &mut out,
        "strata_cluster_live_nodes",
        "gauge",
        "Number of currently live nodes discovered in the cluster.",
    );
    let _ = writeln!(
        out,
        "strata_cluster_live_nodes{{node_id=\"{node_id}\"}} {live_nodes}"
    );
    let host_snap = ctx.metrics.host_stats.snapshot();
    super::host_stats::render_host_metrics(&mut out, &node_id, &host_snap);
    if include_sensitive {
        super::dr_metrics::render_dr_metrics(&mut out, &node_id, &ctx.metrics.dr.snapshot());
        super::consumer_metrics::render_consumer_prometheus(&mut out, ctx);
        super::partition_load::render_host_elasticity_prometheus(&mut out, ctx);
    }
    out
}

#[allow(clippy::cast_precision_loss)]
fn render_node_gauges(out: &mut String, ctx: &ServerContext, include_sensitive: bool) {
    let node_id = escape_prom_label(&ctx.node_id);
    let zone = escape_prom_label(&ctx.zone);
    let m = &ctx.metrics;
    let ready = u8::from(ctx.is_ready());
    let draining = u8::from(ctx.is_draining());
    let auth_enabled = u8::from(ctx.is_auth_enabled_fast());
    let (_, retained_journal_bytes) = ctx.backpressure_gauges();
    let primary_upload_lag_ms = ctx.backpressure.partition_upload_lag_ms(&ctx.partition_id);
    let pid = escape_prom_label(&ctx.partition_id);

    write_header(
        out,
        "strata_node_ready",
        "gauge",
        "Whether the node is ready to serve traffic (1=ready, 0=not ready).",
    );
    let _ = writeln!(
        out,
        "strata_node_ready{{node_id=\"{node_id}\",zone=\"{zone}\"}} {ready}"
    );

    write_header(
        out,
        "strata_node_draining",
        "gauge",
        "Whether the node is draining (1=draining, 0=active).",
    );
    let _ = writeln!(
        out,
        "strata_node_draining{{node_id=\"{node_id}\",zone=\"{zone}\"}} {draining}"
    );

    write_header(
        out,
        "strata_auth_enabled",
        "gauge",
        "Whether client authentication is active (1=enabled, 0=disabled).",
    );
    let _ = writeln!(
        out,
        "strata_auth_enabled{{node_id=\"{node_id}\"}} {auth_enabled}"
    );

    write_header(
        out,
        "strata_in_flight_rpcs",
        "gauge",
        "Current number of in-flight RPCs on this node.",
    );
    let _ = writeln!(
        out,
        "strata_in_flight_rpcs{{node_id=\"{node_id}\"}} {}",
        m.in_flight_rpcs()
    );

    if include_sensitive {
        render_upload_lag_gauges(out, ctx, &node_id, &pid, primary_upload_lag_ms);
    }

    write_header(
        out,
        "strata_retained_journal_bytes",
        "gauge",
        "Retained local journal bytes.",
    );
    let journal_pid = if include_sensitive {
        pid.as_str()
    } else {
        "all"
    };
    let _ = writeln!(
        out,
        "strata_retained_journal_bytes{{partition_id=\"{journal_pid}\"}} {retained_journal_bytes}"
    );

    if include_sensitive {
        write_header(
            out,
            "strata_dr_mirror_pending_items",
            "gauge",
            "Pending items in the secondary DR object-store mirror queue.",
        );
        let _ = writeln!(
            out,
            "strata_dr_mirror_pending_items{{node_id=\"{node_id}\"}} {}",
            m.dr_mirror_pending()
        );
    }
}

#[allow(clippy::cast_precision_loss)]
fn render_upload_lag_gauges(
    out: &mut String,
    ctx: &ServerContext,
    node_id: &str,
    pid: &str,
    primary_upload_lag_ms: u64,
) {
    let mut entries = vec![(pid.to_owned(), primary_upload_lag_ms)];
    for p in ctx.snapshot_partition_metrics_nonblocking() {
        if p.partition_id == ctx.partition_id {
            continue;
        }
        let dyn_pid = escape_prom_label(&p.partition_id);
        let dyn_lag = ctx.backpressure.partition_upload_lag_ms(&p.partition_id);
        entries.push((dyn_pid, dyn_lag));
    }

    write_header(
        out,
        "strata_upload_lag_ms",
        "gauge",
        "Archive upload lag in milliseconds.",
    );
    for (part_id, lag_ms) in &entries {
        let _ = writeln!(
            out,
            "strata_upload_lag_ms{{partition_id=\"{part_id}\"}} {lag_ms}"
        );
    }

    write_header(
        out,
        "strata_archive_upload_lag_seconds",
        "gauge",
        "Archive upload lag in seconds.",
    );
    for (part_id, lag_ms) in &entries {
        let lag_secs = (*lag_ms as f64) / 1000.0;
        let _ = writeln!(
            out,
            "strata_archive_upload_lag_seconds{{node_id=\"{node_id}\",partition_id=\"{part_id}\"}} {lag_secs:.6}"
        );
    }
}

fn render_partition_gauges(out: &mut String, ctx: &ServerContext, include_sensitive: bool) {
    let partitions = ctx.snapshot_partition_metrics_nonblocking();

    write_header(
        out,
        "strata_memtable_bytes",
        "gauge",
        "Active owner memtable bytes.",
    );
    if !include_sensitive {
        let total_mem: u64 = partitions.iter().map(|p| p.memtable_bytes).sum();
        let any_deg = u8::from(partitions.iter().any(|p| p.degraded));
        let _ = writeln!(
            out,
            "strata_memtable_bytes{{partition_id=\"all\"}} {total_mem}"
        );
        let _ = writeln!(
            out,
            "# TYPE strata_partition_degraded gauge\nstrata_partition_degraded{{partition_id=\"all\"}} {any_deg}"
        );
        return;
    }
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let _ = writeln!(
            out,
            "strata_memtable_bytes{{partition_id=\"{pid}\"}} {}",
            p.memtable_bytes
        );
    }

    write_header(
        out,
        "strata_partition_degraded",
        "gauge",
        "Whether a partition is operating in degraded RF=1 mode (1=degraded, 0=healthy).",
    );
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let val = u8::from(p.degraded);
        let _ = writeln!(
            out,
            "strata_partition_degraded{{partition_id=\"{pid}\"}} {val}"
        );
    }

    write_header(
        out,
        "strata_partition_epoch",
        "gauge",
        "Current partition ownership epoch.",
    );
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let _ = writeln!(
            out,
            "strata_partition_epoch{{partition_id=\"{pid}\"}} {}",
            p.epoch
        );
    }

    write_header(
        out,
        "strata_partition_replicas",
        "gauge",
        "Current replica count configured on the partition head.",
    );
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let _ = writeln!(
            out,
            "strata_partition_replicas{{partition_id=\"{pid}\"}} {}",
            p.replicas
        );
    }

    write_header(
        out,
        "strata_fold_lag_entries",
        "gauge",
        "Committed log entries not yet folded into an SST base.",
    );
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let _ = writeln!(
            out,
            "strata_fold_lag_entries{{partition_id=\"{pid}\"}} {}",
            p.fold_lag_entries
        );
    }

    write_header(
        out,
        "strata_clock_skew_clamps_total",
        "counter",
        "Total forward wall-clock drift clamps applied by BoundedHlc (H1).",
    );
    for p in &partitions {
        let pid = escape_prom_label(&p.partition_id);
        let _ = writeln!(
            out,
            "strata_clock_skew_clamps_total{{partition_id=\"{pid}\"}} {}",
            p.clock_skew_clamps
        );
    }
}

fn render_rpc_metrics(out: &mut String, ctx: &ServerContext) {
    let m = &ctx.metrics;
    write_histogram(
        out,
        "strata_write_duration_seconds",
        "Write RPC latency distribution in seconds.",
        &m.write_duration.snapshot(),
    );
    write_histogram(
        out,
        "strata_read_duration_seconds",
        "Read/query RPC latency distribution in seconds.",
        &m.read_duration.snapshot(),
    );

    write_header(
        out,
        "strata_rpc_requests_total",
        "counter",
        "Total completed RPC requests by method and outcome.",
    );
    for method in RpcMethod::ALL {
        let label = method.as_str();
        let _ = writeln!(
            out,
            "strata_rpc_requests_total{{method=\"{label}\",status=\"ok\"}} {}",
            m.rpc_count(method, true)
        );
        let _ = writeln!(
            out,
            "strata_rpc_requests_total{{method=\"{label}\",status=\"error\"}} {}",
            m.rpc_count(method, false)
        );
    }
}

fn render_reliability_metrics(out: &mut String, ctx: &ServerContext) {
    let m = &ctx.metrics;
    write_header(
        out,
        "strata_auth_denied_total",
        "counter",
        "Total authentication and RBAC authorization denials by reason.",
    );
    for reason in AuthDenyReason::ALL {
        let _ = writeln!(
            out,
            "strata_auth_denied_total{{reason=\"{}\"}} {}",
            reason.as_str(),
            m.auth_denied_count(reason)
        );
    }

    write_header(
        out,
        "strata_failover_takeovers_total",
        "counter",
        "Total automatic partition ownership takeovers by recovery path.",
    );
    for kind in FailoverKind::ALL {
        let _ = writeln!(
            out,
            "strata_failover_takeovers_total{{kind=\"{}\"}} {}",
            kind.as_str(),
            m.failover_count(kind)
        );
    }

    write_header(
        out,
        "strata_membership_transitions_total",
        "counter",
        "Total automatic replication membership transitions.",
    );
    for action in MembershipAction::ALL {
        let _ = writeln!(
            out,
            "strata_membership_transitions_total{{action=\"{}\"}} {}",
            action.as_str(),
            m.membership_count(action)
        );
    }

    write_header(
        out,
        "strata_backpressure_events_total",
        "counter",
        "Total graduated write backpressure throttle and rejection events.",
    );
    let _ = writeln!(
        out,
        "strata_backpressure_events_total{{decision=\"throttle\"}} {}",
        m.backpressure_throttled()
    );
    let _ = writeln!(
        out,
        "strata_backpressure_events_total{{decision=\"reject\"}} {}",
        m.backpressure_rejected()
    );

    write_header(
        out,
        "strata_routing_moved_total",
        "counter",
        "Total NOT_OWNER / MOVED routing redirect responses.",
    );
    let _ = writeln!(out, "strata_routing_moved_total {}", m.routing_moved());

    write_header(
        out,
        "strata_no_quorum_total",
        "counter",
        "Total NO_QUORUM write rejections.",
    );
    let _ = writeln!(out, "strata_no_quorum_total {}", m.no_quorum());
}

fn render_object_store_metrics(out: &mut String, ctx: &ServerContext) {
    let m = &ctx.metrics;
    write_histogram(
        out,
        "strata_object_store_duration_seconds",
        "Primary/secondary object-store operation latency distribution in seconds.",
        &m.object_store_duration.snapshot(),
    );
    write_header(
        out,
        "strata_object_store_ops_total",
        "counter",
        "Total object-store operations by verb and outcome.",
    );
    for op in ObjectStoreOp::ALL {
        let label = op.as_str();
        let _ = writeln!(
            out,
            "strata_object_store_ops_total{{op=\"{label}\",status=\"ok\"}} {}",
            m.object_store_count(op, true)
        );
        let _ = writeln!(
            out,
            "strata_object_store_ops_total{{op=\"{label}\",status=\"error\"}} {}",
            m.object_store_count(op, false)
        );
    }
}

fn write_header(out: &mut String, name: &str, metric_type: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {metric_type}");
}

fn write_histogram(out: &mut String, name: &str, help: &str, snap: &HistogramSnapshot) {
    write_header(out, name, "histogram", help);
    let mut cumulative = 0_u64;
    for (idx, bound) in LATENCY_BUCKETS_SECS.iter().enumerate() {
        cumulative = cumulative.saturating_add(snap.bucket_counts[idx]);
        let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {cumulative}");
    }
    cumulative = cumulative.saturating_add(snap.bucket_counts[LATENCY_BUCKETS_SECS.len()]);
    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {cumulative}");
    let _ = writeln!(out, "{name}_sum {:.9}", snap.sum_secs);
    let _ = writeln!(out, "{name}_count {}", snap.count);
}

pub(crate) fn escape_prom_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            _ => out.push(ch),
        }
    }
    out
}

/// Captures a non-blocking partition snapshot from an owner store if its mutex is uncontended.
pub(crate) fn sample_store_nonblocking(
    partition_id: String,
    store: &tokio::sync::Mutex<strata_node::doc::PartitionDocumentStore>,
) -> Option<PartitionMetricsSnapshot> {
    let guard = store.try_lock().ok()?;
    let head = guard.owner().head();
    Some(PartitionMetricsSnapshot {
        partition_id,
        degraded: head.degraded,
        epoch: head.epoch.0,
        replicas: u64::try_from(head.replicas.len()).unwrap_or(u64::MAX),
        memtable_bytes: guard.memtable_bytes(),
        fold_lag_entries: guard.unfolded_entries(),
        clock_skew_clamps: guard.hlc().skew_clamps(),
    })
}
