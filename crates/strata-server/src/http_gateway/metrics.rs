//! Operational HTTP endpoints (`GET /readyz` and Prometheus `GET /metrics`) for `strata-server`.

use std::fmt::Write as _;
use std::sync::Arc;

use serde_json::json;

use crate::grpc::ServerContext;

use super::HttpResponse;

/// Serves `GET /readyz`: returns HTTP `200 OK` when the node has completed startup activation
/// and is not draining; otherwise returns HTTP `503 Service Unavailable`.
pub(super) fn handle_readyz(ctx: &Arc<ServerContext>) -> HttpResponse {
    let ready = ctx.is_ready();
    let draining = ctx.is_draining();
    let ok = ready && !draining;
    let body = json!({
        "node_id": ctx.node_id,
        "zone": ctx.zone,
        "ready": ready,
        "draining": draining,
        "version": env!("CARGO_PKG_VERSION"),
    });
    if ok {
        HttpResponse::json(200, "OK", &body)
    } else {
        HttpResponse::json(503, "Service Unavailable", &body)
    }
}

/// Serves `GET /metrics` in Prometheus text exposition format (`0.0.4`) without blocking on the
/// data-plane `PartitionDocumentStore` mutex or auth lock.
pub(super) fn handle_metrics(ctx: &Arc<ServerContext>) -> HttpResponse {
    let ready = u8::from(ctx.is_ready());
    let draining = u8::from(ctx.is_draining());
    let auth_enabled = u8::from(ctx.is_auth_enabled_fast());
    let (upload_lag_ms, retained_journal_bytes) = ctx.backpressure_gauges();
    let memtable_bytes = ctx.memtable_bytes_nonblocking();
    let node_id = escape_prom_label(&ctx.node_id);
    let zone = escape_prom_label(&ctx.zone);
    let pid = escape_prom_label(&ctx.partition_id);

    let mut out = String::with_capacity(1024);
    let _ = writeln!(
        out,
        "# HELP strata_node_ready Whether the node is ready to serve traffic (1=ready, 0=not ready)."
    );
    let _ = writeln!(out, "# TYPE strata_node_ready gauge");
    let _ = writeln!(
        out,
        "strata_node_ready{{node_id=\"{node_id}\",zone=\"{zone}\"}} {ready}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_node_draining Whether the node is draining (1=draining, 0=active)."
    );
    let _ = writeln!(out, "# TYPE strata_node_draining gauge");
    let _ = writeln!(
        out,
        "strata_node_draining{{node_id=\"{node_id}\",zone=\"{zone}\"}} {draining}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_auth_enabled Whether client authentication is active (1=enabled, 0=disabled)."
    );
    let _ = writeln!(out, "# TYPE strata_auth_enabled gauge");
    let _ = writeln!(
        out,
        "strata_auth_enabled{{node_id=\"{node_id}\"}} {auth_enabled}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_upload_lag_ms Archive upload lag in milliseconds."
    );
    let _ = writeln!(out, "# TYPE strata_upload_lag_ms gauge");
    let _ = writeln!(
        out,
        "strata_upload_lag_ms{{partition_id=\"{pid}\"}} {upload_lag_ms}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_retained_journal_bytes Retained local journal bytes."
    );
    let _ = writeln!(out, "# TYPE strata_retained_journal_bytes gauge");
    let _ = writeln!(
        out,
        "strata_retained_journal_bytes{{partition_id=\"{pid}\"}} {retained_journal_bytes}"
    );
    let _ = writeln!(
        out,
        "# HELP strata_memtable_bytes Active owner memtable bytes."
    );
    let _ = writeln!(out, "# TYPE strata_memtable_bytes gauge");
    let _ = writeln!(
        out,
        "strata_memtable_bytes{{partition_id=\"{pid}\"}} {memtable_bytes}"
    );

    HttpResponse {
        status: 200,
        reason: "OK",
        content_type: "text/plain; version=0.0.4; charset=utf-8",
        extra_headers: Vec::new(),
        body: out.into_bytes(),
    }
}

fn escape_prom_label(raw: &str) -> String {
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
