//! Operational HTTP endpoints (`GET /readyz` and Prometheus `GET /metrics`) for `strata-server`.

use std::sync::Arc;

use serde_json::json;

use crate::grpc::ServerContext;
use crate::observability::render_prometheus_scoped;

use super::{HttpAuth, HttpResponse};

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
/// data-plane `PartitionDocumentStore` mutex or (for unauthenticated scrapes) the auth lock.
///
/// When authentication is enabled, unauthenticated or non-`ClusterAdmin` scrapes receive
/// aggregate node/RPC/host metrics with multi-tenant partition/namespace/consumer labels and
/// ClusterAdmin-only DR state redacted.
pub(super) async fn handle_metrics(ctx: &Arc<ServerContext>, auth: HttpAuth<'_>) -> HttpResponse {
    let include_sensitive = if !ctx.is_auth_enabled_fast() {
        true
    } else if auth.auth_header.is_none() && auth.peer_cert.is_none() {
        false
    } else {
        ctx.authorize_http_cluster_admin(auth.auth_header, auth.peer_cert)
            .await
            .is_ok()
    };
    let body = render_prometheus_scoped(ctx, include_sensitive);
    HttpResponse {
        status: 200,
        reason: "OK",
        content_type: "text/plain; version=0.0.4; charset=utf-8",
        extra_headers: Vec::new(),
        body: body.into_bytes(),
    }
}
