//! Per-RPC latency histograms, completion counters, error classification, and tracing spans.

use std::future::Future;
use std::pin::Pin;
use std::time::Instant;

use strata_proto::decode_error_detail;
use tonic::Status;
use tracing::Instrument;

use crate::grpc::ServerContext;
use crate::observability::RpcMethod;

/// Runs a write RPC future inside a `strata.rpc` tracing span and records write latency,
/// request completion status, and routing/quorum rejection counters.
pub(super) async fn observe_write<T>(
    ctx: &ServerContext,
    method: RpcMethod,
    fut: Pin<Box<dyn Future<Output = Result<T, Status>> + Send + '_>>,
) -> Result<T, Status> {
    let started = Instant::now();
    let span = tracing::info_span!("strata.rpc", method = method.as_str(), kind = "write");
    let res = fut.instrument(span).await;
    ctx.metrics
        .record_write(method, started.elapsed(), res.is_ok());
    if let Err(ref status) = res {
        record_status_reason(ctx, status);
    }
    res
}

/// Runs a read/query RPC future inside a `strata.rpc` tracing span and records read latency,
/// request completion status, and routing/quorum rejection counters.
pub(super) async fn observe_read<T>(
    ctx: &ServerContext,
    method: RpcMethod,
    fut: Pin<Box<dyn Future<Output = Result<T, Status>> + Send + '_>>,
) -> Result<T, Status> {
    let started = Instant::now();
    let span = tracing::info_span!("strata.rpc", method = method.as_str(), kind = "read");
    let res = fut.instrument(span).await;
    ctx.metrics
        .record_read(method, started.elapsed(), res.is_ok());
    if let Err(ref status) = res {
        record_status_reason(ctx, status);
    }
    res
}

fn record_status_reason(ctx: &ServerContext, status: &Status) {
    let Ok(detail) = decode_error_detail(status.details()) else {
        return;
    };
    let Some(info) = detail.info.as_ref() else {
        return;
    };
    match info.reason.as_str() {
        "MOVED" | "NOT_OWNER" => ctx.metrics.record_routing_moved(),
        "NO_QUORUM" => ctx.metrics.record_no_quorum(),
        _ => {}
    }
}
