//! Server observability: lock-free Prometheus metrics, structured text/JSON logging,
//! and optional OpenTelemetry OTLP/HTTP trace & metrics export.

pub(crate) mod consumer_metrics;
pub mod dr_metrics;
pub mod host_stats;
pub mod metrics;
pub mod otlp;
mod otlp_export;
pub mod otlp_logs;
pub mod otlp_payload;
pub(crate) mod partition_load;
pub mod prometheus;
#[cfg(test)]
mod tests;

use clap::ValueEnum;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::prelude::*;

pub use metrics::{
    AtomicHistogram, AuthDenyReason, FailoverKind, HistogramSnapshot, LATENCY_BUCKETS_SECS,
    MembershipAction, ObjectStoreOp, PartitionMetricsSnapshot, RpcMethod, ServerMetrics,
};
pub use otlp::{OtlpConfig, OtlpHandle};
pub use prometheus::{render_prometheus, render_prometheus_scoped};

/// Structured log output format for `strata-node` (`stderr`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// Human-readable ANSI/plain-text tracing log lines (default).
    #[default]
    Text,
    /// Newline-delimited JSON logs for centralized log aggregators.
    Json,
}

/// Initializes process-global `tracing` logging (`stderr`, honoring `RUST_LOG`) and optional
/// OpenTelemetry OTLP/HTTP trace + metrics export when `otlp_config` is provided.
pub fn init_tracing(format: LogFormat, otlp_config: Option<OtlpConfig>) -> Option<OtlpHandle> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let (otlp_layer, handle) = match otlp_config {
        Some(cfg) => {
            let (layer, h) = OtlpHandle::start_traces(cfg);
            (layer, Some(h))
        }
        None => (None, None),
    };
    let registry = tracing_subscriber::registry().with(filter).with(otlp_layer);
    match format {
        LogFormat::Text => {
            let _ = registry
                .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
                .try_init();
        }
        LogFormat::Json => {
            let _ = registry
                .with(
                    tracing_subscriber::fmt::layer()
                        .json()
                        .with_writer(std::io::stderr),
                )
                .try_init();
        }
    }
    handle
}
