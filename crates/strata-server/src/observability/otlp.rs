//! Non-blocking pure-Rust OpenTelemetry OTLP/HTTP JSON trace, log, and metrics exporter.
//!
//! Configured via standard OpenTelemetry environment variables:
//! - `OTEL_EXPORTER_OTLP_ENDPOINT` (base URL, appends `/v1/traces`, `/v1/logs`, and `/v1/metrics`)
//! - `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` / `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`
//! - `OTEL_TRACES_EXPORTER=none` / `OTEL_LOGS_EXPORTER=none` / `OTEL_METRICS_EXPORTER=none`
//! - `OTEL_EXPORTER_OTLP_HEADERS` (`k1=v1,k2=v2`)
//! - `OTEL_SERVICE_NAME` (defaults to `strata-node`)
//! - `OTEL_METRIC_EXPORT_INTERVAL` (milliseconds, default `15000`, clamped to `1000..=300000`)

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Id, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use uuid::Uuid;

use crate::grpc::ServerContext;

use super::otlp_export::{
    build_http_client, run_batched_exporter, run_metrics_exporter, unix_nanos_now,
};
use super::otlp_logs::{
    EventFieldRecorder, LOG_CHANNEL_CAPACITY, LogRecordEvent, build_logs_payload,
    severity_for_level,
};
use super::otlp_payload::{FinishedSpan, ResourceInfo, build_traces_payload};

const SPAN_CHANNEL_CAPACITY: usize = 2048;
const DEFAULT_METRIC_INTERVAL_MS: u64 = 15_000;
const MIN_METRIC_INTERVAL_MS: u64 = 1_000;
const MAX_METRIC_INTERVAL_MS: u64 = 300_000;

/// Resolved OpenTelemetry OTLP/HTTP export configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtlpConfig {
    pub traces_endpoint: Option<String>,
    pub logs_endpoint: Option<String>,
    pub metrics_endpoint: Option<String>,
    pub headers: Vec<(String, String)>,
    pub service_name: String,
    pub metric_export_interval: Duration,
}

impl OtlpConfig {
    /// Reads standard `OTEL_EXPORTER_OTLP_*` environment variables. Returns `None` when
    /// no trace, log, or metric OTLP endpoint is configured.
    #[must_use]
    pub fn from_env() -> Option<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Parses OTLP configuration from an arbitrary environment lookup (testable offline).
    #[must_use]
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Option<Self> {
        let base = lookup("OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty());
        let traces_endpoint = resolve_signal_endpoint(
            &lookup,
            "OTEL_TRACES_EXPORTER",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            base.as_deref(),
            "/v1/traces",
        );
        let logs_endpoint = resolve_signal_endpoint(
            &lookup,
            "OTEL_LOGS_EXPORTER",
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            base.as_deref(),
            "/v1/logs",
        );
        let metrics_endpoint = resolve_signal_endpoint(
            &lookup,
            "OTEL_METRICS_EXPORTER",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            base.as_deref(),
            "/v1/metrics",
        );
        if traces_endpoint.is_none() && logs_endpoint.is_none() && metrics_endpoint.is_none() {
            return None;
        }
        let service_name = lookup("OTEL_SERVICE_NAME")
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "strata-node".to_owned());
        let headers =
            lookup("OTEL_EXPORTER_OTLP_HEADERS").map_or_default(|raw| parse_otlp_headers(&raw));
        let interval_ms = lookup("OTEL_METRIC_EXPORT_INTERVAL")
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_METRIC_INTERVAL_MS)
            .clamp(MIN_METRIC_INTERVAL_MS, MAX_METRIC_INTERVAL_MS);
        Some(Self {
            traces_endpoint,
            logs_endpoint,
            metrics_endpoint,
            headers,
            service_name,
            metric_export_interval: Duration::from_millis(interval_ms),
        })
    }
}

fn resolve_signal_endpoint(
    lookup: &impl Fn(&str) -> Option<String>,
    exporter_var: &str,
    signal_endpoint_var: &str,
    base: Option<&str>,
    suffix: &str,
) -> Option<String> {
    if lookup(exporter_var).is_some_and(|v| v.trim().eq_ignore_ascii_case("none")) {
        return None;
    }
    lookup(signal_endpoint_var)
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| base.map(|b| format!("{b}{suffix}")))
}

/// Parses `k1=v1,k2=v2` `OTEL_EXPORTER_OTLP_HEADERS` values.
#[must_use]
pub fn parse_otlp_headers(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            let key = k.trim();
            let val = v.trim();
            (!key.is_empty()).then(|| (key.to_owned(), val.to_owned()))
        })
        .collect()
}

/// `tracing_subscriber::Layer` capturing `strata_*` spans and trace-correlated log events
/// into bounded non-blocking queues for OTLP/HTTP export.
pub(crate) struct OtlpTraceLayer {
    trace_tx: Option<mpsc::Sender<FinishedSpan>>,
    log_tx: Option<mpsc::Sender<LogRecordEvent>>,
}

struct SpanTiming {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    start_time_unix_nano: u64,
    attributes: Vec<(String, String)>,
    is_error: bool,
}

#[derive(Default)]
struct FieldRecorder {
    attributes: Vec<(String, String)>,
    has_error: bool,
}

impl Visit for FieldRecorder {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let name = field.name();
        if name == "error" || name == "err" {
            self.has_error = true;
        }
        self.attributes
            .push((name.to_owned(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        let name = field.name();
        if name == "error" || name == "err" {
            self.has_error = true;
        }
        self.attributes.push((name.to_owned(), value.to_owned()));
    }
}

impl<S> Layer<S> for OtlpTraceLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &tracing::span::Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        if !span.metadata().target().starts_with("strata_") {
            return;
        }
        let parent_timing = span.parent().and_then(|parent| {
            let exts = parent.extensions();
            exts.get::<SpanTiming>()
                .map(|t| (t.trace_id.clone(), t.span_id.clone()))
        });
        let (trace_id, parent_span_id) = match parent_timing {
            Some((tid, pid)) => (tid, Some(pid)),
            None => (new_trace_id(), None),
        };
        let mut recorder = FieldRecorder::default();
        attrs.record(&mut recorder);
        span.extensions_mut().insert(SpanTiming {
            trace_id,
            span_id: new_span_id(),
            parent_span_id,
            start_time_unix_nano: unix_nanos_now(),
            attributes: recorder.attributes,
            is_error: recorder.has_error,
        });
    }

    fn on_record(&self, id: &Id, values: &tracing::span::Record<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut recorder = FieldRecorder::default();
        values.record(&mut recorder);
        let mut exts = span.extensions_mut();
        if let Some(timing) = exts.get_mut::<SpanTiming>() {
            timing.attributes.extend(recorder.attributes);
            timing.is_error |= recorder.has_error;
        }
    }

    fn on_event(&self, event: &tracing::Event<'_>, ctx: Context<'_, S>) {
        let Some(ref log_tx) = self.log_tx else {
            return;
        };
        let meta = event.metadata();
        if !meta.target().starts_with("strata_") {
            return;
        }
        let mut recorder = EventFieldRecorder::default();
        event.record(&mut recorder);
        let (trace_id, span_id) = ctx
            .lookup_current()
            .and_then(|span| {
                span.extensions()
                    .get::<SpanTiming>()
                    .map(|t| (Some(t.trace_id.clone()), Some(t.span_id.clone())))
            })
            .unwrap_or((None, None));
        let (severity_number, severity_text) = severity_for_level(*meta.level());
        let record = LogRecordEvent {
            time_unix_nano: unix_nanos_now(),
            severity_number,
            severity_text,
            body: recorder.message.unwrap_or_else(|| meta.name().to_owned()),
            target: meta.target().to_owned(),
            file: meta.file().map(str::to_owned),
            line: meta.line(),
            attributes: recorder.attributes,
            trace_id,
            span_id,
        };
        let _ = log_tx.try_send(record);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(timing) = span.extensions_mut().remove::<SpanTiming>() else {
            return;
        };
        let Some(ref trace_tx) = self.trace_tx else {
            return;
        };
        let meta = span.metadata();
        let finished = FinishedSpan {
            trace_id: timing.trace_id,
            span_id: timing.span_id,
            parent_span_id: timing.parent_span_id,
            name: meta.name().to_owned(),
            target: meta.target().to_owned(),
            start_time_unix_nano: timing.start_time_unix_nano,
            end_time_unix_nano: unix_nanos_now(),
            attributes: timing.attributes,
            is_error: timing.is_error,
        };
        let _ = trace_tx.try_send(finished);
    }
}

/// Active OTLP background exporter handle; call [`OtlpHandle::shutdown`] to flush before exit.
pub struct OtlpHandle {
    config: OtlpConfig,
    shutdown_tx: watch::Sender<bool>,
    trace_task: Option<JoinHandle<()>>,
    log_task: Option<JoinHandle<()>>,
    metric_task: Option<JoinHandle<()>>,
}

impl OtlpHandle {
    /// Creates an [`OtlpTraceLayer`] and background trace/log exporter tasks for `config`.
    pub(crate) fn start_traces(config: OtlpConfig) -> (Option<OtlpTraceLayer>, Self) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let resource = ResourceInfo {
            service_name: config.service_name.clone(),
            node_id: None,
            zone: None,
        };
        let (trace_tx, trace_task) = match config.traces_endpoint.clone() {
            Some(endpoint) => {
                let (tx, rx) = mpsc::channel(SPAN_CHANNEL_CAPACITY);
                let client = build_http_client(&config.headers);
                let res = resource.clone();
                let task = tokio::spawn(run_batched_exporter(
                    client,
                    endpoint,
                    rx,
                    shutdown_rx.clone(),
                    move |batch| build_traces_payload(&res, batch),
                ));
                (Some(tx), Some(task))
            }
            None => (None, None),
        };
        let (log_tx, log_task) = match config.logs_endpoint.clone() {
            Some(endpoint) => {
                let (tx, rx) = mpsc::channel(LOG_CHANNEL_CAPACITY);
                let client = build_http_client(&config.headers);
                let task = tokio::spawn(run_batched_exporter(
                    client,
                    endpoint,
                    rx,
                    shutdown_rx,
                    move |batch| build_logs_payload(&resource, batch),
                ));
                (Some(tx), Some(task))
            }
            None => (None, None),
        };
        let layer =
            (trace_tx.is_some() || log_tx.is_some()).then_some(OtlpTraceLayer { trace_tx, log_tx });
        (
            layer,
            Self {
                config,
                shutdown_tx,
                trace_task,
                log_task,
                metric_task: None,
            },
        )
    }

    /// Attaches periodic OTLP metrics export for `ctx` if `metrics_endpoint` is configured.
    pub fn attach_metrics(&mut self, ctx: Arc<ServerContext>) {
        let Some(endpoint) = self.config.metrics_endpoint.clone() else {
            return;
        };
        let client = build_http_client(&self.config.headers);
        let resource = ResourceInfo {
            service_name: self.config.service_name.clone(),
            node_id: Some(ctx.node_id.clone()),
            zone: Some(ctx.zone.clone()),
        };
        let interval = self.config.metric_export_interval;
        let shutdown_rx = self.shutdown_tx.subscribe();
        self.metric_task = Some(tokio::spawn(run_metrics_exporter(
            client,
            endpoint,
            resource,
            ctx,
            interval,
            shutdown_rx,
        )));
    }

    /// Signals background exporters to flush remaining batches and waits for clean exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.metric_task.take() {
            let _ = task.await;
        }
        if let Some(task) = self.log_task.take() {
            let _ = task.await;
        }
        if let Some(task) = self.trace_task.take() {
            let _ = task.await;
        }
    }
}

fn new_trace_id() -> String {
    format!("{:032x}", Uuid::new_v4().as_u128())
}

fn new_span_id() -> String {
    let raw = Uuid::new_v4().as_u128();
    let low = u64::try_from(raw & u128::from(u64::MAX))
        .unwrap_or(1)
        .max(1);
    format!("{low:016x}")
}
