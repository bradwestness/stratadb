//! Non-blocking pure-Rust OpenTelemetry OTLP/HTTP JSON trace & metrics exporter.
//!
//! Configured via standard OpenTelemetry environment variables:
//! - `OTEL_EXPORTER_OTLP_ENDPOINT` (base URL, appends `/v1/traces` and `/v1/metrics`)
//! - `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`
//! - `OTEL_EXPORTER_OTLP_HEADERS` (`k1=v1,k2=v2`)
//! - `OTEL_SERVICE_NAME` (defaults to `strata-node`)
//! - `OTEL_METRIC_EXPORT_INTERVAL` (milliseconds, default `15000`, clamped to `1000..=300000`)

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::field::{Field, Visit};
use tracing::{Id, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;
use tracing_subscriber::registry::LookupSpan;
use uuid::Uuid;

use crate::grpc::ServerContext;

use super::otlp_payload::{
    FinishedSpan, ResourceInfo, build_metrics_payload, build_traces_payload,
};

const SPAN_CHANNEL_CAPACITY: usize = 2048;
const SPAN_BATCH_SIZE: usize = 128;
const SPAN_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_METRIC_INTERVAL_MS: u64 = 15_000;
const MIN_METRIC_INTERVAL_MS: u64 = 1_000;
const MAX_METRIC_INTERVAL_MS: u64 = 300_000;

/// Resolved OpenTelemetry OTLP/HTTP export configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtlpConfig {
    pub traces_endpoint: Option<String>,
    pub metrics_endpoint: Option<String>,
    pub headers: Vec<(String, String)>,
    pub service_name: String,
    pub metric_export_interval: Duration,
}

impl OtlpConfig {
    /// Reads standard `OTEL_EXPORTER_OTLP_*` environment variables. Returns `None` when
    /// no trace or metric OTLP endpoint is configured.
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
        let traces_endpoint = lookup("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| base.as_ref().map(|b| format!("{b}/v1/traces")));
        let metrics_endpoint = lookup("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .or_else(|| base.as_ref().map(|b| format!("{b}/v1/metrics")));
        if traces_endpoint.is_none() && metrics_endpoint.is_none() {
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
            metrics_endpoint,
            headers,
            service_name,
            metric_export_interval: Duration::from_millis(interval_ms),
        })
    }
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

/// `tracing_subscriber::Layer` capturing spans and sending finished spans into a bounded queue.
pub(crate) struct OtlpTraceLayer {
    tx: mpsc::Sender<FinishedSpan>,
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

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(timing) = span.extensions_mut().remove::<SpanTiming>() else {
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
        let _ = self.tx.try_send(finished);
    }
}

/// Active OTLP background exporter handle; call [`OtlpHandle::shutdown`] to flush before exit.
pub struct OtlpHandle {
    config: OtlpConfig,
    shutdown_tx: watch::Sender<bool>,
    trace_task: Option<JoinHandle<()>>,
    metric_task: Option<JoinHandle<()>>,
}

impl OtlpHandle {
    /// Creates an [`OtlpTraceLayer`] and background trace exporter task for `config`.
    pub(crate) fn start_traces(config: OtlpConfig) -> (Option<OtlpTraceLayer>, Self) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (layer, trace_task) = match config.traces_endpoint.clone() {
            Some(endpoint) => {
                let (tx, rx) = mpsc::channel(SPAN_CHANNEL_CAPACITY);
                let client = build_http_client(&config.headers);
                let resource = ResourceInfo {
                    service_name: config.service_name.clone(),
                    node_id: None,
                    zone: None,
                };
                let task = tokio::spawn(run_trace_exporter(
                    client,
                    endpoint,
                    resource,
                    rx,
                    shutdown_rx,
                ));
                (Some(OtlpTraceLayer { tx }), Some(task))
            }
            None => (None, None),
        };
        (
            layer,
            Self {
                config,
                shutdown_tx,
                trace_task,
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
        if let Some(task) = self.trace_task.take() {
            let _ = task.await;
        }
    }
}

async fn run_trace_exporter(
    client: reqwest::Client,
    endpoint: String,
    resource: ResourceInfo,
    mut rx: mpsc::Receiver<FinishedSpan>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut batch = Vec::with_capacity(SPAN_BATCH_SIZE);
    let mut tick = tokio::time::interval(SPAN_FLUSH_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    while let Ok(span) = rx.try_recv() {
                        batch.push(span);
                        if batch.len() >= SPAN_BATCH_SIZE {
                            flush_spans(&client, &endpoint, &resource, &mut batch).await;
                        }
                    }
                    flush_spans(&client, &endpoint, &resource, &mut batch).await;
                    break;
                }
            }
            maybe_span = rx.recv() => {
                let Some(span) = maybe_span else {
                    flush_spans(&client, &endpoint, &resource, &mut batch).await;
                    break;
                };
                batch.push(span);
                if batch.len() >= SPAN_BATCH_SIZE {
                    flush_spans(&client, &endpoint, &resource, &mut batch).await;
                }
            }
            _ = tick.tick() => {
                flush_spans(&client, &endpoint, &resource, &mut batch).await;
            }
        }
    }
}

async fn flush_spans(
    client: &reqwest::Client,
    endpoint: &str,
    resource: &ResourceInfo,
    batch: &mut Vec<FinishedSpan>,
) {
    if batch.is_empty() {
        return;
    }
    let payload = build_traces_payload(resource, batch);
    batch.clear();
    post_otlp_json(client, endpoint, &payload).await;
}

async fn run_metrics_exporter(
    client: reqwest::Client,
    endpoint: String,
    resource: ResourceInfo,
    ctx: Arc<ServerContext>,
    interval: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let start_ns = unix_nanos_now();
    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate first tick so metrics start exporting after one interval.
    let _ = tick.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    let payload = build_metrics_payload(&resource, &ctx, start_ns, unix_nanos_now());
                    post_otlp_json(&client, &endpoint, &payload).await;
                    break;
                }
            }
            _ = tick.tick() => {
                let payload = build_metrics_payload(&resource, &ctx, start_ns, unix_nanos_now());
                post_otlp_json(&client, &endpoint, &payload).await;
            }
        }
    }
}

async fn post_otlp_json(client: &reqwest::Client, endpoint: &str, payload: &serde_json::Value) {
    let Ok(body) = serde_json::to_vec(payload) else {
        return;
    };
    let _ = client
        .post(endpoint)
        .header(CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await;
}

fn build_http_client(headers: &[(String, String)]) -> reqwest::Client {
    crate::security::ensure_crypto_provider();
    let mut map = HeaderMap::new();
    for (k, v) in headers {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            map.insert(name, val);
        }
    }
    reqwest::Client::builder()
        .timeout(HTTP_TIMEOUT)
        .default_headers(map)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new())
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

fn unix_nanos_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}
