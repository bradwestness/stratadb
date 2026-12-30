//! Background OTLP/HTTP JSON transport, batched flushing, and periodic metrics push.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use tokio::sync::{mpsc, watch};

use crate::grpc::ServerContext;

use super::otlp_payload::{ResourceInfo, build_metrics_payload};

const BATCH_SIZE: usize = 128;
const FLUSH_INTERVAL: Duration = Duration::from_secs(2);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs a bounded-batch OTLP/HTTP JSON exporter for spans or log records until shutdown.
pub(crate) async fn run_batched_exporter<T>(
    client: reqwest::Client,
    endpoint: String,
    mut rx: mpsc::Receiver<T>,
    mut shutdown_rx: watch::Receiver<bool>,
    encode: impl Fn(&[T]) -> serde_json::Value,
) {
    let mut batch = Vec::with_capacity(BATCH_SIZE);
    let mut tick = tokio::time::interval(FLUSH_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    while let Ok(item) = rx.try_recv() {
                        batch.push(item);
                        if batch.len() >= BATCH_SIZE {
                            flush_batch(&client, &endpoint, &mut batch, &encode).await;
                        }
                    }
                    flush_batch(&client, &endpoint, &mut batch, &encode).await;
                    break;
                }
            }
            maybe_item = rx.recv() => {
                let Some(item) = maybe_item else {
                    flush_batch(&client, &endpoint, &mut batch, &encode).await;
                    break;
                };
                batch.push(item);
                if batch.len() >= BATCH_SIZE {
                    flush_batch(&client, &endpoint, &mut batch, &encode).await;
                }
            }
            _ = tick.tick() => {
                flush_batch(&client, &endpoint, &mut batch, &encode).await;
            }
        }
    }
}

async fn flush_batch<T>(
    client: &reqwest::Client,
    endpoint: &str,
    batch: &mut Vec<T>,
    encode: &impl Fn(&[T]) -> serde_json::Value,
) {
    if batch.is_empty() {
        return;
    }
    let payload = encode(batch);
    batch.clear();
    post_otlp_json(client, endpoint, &payload).await;
}

/// Periodically exports cumulative OTLP/HTTP JSON metrics and flushes once on shutdown.
pub(crate) async fn run_metrics_exporter(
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

pub(crate) async fn post_otlp_json(
    client: &reqwest::Client,
    endpoint: &str,
    payload: &serde_json::Value,
) {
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

pub(crate) fn build_http_client(headers: &[(String, String)]) -> reqwest::Client {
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

pub(crate) fn unix_nanos_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}
