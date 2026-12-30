//! High-fanout live streaming (`StrataFeed::Watch`) benchmark measuring end-to-end
//! commit-to-delivery latency across concurrent subscribers.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use bytes::Bytes;
use stratadb_client::{
    KeyElement, KeyPattern, KeyspaceRef, PutOptions, StrataClient, WatchItemEvent, WatchOptions,
};

use crate::metrics::{BenchReport, LatencyHistogram, ServerMetricsSnapshot, scrape_server_metrics};
use crate::target::BenchTarget;
use crate::task_group::TaskGroupGuard;

/// Default maximum wait for all watch subscribers to complete initial sync.
const DEFAULT_SYNC_TIMEOUT: Duration = Duration::from_secs(10);

type ReadyOutcome = std::result::Result<Duration, String>;

/// CLI arguments for the `stream` fanout benchmark.
#[derive(Clone, Debug, clap::Args)]
pub struct StreamBenchArgs {
    /// Concurrent `Watch` subscriber streams.
    #[arg(long, default_value_t = 16)]
    pub subscribers: usize,
    /// Concurrent writer tasks publishing matching events.
    #[arg(long, default_value_t = 4)]
    pub writers: usize,
    /// Measured run duration in seconds.
    #[arg(long, default_value_t = 10)]
    pub duration_secs: u64,
    /// Partition ID to watch (default `p0`).
    #[arg(long, default_value_t = String::from("p0"))]
    pub partition_id: String,
    /// Request `include_initial = true` on each subscriber before tailing live transitions.
    #[arg(long, default_value_t = true)]
    pub include_initial: bool,
}

/// Runs the concurrent `Watch` fanout benchmark and returns end-to-end delivery latency stats.
pub async fn run(target: &BenchTarget, args: &StreamBenchArgs) -> Result<BenchReport> {
    run_with_sync_timeout(target, args, DEFAULT_SYNC_TIMEOUT).await
}

async fn run_with_sync_timeout(
    target: &BenchTarget,
    args: &StreamBenchArgs,
    sync_timeout: Duration,
) -> Result<BenchReport> {
    let before = scrape_optional_metrics(target.metrics_url.as_deref()).await;

    // Seed one matching doc so include_initial exercises initial snapshot cut handoff.
    target
        .client
        .put(
            &target.keyspace,
            &[KeyElement::str("stream"), KeyElement::str("seed")],
            Bytes::from(format!(r#"{{"sent_us":{},"hot":true}}"#, now_unix_us())),
            PutOptions::default(),
        )
        .await?;

    let stop = Arc::new(AtomicBool::new(false));
    let subscriber_count = args.subscribers.max(1);
    let mut sub_handles = TaskGroupGuard::new(Arc::clone(&stop));
    let mut ready_rxs = Vec::with_capacity(subscriber_count);
    for _ in 0..subscriber_count {
        let (tx, rx) = tokio::sync::oneshot::channel();
        ready_rxs.push(rx);
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let pid = args.partition_id.clone();
        let include_initial = args.include_initial;
        let stop_flag = Arc::clone(&stop);
        sub_handles.spawn(async move {
            run_watch_subscriber(client, ks, pid, include_initial, stop_flag, tx).await
        });
    }

    let (sync_hist, sync_errs) = match await_initial_syncs(ready_rxs, sync_timeout).await {
        Ok(res) => res,
        Err(err) => {
            sub_handles.abort_and_drain().await;
            return Err(err);
        }
    };

    let started = Instant::now();
    let writer_count = args.writers.max(1);
    let mut writer_handles = TaskGroupGuard::new(Arc::clone(&stop));
    for w in 0..writer_count {
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let stop_flag = Arc::clone(&stop);
        writer_handles
            .spawn(async move { run_stream_writer(w as u64, client, ks, stop_flag).await });
    }

    tokio::time::sleep(Duration::from_secs(args.duration_secs.max(1))).await;
    stop.store(true, Ordering::Release);
    let elapsed = started.elapsed();

    let writer_results = match writer_handles.join_all().await {
        Ok(res) => res,
        Err(err) => {
            sub_handles.abort_and_drain().await;
            return Err(err);
        }
    };
    let (write_hist, write_err) = merge_worker_results(writer_results);

    let sub_results = sub_handles.join_all().await?;
    let (e2e_hist, sub_err) = merge_worker_results(sub_results);

    let after = scrape_optional_metrics(target.metrics_url.as_deref()).await;

    Ok(BenchReport {
        workload: format!(
            "stream (subscribers={}, writers={}, include_initial={})",
            args.subscribers, args.writers, args.include_initial
        ),
        elapsed_secs: elapsed.as_secs_f64(),
        operations: vec![
            write_hist.summarize("WriterPut", write_err, elapsed),
            e2e_hist.summarize("WatchE2EDelivery", sub_err, elapsed),
            sync_hist.summarize("InitialSync", sync_errs, elapsed),
        ],
        server_metrics_before: before,
        server_metrics_after: after,
        notes: vec![format!(
            "endpoint={} fanout_events_delivered={}",
            target.endpoint,
            e2e_hist.count()
        )],
    })
}

async fn scrape_optional_metrics(url: Option<&str>) -> Option<ServerMetricsSnapshot> {
    match url {
        Some(u) => scrape_server_metrics(u).await,
        None => None,
    }
}

fn merge_worker_results(results: Vec<(LatencyHistogram, u64)>) -> (LatencyHistogram, u64) {
    let mut hist = LatencyHistogram::new();
    let mut errs = 0_u64;
    for (worker_hist, worker_err) in results {
        hist.merge(&worker_hist);
        errs = errs.saturating_add(worker_err);
    }
    (hist, errs)
}

async fn await_initial_syncs(
    ready_rxs: Vec<tokio::sync::oneshot::Receiver<ReadyOutcome>>,
    sync_timeout: Duration,
) -> Result<(LatencyHistogram, u64)> {
    let deadline = tokio::time::Instant::now() + sync_timeout;
    let mut sync_hist = LatencyHistogram::new();
    let mut sync_errs = 0_u64;
    let mut last_err: Option<String> = None;

    for rx in ready_rxs {
        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(sync_dur))) => sync_hist.record(sync_dur),
            Ok(Ok(Err(reason))) => {
                sync_errs = sync_errs.saturating_add(1);
                last_err.get_or_insert(reason);
            }
            Ok(Err(_closed)) => {
                sync_errs = sync_errs.saturating_add(1);
                last_err.get_or_insert_with(|| "subscriber exited before initial sync".to_owned());
            }
            Err(_elapsed) => {
                bail!(
                    "timed out waiting for watch subscribers to complete initial sync after \
                     {sync_timeout:?} ({} synced, {sync_errs} failed)",
                    sync_hist.count()
                );
            }
        }
    }

    if sync_hist.count() == 0 {
        let detail = last_err.unwrap_or_else(|| "no subscribers synced".to_owned());
        bail!("zero watch subscribers completed initial sync ({sync_errs} failed): {detail}");
    }

    Ok((sync_hist, sync_errs))
}

fn succeed_ready(
    ready_tx: &mut Option<tokio::sync::oneshot::Sender<ReadyOutcome>>,
    elapsed: Duration,
) {
    if let Some(tx) = ready_tx.take() {
        let _ = tx.send(Ok(elapsed));
    }
}

fn fail_ready(
    ready_tx: &mut Option<tokio::sync::oneshot::Sender<ReadyOutcome>>,
    reason: String,
) -> bool {
    if let Some(tx) = ready_tx.take() {
        let _ = tx.send(Err(reason));
        true
    } else {
        false
    }
}

fn record_delivery_event(hist: &mut LatencyHistogram, synced: bool, new_json: Option<&[u8]>) {
    if !synced {
        return;
    }
    let Some(raw) = new_json else {
        return;
    };
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(raw) else {
        return;
    };
    if let Some(sent_us) = val.get("sent_us").and_then(serde_json::Value::as_u64) {
        let e2e_us = now_unix_us().saturating_sub(sent_us);
        hist.record_us(e2e_us);
    }
}

async fn run_watch_subscriber(
    client: StrataClient,
    ks: KeyspaceRef,
    partition_id: String,
    include_initial: bool,
    stop: Arc<AtomicBool>,
    ready_tx: tokio::sync::oneshot::Sender<ReadyOutcome>,
) -> (LatencyHistogram, u64) {
    let mut hist = LatencyHistogram::new();
    let mut errs = 0_u64;
    let opened = Instant::now();
    let pat = KeyPattern::new().eq(KeyElement::str("stream")).any();
    let mut stream = match client
        .watch(
            &ks,
            &pat,
            WatchOptions {
                filter_cel: Some("doc.hot == true".to_owned()),
                partition_id,
                include_initial,
                max_batch_size: 128,
            },
        )
        .await
    {
        Ok(stream) => stream,
        Err(err) => {
            let _ = ready_tx.send(Err(format!("watch open failed: {err}")));
            return (hist, 1);
        }
    };

    let mut ready_tx = Some(ready_tx);
    if !include_initial {
        succeed_ready(&mut ready_tx, opened.elapsed());
    }

    while !stop.load(Ordering::Acquire) {
        let next = tokio::time::timeout(Duration::from_millis(200), stream.next_item()).await;
        match next {
            Ok(Ok(Some(WatchItemEvent::InitialSyncComplete))) => {
                succeed_ready(&mut ready_tx, opened.elapsed());
            }
            Ok(Ok(Some(WatchItemEvent::Event(ev)))) => {
                record_delivery_event(&mut hist, ready_tx.is_none(), ev.new_json.as_deref());
            }
            Ok(Ok(Some(_))) | Err(_) => {}
            Ok(Ok(None)) => {
                let unsynced = fail_ready(
                    &mut ready_tx,
                    "watch stream closed before InitialSyncComplete".to_owned(),
                );
                errs = errs.saturating_add(u64::from(unsynced));
                break;
            }
            Ok(Err(err)) => {
                errs = errs.saturating_add(1);
                fail_ready(
                    &mut ready_tx,
                    format!("watch stream error before InitialSyncComplete: {err}"),
                );
                break;
            }
        }
    }
    fail_ready(
        &mut ready_tx,
        "watch subscriber stopped before InitialSyncComplete".to_owned(),
    );
    (hist, errs)
}

async fn run_stream_writer(
    worker_id: u64,
    client: StrataClient,
    ks: KeyspaceRef,
    stop: Arc<AtomicBool>,
) -> (LatencyHistogram, u64) {
    let mut hist = LatencyHistogram::new();
    let mut errs = 0_u64;
    let mut seq = 0_u64;
    while !stop.load(Ordering::Acquire) {
        let key = vec![
            KeyElement::str("stream"),
            KeyElement::str(format!("w{worker_id}-k{}", seq % 32)),
        ];
        let payload = Bytes::from(format!(
            r#"{{"sent_us":{},"hot":true,"seq":{seq}}}"#,
            now_unix_us()
        ));
        let started = Instant::now();
        match client.put(&ks, &key, payload, PutOptions::default()).await {
            Ok(_) => hist.record(started.elapsed()),
            Err(_) => errs = errs.saturating_add(1),
        }
        seq = seq.saturating_add(1);
    }
    (hist, errs)
}

fn now_unix_us() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
