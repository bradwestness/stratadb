//! Long-running soak workload with mixed overwrites, deletes, and short-TTL churn plus
//! periodic latency/metrics checkpointing to detect leaks and compaction tail spikes.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use stratadb_client::{DeleteOptions, KeyspaceRef, PutOptions, ReadMode, StrataClient};

use crate::metrics::{BenchReport, LatencyHistogram, scrape_server_metrics};
use crate::target::BenchTarget;
use crate::task_group::TaskGroupGuard;
use crate::workload::{build_catalog_doc, catalog_key};

/// CLI arguments for the `soak` churn & compaction stability workload.
#[derive(Clone, Debug, clap::Args)]
pub struct SoakArgs {
    /// Concurrent worker tasks.
    #[arg(long, default_value_t = 8)]
    pub workers: usize,
    /// Total soak duration in seconds.
    #[arg(long, default_value_t = 60)]
    pub duration_secs: u64,
    /// Periodic checkpoint reporting interval in seconds.
    #[arg(long, default_value_t = 10)]
    pub report_interval_secs: u64,
    /// Keyspace working set size.
    #[arg(long, default_value_t = 2_000)]
    pub keys: u64,
    /// Payload size per document in bytes.
    #[arg(long, default_value_t = 1_024)]
    pub payload_bytes: usize,
    /// TTL seconds stamped on churning documents (`0` disables TTL churn).
    #[arg(long, default_value_t = 5)]
    pub ttl_seconds: u64,
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 7)]
    pub seed: u64,
}

/// Runs the sustained soak workload and returns a [`BenchReport`] with periodic interval notes.
pub async fn run(target: &BenchTarget, args: &SoakArgs) -> Result<BenchReport> {
    let before = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    let stop = Arc::new(AtomicBool::new(false));
    let interval_ops = Arc::new(AtomicU64::new(0));
    let interval_errs = Arc::new(AtomicU64::new(0));
    let mut handles = TaskGroupGuard::new(Arc::clone(&stop));
    for w in 0..args.workers.max(1) {
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let args_c = args.clone();
        let stop_flag = Arc::clone(&stop);
        let ops_ctr = Arc::clone(&interval_ops);
        let err_ctr = Arc::clone(&interval_errs);
        handles.spawn(async move {
            run_soak_worker(w as u64, client, ks, args_c, stop_flag, ops_ctr, err_ctr).await
        });
    }

    let started = Instant::now();
    let total_dur = Duration::from_secs(args.duration_secs.max(1));
    let report_interval = Duration::from_secs(args.report_interval_secs.max(1));
    let mut notes = Vec::new();
    while started.elapsed() < total_dur {
        let rem = total_dur.saturating_sub(started.elapsed());
        tokio::time::sleep(rem.min(report_interval)).await;
        let ops = interval_ops.swap(0, Ordering::Relaxed);
        let errs = interval_errs.swap(0, Ordering::Relaxed);
        let mem = match &target.metrics_url {
            Some(url) => scrape_server_metrics(url)
                .await
                .and_then(|s| s.memtable_bytes),
            None => None,
        };
        let msg = format!(
            "t={:.1}s interval_ops={ops} interval_errs={errs} memtable_bytes={mem:?}",
            started.elapsed().as_secs_f64()
        );
        eprintln!("[soak] {msg}");
        notes.push(msg);
    }

    stop.store(true, Ordering::Release);
    let elapsed = started.elapsed();

    let mut put_hist = LatencyHistogram::new();
    let mut get_hist = LatencyHistogram::new();
    let mut del_hist = LatencyHistogram::new();
    let mut put_err = 0_u64;
    let mut get_err = 0_u64;
    let mut del_err = 0_u64;
    for (ph, pe, gh, ge, dh, de) in handles.join_all().await? {
        put_hist.merge(&ph);
        get_hist.merge(&gh);
        del_hist.merge(&dh);
        put_err = put_err.saturating_add(pe);
        get_err = get_err.saturating_add(ge);
        del_err = del_err.saturating_add(de);
    }

    let after = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    Ok(BenchReport {
        workload: format!(
            "soak (workers={}, duration={}s, ttl={}s)",
            args.workers, args.duration_secs, args.ttl_seconds
        ),
        elapsed_secs: elapsed.as_secs_f64(),
        operations: vec![
            put_hist.summarize("Put(TTL/churn)", put_err, elapsed),
            get_hist.summarize("Get", get_err, elapsed),
            del_hist.summarize("Delete", del_err, elapsed),
        ],
        server_metrics_before: before,
        server_metrics_after: after,
        notes,
    })
}

async fn run_soak_worker(
    worker_id: u64,
    client: StrataClient,
    ks: KeyspaceRef,
    args: SoakArgs,
    stop: Arc<AtomicBool>,
    ops_ctr: Arc<AtomicU64>,
    err_ctr: Arc<AtomicU64>,
) -> (
    LatencyHistogram,
    u64,
    LatencyHistogram,
    u64,
    LatencyHistogram,
    u64,
) {
    let mut rng = SmallRng::seed_from_u64(args.seed.wrapping_add(worker_id.wrapping_mul(104_729)));
    let mut put_hist = LatencyHistogram::new();
    let mut get_hist = LatencyHistogram::new();
    let mut del_hist = LatencyHistogram::new();
    let mut put_err = 0_u64;
    let mut get_err = 0_u64;
    let mut del_err = 0_u64;
    let mut seq = 1_u64;

    while !stop.load(Ordering::Acquire) {
        let id = rng.random_range(0..args.keys.max(1));
        let roll: u8 = rng.random_range(0..100);
        let started = Instant::now();
        let ok = if roll < 60 {
            let mut opts = PutOptions::default();
            if args.ttl_seconds > 0 && roll < 30 {
                opts.ttl_seconds = Some(args.ttl_seconds);
            }
            let doc = build_catalog_doc(id, seq, args.payload_bytes);
            let res = client.put(&ks, &catalog_key(id), doc, opts).await;
            if res.is_ok() {
                put_hist.record(started.elapsed());
            } else {
                put_err = put_err.saturating_add(1);
            }
            res.is_ok()
        } else if roll < 90 {
            let res = client
                .get(&ks, &catalog_key(id), Some(ReadMode::Linearizable))
                .await;
            if res.is_ok() {
                get_hist.record(started.elapsed());
            } else {
                get_err = get_err.saturating_add(1);
            }
            res.is_ok()
        } else {
            let res = client
                .delete(&ks, &catalog_key(id), DeleteOptions::default())
                .await;
            if res.is_ok() {
                del_hist.record(started.elapsed());
            } else {
                del_err = del_err.saturating_add(1);
            }
            res.is_ok()
        };
        if ok {
            ops_ctr.fetch_add(1, Ordering::Relaxed);
        } else {
            err_ctr.fetch_add(1, Ordering::Relaxed);
        }
        seq = seq.saturating_add(1);
    }
    (put_hist, put_err, get_hist, get_err, del_hist, del_err)
}
