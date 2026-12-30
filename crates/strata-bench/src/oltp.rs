//! YCSB-style mixed OLTP workload (`Put`, `Get`, `Patch`, `Batch`, `Delete`) with Zipfian or
//! uniform key distributions.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use bytes::Bytes;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use stratadb_client::{
    BatchMutation, KeyspaceRef, PatchOp, PatchOptions, PutOptions, ReadMode, StrataClient,
};

use crate::metrics::{BenchReport, LatencyHistogram, scrape_server_metrics};
use crate::target::BenchTarget;
use crate::task_group::TaskGroupGuard;
use crate::workload::{KeyDistribution, ZipfSampler, build_catalog_doc, catalog_key};

/// CLI arguments for the `oltp` workload.
#[derive(Clone, Debug, clap::Args)]
pub struct OltpArgs {
    /// Concurrent async client worker tasks.
    #[arg(long, default_value_t = 16)]
    pub workers: usize,
    /// Measured run duration in seconds.
    #[arg(long, default_value_t = 10)]
    pub duration_secs: u64,
    /// Warmup duration in seconds before recording metrics.
    #[arg(long, default_value_t = 2)]
    pub warmup_secs: u64,
    /// Number of distinct preloaded keys in the working set.
    #[arg(long, default_value_t = 2_000)]
    pub keys: u64,
    /// Approximate document JSON size in bytes.
    #[arg(long, default_value_t = 512)]
    pub payload_bytes: usize,
    /// Key access distribution (`uniform` or `zipf`).
    #[arg(long, value_enum, default_value_t = KeyDistribution::Zipf)]
    pub distribution: KeyDistribution,
    /// Percentage of operations that are `Get` (`0..=100`).
    #[arg(long, default_value_t = 50)]
    pub read_pct: u8,
    /// Percentage of operations that are `Patch` (`0..=100`; remainder are `Put`).
    #[arg(long, default_value_t = 25)]
    pub patch_pct: u8,
    /// Percentage of operations that are 2-key atomic `Batch` writes (`0..=100`).
    #[arg(long, default_value_t = 5)]
    pub batch_pct: u8,
    /// Use eventual consistency on reads (default: linearizable).
    #[arg(long, default_value_t = false)]
    pub eventual_reads: bool,
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 42)]
    pub seed: u64,
}

#[derive(Default)]
struct WorkerTallies {
    get_hist: LatencyHistogram,
    get_err: u64,
    put_hist: LatencyHistogram,
    put_err: u64,
    patch_hist: LatencyHistogram,
    patch_err: u64,
    batch_hist: LatencyHistogram,
    batch_err: u64,
}

impl WorkerTallies {
    fn merge(&mut self, other: &Self) {
        self.get_hist.merge(&other.get_hist);
        self.get_err = self.get_err.saturating_add(other.get_err);
        self.put_hist.merge(&other.put_hist);
        self.put_err = self.put_err.saturating_add(other.put_err);
        self.patch_hist.merge(&other.patch_hist);
        self.patch_err = self.patch_err.saturating_add(other.patch_err);
        self.batch_hist.merge(&other.batch_hist);
        self.batch_err = self.batch_err.saturating_add(other.batch_err);
    }
}

/// Runs the OLTP benchmark against `target` and returns a structured [`BenchReport`].
pub async fn run(target: &BenchTarget, args: &OltpArgs) -> Result<BenchReport> {
    preload_keys(&target.client, &target.keyspace, args).await?;
    let before = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    let zipf = Arc::new(ZipfSampler::new(args.keys.max(1), 0.99));
    let stop = Arc::new(AtomicBool::new(false));
    let record = Arc::new(AtomicBool::new(args.warmup_secs == 0));

    let mut handles = TaskGroupGuard::new(Arc::clone(&stop));
    for worker_id in 0..args.workers.max(1) {
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let args_cloned = args.clone();
        let zipf_cloned = Arc::clone(&zipf);
        let stop_flag = Arc::clone(&stop);
        let record_flag = Arc::clone(&record);
        handles.spawn(async move {
            run_worker(
                worker_id as u64,
                client,
                ks,
                args_cloned,
                zipf_cloned,
                stop_flag,
                record_flag,
            )
            .await
        });
    }

    if args.warmup_secs > 0 {
        tokio::time::sleep(Duration::from_secs(args.warmup_secs)).await;
        record.store(true, Ordering::Release);
    }
    let measured_start = Instant::now();
    tokio::time::sleep(Duration::from_secs(args.duration_secs.max(1))).await;
    stop.store(true, Ordering::Release);
    let elapsed = measured_start.elapsed();

    let mut merged = WorkerTallies::default();
    for part in handles.join_all().await? {
        merged.merge(&part);
    }
    let after = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    let ops = build_oltp_ops(&merged, elapsed);

    Ok(BenchReport {
        workload: format!(
            "oltp ({:?}, workers={}, keys={}, payload={}B)",
            args.distribution, args.workers, args.keys, args.payload_bytes
        ),
        elapsed_secs: elapsed.as_secs_f64(),
        operations: ops,
        server_metrics_before: before,
        server_metrics_after: after,
        notes: vec![format!("endpoint={}", target.endpoint)],
    })
}

fn build_oltp_ops(merged: &WorkerTallies, elapsed: Duration) -> Vec<crate::metrics::OpStats> {
    let mut total_hist = LatencyHistogram::new();
    total_hist.merge(&merged.get_hist);
    total_hist.merge(&merged.put_hist);
    total_hist.merge(&merged.patch_hist);
    total_hist.merge(&merged.batch_hist);
    let total_err = merged.get_err + merged.put_err + merged.patch_err + merged.batch_err;

    let mut ops = vec![total_hist.summarize("TOTAL", total_err, elapsed)];
    for (name, hist, err) in [
        ("Get", &merged.get_hist, merged.get_err),
        ("Put", &merged.put_hist, merged.put_err),
        ("Patch", &merged.patch_hist, merged.patch_err),
        ("Batch", &merged.batch_hist, merged.batch_err),
    ] {
        if hist.count() > 0 || err > 0 {
            ops.push(hist.summarize(name, err, elapsed));
        }
    }
    ops
}

async fn preload_keys(client: &StrataClient, ks: &KeyspaceRef, args: &OltpArgs) -> Result<()> {
    let preload_workers = args.workers.clamp(1, 32);
    let total = args.keys.max(1);
    let chunk = total.div_ceil(preload_workers as u64);
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = TaskGroupGuard::new(Arc::clone(&stop));
    for w in 0..preload_workers {
        let start = (w as u64) * chunk;
        let end = ((w as u64 + 1) * chunk).min(total);
        if start >= end {
            continue;
        }
        let c = client.clone();
        let ks_ref = ks.clone();
        let payload_bytes = args.payload_bytes;
        let stop_flag = Arc::clone(&stop);
        tasks.spawn(async move {
            for id in start..end {
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                let key = catalog_key(id);
                let doc = build_catalog_doc(id, 0, payload_bytes);
                c.put(&ks_ref, &key, doc, PutOptions::default()).await?;
            }
            Ok(())
        });
    }
    let _ = tasks.try_join_all().await?;
    Ok(())
}

async fn run_worker(
    worker_id: u64,
    client: StrataClient,
    ks: KeyspaceRef,
    args: OltpArgs,
    zipf: Arc<ZipfSampler>,
    stop: Arc<AtomicBool>,
    record: Arc<AtomicBool>,
) -> WorkerTallies {
    let mut rng = SmallRng::seed_from_u64(args.seed.wrapping_add(worker_id.wrapping_mul(7919)));
    let mut tallies = WorkerTallies::default();
    let read_mode = if args.eventual_reads {
        Some(ReadMode::Eventual)
    } else {
        Some(ReadMode::Linearizable)
    };
    let mut seq = 1_u64;

    while !stop.load(Ordering::Acquire) {
        let id = match args.distribution {
            KeyDistribution::Uniform => rng.random_range(0..args.keys.max(1)),
            KeyDistribution::Zipf => zipf.sample(&mut rng),
        };
        let roll: u8 = rng.random_range(0..100);
        let recording = record.load(Ordering::Acquire);
        let started = Instant::now();
        if roll < args.read_pct {
            let res = client.get(&ks, &catalog_key(id), read_mode).await;
            record_sample(
                recording,
                res.is_ok(),
                started.elapsed(),
                &mut tallies.get_hist,
                &mut tallies.get_err,
            );
        } else if roll < args.read_pct.saturating_add(args.patch_pct) {
            let ops = vec![
                PatchOp::IncrementInt {
                    path: "/stock".to_owned(),
                    delta: 1,
                },
                PatchOp::Set {
                    path: "/seq".to_owned(),
                    json_value: Bytes::from(seq.to_string()),
                },
            ];
            let res = client
                .patch(&ks, &catalog_key(id), &ops, PatchOptions::default())
                .await;
            record_sample(
                recording,
                res.is_ok(),
                started.elapsed(),
                &mut tallies.patch_hist,
                &mut tallies.patch_err,
            );
        } else if roll
            < args
                .read_pct
                .saturating_add(args.patch_pct)
                .saturating_add(args.batch_pct)
        {
            let partner = (id + 1) % args.keys.max(1);
            let mutations = vec![
                BatchMutation::Put {
                    key: catalog_key(id),
                    json: build_catalog_doc(id, seq, args.payload_bytes),
                    options: PutOptions::default(),
                },
                BatchMutation::Put {
                    key: catalog_key(partner),
                    json: build_catalog_doc(partner, seq, args.payload_bytes),
                    options: PutOptions::default(),
                },
            ];
            let res = client.batch(&ks, &mutations, None, None).await;
            record_sample(
                recording,
                res.is_ok(),
                started.elapsed(),
                &mut tallies.batch_hist,
                &mut tallies.batch_err,
            );
        } else {
            let doc = build_catalog_doc(id, seq, args.payload_bytes);
            let res = client
                .put(&ks, &catalog_key(id), doc, PutOptions::default())
                .await;
            record_sample(
                recording,
                res.is_ok(),
                started.elapsed(),
                &mut tallies.put_hist,
                &mut tallies.put_err,
            );
        }
        seq = seq.saturating_add(1);
    }
    tallies
}

fn record_sample(
    recording: bool,
    ok: bool,
    dur: Duration,
    hist: &mut LatencyHistogram,
    errs: &mut u64,
) {
    if !recording {
        return;
    }
    if ok {
        hist.record(dur);
    } else {
        *errs = errs.saturating_add(1);
    }
}
