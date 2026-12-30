//! Query benchmark covering prefix `Scan`, wildcard skip-scan + CEL pushdown,
//! server-side `Aggregate`, and time-travel `History` / `Get(as_of_micros)`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use stratadb_client::{
    AggregateOp, AggregateOptions, AggregateSpec, HistoryOptions, KeyElement, KeyPattern,
    KeyspaceRef, PutOptions, ReadMode, ScanOptions, StrataClient,
};

use crate::metrics::{BenchReport, LatencyHistogram, scrape_server_metrics};
use crate::target::BenchTarget;
use crate::task_group::TaskGroupGuard;
use crate::workload::{build_catalog_doc, catalog_key};

/// CLI arguments for the `query` benchmark workload.
#[derive(Clone, Debug, clap::Args)]
pub struct QueryBenchArgs {
    /// Number of hierarchical catalog documents to preload.
    #[arg(long, default_value_t = 2_000)]
    pub preload: u64,
    /// Number of version updates per sampled history key.
    #[arg(long, default_value_t = 5)]
    pub history_versions: u64,
    /// Concurrent query workers.
    #[arg(long, default_value_t = 8)]
    pub workers: usize,
    /// Measured run duration in seconds.
    #[arg(long, default_value_t = 10)]
    pub duration_secs: u64,
    /// Document payload size in bytes.
    #[arg(long, default_value_t = 256)]
    pub payload_bytes: usize,
    /// Deterministic RNG seed.
    #[arg(long, default_value_t = 99)]
    pub seed: u64,
}

#[derive(Default)]
struct QueryTallies {
    prefix_scan: LatencyHistogram,
    prefix_err: u64,
    skip_scan_cel: LatencyHistogram,
    skip_err: u64,
    aggregate: LatencyHistogram,
    agg_err: u64,
    history: LatencyHistogram,
    hist_err: u64,
    get_as_of: LatencyHistogram,
    as_of_err: u64,
}

impl QueryTallies {
    fn merge(&mut self, other: &Self) {
        self.prefix_scan.merge(&other.prefix_scan);
        self.prefix_err = self.prefix_err.saturating_add(other.prefix_err);
        self.skip_scan_cel.merge(&other.skip_scan_cel);
        self.skip_err = self.skip_err.saturating_add(other.skip_err);
        self.aggregate.merge(&other.aggregate);
        self.agg_err = self.agg_err.saturating_add(other.agg_err);
        self.history.merge(&other.history);
        self.hist_err = self.hist_err.saturating_add(other.hist_err);
        self.get_as_of.merge(&other.get_as_of);
        self.as_of_err = self.as_of_err.saturating_add(other.as_of_err);
    }
}

/// Executes the `query` benchmark and returns a structured [`BenchReport`].
pub async fn run(target: &BenchTarget, args: &QueryBenchArgs) -> Result<BenchReport> {
    let as_of_ts = preload_dataset(&target.client, &target.keyspace, args).await?;
    let before = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = TaskGroupGuard::new(Arc::clone(&stop));
    for worker_id in 0..args.workers.max(1) {
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let args_c = args.clone();
        let stop_flag = Arc::clone(&stop);
        handles.spawn(async move {
            run_query_worker(worker_id as u64, client, ks, args_c, as_of_ts, stop_flag).await
        });
    }

    let started = Instant::now();
    tokio::time::sleep(Duration::from_secs(args.duration_secs.max(1))).await;
    stop.store(true, Ordering::Release);
    let elapsed = started.elapsed();

    let mut merged = QueryTallies::default();
    for part in handles.join_all().await? {
        merged.merge(&part);
    }
    let after = match &target.metrics_url {
        Some(url) => scrape_server_metrics(url).await,
        None => None,
    };

    let operations = vec![
        merged
            .prefix_scan
            .summarize("PrefixScan", merged.prefix_err, elapsed),
        merged
            .skip_scan_cel
            .summarize("SkipScan+CEL", merged.skip_err, elapsed),
        merged
            .aggregate
            .summarize("Aggregate", merged.agg_err, elapsed),
        merged
            .history
            .summarize("History", merged.hist_err, elapsed),
        merged
            .get_as_of
            .summarize("Get(as_of)", merged.as_of_err, elapsed),
    ];

    Ok(BenchReport {
        workload: format!("query (preload={}, workers={})", args.preload, args.workers),
        elapsed_secs: elapsed.as_secs_f64(),
        operations,
        server_metrics_before: before,
        server_metrics_after: after,
        notes: vec![format!("endpoint={}", target.endpoint)],
    })
}

async fn preload_dataset(
    client: &StrataClient,
    ks: &KeyspaceRef,
    args: &QueryBenchArgs,
) -> Result<i64> {
    let total = args.preload.max(1);
    let workers = args.workers.clamp(1, 24);
    let chunk = total.div_ceil(workers as u64);
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = TaskGroupGuard::new(Arc::clone(&stop));
    for w in 0..workers {
        let start = (w as u64) * chunk;
        let end = ((w as u64 + 1) * chunk).min(total);
        if start >= end {
            continue;
        }
        let c = client.clone();
        let ks_ref = ks.clone();
        let payload = args.payload_bytes;
        let stop_flag = Arc::clone(&stop);
        tasks.spawn(async move {
            for id in start..end {
                if stop_flag.load(Ordering::Acquire) {
                    break;
                }
                c.put(
                    &ks_ref,
                    &catalog_key(id),
                    build_catalog_doc(id, 1, payload),
                    PutOptions::default(),
                )
                .await?;
            }
            Ok(())
        });
    }
    let _ = tasks.try_join_all().await?;

    // Create a multi-version history chain on key 0 so History & Get(as_of) scan real versions.
    let hist_key = catalog_key(0);
    for ver in 2..=args.history_versions.max(2) {
        client
            .put(
                ks,
                &hist_key,
                build_catalog_doc(0, ver, args.payload_bytes),
                PutOptions::default(),
            )
            .await?;
    }
    let page = client
        .history(ks, &hist_key, HistoryOptions::default())
        .await?;
    let midpoint = page
        .entries
        .get(page.entries.len() / 2)
        .map_or(i64::MAX, |e| e.committed_at_micros);
    Ok(midpoint)
}

async fn run_query_worker(
    worker_id: u64,
    client: StrataClient,
    ks: KeyspaceRef,
    args: QueryBenchArgs,
    as_of_ts: i64,
    stop: Arc<AtomicBool>,
) -> QueryTallies {
    let mut rng = SmallRng::seed_from_u64(args.seed.wrapping_add(worker_id.wrapping_mul(3571)));
    let mut tallies = QueryTallies::default();
    let depts = ["electronics", "home", "outdoors", "studio"];
    let cats = ["audio", "compute", "lighting", "tools", "wearables"];
    let brands = ["acoustix", "brewco", "lumina", "nordic", "sonora", "velox"];
    let hist_key = catalog_key(0);

    while !stop.load(Ordering::Acquire) {
        let pick: u8 = rng.random_range(0..5);
        let dept = depts[rng.random_range(0..depts.len())];
        let cat = cats[rng.random_range(0..cats.len())];
        let brand = brands[rng.random_range(0..brands.len())];
        let started = Instant::now();
        run_single_query_op(
            pick,
            &client,
            &ks,
            (dept, cat, brand),
            &hist_key,
            as_of_ts,
            started,
            &mut tallies,
        )
        .await;
    }
    tallies
}

#[allow(clippy::too_many_arguments)]
async fn run_single_query_op(
    pick: u8,
    client: &StrataClient,
    ks: &KeyspaceRef,
    (dept, cat, brand): (&str, &str, &str),
    hist_key: &[KeyElement],
    as_of_ts: i64,
    started: Instant,
    tallies: &mut QueryTallies,
) {
    match pick {
        0 => {
            let pat = KeyPattern::new()
                .eq(KeyElement::str(dept))
                .eq(KeyElement::str(cat))
                .any()
                .any();
            let opts = ScanOptions {
                limit: 50,
                ..ScanOptions::default()
            };
            let ok = client.scan(ks, &pat, opts).await.is_ok();
            record_q(
                ok,
                started.elapsed(),
                &mut tallies.prefix_scan,
                &mut tallies.prefix_err,
            );
        }
        1 => {
            let pat = KeyPattern::new()
                .eq(KeyElement::str(dept))
                .any()
                .eq(KeyElement::str(brand))
                .any();
            let opts = ScanOptions {
                filter_cel: Some("doc.price < 250 && doc.stock > 5".to_owned()),
                limit: 50,
                ..ScanOptions::default()
            };
            let ok = client.scan(ks, &pat, opts).await.is_ok();
            record_q(
                ok,
                started.elapsed(),
                &mut tallies.skip_scan_cel,
                &mut tallies.skip_err,
            );
        }
        2 => {
            let pat = KeyPattern::new()
                .eq(KeyElement::str(dept))
                .any()
                .any()
                .any();
            let ok = client
                .aggregate(ks, &pat, build_agg_options())
                .await
                .is_ok();
            record_q(
                ok,
                started.elapsed(),
                &mut tallies.aggregate,
                &mut tallies.agg_err,
            );
        }
        3 => {
            let opts = HistoryOptions {
                limit: 20,
                reverse: true,
                ..HistoryOptions::default()
            };
            let ok = client.history(ks, hist_key, opts).await.is_ok();
            record_q(
                ok,
                started.elapsed(),
                &mut tallies.history,
                &mut tallies.hist_err,
            );
        }
        _ => {
            let ok = client
                .get_as_of(ks, hist_key, as_of_ts, Some(ReadMode::Linearizable))
                .await
                .is_ok();
            record_q(
                ok,
                started.elapsed(),
                &mut tallies.get_as_of,
                &mut tallies.as_of_err,
            );
        }
    }
}

fn build_agg_options() -> AggregateOptions {
    AggregateOptions {
        filter_cel: Some("doc.stock > 0".to_owned()),
        group_by: vec!["key[1]".to_owned(), "doc.brand".to_owned()],
        metrics: vec![
            AggregateSpec {
                alias: "count".to_owned(),
                op: AggregateOp::Count,
                field_path: String::new(),
            },
            AggregateSpec {
                alias: "sum_stock".to_owned(),
                op: AggregateOp::Sum,
                field_path: "/stock".to_owned(),
            },
            AggregateSpec {
                alias: "avg_price".to_owned(),
                op: AggregateOp::Avg,
                field_path: "/price".to_owned(),
            },
        ],
        consistency: Some(ReadMode::Linearizable),
        include_metrics: false,
    }
}

fn record_q(ok: bool, dur: Duration, hist: &mut LatencyHistogram, errs: &mut u64) {
    if ok {
        hist.record(dur);
    } else {
        *errs = errs.saturating_add(1);
    }
}
