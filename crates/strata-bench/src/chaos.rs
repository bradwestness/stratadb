//! Linearizability and zero-lost-acknowledged-write chaos verifier (`verify-chaos`).
//!
//! Designed to run continuously while an external chaos harness kills owners (`SIGKILL`),
//! wipes local journals, triggers `SplitPartition` / `DrainNode`, or partitions nodes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use bytes::Bytes;
use stratadb_client::{KeyElement, KeyspaceRef, PutOptions, ReadMode, StrataClient};
use tokio::sync::Mutex;

use crate::metrics::{BenchReport, LatencyHistogram};
use crate::target::BenchTarget;
use crate::task_group::TaskGroupGuard;

/// CLI arguments for `strata-bench verify-chaos`.
#[derive(Clone, Debug, clap::Args)]
pub struct ChaosArgs {
    /// Number of independent per-key writer/reader register workers.
    #[arg(long, default_value_t = 8)]
    pub registers: usize,
    /// Duration in seconds to run active writes/reads before final durability verification.
    #[arg(long, default_value_t = 20)]
    pub duration_secs: u64,
    /// Key prefix to isolate chaos runs.
    #[arg(long, default_value = "chaos")]
    pub key_prefix: String,
    /// Maximum time to wait for the cluster to become readable during final verification.
    #[arg(long, default_value_t = 30)]
    pub verify_timeout_secs: u64,
    /// Optional path to a sentinel file; if set, writes `READY` once initial writes succeed.
    #[arg(long)]
    pub ready_file: Option<std::path::PathBuf>,
}

#[derive(Default)]
struct RegisterOracle {
    /// Highest acknowledged monotonic sequence number per register ID.
    acked_seq: BTreeMap<usize, u64>,
    /// Highest observed sequence number returned by any linearizable `Get` per register ID.
    observed_seq: BTreeMap<usize, u64>,
    /// Any detected linearizability violation (stale read or lost acked write).
    violations: Vec<String>,
}

/// Executes continuous monotonic register writes + linearizable reads across `args.registers`
/// keys, tolerating transient failover/redirect errors, and fails hard on any stale read or
/// lost acknowledged write.
pub async fn run(target: &BenchTarget, args: &ChaosArgs) -> Result<BenchReport> {
    let oracle = Arc::new(Mutex::new(RegisterOracle::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let reg_count = args.registers.max(1);

    // Seed initial version 1 on every register so external chaos starts with durable baseline.
    for reg in 0..reg_count {
        let key = register_key(&args.key_prefix, reg);
        target
            .client
            .put(
                &target.keyspace,
                &key,
                Bytes::from(format!(r#"{{"reg":{reg},"seq":1}}"#)),
                PutOptions::default(),
            )
            .await?;
        let mut guard = oracle.lock().await;
        guard.acked_seq.insert(reg, 1);
        guard.observed_seq.insert(reg, 1);
    }

    if let Some(ref path) = args.ready_file {
        std::fs::write(path, "READY\n")?;
    }

    let started = Instant::now();
    let mut handles = TaskGroupGuard::new(Arc::clone(&stop));
    for reg in 0..reg_count {
        let client = target.client.clone();
        let ks = target.keyspace.clone();
        let prefix = args.key_prefix.clone();
        let oracle_c = Arc::clone(&oracle);
        let stop_flag = Arc::clone(&stop);
        handles.spawn(async move {
            run_register_worker(reg, client, ks, prefix, oracle_c, stop_flag).await
        });
    }

    tokio::time::sleep(Duration::from_secs(args.duration_secs.max(1))).await;
    stop.store(true, Ordering::Release);
    let elapsed = started.elapsed();

    let mut write_hist = LatencyHistogram::new();
    let mut read_hist = LatencyHistogram::new();
    let mut transient_write_err = 0_u64;
    let mut transient_read_err = 0_u64;
    for (wh, we, rh, re) in handles.join_all().await? {
        write_hist.merge(&wh);
        read_hist.merge(&rh);
        transient_write_err = transient_write_err.saturating_add(we);
        transient_read_err = transient_read_err.saturating_add(re);
    }

    verify_final_durability(target, args, &oracle).await?;

    let guard = oracle.lock().await;
    if !guard.violations.is_empty() {
        bail!(
            "CHAOS VERIFICATION FAILED ({} violation(s)):\n{}",
            guard.violations.len(),
            guard.violations.join("\n")
        );
    }
    let total_acked: u64 = guard.acked_seq.values().sum();
    drop(guard);

    Ok(BenchReport {
        workload: format!(
            "verify-chaos (registers={reg_count}, duration={}s)",
            args.duration_secs
        ),
        elapsed_secs: elapsed.as_secs_f64(),
        operations: vec![
            write_hist.summarize("ChaosPut", transient_write_err, elapsed),
            read_hist.summarize("ChaosLinearGet", transient_read_err, elapsed),
        ],
        server_metrics_before: None,
        server_metrics_after: None,
        notes: vec![format!(
            "verified 0 lost acked writes and 0 stale reads across {reg_count} registers (sum_acked_seq={total_acked})"
        )],
    })
}

async fn run_register_worker(
    reg: usize,
    client: StrataClient,
    ks: KeyspaceRef,
    prefix: String,
    oracle: Arc<Mutex<RegisterOracle>>,
    stop: Arc<AtomicBool>,
) -> (LatencyHistogram, u64, LatencyHistogram, u64) {
    let key = register_key(&prefix, reg);
    let mut write_hist = LatencyHistogram::new();
    let mut read_hist = LatencyHistogram::new();
    let mut write_err = 0_u64;
    let mut read_err = 0_u64;
    let mut next_seq = 2_u64;

    while !stop.load(Ordering::Acquire) {
        let payload = Bytes::from(format!(r#"{{"reg":{reg},"seq":{next_seq}}}"#));
        let w_start = Instant::now();
        if client
            .put(&ks, &key, payload, PutOptions::default())
            .await
            .is_ok()
        {
            write_hist.record(w_start.elapsed());
            let mut guard = oracle.lock().await;
            let entry = guard.acked_seq.entry(reg).or_insert(0);
            *entry = (*entry).max(next_seq);
            drop(guard);
            next_seq = next_seq.saturating_add(1);
        } else {
            write_err = write_err.saturating_add(1);
            // Advance next_seq even on ambiguous failure so every attempt carries a unique
            // monotonic sequence number (preventing ambiguous-write aliasing).
            next_seq = next_seq.saturating_add(1);
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        let r_start = Instant::now();
        match client.get(&ks, &key, Some(ReadMode::Linearizable)).await {
            Ok(Some(doc)) => {
                read_hist.record(r_start.elapsed());
                check_linearizable_observation(reg, &doc.json, &oracle).await;
            }
            Ok(None) => {
                read_hist.record(r_start.elapsed());
                let mut guard = oracle.lock().await;
                let acked = guard.acked_seq.get(&reg).copied().unwrap_or(0);
                if acked > 0 {
                    guard.violations.push(format!(
                        "register {reg}: linearizable Get returned None after seq {acked} was acknowledged"
                    ));
                }
            }
            Err(_) => {
                read_err = read_err.saturating_add(1);
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }
    (write_hist, write_err, read_hist, read_err)
}

async fn check_linearizable_observation(
    reg: usize,
    raw_json: &[u8],
    oracle: &Arc<Mutex<RegisterOracle>>,
) {
    let seq = serde_json::from_slice::<serde_json::Value>(raw_json)
        .ok()
        .and_then(|v| v.get("seq").and_then(serde_json::Value::as_u64));
    let mut guard = oracle.lock().await;
    let Some(got) = seq else {
        guard.violations.push(format!(
            "register {reg}: corrupt document JSON lacking integer seq"
        ));
        return;
    };
    let acked = guard.acked_seq.get(&reg).copied().unwrap_or(0);
    let prev_obs = guard.observed_seq.get(&reg).copied().unwrap_or(0);
    let floor = acked.max(prev_obs);
    if got < floor {
        guard.violations.push(format!(
            "register {reg}: stale linearizable read got seq={got} < floor={floor} (acked={acked}, prev_obs={prev_obs})"
        ));
    }
    guard.observed_seq.insert(reg, prev_obs.max(got));
}

async fn verify_final_durability(
    target: &BenchTarget,
    args: &ChaosArgs,
    oracle: &Arc<Mutex<RegisterOracle>>,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(args.verify_timeout_secs.max(1));
    let snapshot: Vec<(usize, u64, u64)> = {
        let guard = oracle.lock().await;
        guard
            .acked_seq
            .iter()
            .map(|(&reg, &acked)| {
                let obs = guard.observed_seq.get(&reg).copied().unwrap_or(0);
                (reg, acked, obs)
            })
            .collect()
    };

    for (reg, acked, obs) in snapshot {
        let floor = acked.max(obs);
        let key = register_key(&args.key_prefix, reg);
        loop {
            match target
                .client
                .get(&target.keyspace, &key, Some(ReadMode::Linearizable))
                .await
            {
                Ok(Some(doc)) => {
                    let got = serde_json::from_slice::<serde_json::Value>(&doc.json)
                        .ok()
                        .and_then(|v| v.get("seq").and_then(serde_json::Value::as_u64))
                        .unwrap_or(0);
                    if got < floor {
                        oracle.lock().await.violations.push(format!(
                            "FINAL CHECK register {reg}: lost write got seq={got} < expected_floor={floor}"
                        ));
                    }
                    break;
                }
                Ok(None) => {
                    oracle.lock().await.violations.push(format!(
                        "FINAL CHECK register {reg}: document missing after seq={floor} was acknowledged"
                    ));
                    break;
                }
                Err(err) => {
                    if Instant::now() >= deadline {
                        bail!("final durability check timed out on register {reg}: {err}");
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
    Ok(())
}

fn register_key(prefix: &str, reg: usize) -> Vec<KeyElement> {
    vec![
        KeyElement::str(prefix),
        KeyElement::str(format!("reg-{reg:04}")),
    ]
}
