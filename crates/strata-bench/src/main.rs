//! `strata-bench` CLI entrypoint for StrataDB OLTP, query, streaming fanout, soak, and chaos
//! linearizability workloads.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

use strata_bench::chaos::{self, ChaosArgs};
use strata_bench::oltp::{self, OltpArgs};
use strata_bench::query_bench::{self, QueryBenchArgs};
use strata_bench::soak::{self, SoakArgs};
use strata_bench::stream_bench::{self, StreamBenchArgs};
use strata_bench::target::{BenchTarget, TargetArgs};

#[derive(Debug, Parser)]
#[command(
    name = "strata-bench",
    about = "StrataDB pure-Rust load generator, benchmark suite, soak runner, and chaos verifier"
)]
struct Cli {
    #[command(flatten)]
    target: TargetArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Mixed YCSB-style OLTP workload (Get / Put / Patch / Batch) with Zipfian or uniform keys.
    Oltp(OltpArgs),
    /// Hierarchical prefix Scan, wildcard skip-scan + CEL, Aggregate, History, and `Get(as_of)`.
    Query(QueryBenchArgs),
    /// High-fanout live Watch streaming benchmark measuring end-to-end commit-to-delivery latency.
    Stream(StreamBenchArgs),
    /// Long-running overwrite + TTL churn soak test with periodic interval checkpoints.
    Soak(SoakArgs),
    /// Continuous linearizability & zero-lost-acknowledged-write verifier for chaos testing.
    VerifyChaos(ChaosArgs),
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    let target = BenchTarget::connect(&cli.target).await?;

    let report = match &cli.command {
        Command::Oltp(args) => oltp::run(&target, args).await,
        Command::Query(args) => query_bench::run(&target, args).await,
        Command::Stream(args) => stream_bench::run(&target, args).await,
        Command::Soak(args) => soak::run(&target, args).await,
        Command::VerifyChaos(args) => chaos::run(&target, args).await,
    };

    let shutdown_res = target.shutdown().await;
    let report = report?;
    shutdown_res?;

    println!("{}", report.render_table());
    if let Some(ref json_path) = cli.target.json_out {
        let encoded = serde_json::to_string_pretty(&report).context("serialize bench report")?;
        std::fs::write(json_path, encoded)
            .with_context(|| format!("write JSON report to {}", json_path.display()))?;
    }
    Ok(())
}
