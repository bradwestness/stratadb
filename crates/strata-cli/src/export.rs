//! Zero-egress Apache Parquet & Apache Iceberg v2 export command (`strata-cli export`).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use serde_json::json;
use strata_cloud::{CloudObjectStore, CloudStoreConfig};
use strata_lakehouse::{
    ColumnProjection, DEFAULT_ZSTD_LEVEL, ExportConfig, ExportFormat, FIRST_PROJECTED_FIELD_ID,
    LakehouseExporter, SyncReport,
};
use strata_substrate::ObjectStore;
use strata_substrate::memory::MemoryObjectStore;
use stratadb_client::{OnPositionExpired, StrataClient};
use tokio::sync::watch;
use url::Url;

use crate::export_fs::RawFilesystemExportStore;
use crate::rpc_client::{ConnectionAuthArgs, connect_strata_client};
use crate::target::StoreTarget;

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum ExportFormatArg {
    Iceberg,
    Parquet,
}

impl From<ExportFormatArg> for ExportFormat {
    fn from(value: ExportFormatArg) -> Self {
        match value {
            ExportFormatArg::Iceberg => Self::Iceberg,
            ExportFormatArg::Parquet => Self::Parquet,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub(crate) enum PositionExpiredArg {
    Stop,
    RestartFromEarliest,
    RestartFromNow,
}

impl From<PositionExpiredArg> for OnPositionExpired {
    fn from(value: PositionExpiredArg) -> Self {
        match value {
            PositionExpiredArg::Stop => Self::Stop,
            PositionExpiredArg::RestartFromEarliest => Self::RestartFromEarliest,
            PositionExpiredArg::RestartFromNow => Self::RestartFromNow,
        }
    }
}

/// CLI flags for `strata-cli export`.
#[derive(Debug, Args)]
pub(crate) struct ExportArgs {
    /// StrataDB node gRPC endpoint (e.g. `http://127.0.0.1:7000`).
    #[arg(long, env = "STRATA_ENDPOINT", default_value = "http://127.0.0.1:7000")]
    pub(crate) endpoint: String,

    /// Target object-store URL (`file://`, `s3://`, `s3c://`, `gs://`, `az://`, `memory://`).
    #[arg(long, env = "STRATA_STORE_URL")]
    pub(crate) store: String,

    /// Source StrataDB namespace.
    #[arg(long, default_value = "default")]
    pub(crate) namespace: String,

    /// Source StrataDB keyspace.
    #[arg(long, default_value = "default")]
    pub(crate) keyspace: String,

    /// Root prefix in the destination object store (`<prefix>/<namespace>/<keyspace>`).
    #[arg(long, default_value = "lakehouse")]
    pub(crate) prefix: String,

    /// Optional Iceberg `location` base URI override (auto-derived from `--store` when omitted).
    #[arg(long)]
    pub(crate) base_uri: Option<String>,

    /// Output lakehouse format (`iceberg` v2 table or plain date-partitioned `parquet`).
    #[arg(long, value_enum, default_value = "iceberg")]
    pub(crate) format: ExportFormatArg,

    /// Durable StrataDB consumer group name (must match `[a-z][a-z0-9_]{0,62}`).
    #[arg(long, default_value = "lakehouse_export")]
    pub(crate) consumer_group: String,

    /// Principal recorded on `EnsureConsumer`.
    #[arg(long, default_value = "lakehouse_export")]
    pub(crate) principal: String,

    /// Repeatable typed column projection: `<name>:<type>:<json_path|@key.N>`
    /// (e.g. `--column tenant:string:@key.0 --column total_cents:int64:pricing.total`).
    #[arg(long = "column", value_name = "NAME:TYPE:PATH")]
    pub(crate) columns: Vec<String>,

    /// Maximum rows per exported Parquet data file before splitting.
    #[arg(long, default_value_t = 100_000)]
    pub(crate) max_rows_per_file: usize,

    /// Snapshot and Subscribe RPC batch size (`1..=1000`).
    #[arg(long, default_value_t = 500)]
    pub(crate) batch_size: u32,

    /// ZSTD compression level (`1..=22`).
    #[arg(long, default_value_t = DEFAULT_ZSTD_LEVEL)]
    pub(crate) zstd_level: i32,

    /// Include `previous_json` (`before` image) on updates and deletes.
    #[arg(long, default_value_t = false)]
    pub(crate) include_previous: bool,

    /// Disable mirroring committed feed positions back to StrataDB via `Checkpoint`.
    #[arg(long, default_value_t = false)]
    pub(crate) no_commit_checkpoints: bool,

    /// Recovery policy if StrataDB retention has pruned the saved cursor.
    #[arg(long, value_enum, default_value = "stop")]
    pub(crate) on_position_expired: PositionExpiredArg,

    /// Idle catch-up window in milliseconds for one-shot syncs.
    #[arg(long, default_value_t = 300)]
    pub(crate) idle_timeout_ms: u64,

    /// Run continuously, flushing micro-batches on `--flush-interval-ms` until SIGINT/SIGTERM.
    #[arg(long, default_value_t = false)]
    pub(crate) continuous: bool,

    /// Micro-batch flush interval in milliseconds when `--continuous` is enabled.
    #[arg(long, default_value_t = 5_000)]
    pub(crate) flush_interval_ms: u64,
}

pub(crate) async fn run_export(args: ExportArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let target = StoreTarget::from_url(&args.store)?;
    let cfg = build_export_config(&args, &target)?;
    let table_location = cfg.table_location();
    let format_label = match cfg.format {
        ExportFormat::Iceberg => "iceberg",
        ExportFormat::Parquet => "parquet",
    };

    let shutdown = if args.continuous {
        Some(install_termination_watcher()?)
    } else {
        None
    };

    let client = connect_for_export(&args.endpoint, auth, shutdown.as_ref()).await?;
    let report = match &target {
        StoreTarget::Memory(redundancy) => {
            let store = Arc::new(MemoryObjectStore::new(*redundancy));
            execute_with_store(store, cfg, &client, shutdown).await?
        }
        StoreTarget::Filesystem(path) => {
            let store = Arc::new(RawFilesystemExportStore::open(path)?);
            execute_with_store(store, cfg, &client, shutdown).await?
        }
        StoreTarget::Cloud(cloud_cfg) => {
            let store = Arc::new(CloudObjectStore::from_config(cloud_cfg)?);
            execute_with_store(store, cfg, &client, shutdown).await?
        }
    };

    let summary = json!({
        "format": format_label,
        "table_location": table_location,
        "ran_initial_snapshot": report.ran_initial_snapshot,
        "commits": report.commits,
        "exported_records": report.exported_records,
        "exported_files": report.exported_files,
        "exported_bytes": report.exported_bytes,
        "total_records": report.state.total_records,
        "total_files": report.state.total_files,
        "last_snapshot_id": report.state.last_snapshot_id,
        "cursor_token": report.state.cursor_token,
    });
    println!("{}", serde_json::to_string(&summary)?);
    Ok(())
}

struct TerminationWatcher {
    graceful_rx: watch::Receiver<bool>,
    force_rx: watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TerminationWatcher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(unix)]
async fn next_termination_signal(
    sigint: &mut tokio::signal::unix::Signal,
    sigterm: &mut tokio::signal::unix::Signal,
) {
    tokio::select! {
        biased;
        _ = sigint.recv() => {}
        _ = sigterm.recv() => {}
    }
}

fn install_termination_watcher() -> Result<TerminationWatcher> {
    let (graceful_tx, graceful_rx) = watch::channel(false);
    let (force_tx, force_rx) = watch::channel(false);
    #[cfg(unix)]
    let task = {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigint =
            signal(SignalKind::interrupt()).context("install SIGINT signal handler")?;
        let mut sigterm =
            signal(SignalKind::terminate()).context("install SIGTERM signal handler")?;
        tokio::spawn(async move {
            next_termination_signal(&mut sigint, &mut sigterm).await;
            eprintln!(
                "strata-cli export: received termination signal; shutting down gracefully \
                 (send again to force abort)"
            );
            let _ = graceful_tx.send(true);
            next_termination_signal(&mut sigint, &mut sigterm).await;
            let _ = force_tx.send(true);
        })
    };
    #[cfg(not(unix))]
    let task = tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!(
                "strata-cli export: received termination signal; shutting down gracefully \
                 (send again to force abort)"
            );
            let _ = graceful_tx.send(true);
            if tokio::signal::ctrl_c().await.is_ok() {
                let _ = force_tx.send(true);
            }
        }
    });
    Ok(TerminationWatcher {
        graceful_rx,
        force_rx,
        task,
    })
}

async fn wait_for_flag(rx: &mut watch::Receiver<bool>) {
    if rx.wait_for(|&set| set).await.is_err() {
        std::future::pending::<()>().await;
    }
}

async fn race_with_flag<T, F>(
    fut: F,
    rx: &mut watch::Receiver<bool>,
    interrupted_msg: &'static str,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let val = tokio::select! {
        biased;
        () = wait_for_flag(rx) => bail!("{interrupted_msg}"),
        res = fut => res?,
    };
    if *rx.borrow() {
        bail!("{interrupted_msg}");
    }
    Ok(val)
}

async fn connect_for_export(
    endpoint: &str,
    auth: &ConnectionAuthArgs,
    shutdown: Option<&TerminationWatcher>,
) -> Result<StrataClient> {
    let Some(watcher) = shutdown else {
        return connect_strata_client(endpoint, auth).await;
    };
    let mut graceful_rx = watcher.graceful_rx.clone();
    race_with_flag(
        connect_strata_client(endpoint, auth),
        &mut graceful_rx,
        "export interrupted by termination signal before connecting",
    )
    .await
}

async fn execute_with_store<O: ObjectStore>(
    store: Arc<O>,
    cfg: ExportConfig,
    client: &StrataClient,
    shutdown: Option<TerminationWatcher>,
) -> Result<SyncReport> {
    let exporter = LakehouseExporter::new(store, cfg)?;
    let Some(watcher) = shutdown else {
        return Ok(exporter.sync_once_from_client(client).await?);
    };
    let mut force_rx = watcher.force_rx.clone();
    let graceful_rx = watcher.graceful_rx.clone();
    race_with_flag(
        async move {
            Ok(exporter
                .run_continuous_from_client(client, graceful_rx)
                .await?)
        },
        &mut force_rx,
        "export aborted by second termination signal",
    )
    .await
}

pub(crate) fn build_export_config(args: &ExportArgs, target: &StoreTarget) -> Result<ExportConfig> {
    let mut projections = Vec::with_capacity(args.columns.len());
    for (idx, spec) in args.columns.iter().enumerate() {
        let offset = i32::try_from(idx).context("too many --column projections")?;
        let field_id = FIRST_PROJECTED_FIELD_ID
            .checked_add(offset)
            .context("projected field_id overflow")?;
        projections.push(ColumnProjection::parse_spec(spec, field_id)?);
    }

    let base_uri = match args.base_uri.as_deref().map(str::trim) {
        Some(explicit) if !explicit.is_empty() => Some(explicit.to_owned()),
        _ => Some(default_base_uri_for_target(target)?),
    };

    let mut cfg = ExportConfig::new(args.namespace.clone(), args.keyspace.clone());
    cfg.consumer_group.clone_from(&args.consumer_group);
    cfg.principal.clone_from(&args.principal);
    cfg.prefix.clone_from(&args.prefix);
    cfg.base_uri = base_uri;
    cfg.format = args.format.into();
    cfg.projections = projections;
    cfg.max_rows_per_file = args.max_rows_per_file;
    cfg.rpc_batch_size = args.batch_size;
    cfg.zstd_level = args.zstd_level;
    cfg.include_previous = args.include_previous;
    cfg.commit_checkpoints = !args.no_commit_checkpoints;
    cfg.on_position_expired = args.on_position_expired.into();
    cfg.idle_timeout = Duration::from_millis(args.idle_timeout_ms);
    cfg.flush_interval = Duration::from_millis(args.flush_interval_ms);
    cfg.validate()?;
    Ok(cfg)
}

fn default_base_uri_for_target(target: &StoreTarget) -> Result<String> {
    match target {
        StoreTarget::Memory(_) => Ok("memory://strata".to_owned()),
        StoreTarget::Filesystem(path) => file_uri_for_path(path),
        StoreTarget::Cloud(
            CloudStoreConfig::S3 { bucket, .. } | CloudStoreConfig::S3Compatible { bucket, .. },
        ) => Ok(format!("s3://{bucket}")),
        StoreTarget::Cloud(CloudStoreConfig::Gcs { bucket, .. }) => Ok(format!("gs://{bucket}")),
        StoreTarget::Cloud(CloudStoreConfig::AzureBlob {
            account, container, ..
        }) => Ok(format!(
            "abfss://{container}@{account}.dfs.core.windows.net"
        )),
    }
}

fn file_uri_for_path(path: &Path) -> Result<String> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolve current directory")?
            .join(path)
    };
    let url = Url::from_file_path(&abs)
        .map_err(|()| anyhow::anyhow!("cannot convert {} to file:// URI", abs.display()))?;
    let rendered = url.as_str().trim_end_matches('/').to_owned();
    if rendered.is_empty() {
        bail!("empty file:// URI for {}", abs.display());
    }
    Ok(rendered)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use strata_substrate::Redundancy;

    use super::*;

    #[test]
    fn default_base_uri_handles_all_store_targets() {
        assert_eq!(
            default_base_uri_for_target(&StoreTarget::Memory(Redundancy::SingleZone)).unwrap(),
            "memory://strata"
        );
        assert_eq!(
            default_base_uri_for_target(&StoreTarget::Cloud(CloudStoreConfig::S3 {
                bucket: "my-lake".to_owned(),
                region: "us-east-1".to_owned(),
                redundancy: Redundancy::MultiZone,
            }))
            .unwrap(),
            "s3://my-lake"
        );
        assert_eq!(
            default_base_uri_for_target(&StoreTarget::Cloud(CloudStoreConfig::S3Compatible {
                bucket: "r2-lake".to_owned(),
                endpoint: "https://example.r2.cloudflarestorage.com".to_owned(),
                region: "auto".to_owned(),
                allow_http: false,
                redundancy: Redundancy::MultiZone,
            }))
            .unwrap(),
            "s3://r2-lake"
        );
        assert_eq!(
            default_base_uri_for_target(&StoreTarget::Cloud(CloudStoreConfig::Gcs {
                bucket: "gcs-lake".to_owned(),
                endpoint: None,
                allow_http: false,
                redundancy: Redundancy::MultiZone,
            }))
            .unwrap(),
            "gs://gcs-lake"
        );
        assert_eq!(
            default_base_uri_for_target(&StoreTarget::Cloud(CloudStoreConfig::AzureBlob {
                account: "myacct".to_owned(),
                container: "lake".to_owned(),
                endpoint: None,
                allow_http: false,
                redundancy: Redundancy::MultiZone,
            }))
            .unwrap(),
            "abfss://lake@myacct.dfs.core.windows.net"
        );
        let rel_uri =
            default_base_uri_for_target(&StoreTarget::Filesystem(PathBuf::from("lake-dir")))
                .unwrap();
        assert!(rel_uri.starts_with("file:///"), "unexpected URI: {rel_uri}");
        assert!(rel_uri.ends_with("/lake-dir"), "unexpected URI: {rel_uri}");
    }

    #[tokio::test]
    async fn termination_watcher_installs_and_aborts_cleanly() {
        let watcher = install_termination_watcher().expect("install watcher");
        assert!(!*watcher.graceful_rx.borrow());
        assert!(!*watcher.force_rx.borrow());
        drop(watcher);
    }

    #[tokio::test]
    async fn race_with_flag_interrupts_pending_and_pre_signaled_futures() {
        let (tx, mut rx) = watch::channel(false);
        let handle = tokio::spawn(async move {
            race_with_flag(
                std::future::pending::<Result<()>>(),
                &mut rx,
                "interrupted while pending",
            )
            .await
        });
        tx.send(true).expect("send signal");
        let err = handle.await.expect("join").expect_err("must bail");
        assert!(err.to_string().contains("interrupted while pending"));

        let (_tx2, mut already_set) = watch::channel(true);
        let err = race_with_flag(
            async { Ok::<_, anyhow::Error>(42_u32) },
            &mut already_set,
            "already signaled",
        )
        .await
        .expect_err("already-set flag must take priority");
        assert!(err.to_string().contains("already signaled"));

        let (tx3, mut dropped_rx) = watch::channel(false);
        drop(tx3);
        let val = race_with_flag(
            async { Ok::<_, anyhow::Error>(7_u32) },
            &mut dropped_rx,
            "must not trigger on dropped sender",
        )
        .await
        .expect("dropped sender must not spuriously interrupt");
        assert_eq!(val, 7);
    }
}
