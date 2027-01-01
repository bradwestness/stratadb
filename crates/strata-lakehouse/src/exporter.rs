//! End-to-end zero-egress lakehouse exporter orchestrating StrataDB `Snapshot -> Subscribe`
//! ingestion, UTC-day Parquet batching, and atomic Iceberg v2 / Parquet commits.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use strata_substrate::ObjectStore;
use stratadb_client::{FeedStartMode, KeyspaceRef, StrataClient};
use tokio::sync::watch;
use uuid::Uuid;

use crate::config::{ExportConfig, ExportFormat};
use crate::cursor::CursorCondition;
use crate::error::LakehouseError;
use crate::feed_buffer::FeedBatchBuffer;
use crate::feed_runner::DEFAULT_TAIL_CONFIRM_TIMEOUT;
use crate::iceberg::catalog::{
    ExportState, IcebergTableCommitter, PreparedDataFile, TableCommitOutcome,
};
use crate::iceberg::parquet_catalog::ParquetTableCommitter;
use crate::parquet_writer::write_parquet_file;
use crate::record::ExportRecord;
use crate::schema::ExportSchema;

/// Summary of one `sync_once_from_client` or `run_continuous_from_client` invocation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncReport {
    /// Whether an initial `SnapshotWithHandoff` ran during this sync.
    pub ran_initial_snapshot: bool,
    /// Number of lakehouse commits performed.
    pub commits: u64,
    /// Total records written across all commits in this sync.
    pub exported_records: u64,
    /// Total Parquet files written in this sync.
    pub exported_files: u64,
    /// Total Parquet bytes written in this sync.
    pub exported_bytes: u64,
    /// Final durable [`ExportState`] after this sync.
    pub state: ExportState,
}

/// Pure-Rust zero-egress Parquet & Apache Iceberg v2 exporter for StrataDB.
pub struct LakehouseExporter<O: ObjectStore> {
    cfg: ExportConfig,
    schema: ExportSchema,
    committer: Committer<O>,
}

enum Committer<O: ObjectStore> {
    Iceberg(IcebergTableCommitter<O>),
    Parquet(ParquetTableCommitter<O>),
}

impl<O: ObjectStore> LakehouseExporter<O> {
    /// Constructs a [`LakehouseExporter`] targeting `store`.
    pub fn new(store: Arc<O>, cfg: ExportConfig) -> Result<Self, LakehouseError> {
        let schema = cfg.validate()?;
        let table_prefix = cfg.table_prefix();
        let table_location = cfg.table_location();
        let committer = match cfg.format {
            ExportFormat::Iceberg => Committer::Iceberg(IcebergTableCommitter::new(
                store,
                &table_prefix,
                &table_location,
                schema.clone(),
            )?),
            ExportFormat::Parquet => Committer::Parquet(ParquetTableCommitter::new(
                store,
                &table_prefix,
                &table_location,
            )?),
        };
        Ok(Self {
            cfg,
            schema,
            committer,
        })
    }

    /// Returns the resolved [`ExportSchema`].
    #[must_use]
    pub const fn schema(&self) -> &ExportSchema {
        &self.schema
    }

    /// Returns the active [`ExportConfig`].
    #[must_use]
    pub const fn config(&self) -> &ExportConfig {
        &self.cfg
    }

    /// Loads the latest durable [`ExportState`] from the object store.
    pub async fn load_state(&self) -> Result<ExportState, LakehouseError> {
        match &self.committer {
            Committer::Iceberg(c) => c.load_state().await,
            Committer::Parquet(c) => c.load_state().await,
        }
    }

    /// Partitions `records` by UTC day (`dt=YYYY-MM-DD`), writes ZSTD-compressed Parquet files,
    /// and commits them atomically alongside `next_cursor_token`.
    pub async fn export_records(
        &self,
        records: &[ExportRecord],
        next_cursor_token: Option<String>,
    ) -> Result<Option<TableCommitOutcome>, LakehouseError> {
        self.export_records_with_condition(records, next_cursor_token, &CursorCondition::Any)
            .await
    }

    /// Partitions `records` by UTC day, writes ZSTD-compressed Parquet files, and commits them
    /// atomically while enforcing `condition` against the table's persisted `cursor_token`.
    pub async fn export_records_with_condition(
        &self,
        records: &[ExportRecord],
        next_cursor_token: Option<String>,
        condition: &CursorCondition,
    ) -> Result<Option<TableCommitOutcome>, LakehouseError> {
        if records.is_empty() && next_cursor_token.is_none() {
            return Ok(None);
        }
        let prepared = self.prepare_parquet_files(records)?;
        let now_ms = current_unix_ms();
        let outcome = match &self.committer {
            Committer::Iceberg(c) => {
                c.commit_append_with_condition(&prepared, next_cursor_token, now_ms, condition)
                    .await?
            }
            Committer::Parquet(c) => {
                c.commit_append_with_condition(&prepared, next_cursor_token, condition)
                    .await?
            }
        };
        Ok(Some(outcome))
    }

    /// Executes one full catch-up sync from a live [`StrataClient`]:
    /// 1. Runs `snapshot_with_handoff` on first execution and commits the baseline atomically.
    /// 2. Opens `Subscribe(FromCursor)` to drain confirmed live mutations until `idle_timeout`
    ///    elapses, commits them atomically with cursor fencing, and optionally mirrors confirmed
    ///    checkpoints to StrataDB.
    pub async fn sync_once_from_client(
        &self,
        client: &StrataClient,
    ) -> Result<SyncReport, LakehouseError> {
        let ks = KeyspaceRef::new(&self.cfg.namespace, &self.cfg.keyspace);
        client
            .ensure_consumer(&ks, &self.cfg.consumer_group, &self.cfg.principal)
            .await?;

        let mut report = SyncReport {
            state: self.load_state().await?,
            ..SyncReport::default()
        };

        if report.state.cursor_token.is_none() {
            self.export_initial_snapshot(client, &ks, &mut report)
                .await?;
        }
        let Some(token) = report.state.cursor_token.clone() else {
            return Ok(report);
        };

        let mut sub = client
            .subscribe(
                &ks,
                &self.cfg.consumer_group,
                FeedStartMode::FromCursor(token),
                self.cfg.on_position_expired,
                self.cfg.rpc_batch_size,
            )
            .await?;
        let mut buf = FeedBatchBuffer::new();
        self.drain_idle_batch_from(&mut sub, &mut buf, self.tail_confirm_timeout())
            .await?;
        self.flush_confirmed(client, &ks, &sub, &mut buf, &mut report)
            .await?;
        Ok(report)
    }

    /// Runs continuously, streaming changes from `client` and flushing Parquet/Iceberg commits
    /// whenever `max_rows_per_file` or `flush_interval` is reached, until `shutdown` becomes
    /// `true` or the shutdown sender is dropped.
    pub async fn run_continuous_from_client(
        &self,
        client: &StrataClient,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<SyncReport, LakehouseError> {
        let mut report = SyncReport {
            state: self.load_state().await?,
            ..SyncReport::default()
        };
        if *shutdown.borrow_and_update() {
            return Ok(report);
        }

        let ks = KeyspaceRef::new(&self.cfg.namespace, &self.cfg.keyspace);
        client
            .ensure_consumer(&ks, &self.cfg.consumer_group, &self.cfg.principal)
            .await?;

        if report.state.cursor_token.is_none() {
            self.export_initial_snapshot(client, &ks, &mut report)
                .await?;
        }
        if *shutdown.borrow_and_update() {
            return Ok(report);
        }

        let start_mode = report
            .state
            .cursor_token
            .clone()
            .map_or(FeedStartMode::Beginning, FeedStartMode::FromCursor);
        let mut sub = client
            .subscribe(
                &ks,
                &self.cfg.consumer_group,
                start_mode,
                self.cfg.on_position_expired,
                self.cfg.rpc_batch_size,
            )
            .await?;

        self.run_continuous_stream(
            client,
            &ks,
            &mut sub,
            &mut shutdown,
            self.tail_confirm_timeout(),
            &mut report,
        )
        .await?;
        Ok(report)
    }

    async fn export_initial_snapshot(
        &self,
        client: &StrataClient,
        ks: &KeyspaceRef,
        report: &mut SyncReport,
    ) -> Result<(), LakehouseError> {
        let snap = client
            .snapshot_with_handoff(ks, self.cfg.rpc_batch_size)
            .await?;
        let records: Vec<ExportRecord> = snap
            .documents
            .iter()
            .map(|doc| {
                ExportRecord::from_snapshot_document(
                    &self.cfg.namespace,
                    &self.cfg.keyspace,
                    "snapshot",
                    doc,
                )
            })
            .collect();
        let condition = CursorCondition::Expected(None);
        if let Some(outcome) = self
            .export_records_with_condition(&records, Some(snap.cursor_token), &condition)
            .await?
        {
            report.ran_initial_snapshot = true;
            apply_outcome(report, outcome);
        }
        Ok(())
    }

    fn prepare_parquet_files(
        &self,
        records: &[ExportRecord],
    ) -> Result<Vec<PreparedDataFile>, LakehouseError> {
        let mut by_day: BTreeMap<(i32, String), Vec<ExportRecord>> = BTreeMap::new();
        for rec in records {
            by_day
                .entry(rec.partition_day())
                .or_default()
                .push(rec.clone());
        }

        let mut prepared = Vec::new();
        for ((day, date_str), day_records) in by_day {
            for (chunk_idx, chunk) in day_records.chunks(self.cfg.max_rows_per_file).enumerate() {
                let (bytes, stats) = write_parquet_file(
                    &self.schema,
                    chunk,
                    day,
                    date_str.clone(),
                    self.cfg.zstd_level,
                )?;
                let relative_path = format!(
                    "data/{date_str}/part-{chunk_idx:05}-{}.parquet",
                    Uuid::new_v4()
                );
                prepared.push(PreparedDataFile {
                    relative_path,
                    bytes,
                    stats,
                });
            }
        }
        Ok(prepared)
    }

    fn tail_confirm_timeout(&self) -> Duration {
        self.cfg.idle_timeout.max(DEFAULT_TAIL_CONFIRM_TIMEOUT)
    }
}

pub(crate) fn apply_outcome(report: &mut SyncReport, outcome: TableCommitOutcome) {
    report.commits += 1;
    report.exported_records = report
        .exported_records
        .saturating_add(outcome.added_records);
    report.exported_files = report
        .exported_files
        .saturating_add(u64::try_from(outcome.data_file_paths.len()).unwrap_or(0));
    report.exported_bytes = report.exported_bytes.saturating_add(outcome.added_bytes);
    report.state = outcome.state;
}

fn current_unix_ms() -> i64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(dur.as_millis()).unwrap_or(i64::MAX)
}
