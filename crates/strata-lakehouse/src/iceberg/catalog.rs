//! Atomic CAS committer for Apache Iceberg v2 tables over any [`strata_substrate::ObjectStore`].

use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::{ObjectStore, PutMode, StoreError, VersionToken};
use uuid::Uuid;

use crate::cursor::{check_cursor_condition, resolve_next_cursor};
use crate::error::LakehouseError;
use crate::iceberg::avro::{
    ManifestDataFile, ManifestListEntry, decode_manifest_list, encode_manifest,
    encode_manifest_list,
};
use crate::iceberg::metadata::{SnapshotAppendParams, TableMetadata, next_snapshot_id};
use crate::iceberg::schema_evolution::{active_schema_json, reconcile_table_schema};
use crate::iceberg::store_ops::IcebergStoreOps;
use crate::parquet_writer::ParquetFileStats;
use crate::schema::ExportSchema;

pub use crate::cursor::CursorCondition;
pub use crate::iceberg::metadata::ExportState;

const MAX_COMMIT_ATTEMPTS: usize = 8;

/// One encoded Parquet file ready to be uploaded and registered in a lakehouse commit.
#[derive(Clone, Debug)]
pub struct PreparedDataFile {
    /// Relative path beneath the table root (e.g. `data/2027-01-01/part-00000-<uuid>.parquet`).
    pub relative_path: String,
    /// Encoded ZSTD Parquet file payload.
    pub bytes: Bytes,
    /// Row counts, byte size, partition day, and column min/max bounds.
    pub stats: ParquetFileStats,
}

/// Result returned after committing a batch of Parquet data files to the lakehouse.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableCommitOutcome {
    /// New Iceberg metadata version (`v{N}.metadata.json`) or Parquet commit counter.
    pub metadata_version: u64,
    /// New Iceberg snapshot ID (when `format == Iceberg`).
    pub snapshot_id: Option<i64>,
    /// Full object paths written for data files in this commit.
    pub data_file_paths: Vec<String>,
    /// Total rows added in this commit.
    pub added_records: u64,
    /// Total Parquet bytes written in this commit.
    pub added_bytes: u64,
    /// Updated durable exporter state persisted by this commit.
    pub state: ExportState,
}

enum MetadataCasResult {
    Committed,
    Conflict,
}

/// Atomic Apache Iceberg v2 committer backed directly by [`ObjectStore`] CAS primitives.
pub struct IcebergTableCommitter<O: ObjectStore> {
    ops: IcebergStoreOps<O>,
    schema: ExportSchema,
}

impl<O: ObjectStore> IcebergTableCommitter<O> {
    /// Creates a new Iceberg v2 committer rooted at `table_prefix` with URI `table_location`.
    pub fn new(
        store: Arc<O>,
        table_prefix: &str,
        table_location: &str,
        schema: ExportSchema,
    ) -> Result<Self, LakehouseError> {
        let ops = IcebergStoreOps::new(store, table_prefix, table_location)?;
        Ok(Self { ops, schema })
    }

    /// Loads the current Iceberg [`TableMetadata`], metadata version, `version-hint.text` ETag
    /// (when present), and persisted [`ExportState`].
    ///
    /// Treats `metadata/v{N}.metadata.json` (`PutMode::Create`) as the atomic commit point and
    /// `metadata/version-hint.text` as a recoverable hint: probes forward past a missing or stale
    /// hint and best-effort heals `version-hint.text` so a crash between metadata and hint writes
    /// can never wedge the table.
    pub async fn load_current(
        &self,
    ) -> Result<Option<(u64, Option<VersionToken>, TableMetadata, ExportState)>, LakehouseError>
    {
        let (hint_version, mut hint_etag) = self.ops.read_version_hint().await?;
        let Some((version, meta, should_heal)) =
            self.ops.discover_latest_metadata(hint_version).await?
        else {
            return Ok(None);
        };
        if should_heal {
            hint_etag = self.ops.heal_version_hint(version, hint_etag).await;
        }
        let state = meta.parse_export_state()?;
        Ok(Some((version, hint_etag, meta, state)))
    }

    /// Loads just the persisted [`ExportState`] from the latest committed Iceberg metadata.
    pub async fn load_state(&self) -> Result<ExportState, LakehouseError> {
        Ok(self
            .load_current()
            .await?
            .map_or_else(ExportState::default, |(_, _, _, st)| st))
    }

    /// Uploads `files` and commits a new Apache Iceberg v2 snapshot atomically via CAS.
    pub async fn commit_append(
        &self,
        files: &[PreparedDataFile],
        next_cursor_token: Option<String>,
        now_ms: i64,
    ) -> Result<TableCommitOutcome, LakehouseError> {
        self.commit_append_with_condition(files, next_cursor_token, now_ms, &CursorCondition::Any)
            .await
    }

    /// Uploads `files` and commits a new Apache Iceberg v2 snapshot atomically via CAS while
    /// enforcing `condition` on the prior `cursor_token`.
    pub async fn commit_append_with_condition(
        &self,
        files: &[PreparedDataFile],
        next_cursor_token: Option<String>,
        now_ms: i64,
        condition: &CursorCondition,
    ) -> Result<TableCommitOutcome, LakehouseError> {
        if let Some((_, _, mut meta, state)) = self.load_current().await? {
            if matches!(condition, CursorCondition::Expected(_)) {
                check_cursor_condition(state.cursor_token.as_deref(), condition)?;
            }
            reconcile_table_schema(&mut meta, &self.schema)?;
        } else if matches!(condition, CursorCondition::Expected(_)) {
            check_cursor_condition(None, condition)?;
        }

        let uploaded = self.upload_data_files(files).await?;
        let added_records: u64 = files
            .iter()
            .map(|f| u64::try_from(f.stats.record_count).unwrap_or(0))
            .sum();
        let added_bytes: u64 = files
            .iter()
            .map(|f| u64::try_from(f.stats.file_size_bytes).unwrap_or(0))
            .sum();
        let commit_id = Uuid::new_v4().to_string();

        for _attempt in 0..MAX_COMMIT_ATTEMPTS {
            if let Some(outcome) = self
                .try_commit_append_once(
                    &uploaded,
                    next_cursor_token.as_deref(),
                    added_records,
                    added_bytes,
                    now_ms,
                    condition,
                    &commit_id,
                )
                .await?
            {
                return Ok(outcome);
            }
        }

        Err(LakehouseError::CommitConflict(format!(
            "exceeded {MAX_COMMIT_ATTEMPTS} CAS attempts committing Iceberg table at {}",
            self.ops.table_prefix()
        )))
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_commit_append_once(
        &self,
        uploaded: &[ManifestDataFile],
        next_cursor_token: Option<&str>,
        added_records: u64,
        added_bytes: u64,
        now_ms: i64,
        condition: &CursorCondition,
        commit_id: &str,
    ) -> Result<Option<TableCommitOutcome>, LakehouseError> {
        let (prev_version, prev_etag, mut meta, prev_state) = match self.load_current().await? {
            Some((v, etag, mut m, st)) => {
                reconcile_table_schema(&mut m, &self.schema)?;
                (v, etag, m, st)
            }
            None => (
                0,
                None,
                TableMetadata::new(self.ops.table_location().to_owned(), &self.schema, now_ms),
                ExportState::default(),
            ),
        };

        let resolved_cursor = resolve_next_cursor(
            prev_state.cursor_token.as_deref(),
            next_cursor_token,
            condition,
        )?;

        let next_version = prev_version + 1;
        let next_seq = meta.last_sequence_number + 1;
        let snapshot_id = next_snapshot_id(meta.current_snapshot_id, now_ms);
        let parent_snapshot_id = meta.current_snapshot_id;

        let mut manifest_entries = self.load_prior_manifests(&meta).await?;
        if !uploaded.is_empty() {
            let manifest_entry = self
                .write_data_manifest(&meta, snapshot_id, next_seq, uploaded)
                .await?;
            manifest_entries.push(manifest_entry);
        }

        let manifest_list_rel = format!("metadata/snap-{snapshot_id}-1-{}.avro", Uuid::new_v4());
        let manifest_list_uri = self.ops.full_uri(&manifest_list_rel);
        let manifest_list_bytes =
            encode_manifest_list(snapshot_id, parent_snapshot_id, next_seq, &manifest_entries)?;
        self.ops
            .put_immutable_create(&manifest_list_rel, manifest_list_bytes)
            .await?;

        let mut next_state = prev_state;
        next_state.cursor_token = resolved_cursor;
        next_state.total_records = next_state.total_records.saturating_add(added_records);
        next_state.total_files = next_state
            .total_files
            .saturating_add(u64::try_from(uploaded.len()).unwrap_or(0));
        next_state.last_snapshot_id = Some(snapshot_id);
        next_state.last_commit_id = Some(commit_id.to_owned());

        meta.append_snapshot(
            SnapshotAppendParams {
                prev_version,
                snapshot_id,
                parent_snapshot_id,
                next_seq,
                now_ms,
                manifest_list_uri: manifest_list_uri.clone(),
                added_files: uploaded.len(),
                added_records,
                added_bytes,
            },
            &next_state,
        )?;

        match self
            .put_metadata_version_cas(
                next_version,
                &meta,
                snapshot_id,
                &manifest_list_uri,
                commit_id,
            )
            .await?
        {
            MetadataCasResult::Conflict => Ok(None),
            MetadataCasResult::Committed => {
                self.ops.advance_version_hint(next_version, prev_etag).await;
                Ok(Some(TableCommitOutcome {
                    metadata_version: next_version,
                    snapshot_id: Some(snapshot_id),
                    data_file_paths: uploaded.iter().map(|d| d.file_path.clone()).collect(),
                    added_records,
                    added_bytes,
                    state: next_state,
                }))
            }
        }
    }

    async fn put_metadata_version_cas(
        &self,
        next_version: u64,
        meta: &TableMetadata,
        expected_snapshot_id: i64,
        expected_manifest_list: &str,
        expected_commit_id: &str,
    ) -> Result<MetadataCasResult, LakehouseError> {
        let meta_rel = format!("metadata/v{next_version}.metadata.json");
        let meta_bytes = Bytes::from(serde_json::to_vec_pretty(meta)?);
        let path = self.ops.obj_path(&meta_rel)?;
        match self
            .ops
            .store()
            .put(&path, meta_bytes, PutMode::Create)
            .await
        {
            Ok(_) => Ok(MetadataCasResult::Committed),
            Err(StoreError::AlreadyExists(_)) => Ok(MetadataCasResult::Conflict),
            Err(StoreError::Indeterminate(msg)) => {
                self.disambiguate_metadata_write(
                    next_version,
                    expected_snapshot_id,
                    expected_manifest_list,
                    expected_commit_id,
                    msg,
                )
                .await
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn disambiguate_metadata_write(
        &self,
        next_version: u64,
        expected_snapshot_id: i64,
        expected_manifest_list: &str,
        expected_commit_id: &str,
        indeterminate_msg: String,
    ) -> Result<MetadataCasResult, LakehouseError> {
        let Some(existing) = self.ops.try_read_metadata_version(next_version).await? else {
            return Err(LakehouseError::Store(StoreError::Indeterminate(
                indeterminate_msg,
            )));
        };
        let matches_ours = existing.current_snapshot_id == Some(expected_snapshot_id)
            && existing
                .snapshots
                .last()
                .is_some_and(|s| s.manifest_list == expected_manifest_list)
            && existing
                .parse_export_state()
                .ok()
                .and_then(|st| st.last_commit_id)
                .as_deref()
                == Some(expected_commit_id);
        if matches_ours {
            Ok(MetadataCasResult::Committed)
        } else {
            Ok(MetadataCasResult::Conflict)
        }
    }

    async fn upload_data_files(
        &self,
        files: &[PreparedDataFile],
    ) -> Result<Vec<ManifestDataFile>, LakehouseError> {
        let mut out = Vec::with_capacity(files.len());
        for f in files {
            self.ops
                .put_immutable_create(&f.relative_path, f.bytes.clone())
                .await?;
            out.push(ManifestDataFile {
                file_path: self.ops.full_uri(&f.relative_path),
                stats: f.stats.clone(),
            });
        }
        Ok(out)
    }

    async fn load_prior_manifests(
        &self,
        meta: &TableMetadata,
    ) -> Result<Vec<ManifestListEntry>, LakehouseError> {
        let Some(cur_id) = meta.current_snapshot_id else {
            return Ok(Vec::new());
        };
        let Some(snap) = meta.snapshots.iter().find(|s| s.snapshot_id == cur_id) else {
            return Err(LakehouseError::InvalidConfig(format!(
                "Iceberg metadata corrupt: current_snapshot_id {cur_id} missing from snapshots"
            )));
        };
        let rel = self.ops.relative_from_uri(&snap.manifest_list)?;
        let obj = self
            .ops
            .store()
            .get(&self.ops.obj_path(&rel)?, None)
            .await?;
        decode_manifest_list(&obj.bytes)
    }

    async fn write_data_manifest(
        &self,
        meta: &TableMetadata,
        snapshot_id: i64,
        sequence_number: i64,
        files: &[ManifestDataFile],
    ) -> Result<ManifestListEntry, LakehouseError> {
        let schema_json = active_schema_json(meta)?;
        let manifest_bytes = encode_manifest(
            schema_json,
            meta.current_schema_id,
            snapshot_id,
            sequence_number,
            files,
        )?;
        let manifest_len = i64::try_from(manifest_bytes.len()).unwrap_or(i64::MAX);
        let manifest_rel = format!("metadata/{}-m0.avro", Uuid::new_v4());
        self.ops
            .put_immutable_create(&manifest_rel, manifest_bytes)
            .await?;

        let added_files_count = i32::try_from(files.len()).unwrap_or(i32::MAX);
        let added_rows_count: i64 = files.iter().map(|f| f.stats.record_count).sum();
        let min_day = files.iter().map(|f| f.stats.partition_day).min();
        let max_day = files.iter().map(|f| f.stats.partition_day).max();

        Ok(ManifestListEntry {
            manifest_path: self.ops.full_uri(&manifest_rel),
            manifest_length: manifest_len,
            partition_spec_id: 0,
            content: 0,
            sequence_number,
            min_sequence_number: sequence_number,
            added_snapshot_id: snapshot_id,
            added_files_count,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            min_partition_day: min_day,
            max_partition_day: max_day,
        })
    }
}
