//! Plain Hive-partitioned Parquet lake committer backed by [`ObjectStore`] CAS on
//! `_strata_export_state.json`.

use std::sync::Arc;

use bytes::Bytes;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};
use uuid::Uuid;

use crate::cursor::{CursorCondition, check_cursor_condition, resolve_next_cursor};
use crate::error::LakehouseError;
use crate::iceberg::catalog::{ExportState, PreparedDataFile, TableCommitOutcome};

const MAX_COMMIT_ATTEMPTS: usize = 8;
const MAX_RECENT_COMMIT_IDS: usize = 32;
const PARQUET_STATE_FILENAME: &str = "_strata_export_state.json";

enum StateCasResult {
    Committed(ExportState),
    Conflict,
}

/// Plain Hive-partitioned Parquet committer backed by [`ObjectStore`] CAS on
/// `_strata_export_state.json`.
pub struct ParquetTableCommitter<O: ObjectStore> {
    store: Arc<O>,
    table_prefix: String,
    table_location: String,
}

impl<O: ObjectStore> ParquetTableCommitter<O> {
    /// Creates a plain Parquet lake committer rooted at `table_prefix`.
    pub fn new(
        store: Arc<O>,
        table_prefix: &str,
        table_location: &str,
    ) -> Result<Self, LakehouseError> {
        let prefix = table_prefix.trim_matches('/').to_owned();
        let location = table_location.trim_end_matches('/').to_owned();
        if prefix.is_empty() || location.is_empty() {
            return Err(LakehouseError::InvalidConfig(
                "table_prefix and table_location must be non-empty".into(),
            ));
        }
        Ok(Self {
            store,
            table_prefix: prefix,
            table_location: location,
        })
    }

    /// Loads the persisted [`ExportState`] from `_strata_export_state.json`.
    pub async fn load_state(&self) -> Result<ExportState, LakehouseError> {
        let path = self.obj_path(PARQUET_STATE_FILENAME)?;
        match self.store.get(&path, None).await {
            Ok(obj) => Ok(serde_json::from_slice(&obj.bytes)?),
            Err(StoreError::NotFound(_)) => Ok(ExportState::default()),
            Err(err) => Err(err.into()),
        }
    }

    /// Uploads Parquet data files and atomically updates `_strata_export_state.json` via CAS.
    pub async fn commit_append(
        &self,
        files: &[PreparedDataFile],
        next_cursor_token: Option<String>,
    ) -> Result<TableCommitOutcome, LakehouseError> {
        self.commit_append_with_condition(files, next_cursor_token, &CursorCondition::Any)
            .await
    }

    /// Uploads Parquet data files and atomically updates `_strata_export_state.json` via CAS while
    /// enforcing `condition` on the prior `cursor_token`.
    pub async fn commit_append_with_condition(
        &self,
        files: &[PreparedDataFile],
        next_cursor_token: Option<String>,
        condition: &CursorCondition,
    ) -> Result<TableCommitOutcome, LakehouseError> {
        if matches!(condition, CursorCondition::Expected(_)) {
            let cur = self.load_state().await?;
            check_cursor_condition(cur.cursor_token.as_deref(), condition)?;
        }

        let (uploaded_paths, uris) = self.upload_data_files(files).await?;
        let added_records: u64 = files
            .iter()
            .map(|f| u64::try_from(f.stats.record_count).unwrap_or(0))
            .sum();
        let added_bytes: u64 = files
            .iter()
            .map(|f| u64::try_from(f.stats.file_size_bytes).unwrap_or(0))
            .sum();

        match self
            .commit_state_cas(
                uris,
                next_cursor_token.as_deref(),
                added_records,
                added_bytes,
                files.len(),
                condition,
            )
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(err) => {
                // Never delete uploaded files on Indeterminate: the state write may have landed.
                if !matches!(err, LakehouseError::Store(StoreError::Indeterminate(_))) {
                    self.cleanup_uploaded_files(&uploaded_paths).await;
                }
                Err(err)
            }
        }
    }

    async fn commit_state_cas(
        &self,
        uris: Vec<String>,
        next_cursor_token: Option<&str>,
        added_records: u64,
        added_bytes: u64,
        added_files: usize,
        condition: &CursorCondition,
    ) -> Result<TableCommitOutcome, LakehouseError> {
        let commit_id = Uuid::new_v4().to_string();
        let state_path = self.obj_path(PARQUET_STATE_FILENAME)?;

        for _ in 0..MAX_COMMIT_ATTEMPTS {
            match self
                .try_commit_state_once(
                    &state_path,
                    next_cursor_token,
                    added_records,
                    added_files,
                    condition,
                    &commit_id,
                )
                .await?
            {
                StateCasResult::Committed(state) => {
                    let metadata_version = state
                        .last_snapshot_id
                        .and_then(|v| u64::try_from(v).ok())
                        .unwrap_or(1);
                    return Ok(TableCommitOutcome {
                        metadata_version,
                        snapshot_id: None,
                        data_file_paths: uris,
                        added_records,
                        added_bytes,
                        state,
                    });
                }
                StateCasResult::Conflict => {}
            }
        }
        Err(LakehouseError::CommitConflict(
            "exceeded CAS retries updating _strata_export_state.json".into(),
        ))
    }

    async fn try_commit_state_once(
        &self,
        state_path: &ObjectPath,
        next_cursor_token: Option<&str>,
        added_records: u64,
        added_files: usize,
        condition: &CursorCondition,
        commit_id: &str,
    ) -> Result<StateCasResult, LakehouseError> {
        let (prev_state, mode) = match self.store.get(state_path, None).await {
            Ok(obj) => (
                serde_json::from_slice::<ExportState>(&obj.bytes)?,
                PutMode::Update(obj.token),
            ),
            Err(StoreError::NotFound(_)) => (ExportState::default(), PutMode::Create),
            Err(err) => return Err(err.into()),
        };

        let resolved_cursor = resolve_next_cursor(
            prev_state.cursor_token.as_deref(),
            next_cursor_token,
            condition,
        )?;
        let mut next_state = prev_state;
        next_state.cursor_token = resolved_cursor;
        next_state.total_records = next_state.total_records.saturating_add(added_records);
        next_state.total_files = next_state
            .total_files
            .saturating_add(u64::try_from(added_files).unwrap_or(0));
        let next_ver = next_state
            .last_snapshot_id
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| {
                LakehouseError::InvalidConfig("Parquet export state version overflow".into())
            })?;
        next_state.last_snapshot_id = Some(next_ver);
        next_state.last_commit_id = Some(commit_id.to_owned());
        record_recent_commit_id(&mut next_state.recent_commit_ids, commit_id);

        let encoded = Bytes::from(serde_json::to_vec_pretty(&next_state)?);
        match self.store.put(state_path, encoded, mode).await {
            Ok(_) => Ok(StateCasResult::Committed(next_state)),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {
                Ok(StateCasResult::Conflict)
            }
            Err(StoreError::Indeterminate(msg)) => {
                self.disambiguate_state_write(state_path, next_state, commit_id, msg)
                    .await
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn disambiguate_state_write(
        &self,
        state_path: &ObjectPath,
        attempted_state: ExportState,
        commit_id: &str,
        indeterminate_msg: String,
    ) -> Result<StateCasResult, LakehouseError> {
        let obj = match self.store.get(state_path, None).await {
            Ok(obj) => obj,
            Err(StoreError::NotFound(_)) => {
                return Err(LakehouseError::Store(StoreError::Indeterminate(
                    indeterminate_msg,
                )));
            }
            Err(err) => return Err(err.into()),
        };
        let current: ExportState = serde_json::from_slice(&obj.bytes)?;
        if current.last_commit_id.as_deref() == Some(commit_id)
            || current.recent_commit_ids.iter().any(|id| id == commit_id)
        {
            return Ok(StateCasResult::Committed(attempted_state));
        }
        // PutMode::Create / PutMode::Update(prev_etag) has at most one winner for expected_ver.
        // Only when the store sits at exactly expected_ver with another commit_id can we prove
        // our write did not land; >= prev + 2 without commit_id in recent_commit_ids fails closed.
        if current.last_snapshot_id == attempted_state.last_snapshot_id {
            return Ok(StateCasResult::Conflict);
        }
        Err(LakehouseError::Store(StoreError::Indeterminate(
            indeterminate_msg,
        )))
    }

    async fn upload_data_files(
        &self,
        files: &[PreparedDataFile],
    ) -> Result<(Vec<ObjectPath>, Vec<String>), LakehouseError> {
        let mut uploaded_paths = Vec::with_capacity(files.len());
        let mut uris = Vec::with_capacity(files.len());
        for f in files {
            let path = match self.obj_path(&f.relative_path) {
                Ok(p) => p,
                Err(err) => {
                    self.cleanup_uploaded_files(&uploaded_paths).await;
                    return Err(err);
                }
            };
            if let Err(err) = self.put_data_file_create(&path, f.bytes.clone()).await {
                self.cleanup_uploaded_files(&uploaded_paths).await;
                return Err(err);
            }
            uploaded_paths.push(path);
            uris.push(format!(
                "{}/{}",
                self.table_location,
                f.relative_path.trim_start_matches('/')
            ));
        }
        Ok((uploaded_paths, uris))
    }

    async fn put_data_file_create(
        &self,
        path: &ObjectPath,
        body: Bytes,
    ) -> Result<(), LakehouseError> {
        match self.store.put(path, body, PutMode::Create).await {
            Ok(_) => Ok(()),
            Err(StoreError::Indeterminate(msg)) => match self.store.head(path).await {
                Ok(_) => Ok(()),
                Err(StoreError::NotFound(_)) => {
                    Err(LakehouseError::Store(StoreError::Indeterminate(msg)))
                }
                Err(err) => Err(err.into()),
            },
            Err(err) => Err(err.into()),
        }
    }

    async fn cleanup_uploaded_files(&self, paths: &[ObjectPath]) {
        for path in paths {
            if let Err(err) = self.store.delete(path).await {
                tracing::warn!(
                    table_prefix = %self.table_prefix,
                    path = %path,
                    error = %err,
                    "best-effort cleanup of uncommitted Parquet file failed"
                );
            }
        }
    }

    fn obj_path(&self, rel: &str) -> Result<ObjectPath, LakehouseError> {
        let full = format!("{}/{}", self.table_prefix, rel.trim_start_matches('/'));
        ObjectPath::parse(full).map_err(|e| LakehouseError::InvalidConfig(e.to_string()))
    }
}

fn record_recent_commit_id(recent: &mut Vec<String>, commit_id: &str) {
    recent.push(commit_id.to_owned());
    if recent.len() > MAX_RECENT_COMMIT_IDS {
        let excess = recent.len() - MAX_RECENT_COMMIT_IDS;
        recent.drain(0..excess);
    }
}
