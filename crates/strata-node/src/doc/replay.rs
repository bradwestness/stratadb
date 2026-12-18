//! Committed log replay into [`PartitionDocumentStore`]'s memtable, idempotency table,
//! and bounded HLC floor.

use std::collections::BTreeMap;

use strata_substrate::{Env, LogPosition};

use crate::hlc::BoundedHlc;

use crate::repl::{LogRecord, PartitionOwner, ReplError};

use super::error::DocError;
use super::idempotency::IdempotencyTable;
use super::record::{CommittedMutation, DocLogRecord};
use super::store::PartitionDocumentStore;
use super::types::{DocStoreConfig, DocumentVersion, StoredDocument};

const REPLAY_PAGE_SIZE: usize = 512;

impl PartitionDocumentStore {
    /// Activates (or rehydrates) `owner` and replays all committed log entries into the memtable
    /// and durable idempotency table.
    pub async fn open_and_activate<E: Env>(
        mut owner: PartitionOwner,
        env: &E,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        validate_config(&config)?;
        owner.recover_and_activate(env).await?;
        Self::replay_recovered(owner, config).await
    }

    /// Opens the document store from a separately activated owner.
    pub async fn open_recovered(
        owner: PartitionOwner,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        validate_config(&config)?;
        Self::replay_recovered(owner, config).await
    }

    async fn replay_recovered(
        owner: PartitionOwner,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        if !owner.is_ready() {
            return Err(crate::repl::ReplError::EpochNotActivated {
                epoch: owner.head().epoch,
            }
            .into());
        }
        let mut store = Self {
            owner,
            idempotency: IdempotencyTable::new(
                config.max_idempotency_entries,
                config.max_idempotency_bytes,
            ),
            config,
            memtable: BTreeMap::new(),
            applied_position: LogPosition(0),
            last_mutation_position: LogPosition(0),
            hlc: BoundedHlc::default(),
            committed_hlc_us: 0,
            archive_prefix: tokio::sync::watch::Sender::new(None),
        };
        store.sync_applied_log().await?;
        Ok(store)
    }

    /// Returns the highest applied log position, including activation barriers.
    #[must_use]
    pub const fn applied_position(&self) -> LogPosition {
        self.applied_position
    }

    /// Returns the highest applied document mutation position, or zero for an empty store.
    #[must_use]
    pub const fn last_mutation_position(&self) -> LogPosition {
        self.last_mutation_position
    }

    /// Replays any newly committed log entries from `owner.local_replica()` into `memtable`,
    /// `idempotency`, and `hlc` up through `owner.commit_index()`.
    pub async fn sync_applied_log(&mut self) -> Result<(), DocError> {
        let result = self.apply_committed_prefix().await;
        self.publish_archive_prefix();
        result
    }

    pub(super) async fn finish_owner_operation(
        &mut self,
        result: Result<(), ReplError>,
    ) -> Result<(), DocError> {
        if let Err(err) = result {
            self.publish_archive_prefix();
            return Err(err.into());
        }
        self.sync_applied_log().await
    }
    async fn apply_committed_prefix(&mut self) -> Result<(), DocError> {
        let target = self.owner.commit_index();
        while self.applied_position < target {
            let mut expected_pos = LogPosition(
                self.applied_position
                    .0
                    .checked_add(1)
                    .ok_or_else(|| DocError::Codec("applied position overflow".to_owned()))?,
            );
            let entries = self
                .owner
                .local_replica()
                .entries_from(expected_pos, REPLAY_PAGE_SIZE)
                .await;
            if entries.is_empty() {
                return Err(DocError::Codec(format!(
                    "missing committed log entries starting at pos {} (commit_index={})",
                    expected_pos.0, target.0
                )));
            }
            for entry in entries {
                if expected_pos > target {
                    break;
                }
                if entry.position != expected_pos {
                    return Err(DocError::Codec(format!(
                        "non-contiguous committed log entry: expected pos {}, found {} (commit_index={})",
                        expected_pos.0, entry.position.0, target.0
                    )));
                }
                match LogRecord::decode(&entry.payload)? {
                    LogRecord::Barrier { .. } => {}
                    LogRecord::Data { payload } => {
                        let rec = DocLogRecord::decode(&payload)?;
                        let version = DocumentVersion {
                            epoch: entry.epoch,
                            position: entry.position,
                        };
                        self.apply_committed_record(version, &rec);
                    }
                }
                self.applied_position = entry.position;
                if self.applied_position == target {
                    return Ok(());
                }
                expected_pos = LogPosition(
                    expected_pos
                        .0
                        .checked_add(1)
                        .ok_or_else(|| DocError::Codec("applied position overflow".to_owned()))?,
                );
            }
        }
        Ok(())
    }

    pub(super) fn apply_committed_record(&mut self, version: DocumentVersion, rec: &DocLogRecord) {
        self.last_mutation_position = version.position;
        self.committed_hlc_us = self.committed_hlc_us.max(rec.updated_at_micros);
        if let Ok(ts) = u64::try_from(rec.updated_at_micros) {
            self.hlc.observe_committed_hlc(ts);
        }
        for mutation in &rec.mutations {
            match mutation {
                CommittedMutation::Put { key, new_json, .. }
                | CommittedMutation::Patch { key, new_json, .. } => {
                    self.memtable.insert(
                        key.clone(),
                        StoredDocument {
                            key: key.clone(),
                            json: new_json.clone(),
                            version,
                            updated_at_micros: rec.updated_at_micros,
                        },
                    );
                }
                CommittedMutation::Delete { key, .. } => {
                    self.memtable.remove(key);
                }
                CommittedMutation::NoopDelete { .. } => {}
            }
        }
        self.idempotency
            .record_from_log(version, rec, self.committed_hlc_us);
    }
}

fn validate_config(config: &DocStoreConfig) -> Result<(), DocError> {
    if let Some(policy) = &config.reconfig_policy {
        policy.validate()?;
    }
    Ok(())
}
