//! Committed log replay into [`PartitionDocumentStore`]'s memtable, idempotency table,
//! and bounded HLC floor.

use std::sync::Arc;

use strata_substrate::{Env, Epoch, LogEntry, LogPosition, SharedPrimaryStore};

use crate::hlc::BoundedHlc;

use super::base_recovery::{RecoveredBase, RecoveredFold};
use super::error::DocError;
use super::idempotency::IdempotencyTable;
use super::reclaimed_replay::{DocumentReplayContext, ReclaimedReplayError};
use super::record::DocLogRecord;
use super::store::PartitionDocumentStore;
use super::types::{DocStoreConfig, DocumentVersion};
use crate::repl::{LogRecord, PartitionOwner, ReplError};

const REPLAY_PAGE_SIZE: usize = 512;

fn require_ready(owner: &PartitionOwner) -> Result<(), DocError> {
    if !owner.is_ready() {
        return Err(ReplError::EpochNotActivated {
            epoch: owner.head().epoch,
        }
        .into());
    }
    Ok(())
}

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

    /// Opens an activated owner from its published SST image and remaining committed journal.
    /// The retained prefix still supplies the HLC floor and exact idempotency responses.
    pub async fn open_recovered_from_base<E: Env>(
        owner: PartitionOwner,
        env: &E,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        validate_config(&config)?;
        let mut store = Self::new_recovered(owner, config)?;
        let base = RecoveredBase::load(&store.owner, env).await?;
        store
            .replay_folded_prefix(env, base.as_ref().map(|base| base.fold))
            .await?;
        if let Some(base) = base {
            store.state.load_documents(base.documents);
        }
        store.sync_applied_log().await?;
        store.verify_recovered_authority(env).await?;
        Ok(store)
    }

    /// Opens an activated owner with a verified immutable base and a journal overlay.
    pub async fn open_recovered_with_overlay<E: SharedPrimaryStore>(
        owner: PartitionOwner,
        env: &E,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        Self::try_open_recovered_with_overlay(owner, env, config)
            .await
            .map_err(|(error, _)| error)
    }

    /// Recovers the document overlay, returning the activated owner on failure
    /// so a caller can retry installation without rehydrating replication state.
    pub async fn try_open_recovered_with_overlay<E: SharedPrimaryStore>(
        owner: PartitionOwner,
        env: &E,
        config: DocStoreConfig,
    ) -> Result<Self, (DocError, Box<PartitionOwner>)> {
        if let Err(error) = validate_config(&config).and_then(|()| require_ready(&owner)) {
            return Err((error, Box::new(owner)));
        }
        let mut store = Self::from_recovered_owner(owner, config);
        match store.replay_overlay(env).await {
            Ok(()) => Ok(store),
            Err(error) => Err((error, Box::new(store.into_owner()))),
        }
    }

    async fn replay_overlay<E: SharedPrimaryStore>(&mut self, env: &E) -> Result<(), DocError> {
        self.state.enable_overlay();
        let base = RecoveredBase::pin(&self.owner, env).await?;
        self.replay_folded_prefix(env, base.as_ref().map(|base| base.fold))
            .await?;
        if let Some(base) = base {
            self.state.install_base(Arc::new(base.base));
        }
        self.sync_applied_log().await?;
        self.verify_recovered_authority(env).await
    }

    /// Rechecks the recovered head and durable replica promise before publishing the store.
    pub async fn verify_recovered_authority<E: Env>(&mut self, env: &E) -> Result<(), DocError> {
        self.owner.verify_recovered_authority(env).await?;
        Ok(())
    }

    async fn replay_recovered(
        owner: PartitionOwner,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        let mut store = Self::new_recovered(owner, config)?;
        store.sync_applied_log().await?;
        Ok(store)
    }

    fn new_recovered(owner: PartitionOwner, config: DocStoreConfig) -> Result<Self, DocError> {
        require_ready(&owner)?;
        Ok(Self::from_recovered_owner(owner, config))
    }

    fn from_recovered_owner(owner: PartitionOwner, config: DocStoreConfig) -> Self {
        Self {
            owner,
            idempotency: IdempotencyTable::new(
                config.max_idempotency_entries,
                config.max_idempotency_bytes,
            ),
            config,
            state: super::state::DocumentState::default(),
            applied_position: LogPosition(0),
            last_mutation_position: LogPosition(0),
            hlc: BoundedHlc::default(),
            committed_hlc_us: 0,
            recovered_archive_base: None,
            archive_prefix: tokio::sync::watch::Sender::new(None),
        }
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
        let result = self
            .replay_through(self.owner.commit_index(), Replay::Documents)
            .await;
        self.publish_archive_prefix();
        result.map(|_| ())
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
    async fn replay_folded_prefix<E: Env>(
        &mut self,
        env: &E,
        fold: Option<RecoveredFold>,
    ) -> Result<(), DocError> {
        let base_epoch = self.restore_reclaimed_metadata(env, fold).await?;
        let Some(RecoveredFold { prefix, .. }) = fold else {
            return Ok(());
        };
        let epoch = self
            .replay_through(prefix.applied_position, Replay::Metadata)
            .await?
            .or(base_epoch);
        if let Some(replay) = prefix.folded_replay
            && (epoch != Some(replay.applied_epoch)
                || self.last_mutation_position != replay.last_mutation_position
                || u64::try_from(self.committed_hlc_us).ok() != Some(prefix.applied_hlc_us))
        {
            return Err(DocError::FoldedReplayMismatch(prefix.applied_position));
        }
        Ok(())
    }

    async fn restore_reclaimed_metadata<E: Env>(
        &mut self,
        env: &E,
        fold: Option<RecoveredFold>,
    ) -> Result<Option<Epoch>, DocError> {
        let base = self.owner.local_replica().replay_base_with_context().await;
        let Some(base) = base.filter(|base| base.point.position.0 != 0) else {
            return Ok(None);
        };
        let fold = fold.ok_or(ReclaimedReplayError::BaseCoverage(base.point))?;
        let context = DocumentReplayContext::verify(&base, fold, &self.owner, env).await?;
        self.applied_position = context.base.position;
        self.last_mutation_position = context.last_mutation_position;
        self.committed_hlc_us = context.committed_hlc_us;
        let hlc = u64::try_from(context.committed_hlc_us)
            .map_err(|_| ReclaimedReplayError::Invalid("negative committed HLC"))?;
        self.hlc.observe_committed_hlc(hlc);
        self.recovered_archive_base = Some(base);
        Ok(Some(context.base.epoch))
    }

    async fn replay_through(
        &mut self,
        target: LogPosition,
        mode: Replay,
    ) -> Result<Option<Epoch>, DocError> {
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
                self.replay_entry(&entry, mode)?;
                self.applied_position = entry.position;
                if self.applied_position == target {
                    return Ok(Some(entry.epoch));
                }
                expected_pos = LogPosition(
                    expected_pos
                        .0
                        .checked_add(1)
                        .ok_or_else(|| DocError::Codec("applied position overflow".to_owned()))?,
                );
            }
        }
        Ok(None)
    }

    fn replay_entry(&mut self, entry: &LogEntry, mode: Replay) -> Result<(), DocError> {
        let Some(payload) = LogRecord::data_payload(&entry.payload)? else {
            return Ok(());
        };
        let version = DocumentVersion {
            epoch: entry.epoch,
            position: entry.position,
        };
        match mode {
            Replay::Documents => {
                self.apply_committed_record(version, &DocLogRecord::decode(payload)?);
            }
            Replay::Metadata => self.apply_covered_record(version, payload)?,
        }
        Ok(())
    }

    fn apply_covered_record(
        &mut self,
        version: DocumentVersion,
        payload: &[u8],
    ) -> Result<(), DocError> {
        let (timestamp, record) = DocLogRecord::decode_covered(payload)?;
        self.observe_commit(version, timestamp);
        if let Some(record) = record {
            self.idempotency
                .record_from_log(version, &record, self.committed_hlc_us);
        } else {
            self.idempotency.expire_from_hlc(self.committed_hlc_us);
        }
        Ok(())
    }

    fn observe_commit(&mut self, version: DocumentVersion, timestamp: i64) {
        self.last_mutation_position = version.position;
        self.committed_hlc_us = self.committed_hlc_us.max(timestamp);
        if let Ok(ts) = u64::try_from(timestamp) {
            self.hlc.observe_committed_hlc(ts);
        }
    }

    pub(super) fn apply_committed_record(&mut self, version: DocumentVersion, rec: &DocLogRecord) {
        self.observe_commit(version, rec.updated_at_micros);
        self.state.apply_record(version, rec);
        self.idempotency
            .record_from_log(version, rec, self.committed_hlc_us);
    }
}

#[derive(Clone, Copy)]
enum Replay {
    Documents,
    Metadata,
}

fn validate_config(config: &DocStoreConfig) -> Result<(), DocError> {
    if let Some(policy) = &config.reconfig_policy {
        policy.validate()?;
    }
    Ok(())
}
