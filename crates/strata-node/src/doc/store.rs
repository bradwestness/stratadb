//! Owner document store driving linearizable `Get`, `Put`, `Patch`, `Delete`, atomic
//! transaction-group `Batch`, optimistic concurrency (`if_version`), and durable
//! idempotency (`I1`–`I6`, `I13`, `I14`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{KeyTuple, encode_tuple};
use strata_substrate::{Clock, Env, LogPosition, MonoTime};

use crate::hlc::BoundedHlc;
use crate::repl::{CommitOutcome, PartitionOwner};

use super::archive_prefix::ArchivePrefix;
use super::error::DocError;
use super::idempotency::{CachedIdempotency, IdempotencyTable};
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind};
use super::types::{
    BatchMutation, BatchRequest, BatchResult, DeleteRequest, DeleteResult, DocStoreConfig,
    DocumentVersion, MAX_DOC_LOG_RECORD_BYTES, PatchRequest, PatchResult, PutRequest, PutResult,
    StoredDocument, fingerprint_batch, fingerprint_delete, fingerprint_patch, fingerprint_put,
};
use super::validate::{
    evaluate_delete, evaluate_patch, evaluate_put, stage_batch_mutations, validate_batch_request,
    validate_delete_request, validate_encoded_key, validate_patch_request, validate_put_request,
};

/// Owner-side document state machine backed by a replicated [`PartitionOwner`] log.
///
/// Both live mutations and failover recovery apply committed [`DocLogRecord`] entries through
/// the exact same deterministic log-replay path, ensuring memtable state, delete before-images
/// (`I14`), and durable idempotency keys (`I6`) stay identical across restarts and failovers.
pub struct PartitionDocumentStore {
    pub(super) owner: PartitionOwner,
    config: DocStoreConfig,
    pub(super) memtable: BTreeMap<Bytes, StoredDocument>,
    pub(super) applied_position: LogPosition,
    pub(super) last_mutation_position: LogPosition,
    pub(super) idempotency: IdempotencyTable,
    pub(super) hlc: BoundedHlc,
    pub(super) committed_hlc_us: i64,
    pub(super) archive_prefix: tokio::sync::watch::Sender<Option<ArchivePrefix>>,
}

impl PartitionDocumentStore {
    /// Activates (or rehydrates) `owner` and replays all committed log entries into the memtable
    /// and durable idempotency table.
    pub async fn open_and_activate<E: Env>(
        mut owner: PartitionOwner,
        env: &E,
        config: DocStoreConfig,
    ) -> Result<Self, DocError> {
        if let Some(policy) = &config.reconfig_policy {
            policy.validate()?;
        }
        owner.recover_and_activate(env).await?;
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

    /// Returns a shared reference to the underlying [`PartitionOwner`].
    #[must_use]
    pub const fn owner(&self) -> &PartitionOwner {
        &self.owner
    }

    /// Returns a mutable reference to the underlying [`PartitionOwner`] (for lifecycle operations
    /// such as membership reconciliation).
    #[must_use]
    pub fn owner_mut(&mut self) -> &mut PartitionOwner {
        self.archive_prefix.send_replace(None);
        &mut self.owner
    }

    /// Consumes this store and returns the underlying [`PartitionOwner`].
    #[must_use]
    pub fn into_owner(self) -> PartitionOwner {
        self.owner
    }

    /// Returns the number of live documents currently in the memtable.
    #[must_use]
    pub fn doc_count(&self) -> usize {
        self.memtable.len()
    }

    /// Returns the number of cached durable idempotency entries currently retained.
    #[must_use]
    pub fn idempotency_count(&self) -> usize {
        self.idempotency.len()
    }

    /// Returns the partition's peer-bounded Hybrid Logical Clock (`H1`).
    #[must_use]
    pub const fn hlc(&self) -> &BoundedHlc {
        &self.hlc
    }

    /// Feeds an external peer/object-store wall-clock sample into the bounded HLC (`H1`).
    pub fn observe_external_wall<E: Env>(&mut self, env: &E, wall_us: u64) {
        self.observe_external_wall_at(wall_us, env.clock().now());
    }

    /// Feeds an external wall-clock sample captured at explicit monotonic instant `now` (`H1`).
    pub fn observe_external_wall_at(&mut self, wall_us: u64, now: MonoTime) {
        self.hlc.observe_external_wall(wall_us, now);
    }

    /// Returns the estimated RAM bytes currently retained by cached idempotency responses.
    #[must_use]
    pub const fn idempotency_bytes(&self) -> usize {
        self.idempotency.retained_bytes()
    }

    /// Linearizable owner point read (`I5`): confirms read-index quorum authority before reading
    /// the memtable at or above the confirmed commit position.
    pub async fn get<E: Env>(
        &mut self,
        env: &E,
        key: &[u8],
    ) -> Result<Option<StoredDocument>, DocError> {
        validate_encoded_key(key)?;
        self.confirm_read_authority(env).await?;
        Ok(self.memtable.get(key).cloned())
    }

    /// Convenience linearizable [`Self::get`] accepting a [`KeyTuple`].
    pub async fn get_tuple<E: Env>(
        &mut self,
        env: &E,
        tuple: &KeyTuple,
    ) -> Result<Option<StoredDocument>, DocError> {
        let encoded = encode_tuple(&tuple.0)?;
        self.get(env, &encoded).await
    }

    /// Commits a single UTF-8 JSON document upsert with optional optimistic concurrency
    /// (`if_version` / `if_not_exists`) and durable idempotency (`I1`–`I6`).
    pub async fn put<E: Env>(&mut self, env: &E, req: PutRequest) -> Result<PutResult, DocError> {
        self.put_with_owner_admission(env, req, |_| true).await
    }

    /// Checks admission before appending a new Put record. Replays can still succeed.
    pub async fn put_with_owner_admission<E: Env>(
        &mut self,
        env: &E,
        req: PutRequest,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PutResult, DocError> {
        validate_put_request(&req)?;
        let fp = fingerprint_put(&req);
        if let Some(cached) = self
            .prepare_and_check_idempotency(
                env,
                req.idempotency_key.as_deref(),
                DocRecordKind::Put,
                fp,
            )
            .await?
        {
            return cached.to_put_result(true);
        }

        let mutation = self
            .evaluate_with_authority(env, |s| evaluate_put(&req, s.memtable.get(&req.key)))
            .await?;
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key,
            mutations: vec![mutation],
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        committed.to_put_result(false)
    }

    /// Commits an atomic lazy UTF-8 JSON `Patch` (`set`, `add`, `remove`, `replace`, `increment`,
    /// `move`) with optional `if_version` and durable idempotency (`I6`, `I13`).
    pub async fn patch<E: Env>(
        &mut self,
        env: &E,
        req: PatchRequest,
    ) -> Result<PatchResult, DocError> {
        self.patch_with_owner_admission(env, req, |_| true).await
    }

    /// Checks admission before appending a new Patch record. Replays can still succeed.
    pub async fn patch_with_owner_admission<E: Env>(
        &mut self,
        env: &E,
        req: PatchRequest,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PatchResult, DocError> {
        validate_patch_request(&req)?;
        let fp = fingerprint_patch(&req);
        if let Some(cached) = self
            .prepare_and_check_idempotency(
                env,
                req.idempotency_key.as_deref(),
                DocRecordKind::Patch,
                fp,
            )
            .await?
        {
            return cached.to_patch_result(req.return_document, true);
        }

        let mutation = self
            .evaluate_with_authority(env, |s| evaluate_patch(&req, s.memtable.get(&req.key)))
            .await?;
        let record = DocLogRecord {
            kind: DocRecordKind::Patch,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key,
            mutations: vec![mutation],
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        committed.to_patch_result(req.return_document, false)
    }

    /// Deletes a document and durably records its exact previous document bytes (`I14`).
    pub async fn delete<E: Env>(
        &mut self,
        env: &E,
        req: DeleteRequest,
    ) -> Result<DeleteResult, DocError> {
        self.delete_with_owner_admission(env, req, |_| true).await
    }

    /// Checks admission before appending a new Delete record. Replays can still succeed.
    pub async fn delete_with_owner_admission<E: Env>(
        &mut self,
        env: &E,
        req: DeleteRequest,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<DeleteResult, DocError> {
        validate_delete_request(&req)?;
        let fp = fingerprint_delete(&req);
        if let Some(cached) = self
            .prepare_and_check_idempotency(
                env,
                req.idempotency_key.as_deref(),
                DocRecordKind::Delete,
                fp,
            )
            .await?
        {
            return cached.to_delete_result(true);
        }

        let mutation = self
            .evaluate_with_authority(env, |s| evaluate_delete(&req, s.memtable.get(&req.key)))
            .await?;
        if matches!(mutation, CommittedMutation::NoopDelete { .. }) && req.idempotency_key.is_none()
        {
            // Confirm linearizable authority before reporting a non-existent key delete (`I5`).
            self.confirm_read_authority(env).await?;
            if self.memtable.contains_key(&req.key) {
                return Err(DocError::InvalidRequest(
                    "concurrent state change during delete; retry".to_owned(),
                ));
            }
            return Ok(DeleteResult {
                deleted: false,
                version: None,
                commit_version: None,
                previous: None,
                deduplicated: false,
            });
        }

        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key,
            mutations: vec![mutation],
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        committed.to_delete_result(false)
    }

    /// Atomically executes multiple mutations targeting keys within a single transaction group,
    /// committing all operations in one replicated log entry (`I1`–`I6`, `I13`, `I14`).
    pub async fn batch<E: Env>(
        &mut self,
        env: &E,
        req: BatchRequest,
    ) -> Result<BatchResult, DocError> {
        self.batch_with_owner_admission(env, req, |_| true).await
    }

    /// Checks admission before appending a new Batch record. Replays can still succeed.
    pub async fn batch_with_owner_admission<E: Env>(
        &mut self,
        env: &E,
        req: BatchRequest,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<BatchResult, DocError> {
        validate_batch_request(&req, self.config.group_depth)?;
        let fp = fingerprint_batch(&req);
        let return_patch_docs: Vec<bool> = req
            .ops
            .iter()
            .map(|op| match op {
                BatchMutation::Patch(p) => p.return_document,
                BatchMutation::Put(_) | BatchMutation::Delete(_) => false,
            })
            .collect();

        if let Some(cached) = self
            .prepare_and_check_idempotency(
                env,
                req.idempotency_key.as_deref(),
                DocRecordKind::Batch,
                fp,
            )
            .await?
        {
            return cached.to_batch_result(&return_patch_docs, true);
        }

        let (mutations, wall_us, mono_now) = self
            .evaluate_with_authority(env, |s| {
                let wall_us = env.clock().wall().0;
                let mono_now = env.clock().now();
                let updated_at_micros = s.peek_hlc_micros(wall_us, mono_now);
                let provisional_version = DocumentVersion {
                    epoch: s.owner.head().epoch,
                    position: LogPosition(s.owner.commit_index().0.saturating_add(1)),
                };
                let staged = stage_batch_mutations(
                    &s.memtable,
                    &req,
                    provisional_version,
                    updated_at_micros,
                )?;
                Ok((staged, wall_us, mono_now))
            })
            .await?;
        let updated_at_micros = self.tick_hlc_micros(wall_us, mono_now);
        let record = DocLogRecord {
            kind: DocRecordKind::Batch,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key,
            mutations,
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        committed.to_batch_result(&return_patch_docs, false)
    }

    pub(super) async fn prepare_mutation<E: Env>(&mut self, env: &E) -> Result<(), DocError> {
        let result = self.recover_pending(env).await;
        self.finish_owner_operation(result).await
    }

    async fn recover_pending<E: Env>(&mut self, env: &E) -> Result<(), crate::repl::ReplError> {
        let policy = self.config.reconfig_policy.as_ref();
        self.owner.resume_reconfig_if_needed(env, policy).await?;
        self.owner.commit_pending(env, policy).await?;
        Ok(())
    }

    pub(super) async fn confirm_read_authority<E: Env>(&mut self, env: &E) -> Result<(), DocError> {
        let result = self.read_index(env).await;
        self.finish_owner_operation(result).await
    }

    async fn read_index<E: Env>(&mut self, env: &E) -> Result<(), crate::repl::ReplError> {
        self.owner
            .resume_reconfig_if_needed(env, self.config.reconfig_policy.as_ref())
            .await?;
        match &self.config.reconfig_policy {
            Some(policy) => self.owner.read_index_with_shrink(env, policy).await?,
            None => self.owner.read_index(env).await?,
        };
        Ok(())
    }

    async fn evaluate_with_authority<E, T, F>(&mut self, env: &E, eval: F) -> Result<T, DocError>
    where
        E: Env,
        F: Fn(&Self) -> Result<T, DocError>,
    {
        match eval(self) {
            Ok(val) => Ok(val),
            Err(err) if is_state_dependent_error(&err) => {
                let before = self.applied_position;
                self.confirm_read_authority(env).await?;
                if self.applied_position > before {
                    eval(self)
                } else {
                    Err(err)
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn commit_and_apply_record<E: Env>(
        &mut self,
        env: &E,
        record: DocLogRecord,
        admit: impl FnOnce(&PartitionOwner) -> bool,
    ) -> Result<CachedIdempotency, DocError> {
        let encoded_len = record.encoded_len()?;
        if encoded_len > MAX_DOC_LOG_RECORD_BYTES {
            return Err(DocError::InvalidRequest(format!(
                "encoded document mutation ({encoded_len} bytes) exceeds limit {MAX_DOC_LOG_RECORD_BYTES}"
            )));
        }
        let encoded = record.encode()?;
        if !admit(&self.owner) {
            return Err(DocError::WriteAdmissionClosed);
        }
        let commit = match &self.config.reconfig_policy {
            Some(policy) => self
                .owner
                .commit_batch_with_shrink(env, vec![encoded], policy)
                .await
                .map(|outcome| match outcome {
                    CommitOutcome::Committed { positions }
                    | CommitOutcome::ShrunkAndCommitted { positions, .. } => positions[0],
                }),
            None => self
                .owner
                .commit_batch(env, vec![encoded])
                .await
                .map(|positions| positions[0]),
        };
        let committed_pos = match commit {
            Ok(position) => position,
            Err(err) => {
                self.publish_archive_prefix();
                return Err(err.into());
            }
        };
        self.sync_applied_log().await?;
        let point = self
            .owner
            .local_replica()
            .point_at(committed_pos)
            .await
            .ok_or_else(|| {
                DocError::Codec(format!(
                    "committed entry at pos {} missing from local replica",
                    committed_pos.0
                ))
            })?;
        let version = DocumentVersion {
            epoch: point.epoch,
            position: point.position,
        };
        Ok(CachedIdempotency::from_record(version, &record))
    }

    fn next_hlc_micros<E: Env>(&mut self, env: &E) -> i64 {
        self.tick_hlc_micros(env.clock().wall().0, env.clock().now())
    }

    fn peek_hlc_micros(&self, wall_us: u64, now: MonoTime) -> i64 {
        i64::try_from(self.hlc.peek(wall_us, now)).unwrap_or(i64::MAX)
    }

    fn tick_hlc_micros(&mut self, wall_us: u64, now: MonoTime) -> i64 {
        i64::try_from(self.hlc.tick(wall_us, now)).unwrap_or(i64::MAX)
    }
}

const fn is_state_dependent_error(err: &DocError) -> bool {
    matches!(
        err,
        DocError::NotFound
            | DocError::VersionMismatch { .. }
            | DocError::Patch(_)
            | DocError::InvalidRequest(_)
    )
}
