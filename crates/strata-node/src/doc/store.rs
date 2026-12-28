//! Owner document store driving linearizable `Get`, `Put`, `Patch`, `Delete`, atomic
//! transaction-group `Batch`, optimistic concurrency (`if_version`), and durable
//! idempotency (`I1`–`I6`, `I13`, `I14`).

use strata_substrate::{Clock, Env, LogPosition, LogReplayBase, MonoTime};

use crate::hlc::BoundedHlc;
use crate::repl::{CommitOutcome, PartitionOwner};

use super::archive_prefix::ArchivePrefix;
use super::error::DocError;
use super::idempotency::{CachedIdempotency, IdempotencyTable};
use super::lookup::bound_staging;
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind};
use super::state::{DocumentState, MutationReads};
use super::ttl::DocumentExpiry;
use super::types::{
    BatchMutation, BatchRequest, BatchResult, DeleteRequest, DeleteResult, DocStoreConfig,
    DocumentVersion, MAX_DOC_LOG_RECORD_BYTES, PatchRequest, PatchResult, PutRequest, PutResult,
    fingerprint_batch, fingerprint_delete, fingerprint_patch, fingerprint_put,
};
use super::validate::{
    evaluate_delete, evaluate_patch, evaluate_put, stage_batch_mutations, validate_batch_request,
    validate_delete_request, validate_patch_request, validate_put_request,
};

/// Owner-side document state machine backed by a replicated [`PartitionOwner`] log.
///
/// Both live mutations and failover recovery apply committed [`DocLogRecord`] entries through
/// the exact same deterministic log-replay path, ensuring memtable state, delete before-images
/// (`I14`), and durable idempotency keys (`I6`) stay identical across restarts and failovers.
pub struct PartitionDocumentStore {
    pub(super) owner: PartitionOwner,
    pub(super) config: DocStoreConfig,
    pub(super) state: DocumentState,
    pub(super) applied_position: LogPosition,
    pub(super) last_mutation_position: LogPosition,
    pub(super) idempotency: IdempotencyTable,
    pub(super) hlc: BoundedHlc,
    pub(super) committed_hlc_us: i64,
    pub(super) recovered_archive_base: Option<LogReplayBase>,
    pub(super) archive_prefix: tokio::sync::watch::Sender<Option<ArchivePrefix>>,
}

impl PartitionDocumentStore {
    /// Returns the installed immutable base version, or zero for an empty base.
    #[must_use]
    pub const fn base_manifest_version(&self) -> u64 {
        self.state.base_version()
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

    /// Returns the number of live documents currently in the memtable overlay.
    #[must_use]
    pub fn doc_count(&self) -> usize {
        self.state.resident_document_count()
    }

    /// Returns the estimated resident memtable overlay size in bytes for backpressure (`I12`).
    #[must_use]
    pub const fn memtable_bytes(&self) -> u64 {
        self.state.memtable_bytes()
    }

    /// Returns the monotonic age of the oldest unfolded write in the memtable overlay (`I12`).
    #[must_use]
    pub fn fold_age(&self, now: MonoTime) -> std::time::Duration {
        self.state.fold_age(now)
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
        self.put_with_reads(env, &req, None, admit).await
    }

    /// Stages Put with request-local before-images. Missing images can be resolved outside
    /// the owner lock when `reads` is supplied. With `None`, staging uses bounded inline I/O.
    pub async fn put_with_reads<E: Env>(
        &mut self,
        env: &E,
        req: &PutRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PutResult, DocError> {
        validate_put_request(req)?;
        let fp = fingerprint_put(req);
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

        let mut mutation = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_single(env, req, &req.key, reads, evaluate_put),
        )
        .await?;
        let updated_at_micros = self.next_hlc_micros(env);
        DocumentExpiry::stamp_put_expiry(
            &mut mutation,
            req.expiry,
            self.config.default_ttl_s,
            updated_at_micros,
        );
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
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
        self.patch_with_reads(env, &req, None, admit).await
    }

    /// Stages Patch with request-local before-images. Missing images can be resolved outside
    /// the owner lock when `reads` is supplied. With `None`, staging uses bounded inline I/O.
    pub async fn patch_with_reads<E: Env>(
        &mut self,
        env: &E,
        req: &PatchRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PatchResult, DocError> {
        validate_patch_request(req)?;
        let fp = fingerprint_patch(req);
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

        let mut mutation = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_single(env, req, &req.key, reads, evaluate_patch),
        )
        .await?;
        let updated_at_micros = self.next_hlc_micros(env);
        DocumentExpiry::stamp_patch_expiry(
            &mut mutation,
            req.expiry,
            self.config.default_ttl_s,
            updated_at_micros,
        );
        let record = DocLogRecord {
            kind: DocRecordKind::Patch,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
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
        self.delete_with_reads(env, &req, None, admit).await
    }

    /// Stages Delete with request-local before-images. Missing images can be resolved outside
    /// the owner lock when `reads` is supplied. With `None`, staging uses bounded inline I/O.
    pub async fn delete_with_reads<E: Env>(
        &mut self,
        env: &E,
        req: &DeleteRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<DeleteResult, DocError> {
        validate_delete_request(req)?;
        let fp = fingerprint_delete(req);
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

        let Some(mutation) = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.stage_delete(env, req, reads),
        )
        .await?
        else {
            return Ok(DeleteResult {
                deleted: false,
                version: None,
                commit_version: None,
                previous: None,
                deduplicated: false,
            });
        };

        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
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
        self.batch_with_reads(env, &req, None, admit).await
    }

    /// Stages Batch with request-local before-images. Missing images can be resolved outside
    /// the owner lock when `reads` is supplied. With `None`, staging uses bounded inline I/O.
    pub async fn batch_with_reads<E: Env>(
        &mut self,
        env: &E,
        req: &BatchRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<BatchResult, DocError> {
        validate_batch_request(req, self.config.group_depth)?;
        let fp = fingerprint_batch(req);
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

        let staged = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_with_authority(env, &(req, reads, env), |s, &(req, reads, env)| {
                Box::pin(async move {
                    let provisional_version = DocumentVersion {
                        epoch: s.owner.head().epoch,
                        position: LogPosition(s.owner.commit_index().0.saturating_add(1)),
                    };
                    let now_us = s.effective_expiry_now_us(env);
                    stage_batch_mutations(&s.state, req, provisional_version, reads, now_us).await
                })
            }),
        )
        .await?;
        let updated_at_micros = self.next_hlc_micros(env);
        let default_ttl_s = self.config.default_ttl_s;
        let record = DocLogRecord {
            kind: DocRecordKind::Batch,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
            mutations: staged.into_mutations(updated_at_micros, default_ttl_s),
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        committed.to_batch_result(&return_patch_docs, false)
    }

    pub(super) async fn prepare_mutation<E: Env>(&mut self, env: &E) -> Result<(), DocError> {
        let result = self.recover_pending(env).await;
        self.finish_owner_operation(result).await
    }

    async fn stage_delete<E: Env>(
        &mut self,
        env: &E,
        req: &DeleteRequest,
        reads: Option<&MutationReads>,
    ) -> Result<Option<CommittedMutation>, DocError> {
        let mutation = self
            .evaluate_single(env, req, &req.key, reads, evaluate_delete)
            .await?;
        if matches!(mutation, CommittedMutation::NoopDelete { .. }) && req.idempotency_key.is_none()
        {
            // Confirm linearizable authority before reporting a non-existent key delete (`I5`).
            self.confirm_read_authority(env).await?;
            let now_us = self.effective_expiry_now_us(env);
            if self
                .state
                .live_before_image(&req.key, reads, now_us)
                .await?
                .is_some()
            {
                return Err(DocError::InvalidRequest(
                    "concurrent state change during delete; retry".to_owned(),
                ));
            }
            return Ok(None);
        }
        Ok(Some(mutation))
    }

    async fn recover_pending<E: Env>(&mut self, env: &E) -> Result<(), crate::repl::ReplError> {
        let policy = self.config.reconfig_policy.as_ref();
        self.owner.resume_reconfig_if_needed(env, policy).await?;
        self.owner.commit_pending(env, policy).await?;
        Ok(())
    }

    pub(super) async fn commit_and_apply_record<E: Env>(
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
        self.state.note_unfolded_write(env.clock().now());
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

    pub(super) fn next_hlc_micros<E: Env>(&mut self, env: &E) -> i64 {
        let clock = env.clock();
        i64::try_from(self.hlc.tick(clock.wall().0, clock.now())).unwrap_or(i64::MAX)
    }
}
