//! Atomic local secondary index staging inside [`PartitionDocumentStore`] (`I6`, `I11`, `T1`).
//!
//! Expands local index diffs inside the owner's atomic staging path (after `recover_pending`
//! and durable idempotency lookup using the original user request fingerprint) and stamps every
//! local index entry with its source document's exact resolved [`DocumentExpiry`].

mod diff;

use strata_substrate::Env;

use crate::catalog::{IndexDef, KeyspaceSchema};
use crate::index::IndexError;
use crate::repl::PartitionOwner;

use super::error::DocError;
use super::lookup::bound_staging;
use super::record::{CommittedMutation, DocLogRecord, DocRecordKind};
use super::state::MutationReads;
use super::store::PartitionDocumentStore;
use super::ttl::DocumentExpiry;
use super::types::{
    BatchMutation, BatchRequest, BatchResult, DeleteRequest, DeleteResult, PatchRequest,
    PatchResult, PutRequest, PutResult, fingerprint_batch, fingerprint_delete, fingerprint_patch,
    fingerprint_put,
};
use super::validate::{
    evaluate_patch, evaluate_put, validate_batch_request, validate_delete_request,
    validate_patch_request, validate_put_request,
};

use self::diff::{
    collect_final_source_expiries, maintained_local_indexes, stage_batch_with_indexes,
    stage_index_diff_mutations, stamp_index_put_expiries,
};

async fn stage_put_with_indexes<E: Env>(
    store: &PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    local_indexes: &[&IndexDef],
    req: &PutRequest,
    reads: Option<&MutationReads>,
) -> Result<
    (
        CommittedMutation,
        Result<Vec<CommittedMutation>, IndexError>,
    ),
    DocError,
> {
    let now_us = store.effective_expiry_now_us(env);
    let prev = store
        .state
        .live_before_image(&req.key, reads, now_us)
        .await?;
    let user_mut = evaluate_put(req, prev.as_ref())?;
    let idx_muts = stage_index_diff_mutations(
        &store.state,
        schema,
        local_indexes,
        &req.key,
        prev.as_ref().map(|d| d.json.as_ref()),
        Some(req.json.as_ref()),
        reads,
        now_us,
    )
    .await?;
    Ok((user_mut, idx_muts))
}

async fn stage_patch_with_indexes<E: Env>(
    store: &PartitionDocumentStore,
    env: &E,
    schema: &KeyspaceSchema,
    local_indexes: &[&IndexDef],
    req: &PatchRequest,
    reads: Option<&MutationReads>,
) -> Result<
    (
        CommittedMutation,
        Result<Vec<CommittedMutation>, IndexError>,
    ),
    DocError,
> {
    let now_us = store.effective_expiry_now_us(env);
    let prev = store
        .state
        .live_before_image(&req.key, reads, now_us)
        .await?;
    let user_mut = evaluate_patch(req, prev.as_ref())?;
    let CommittedMutation::Patch { new_json, .. } = &user_mut else {
        unreachable!("evaluate_patch returns Patch");
    };
    let idx_muts = stage_index_diff_mutations(
        &store.state,
        schema,
        local_indexes,
        &req.key,
        prev.as_ref().map(|d| d.json.as_ref()),
        Some(new_json.as_ref()),
        reads,
        now_us,
    )
    .await?;
    Ok((user_mut, idx_muts))
}

impl PartitionDocumentStore {
    /// Atomically commits `Put` together with all active/building local secondary index diffs,
    /// preserving original user-request idempotency (`I6`), `MutationReads`, admission hooks,
    /// and lockstep document TTL expiry (`I11`, `T1`).
    pub async fn put_with_local_indexes_and_reads<E: Env>(
        &mut self,
        env: &E,
        schema: &KeyspaceSchema,
        req: &PutRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PutResult, IndexError> {
        let local_indexes = maintained_local_indexes(schema);
        if local_indexes.is_empty() {
            return Ok(self.put_with_reads(env, req, reads, admit).await?);
        }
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
            return Ok(cached.to_put_result(true)?);
        }

        let (mut user_mut, idx_muts_res) = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_with_authority(
                env,
                &(req, reads, env, schema, &local_indexes),
                |s, &(req, reads, env, schema, local_indexes)| {
                    Box::pin(stage_put_with_indexes(
                        s,
                        env,
                        schema,
                        local_indexes,
                        req,
                        reads,
                    ))
                },
            ),
        )
        .await?;
        let mut idx_muts = idx_muts_res?;
        let updated_at_micros = self.next_hlc_micros(env);
        DocumentExpiry::stamp_put_expiry(
            &mut user_mut,
            req.expiry,
            self.config.default_ttl_s,
            updated_at_micros,
        );
        if let CommittedMutation::Put { expiry, .. } = user_mut {
            stamp_index_put_expiries(&mut idx_muts, expiry);
        }
        let mut mutations = Vec::with_capacity(1 + idx_muts.len());
        mutations.push(user_mut);
        mutations.extend(idx_muts);
        let record = DocLogRecord {
            kind: DocRecordKind::Put,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
            mutations,
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        Ok(committed.to_put_result(false)?)
    }

    /// Atomically commits `Patch` together with all active/building local secondary index diffs,
    /// preserving original user-request idempotency (`I6`), `MutationReads`, admission hooks,
    /// and lockstep document TTL expiry (`I11`, `T1`).
    pub async fn patch_with_local_indexes_and_reads<E: Env>(
        &mut self,
        env: &E,
        schema: &KeyspaceSchema,
        req: &PatchRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<PatchResult, IndexError> {
        let local_indexes = maintained_local_indexes(schema);
        if local_indexes.is_empty() {
            return Ok(self.patch_with_reads(env, req, reads, admit).await?);
        }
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
            return Ok(cached.to_patch_result(req.return_document, true)?);
        }

        let (mut user_mut, idx_muts_res) = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_with_authority(
                env,
                &(req, reads, env, schema, &local_indexes),
                |s, &(req, reads, env, schema, local_indexes)| {
                    Box::pin(stage_patch_with_indexes(
                        s,
                        env,
                        schema,
                        local_indexes,
                        req,
                        reads,
                    ))
                },
            ),
        )
        .await?;
        let mut idx_muts = idx_muts_res?;
        let updated_at_micros = self.next_hlc_micros(env);
        DocumentExpiry::stamp_patch_expiry(
            &mut user_mut,
            req.expiry,
            self.config.default_ttl_s,
            updated_at_micros,
        );
        if let CommittedMutation::Patch { expiry, .. } = user_mut {
            stamp_index_put_expiries(&mut idx_muts, expiry);
        }
        let mut mutations = Vec::with_capacity(1 + idx_muts.len());
        mutations.push(user_mut);
        mutations.extend(idx_muts);
        let record = DocLogRecord {
            kind: DocRecordKind::Patch,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
            mutations,
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        Ok(committed.to_patch_result(req.return_document, false)?)
    }

    /// Atomically commits `Delete` together with local secondary index cleanup, preserving
    /// original user-request idempotency (`I6`), `MutationReads`, and admission hooks (`I11`).
    pub async fn delete_with_local_indexes_and_reads<E: Env>(
        &mut self,
        env: &E,
        schema: &KeyspaceSchema,
        req: &DeleteRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<DeleteResult, IndexError> {
        let local_indexes = maintained_local_indexes(schema);
        if local_indexes.is_empty() {
            return Ok(self.delete_with_reads(env, req, reads, admit).await?);
        }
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
            return Ok(cached.to_delete_result(true)?);
        }

        let Some(user_mut) = bound_staging(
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

        let idx_muts = if let CommittedMutation::Delete { key, previous, .. } = &user_mut {
            let now_us = self.effective_expiry_now_us(env);
            bound_staging(
                env.clock(),
                self.state.has_base(),
                stage_index_diff_mutations(
                    &self.state,
                    schema,
                    &local_indexes,
                    key,
                    Some(previous.json.as_ref()),
                    None,
                    reads,
                    now_us,
                ),
            )
            .await??
        } else {
            Vec::new()
        };
        let mut mutations = Vec::with_capacity(1 + idx_muts.len());
        mutations.push(user_mut);
        mutations.extend(idx_muts);
        let record = DocLogRecord {
            kind: DocRecordKind::Delete,
            updated_at_micros: self.next_hlc_micros(env),
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
            mutations,
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        Ok(committed.to_delete_result(false)?)
    }

    /// Atomically commits `Batch` together with all active/building local secondary index diffs,
    /// enforcing `MAX_BATCH_OPS` strictly on user operations and preserving original idempotency
    /// fingerprints (`I6`), `MutationReads`, admission hooks, and lockstep TTLs (`I11`, `T1`).
    pub async fn batch_with_local_indexes_and_reads<E: Env>(
        &mut self,
        env: &E,
        schema: &KeyspaceSchema,
        req: &BatchRequest,
        reads: Option<&MutationReads>,
        admit: impl FnOnce(&PartitionOwner) -> bool + Send,
    ) -> Result<BatchResult, IndexError> {
        let local_indexes = maintained_local_indexes(schema);
        if local_indexes.is_empty() || req.ops.is_empty() {
            return Ok(self.batch_with_reads(env, req, reads, admit).await?);
        }
        validate_batch_request(req, self.config.group_depth)?;
        let fp = fingerprint_batch(req);
        let return_patch_docs: Vec<bool> = req
            .ops
            .iter()
            .map(|op| matches!(op, BatchMutation::Patch(p) if p.return_document))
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
            return Ok(cached.to_batch_result(&return_patch_docs, true)?);
        }

        let (staged, per_key_res) = bound_staging(
            env.clock(),
            self.state.has_base(),
            self.evaluate_with_authority(
                env,
                &(req, reads, env, schema, &local_indexes),
                |s, &(req, reads, env, schema, local_indexes)| {
                    Box::pin(stage_batch_with_indexes(
                        s,
                        env,
                        schema,
                        local_indexes,
                        req,
                        reads,
                    ))
                },
            ),
        )
        .await?;
        let per_key_idx_muts = per_key_res?;
        let updated_at_micros = self.next_hlc_micros(env);
        let mut mutations = staged.into_mutations(updated_at_micros, self.config.default_ttl_s);
        let final_expiries = collect_final_source_expiries(&mutations);
        for (src_key, mut idx_muts) in per_key_idx_muts {
            if let Some(&expiry) = final_expiries.get(&src_key) {
                stamp_index_put_expiries(&mut idx_muts, expiry);
            }
            mutations.extend(idx_muts);
        }
        let record = DocLogRecord {
            kind: DocRecordKind::Batch,
            updated_at_micros,
            request_fingerprint: fp,
            idempotency_key: req.idempotency_key.clone(),
            mutations,
        };
        let committed = self.commit_and_apply_record(env, record, admit).await?;
        Ok(committed.to_batch_result(&return_patch_docs, false)?)
    }
}
