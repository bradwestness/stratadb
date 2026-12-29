//! Single-partition `GetMany` batch point read with a single read-index check and optional
//! CEL filter pushdown (`specs/proto.md` §3).

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_substrate::{Env, LogPosition};

use crate::cel::{CelMatch, CelProgram};

use super::error::DocError;
use super::scan::compile_optional_filter;
use super::store::PartitionDocumentStore;
use super::types::StoredDocument;

/// Maximum keys permitted in one single-partition `GetMany` batch (`specs/proto.md` §3).
pub const MAX_GET_MANY_KEYS: usize = 100;

/// Single-partition batch point-read request preserving caller order and duplicates.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GetManyRequest {
    pub keys: Vec<Bytes>,
    pub filter_cel: Option<String>,
}

/// One resolved entry returned by `GetMany`, tagged by original `request_index`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetManyEntry {
    pub request_index: u32,
    pub document: Option<StoredDocument>,
    pub filter_error: bool,
}

/// Result of a single-partition `GetMany` execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GetManyResult {
    pub entries: Vec<GetManyEntry>,
    pub read_position: LogPosition,
    pub filter_errors: u64,
}

impl PartitionDocumentStore {
    /// Executes a linearizable single-partition `GetMany` with a single read-index check (`I5`).
    pub async fn get_many_linearizable<E: Env>(
        &mut self,
        env: &E,
        req: &GetManyRequest,
    ) -> Result<GetManyResult, DocError> {
        self.confirm_read_authority(env).await?;
        let now_us = self.effective_expiry_now_us(env);
        self.execute_get_many(now_us, req).await
    }

    /// Executes an eventual single-partition `GetMany` against the locally applied prefix.
    pub async fn get_many_eventual<E: Env>(
        &self,
        env: &E,
        req: &GetManyRequest,
    ) -> Result<GetManyResult, DocError> {
        let now_us = self.effective_expiry_now_us(env);
        self.execute_get_many(now_us, req).await
    }

    async fn execute_get_many(
        &self,
        now_us: u64,
        req: &GetManyRequest,
    ) -> Result<GetManyResult, DocError> {
        execute_get_many_on_state(&self.state, self.applied_position, now_us, req).await
    }
}

pub(super) async fn execute_get_many_on_state(
    state: &super::state::DocumentState,
    read_position: LogPosition,
    now_us: u64,
    req: &GetManyRequest,
) -> Result<GetManyResult, DocError> {
    if req.keys.len() > MAX_GET_MANY_KEYS {
        return Err(DocError::InvalidRequest(format!(
            "GetMany key count {} exceeds maximum {MAX_GET_MANY_KEYS}",
            req.keys.len()
        )));
    }
    let filter = compile_optional_filter(req.filter_cel.as_deref())?;
    let mut entries = Vec::with_capacity(req.keys.len());
    let mut filter_errors = 0_u64;

    for (idx, key) in req.keys.iter().enumerate() {
        let request_index = u32::try_from(idx).unwrap_or(u32::MAX);
        let found = state.capture(key, read_position, now_us).resolve().await?;
        let (document, filter_error) = apply_get_many_filter(found, filter.as_ref());
        if filter_error {
            filter_errors += 1;
        }
        entries.push(GetManyEntry {
            request_index,
            document,
            filter_error,
        });
    }

    Ok(GetManyResult {
        entries,
        read_position,
        filter_errors,
    })
}

fn apply_get_many_filter(
    found: Option<StoredDocument>,
    filter: Option<&CelProgram>,
) -> (Option<StoredDocument>, bool) {
    let Some(prog) = filter else {
        return (found, false);
    };
    let Some(doc) = found else {
        return (None, false);
    };
    let Ok(tuple) = decode_tuple(&doc.key) else {
        return (None, true);
    };
    match prog.eval_bool(&doc.json, &tuple) {
        CelMatch::Matched => (Some(doc), false),
        CelMatch::NotMatched => (None, false),
        CelMatch::RuntimeError => (None, true),
    }
}
