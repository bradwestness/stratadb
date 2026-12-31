//! Synchronous local secondary index maintenance, paginated local index scan (`Scan.index_hint`),
//! and background backfill/purge helpers for stateless `object`/`memory-object` partitions (`I11`).

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_node::catalog::{IndexDef, IndexScope, IndexState, KeyspaceSchema};
use strata_node::doc::{
    CommittedMutation, DEFAULT_SCAN_LIMIT, DeleteReason, DocumentExpiry, ScanRequest,
    StoredDocument,
};
use strata_node::index::{
    IndexError, LocalIndexScanOptions, LocalIndexScanPage, build_local_index_scan_pattern,
    check_index_queryable, extract_index_key, extract_source_key_from_index_key,
    is_local_index_key,
};
use strata_node::oblog::{OblogOwner, WarmDocument};
use strata_substrate::{Clock, Env};
use tonic::Status;

use crate::grpc::data_service::index_scan::map_index_error;
use crate::grpc::{ServerContext, StatelessRuntime};

use super::helpers::{map_oblog_error, warm_to_prev_snap, warm_to_stored};

pub(super) const LOCAL_INDEX_ENTRY_JSON: &[u8] = b"{}";

fn maintained_local_indexes(schema: &KeyspaceSchema) -> Vec<&IndexDef> {
    schema
        .indexes
        .iter()
        .filter(|idx| idx.scope == IndexScope::Local && idx.state != IndexState::Dropping)
        .collect()
}

/// Computes synchronous local secondary index diff mutations (`Put`/`Delete`) for one source
/// document transition `(old_json -> new_json)` inside a stateless `OblogOwner`.
#[allow(clippy::too_many_arguments)]
pub(in crate::grpc::data_service) async fn stage_stateless_local_index_diffs(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    schema: &KeyspaceSchema,
    source_key: &[u8],
    old_json: Option<&[u8]>,
    new_json: Option<&[u8]>,
    expiry: DocumentExpiry,
    now_us: u64,
) -> Result<Vec<CommittedMutation>, Status> {
    if is_local_index_key(source_key) {
        return Ok(Vec::new());
    }
    let local_indexes = maintained_local_indexes(schema);
    if local_indexes.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for idx in local_indexes {
        stage_single_index_diff(
            ctx, owner, schema, idx, source_key, old_json, new_json, expiry, now_us, &mut out,
        )
        .await?;
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn stage_single_index_diff(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    source_key: &[u8],
    old_json: Option<&[u8]>,
    new_json: Option<&[u8]>,
    expiry: DocumentExpiry,
    now_us: u64,
    out: &mut Vec<CommittedMutation>,
) -> Result<(), Status> {
    let old_key = match old_json {
        Some(json) => {
            extract_index_key(schema, idx, source_key, json).map_err(|e| map_index_error(&e))?
        }
        None => None,
    };
    let new_key = match new_json {
        Some(json) => {
            extract_index_key(schema, idx, source_key, json).map_err(|e| map_index_error(&e))?
        }
        None => None,
    };
    if old_key == new_key {
        if let Some(key) = new_key {
            maybe_refresh_index_expiry(ctx, owner, key, expiry, now_us, out).await?;
        }
        return Ok(());
    }
    if let Some(ok) = old_key
        && let Some(p) = load_live_oblog_doc(ctx, owner, &ok, now_us).await?
    {
        out.push(CommittedMutation::Delete {
            key: ok,
            previous: warm_to_prev_snap(&p),
            reason: DeleteReason::Write,
        });
    }
    if let Some(nk) = new_key {
        let prev = load_live_oblog_doc(ctx, owner, &nk, now_us).await?;
        out.push(CommittedMutation::Put {
            key: nk,
            new_json: Bytes::from_static(LOCAL_INDEX_ENTRY_JSON),
            previous: prev.as_ref().map(warm_to_prev_snap),
            expiry,
        });
    }
    Ok(())
}

async fn maybe_refresh_index_expiry(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    key: Bytes,
    expiry: DocumentExpiry,
    now_us: u64,
    out: &mut Vec<CommittedMutation>,
) -> Result<(), Status> {
    let prev = load_live_oblog_doc(ctx, owner, &key, now_us).await?;
    if prev.as_ref().is_none_or(|p| p.expiry != expiry) {
        out.push(CommittedMutation::Put {
            key,
            new_json: Bytes::from_static(LOCAL_INDEX_ENTRY_JSON),
            previous: prev.as_ref().map(warm_to_prev_snap),
            expiry,
        });
    }
    Ok(())
}

async fn load_live_oblog_doc(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    key: &[u8],
    now_us: u64,
) -> Result<Option<WarmDocument>, Status> {
    Ok(owner
        .get_document_merged(ctx.env.as_ref(), key)
        .await
        .map_err(|e| map_oblog_error(&e))?
        .filter(|d| !d.expiry.is_expired(now_us)))
}

/// Computes deduplicated local secondary index diffs across all source mutations in a stateless
/// `Batch` (collapsing multiple writes to the same source key into one initial->final transition).
pub(super) async fn stage_stateless_batch_local_index_diffs(
    ctx: &ServerContext,
    owner: &mut OblogOwner,
    schema: &KeyspaceSchema,
    user_mutations: &[CommittedMutation],
    now_us: u64,
) -> Result<Vec<CommittedMutation>, Status> {
    type SourceTransition = (Option<Bytes>, Option<(Bytes, DocumentExpiry)>);
    if maintained_local_indexes(schema).is_empty() {
        return Ok(Vec::new());
    }
    // Track initial live state and final post-batch state per source key.
    let mut transitions: BTreeMap<Bytes, SourceTransition> = BTreeMap::new();
    for m in user_mutations {
        match m {
            CommittedMutation::Put {
                key,
                new_json,
                previous,
                expiry,
            } => {
                let entry = transitions
                    .entry(key.clone())
                    .or_insert_with(|| (previous.as_ref().map(|p| p.json.clone()), None));
                entry.1 = Some((new_json.clone(), *expiry));
            }
            CommittedMutation::Patch {
                key,
                new_json,
                previous,
                expiry,
            } => {
                let entry = transitions
                    .entry(key.clone())
                    .or_insert_with(|| (Some(previous.json.clone()), None));
                entry.1 = Some((new_json.clone(), *expiry));
            }
            CommittedMutation::Delete { key, previous, .. } => {
                let entry = transitions
                    .entry(key.clone())
                    .or_insert_with(|| (Some(previous.json.clone()), None));
                entry.1 = None;
            }
            CommittedMutation::NoopDelete { .. } => {}
        }
    }
    let mut out = Vec::new();
    for (src_key, (old_json, new_state)) in transitions {
        let (new_json, expiry) = match &new_state {
            Some((j, exp)) => (Some(j.as_ref()), *exp),
            None => (None, DocumentExpiry::default()),
        };
        let diffs = stage_stateless_local_index_diffs(
            ctx,
            owner,
            schema,
            &src_key,
            old_json.as_deref(),
            new_json,
            expiry,
            now_us,
        )
        .await?;
        out.extend(diffs);
    }
    Ok(out)
}

/// Scans a synchronous local secondary index on a stateless `object`/`memory-object` partition.
pub(crate) async fn oblog_scan_local_index(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    schema: &KeyspaceSchema,
    index_name: &str,
    opts: &LocalIndexScanOptions,
) -> Result<LocalIndexScanPage, Status> {
    let idx = check_index_queryable(schema, index_name, opts.allow_partial)
        .map_err(|e| map_index_error(&e))?;
    if idx.scope != IndexScope::Local {
        return Err(map_index_error(&IndexError::ScopeMismatch {
            index: index_name.to_owned(),
            expected: "local",
        }));
    }
    stateless
        .epoch_checker
        .confirm(ctx.env.as_ref())
        .await
        .map_err(|e| map_oblog_error(&e))?;

    let limit = if opts.limit == 0 {
        DEFAULT_SCAN_LIMIT
    } else {
        opts.limit
    };
    let pattern = build_local_index_scan_pattern(index_name, &opts.group_prefix, &opts.suffix);
    let total_levels = idx.key_levels.len() + 2;
    let cel = opts
        .filter_cel
        .as_deref()
        .map(strata_node::cel::CelProgram::compile)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("invalid filter_cel: {e}")))?;
    let now_us = ctx.env.clock().wall().0;

    let mut guard = stateless.owner.lock().await;
    if guard.is_stepped_down() {
        return Err(Status::unavailable("oblog owner stepped down"));
    }
    let mut page_token = opts.page_token.clone();
    let mut documents = Vec::new();
    let mut index_entries_scanned = 0_u64;
    let mut next_page_token = None;

    loop {
        let idx_page = guard
            .scan_merged(
                ctx.env.as_ref(),
                &ScanRequest {
                    pattern: pattern.clone(),
                    total_levels,
                    limit: limit.clamp(1, 256),
                    page_token,
                    reverse: opts.reverse,
                    ..ScanRequest::default()
                },
                now_us,
            )
            .await
            .map_err(|e| map_oblog_error(&e))?;
        index_entries_scanned =
            index_entries_scanned.saturating_add(idx_page.documents.len() as u64);
        if let Some(next_tok) = collect_local_index_page_matches(
            ctx,
            &mut guard,
            &idx_page.documents,
            idx_page.next_page_token.is_some(),
            &opts.group_prefix,
            cel.as_ref(),
            now_us,
            limit,
            &mut documents,
        )
        .await?
        {
            next_page_token = next_tok;
            return Ok(LocalIndexScanPage {
                documents,
                next_page_token,
                index_entries_scanned,
            });
        }
        let Some(next_tok) = idx_page.next_page_token else {
            break;
        };
        page_token = Some(next_tok);
    }

    Ok(LocalIndexScanPage {
        documents,
        next_page_token,
        index_entries_scanned,
    })
}

#[allow(clippy::too_many_arguments)]
async fn collect_local_index_page_matches(
    ctx: &ServerContext,
    guard: &mut OblogOwner,
    entries: &[StoredDocument],
    has_more_pages: bool,
    group_prefix: &[strata_keys::KeyElement],
    cel: Option<&strata_node::cel::CelProgram>,
    now_us: u64,
    limit: usize,
    documents: &mut Vec<StoredDocument>,
) -> Result<Option<Option<Bytes>>, Status> {
    for (pos, entry_doc) in entries.iter().enumerate() {
        let source_key =
            extract_source_key_from_index_key(&entry_doc.key).map_err(|e| map_index_error(&e))?;
        let decoded = decode_tuple(&source_key).map_err(|e| Status::internal(e.to_string()))?;
        if !decoded.0.starts_with(group_prefix) {
            return Err(map_index_error(&IndexError::MalformedEntry(
                "local index entry points outside its transaction group prefix".to_owned(),
            )));
        }
        let Some(warm) = load_live_oblog_doc(ctx, guard, &source_key, now_us).await? else {
            continue;
        };
        if let Some(prog) = cel
            && !matches!(
                prog.eval_bool(&warm.json, &decoded),
                strata_node::cel::CelMatch::Matched
            )
        {
            continue;
        }
        documents.push(warm_to_stored(source_key, &warm));
        if documents.len() == limit {
            let token = (pos + 1 < entries.len() || has_more_pages).then(|| entry_doc.key.clone());
            return Ok(Some(token));
        }
    }
    Ok(None)
}

pub(crate) use super::local_index_maint::{
    backfill_stateless_local_index, purge_stateless_local_index,
};
