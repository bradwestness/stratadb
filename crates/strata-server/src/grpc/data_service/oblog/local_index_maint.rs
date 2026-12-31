//! Bounded background backfill and purge maintenance for local secondary indexes on stateless
//! `object`/`memory-object` partitions.

use std::collections::BTreeSet;

use bytes::Bytes;
use strata_keys::decode_tuple;
use strata_node::catalog::{IndexDef, KeyspaceSchema};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, PreviousDocSnapshot, ScanPattern,
    ScanRequest, StoredDocument,
};
use strata_node::index::{extract_index_key, is_local_index_key};
use strata_node::oblog::OblogOwner;
use strata_substrate::{Clock, Env};

use crate::grpc::{ServerContext, StatelessRuntime};

use super::helpers::{commit_and_record_oblog_record, warm_to_prev_snap};
use super::local_index::LOCAL_INDEX_ENTRY_JSON;

/// Backfills one `Building` local secondary index on a stateless partition in bounded pages,
/// releasing `stateless.owner.lock()` and checking shutdown between pages.
pub(crate) async fn backfill_stateless_local_index(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
) -> anyhow::Result<()> {
    let mut page_token: Option<Bytes> = None;
    let mut seen_keys = BTreeSet::new();
    let shutdown_rx = ctx.subscribe_shutdown();
    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }
        let now_us = ctx.env.clock().wall().0;
        let now_i64 = i64::try_from(now_us).unwrap_or(i64::MAX);
        let mut guard = stateless.owner.lock().await;
        if guard.is_stepped_down() || !guard.head().activated {
            return Ok(());
        }
        let page = guard
            .scan_merged(
                ctx.env.as_ref(),
                &ScanRequest {
                    pattern: ScanPattern::new(),
                    limit: 64,
                    page_token: page_token.clone(),
                    ..ScanRequest::default()
                },
                now_us,
            )
            .await?;
        let mutations = collect_backfill_page_mutations(
            ctx,
            &mut guard,
            schema,
            idx,
            &page.documents,
            now_us,
            &mut seen_keys,
        )
        .await?;
        if !mutations.is_empty() {
            flush_oblog_index_batch(ctx, stateless, &mut guard, mutations, now_i64).await?;
        }
        drop(guard);
        match page.next_page_token {
            Some(tok) => page_token = Some(tok),
            None => return Ok(()),
        }
    }
}

async fn collect_backfill_page_mutations(
    ctx: &ServerContext,
    guard: &mut OblogOwner,
    schema: &KeyspaceSchema,
    idx: &IndexDef,
    docs: &[StoredDocument],
    now_us: u64,
    seen_keys: &mut BTreeSet<Bytes>,
) -> anyhow::Result<Vec<CommittedMutation>> {
    let mut mutations = Vec::new();
    for doc in docs {
        if is_local_index_key(&doc.key) || doc.expiry.is_expired(now_us) {
            continue;
        }
        let Some(idx_key) = extract_index_key(schema, idx, &doc.key, &doc.json)? else {
            continue;
        };
        if !seen_keys.insert(idx_key.clone()) {
            continue;
        }
        let existing = guard
            .get_document_merged(ctx.env.as_ref(), &idx_key)
            .await?;
        if existing
            .as_ref()
            .is_some_and(|e| !e.expiry.is_expired(now_us) && e.expiry == doc.expiry)
        {
            continue;
        }
        mutations.push(CommittedMutation::Put {
            key: idx_key,
            new_json: Bytes::from_static(LOCAL_INDEX_ENTRY_JSON),
            previous: existing.as_ref().map(warm_to_prev_snap),
            expiry: doc.expiry,
        });
    }
    Ok(mutations)
}

/// Purges all entries for one `Dropping` local secondary index on a stateless partition in bounded
/// pages, releasing `stateless.owner.lock()` and checking shutdown between pages.
pub(crate) async fn purge_stateless_local_index(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    index_name: &str,
) -> anyhow::Result<()> {
    let marker = format!(
        "{}{index_name}",
        strata_node::index::LOCAL_INDEX_MARKER_PREFIX
    );
    let mut page_token: Option<Bytes> = None;
    let shutdown_rx = ctx.subscribe_shutdown();
    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }
        let now_us = ctx.env.clock().wall().0;
        let now_i64 = i64::try_from(now_us).unwrap_or(i64::MAX);
        let mut guard = stateless.owner.lock().await;
        if guard.is_stepped_down() || !guard.head().activated {
            return Ok(());
        }
        let page = guard
            .scan_merged(
                ctx.env.as_ref(),
                &ScanRequest {
                    pattern: ScanPattern::new(),
                    limit: 64,
                    page_token: page_token.clone(),
                    ..ScanRequest::default()
                },
                now_us,
            )
            .await?;
        let mutations = collect_purge_page_mutations(&page.documents, &marker);
        if !mutations.is_empty() {
            flush_oblog_index_batch(ctx, stateless, &mut guard, mutations, now_i64).await?;
        }
        drop(guard);
        match page.next_page_token {
            Some(tok) => page_token = Some(tok),
            None => return Ok(()),
        }
    }
}

fn collect_purge_page_mutations(docs: &[StoredDocument], marker: &str) -> Vec<CommittedMutation> {
    let mut mutations = Vec::new();
    for doc in docs {
        let Ok(tuple) = decode_tuple(&doc.key) else {
            continue;
        };
        let matches_idx = tuple
            .0
            .iter()
            .any(|e| matches!(e, strata_keys::KeyElement::String(s) if s == marker));
        if !matches_idx {
            continue;
        }
        mutations.push(CommittedMutation::Delete {
            key: doc.key.clone(),
            previous: PreviousDocSnapshot {
                json: doc.json.clone(),
                version: doc.version,
                updated_at_micros: doc.updated_at_micros,
                expiry: doc.expiry,
            },
            reason: DeleteReason::Write,
        });
    }
    mutations
}

async fn flush_oblog_index_batch(
    ctx: &ServerContext,
    stateless: &StatelessRuntime,
    guard: &mut OblogOwner,
    mutations: Vec<CommittedMutation>,
    now_i64: i64,
) -> anyhow::Result<()> {
    let rec = DocLogRecord {
        kind: DocRecordKind::Batch,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_i64,
        mutations,
    };
    let _ = commit_and_record_oblog_record(ctx, stateless, guard, &rec, now_i64)
        .await
        .map_err(|s| anyhow::anyhow!("{s}"))?;
    Ok(())
}
