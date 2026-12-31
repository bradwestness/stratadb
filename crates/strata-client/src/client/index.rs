//! Secondary index pre-checks (10 s cached `DescribeKeyspace`) and full
//! `Index(name).Scan(...)` source-fetch + `(sourceEpoch, sourcePosition)` verification pipeline
//! (`specs/client-behavior.md` §4, `IX-01`..`IX-06`).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use strata_keys::{KeyElement, KeyPattern, is_keyspace_internal_key};
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use tokio::sync::RwLock;

use crate::error::{ClientError, IndexQueryState};
use crate::types::{Document, KeyspaceRef, ReadMode, ScanOptions};
use crate::wire::ks_to_proto;

use super::StrataClient;
use super::retry::{RpcError, authorized_req};

/// Default TTL for cached `DescribeKeyspace` index metadata (`specs/client-behavior.md` §4).
pub const INDEX_SCHEMA_CACHE_TTL: Duration = Duration::from_secs(10);

/// Options controlling [`StrataClient::index_scan`] (`IX-01`..`IX-06`).
#[derive(Clone, Debug)]
pub struct IndexScanOptions {
    /// When `true`, allows querying a `Building` index (never allows `Dropping`/`Missing`/`Unknown`).
    pub allow_partial: bool,
    /// When `true` (default), verifies fetched source documents match `(sourceEpoch, sourcePosition)`
    /// (or legacy `sourceVersion`) in the index entry.
    pub verify: bool,
    /// Optional CEL filter pushed down to the source `GetMany` fetch.
    pub filter_cel: Option<String>,
    /// Maximum number of matching source documents to return (`0` = unlimited).
    pub limit: u32,
    /// Optional read consistency mode.
    pub consistency: Option<ReadMode>,
}

impl Default for IndexScanOptions {
    fn default() -> Self {
        Self {
            allow_partial: false,
            verify: true,
            filter_cel: None,
            limit: 100,
            consistency: None,
        }
    }
}

#[derive(Clone)]
struct CachedKeyspaceSchema {
    fetched_at: Instant,
    spec: Option<v1::KeyspaceSpec>,
}

/// Per-keyspace 10 s `DescribeKeyspace` schema cache.
#[derive(Default)]
pub(crate) struct IndexSchemaCache {
    entries: RwLock<BTreeMap<KeyspaceRef, CachedKeyspaceSchema>>,
}

impl IndexSchemaCache {
    pub(crate) async fn get_fresh(&self, ks: &KeyspaceRef) -> Option<Option<v1::KeyspaceSpec>> {
        let guard = self.entries.read().await;
        let entry = guard.get(ks)?;
        (entry.fetched_at.elapsed() < INDEX_SCHEMA_CACHE_TTL).then(|| entry.spec.clone())
    }

    pub(crate) async fn put(&self, ks: KeyspaceRef, spec: Option<v1::KeyspaceSpec>) {
        self.entries.write().await.insert(
            ks,
            CachedKeyspaceSchema {
                fetched_at: Instant::now(),
                spec,
            },
        );
    }
}

impl StrataClient {
    /// Checks index queryability using a 10 s cached `DescribeKeyspace` snapshot
    /// (`specs/client-behavior.md` §4, `IX-01`..`IX-06`).
    pub async fn check_index_queryable_cached(
        &self,
        ks: &KeyspaceRef,
        index_name: &str,
        allow_partial: bool,
    ) -> Result<(), ClientError> {
        self.resolve_queryable_index(ks, index_name, allow_partial)
            .await
            .map(|_| ())
    }

    async fn resolve_queryable_index(
        &self,
        ks: &KeyspaceRef,
        index_name: &str,
        allow_partial: bool,
    ) -> Result<v1::IndexSpec, ClientError> {
        if let Some(cached) = self.schema_cache.get_fresh(ks).await {
            match validate_and_get_index_spec(cached.as_ref(), index_name, allow_partial) {
                Ok(idx) => return Ok(idx),
                Err(ClientError::IndexNotQueryable {
                    state: IndexQueryState::Building,
                    ..
                }) => {}
                Err(err) => return Err(err),
            }
        }
        let req_proto = v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let desc = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .describe_keyspace(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        self.schema_cache.put(ks.clone(), desc.spec.clone()).await;
        validate_and_get_index_spec(desc.spec.as_ref(), index_name, allow_partial)
    }

    /// Executes an indexed scan (`Index(name).Scan(...)` per `specs/client-behavior.md` §4):
    /// 1. Validates index state against the 10 s cached keyspace schema (failing closed).
    /// 2. For `Local` indexes, scans `ks` with `index_hint: Some(index_name)`.
    /// 3. For `Global` indexes, paginates across all partitions of `{ks}.index.{index_name}`,
    ///    skips internal checkpoint keys and `dead: true` markers, fetches source documents via
    ///    `GetMany` (carrying `options.filter_cel`), and verifies `(sourceEpoch, sourcePosition)`
    ///    when `options.verify` is `true`.
    pub async fn index_scan(
        &self,
        ks: &KeyspaceRef,
        index_name: &str,
        pattern: &KeyPattern,
        options: IndexScanOptions,
    ) -> Result<Vec<Document>, ClientError> {
        let idx_spec = self
            .resolve_queryable_index(ks, index_name, options.allow_partial)
            .await?;
        if v1::IndexScope::try_from(idx_spec.scope).ok() == Some(v1::IndexScope::Local) {
            return self
                .scan_all_partitions(
                    ks,
                    pattern,
                    ScanOptions {
                        limit: options.limit,
                        filter_cel: options.filter_cel,
                        consistency: options.consistency,
                        index_hint: Some(index_name.to_owned()),
                        ..ScanOptions::default()
                    },
                )
                .await;
        }
        let index_ks =
            KeyspaceRef::new(&ks.namespace, format!("{}.index.{index_name}", ks.keyspace));
        let target_limit = (options.limit > 0).then_some(options.limit as usize);
        let page_size = if options.limit == 0 {
            100
        } else {
            options.limit.clamp(1, 100)
        };
        let mut page_token = bytes::Bytes::new();
        let mut out = Vec::new();

        loop {
            let page = self
                .scan_all_partitions_with_metrics(
                    &index_ks,
                    pattern,
                    ScanOptions {
                        limit: page_size,
                        page_token: page_token.clone(),
                        consistency: options.consistency,
                        ..ScanOptions::default()
                    },
                )
                .await?;
            let (source_keys, expected_versions) = collect_index_candidates(&page.documents);
            if !source_keys.is_empty() {
                let fetched = self
                    .get_many(
                        ks,
                        &source_keys,
                        options.filter_cel.clone(),
                        options.consistency,
                    )
                    .await?;
                append_verified_docs(
                    fetched,
                    expected_versions,
                    options.verify,
                    target_limit,
                    &mut out,
                );
            }
            if target_limit.is_some_and(|lim| out.len() >= lim)
                || page.next_page_token.is_empty()
                || page.next_page_token == page_token
            {
                break;
            }
            page_token = page.next_page_token;
        }
        Ok(out)
    }
}

type ExpectedSourceVersion = (Option<u64>, u64);

fn collect_index_candidates(
    docs: &[Document],
) -> (Vec<Vec<KeyElement>>, Vec<Option<ExpectedSourceVersion>>) {
    let mut source_keys = Vec::with_capacity(docs.len());
    let mut expected_versions = Vec::with_capacity(docs.len());
    for idx_doc in docs {
        if is_keyspace_internal_key(&idx_doc.encoded_key) {
            continue;
        }
        let parsed: serde_json::Value =
            serde_json::from_slice(&idx_doc.json).unwrap_or(serde_json::Value::Null);
        if parsed.get("dead").and_then(serde_json::Value::as_bool) == Some(true) {
            continue;
        }
        let Some(src_key) = extract_source_key(&parsed, &idx_doc.key) else {
            continue;
        };
        source_keys.push(src_key);
        expected_versions.push(extract_expected_version(&parsed));
    }
    (source_keys, expected_versions)
}

fn append_verified_docs(
    fetched: Vec<Option<Document>>,
    expected_versions: Vec<Option<ExpectedSourceVersion>>,
    verify: bool,
    target_limit: Option<usize>,
    out: &mut Vec<Document>,
) {
    for (doc_opt, expected_ver) in fetched.into_iter().zip(expected_versions) {
        let Some(doc) = doc_opt else { continue };
        if verify
            && let Some((exp_epoch, exp_pos)) = expected_ver
            && (doc.version.position != exp_pos
                || exp_epoch.is_some_and(|ep| doc.version.epoch != ep))
        {
            continue;
        }
        out.push(doc);
        if target_limit.is_some_and(|lim| out.len() >= lim) {
            break;
        }
    }
}

fn extract_expected_version(index_body: &serde_json::Value) -> Option<ExpectedSourceVersion> {
    if let Some(pos) = index_body
        .get("sourcePosition")
        .and_then(serde_json::Value::as_u64)
    {
        let epoch = index_body
            .get("sourceEpoch")
            .and_then(serde_json::Value::as_u64);
        return Some((epoch, pos));
    }
    if let Some(pos) = index_body
        .get("sourceVersion")
        .and_then(serde_json::Value::as_u64)
    {
        return Some((None, pos));
    }
    let sv = index_body.get("source_version")?;
    let pos = sv.get("position").and_then(serde_json::Value::as_u64)?;
    let epoch = sv.get("epoch").and_then(serde_json::Value::as_u64);
    Some((epoch, pos))
}

fn validate_and_get_index_spec(
    spec: Option<&v1::KeyspaceSpec>,
    index_name: &str,
    allow_partial: bool,
) -> Result<v1::IndexSpec, ClientError> {
    let Some(spec) = spec else {
        return Err(ClientError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: IndexQueryState::Missing,
        });
    };
    let Some(idx) = spec.indexes.iter().find(|i| i.name == index_name) else {
        return Err(ClientError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: IndexQueryState::Missing,
        });
    };
    match v1::IndexState::try_from(idx.state).ok() {
        Some(v1::IndexState::Active) => Ok(idx.clone()),
        Some(v1::IndexState::Building) if allow_partial => Ok(idx.clone()),
        Some(v1::IndexState::Building) => Err(ClientError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: IndexQueryState::Building,
        }),
        Some(v1::IndexState::Dropping) => Err(ClientError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: IndexQueryState::Dropping,
        }),
        _ => Err(ClientError::IndexNotQueryable {
            index: index_name.to_owned(),
            state: IndexQueryState::Unknown,
        }),
    }
}

fn extract_source_key(
    index_body: &serde_json::Value,
    fallback_key: &[KeyElement],
) -> Option<Vec<KeyElement>> {
    if let Some(hex) = index_body
        .get("source_key_hex")
        .or_else(|| index_body.get("sourceKeyHex"))
        .and_then(serde_json::Value::as_str)
        && let Some(raw) = decode_hex_bytes(hex)
        && let Ok(decoded) = strata_keys::decode_tuple(&raw)
        && !decoded.0.is_empty()
    {
        return Some(decoded.0);
    }
    if let Some(KeyElement::Bytes(raw)) = fallback_key.last()
        && let Ok(decoded) = strata_keys::decode_tuple(raw)
        && !decoded.0.is_empty()
    {
        return Some(decoded.0);
    }
    if let Some(arr) = index_body
        .get("sourceKey")
        .and_then(serde_json::Value::as_array)
    {
        let key: Vec<KeyElement> = arr
            .iter()
            .map(json_item_to_key_element)
            .collect::<Option<Vec<_>>>()?;
        if !key.is_empty() {
            return Some(key);
        }
    }
    None
}

fn json_item_to_key_element(item: &serde_json::Value) -> Option<KeyElement> {
    match item {
        serde_json::Value::String(s) => Some(KeyElement::String(s.clone())),
        serde_json::Value::Bool(b) => Some(KeyElement::Bool(*b)),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(KeyElement::Int64)
            .or_else(|| n.as_u64().map(KeyElement::Uint64))
            .or_else(|| n.as_f64().map(KeyElement::Float64)),
        serde_json::Value::Object(obj) => json_obj_to_key_element(obj),
        _ => None,
    }
}

fn json_obj_to_key_element(obj: &serde_json::Map<String, serde_json::Value>) -> Option<KeyElement> {
    if let Some(hex) = obj.get("$bytes").and_then(serde_json::Value::as_str) {
        return decode_hex_bytes(hex).map(|b| KeyElement::Bytes(bytes::Bytes::from(b)));
    }
    if let Some(u) = obj.get("$uuid").and_then(serde_json::Value::as_str) {
        return uuid::Uuid::parse_str(u).ok().map(KeyElement::Uuid);
    }
    if let Some(ts) = obj.get("$ts").and_then(serde_json::Value::as_i64) {
        return Some(KeyElement::Timestamp(ts));
    }
    if let Some(u) = obj.get("$u64").and_then(serde_json::Value::as_u64) {
        return Some(KeyElement::Uint64(u));
    }
    None
}

fn decode_hex_bytes(raw: &str) -> Option<Vec<u8>> {
    let bytes = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .unwrap_or(raw)
        .as_bytes();
    let (chunks, remainder) = bytes.as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(chunks.len());
    for pair in chunks {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
