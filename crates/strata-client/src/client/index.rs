//! Secondary index pre-checks (10 s cached `DescribeKeyspace`) and full
//! `Index(name).Scan(...)` source-fetch + `sourceVersion` verification pipeline
//! (`specs/client-behavior.md` §4, `IX-01`..`IX-06`).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use strata_keys::{KeyElement, KeyPattern};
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
    /// When `true` (default), verifies fetched source documents match `sourceVersion` in the index entry.
    pub verify: bool,
    /// Optional CEL filter pushed down to the source `GetMany` fetch.
    pub filter_cel: Option<String>,
    /// Maximum number of matching source documents to return.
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
        let spec = if let Some(cached) = self.schema_cache.get_fresh(ks).await {
            cached
        } else {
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
            desc.spec
        };
        validate_index_spec(spec.as_ref(), index_name, allow_partial)
    }

    /// Executes an indexed scan (`Index(name).Scan(...)` per `specs/client-behavior.md` §4):
    /// 1. Validates index state against the 10 s cached keyspace schema (failing closed).
    /// 2. Scans `{ks}.{index_name}` in index key order.
    /// 3. Fetches source documents via `GetMany` (carrying `options.filter_cel`).
    /// 4. When `options.verify` is `true`, skips/drops stale entries whose `version.position`
    ///    disagrees with the index entry's `sourceVersion`.
    pub async fn index_scan(
        &self,
        ks: &KeyspaceRef,
        index_name: &str,
        pattern: &KeyPattern,
        options: IndexScanOptions,
    ) -> Result<Vec<Document>, ClientError> {
        self.check_index_queryable_cached(ks, index_name, options.allow_partial)
            .await?;
        let index_ks = KeyspaceRef::new(&ks.namespace, format!("{}.{index_name}", ks.keyspace));
        let page = self
            .scan(
                &index_ks,
                pattern,
                ScanOptions {
                    limit: options.limit,
                    consistency: options.consistency,
                    ..ScanOptions::default()
                },
            )
            .await?;

        let mut source_keys = Vec::with_capacity(page.documents.len());
        let mut expected_versions: Vec<Option<u64>> = Vec::with_capacity(page.documents.len());
        for idx_doc in &page.documents {
            let parsed: serde_json::Value =
                serde_json::from_slice(&idx_doc.json).unwrap_or(serde_json::Value::Null);
            let Some(src_key) = extract_source_key(&parsed, &idx_doc.key) else {
                continue;
            };
            source_keys.push(src_key);
            expected_versions.push(
                parsed
                    .get("sourceVersion")
                    .and_then(serde_json::Value::as_u64),
            );
        }
        if source_keys.is_empty() {
            return Ok(Vec::new());
        }
        let fetched = self
            .get_many(ks, &source_keys, options.filter_cel, options.consistency)
            .await?;
        let mut out = Vec::with_capacity(fetched.len());
        for (doc_opt, expected_ver) in fetched.into_iter().zip(expected_versions) {
            let Some(doc) = doc_opt else { continue };
            if options.verify
                && let Some(src_v) = expected_ver
                && doc.version.position != src_v
            {
                continue;
            }
            out.push(doc);
        }
        Ok(out)
    }
}

pub(crate) fn validate_index_spec(
    spec: Option<&v1::KeyspaceSpec>,
    index_name: &str,
    allow_partial: bool,
) -> Result<(), ClientError> {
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
        Some(v1::IndexState::Active) => Ok(()),
        Some(v1::IndexState::Building) if allow_partial => Ok(()),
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
    if let Some(arr) = index_body
        .get("sourceKey")
        .and_then(serde_json::Value::as_array)
    {
        let mut key = Vec::with_capacity(arr.len());
        for item in arr {
            match item {
                serde_json::Value::String(s) => key.push(KeyElement::String(s.clone())),
                serde_json::Value::Bool(b) => key.push(KeyElement::Bool(*b)),
                serde_json::Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        key.push(KeyElement::Int64(i));
                    } else if let Some(f) = n.as_f64() {
                        key.push(KeyElement::Float64(f));
                    }
                }
                _ => {}
            }
        }
        if !key.is_empty() {
            return Some(key);
        }
    }
    (!fallback_key.is_empty()).then(|| fallback_key.to_vec())
}
