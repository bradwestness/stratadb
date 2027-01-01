//! First-class Rust client (`StrataClient`) implementing routing cache, retries,
//! automatic `UUIDv7` idempotency keys, `GetMany`, `Scan`, `Explain`, index pre-checks,
//! and local `QueryRecommendation` advice (`specs/client-behavior.md`).

mod admin;
mod aggregate_merge;
mod aggregate_multi;
mod get_many;
pub mod index;
mod pool;
pub mod query;
pub mod query_ext;
pub(crate) mod retry;
mod scan_multi;
mod schema_admin;
pub mod schema_types;
mod snapshot;
mod unary;

use std::sync::Arc;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use tokio::sync::RwLock;
use tonic::transport::Channel;

use crate::auth::TokenCache;
use crate::error::ClientError;
use crate::routing::{ClientConfig, RoutingCache};
use crate::typed::TypedKeyspace;
use crate::types::{
    BatchMutation, BatchOutcome, DeleteOptions, DeleteOutcome, DocVersion, Document, KeyspaceRef,
    MAX_CLIENT_DOC_BYTES, PatchOp, PatchOptions, PatchOutcome, PutOptions, PutOutcome, ReadMode,
    WriteDurability, generate_uuidv7, validate_ttl_seconds,
};
use crate::wire::{
    batch_op_to_proto, consistency_to_proto, doc_from_proto, durability_to_proto, ks_to_proto,
    patch_op_to_proto, tuple_to_proto, verify_achieved_durability, version_from_proto,
    version_to_proto,
};

use self::index::IndexSchemaCache;
use self::pool::ChannelPool;
use self::retry::{RpcError, authorized_req};

/// Result of a `Health` check.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthStatus {
    pub node_id: String,
    pub zone: String,
    pub ready: bool,
    pub version: String,
}

/// Result of `Explain`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplainPlan {
    pub mode: String,
    pub routing_version: u64,
    pub pruned_partition_ids: Vec<String>,
    pub reverse: bool,
}

/// Result of `EnsureConsumer`.
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumerRegistration {
    pub consumer_group: String,
    pub lease_keyspace: String,
    pub deadletter_keyspace: String,
    pub created: bool,
    pub recreated: bool,
}

/// Async Rust client for StrataDB (`specs/client-behavior.md`).
#[derive(Clone)]
pub struct StrataClient {
    pub(super) config: Arc<ClientConfig>,
    pub(crate) pool: Arc<ChannelPool>,
    pub(super) routing: Arc<RwLock<RoutingCache>>,
    pub(crate) tokens: Arc<TokenCache>,
    pub(super) schema_cache: Arc<IndexSchemaCache>,
}

impl StrataClient {
    /// Connects to `config.endpoint` (falling back through `additional_endpoints`) and optionally
    /// validates pre-registered keyspaces (`validate_on_start = true`).
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let pool = ChannelPool::connect(
            &config.endpoint,
            &config.additional_endpoints,
            config.attempt_timeout,
            config.tls.clone(),
        )
        .await?;
        let tokens = Arc::new(TokenCache::new(
            config.bearer_token.clone(),
            config.token_provider.clone(),
            config.token_refresh_ahead,
        ));
        let client = Self {
            config: Arc::new(config),
            pool: Arc::new(pool),
            routing: Arc::new(RwLock::new(RoutingCache::default())),
            tokens,
            schema_cache: Arc::new(IndexSchemaCache::default()),
        };
        if client.config.validate_on_start {
            for raw_ks in &client.config.pre_registered_keyspaces {
                let ks = KeyspaceRef::resolve(raw_ks, &client.config.default_namespace);
                client.describe_keyspace_exists(&ks).await?;
                let _ = client.refresh_routing(&ks, None).await;
            }
            if client.config.pre_registered_keyspaces.is_empty() {
                let default_ks = KeyspaceRef::new(&client.config.default_namespace, "default");
                let _ = client.refresh_routing(&default_ks, None).await;
            }
        }
        Ok(client)
    }

    /// Returns the currently cached routing table for `ks`, if warmed.
    pub async fn cached_routing(
        &self,
        ks: &KeyspaceRef,
    ) -> Option<crate::routing::CachedRoutingTable> {
        self.routing.read().await.get(ks).cloned()
    }

    pub(crate) async fn channel_for_endpoint(&self, addr: &str) -> Result<Channel, ClientError> {
        self.pool.channel_for(addr).await
    }

    /// Returns a strongly-typed [`TypedKeyspace<T>`] handle for `name` (`"keyspace"` or `"namespace/keyspace"`).
    #[must_use]
    pub fn keyspace<T>(&self, name: &str) -> TypedKeyspace<T> {
        TypedKeyspace::new(self.clone(), self.resolve_keyspace(name))
    }

    /// Resolves a bare or qualified `"namespace/keyspace"` name using `default_namespace`.
    #[must_use]
    pub fn resolve_keyspace(&self, name: &str) -> KeyspaceRef {
        KeyspaceRef::resolve(name, &self.config.default_namespace)
    }

    /// Returns the client's configuration.
    #[must_use]
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    /// Point read (`Get`) with retry/redirect handling.
    pub async fn get(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        consistency: Option<ReadMode>,
    ) -> Result<Option<Document>, ClientError> {
        let req_proto = v1::GetRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            consistency: consistency_to_proto(consistency),
            as_of_micros: None,
        };
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let (resp, _attempts) = self
            .execute_with_retry_routed(
                ks,
                encoded_hint.as_deref(),
                consistency,
                false,
                |chan, token| {
                    let req = req_proto.clone();
                    async move {
                        let mut data = StrataDataClient::new(chan);
                        data.get(authorized_req(req, token.as_deref())?)
                            .await
                            .map(tonic::Response::into_inner)
                            .map_err(RpcError::from)
                    }
                },
            )
            .await?;
        resp.document.map(doc_from_proto).transpose()
    }

    /// Upsert or conditional insert (`Put`) with `2 MiB` pre-check and automatic `UUIDv7` idempotency.
    pub async fn put(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        json: Bytes,
        options: PutOptions,
    ) -> Result<PutOutcome, ClientError> {
        validate_doc_size(json.len())?;
        validate_ttl_seconds(options.ttl_seconds)?;
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let requested_durability = options.durability;
        let req_proto = v1::PutRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            json,
            if_version: options.if_version.map(version_to_proto),
            if_not_exists: options.if_not_exists,
            idempotency_key,
            ttl_seconds: options.ttl_seconds,
            return_previous: options.return_previous,
            durability: durability_to_proto(requested_durability),
            never_expire: options.never_expire,
        };
        let (resp, attempts) = self
            .execute_with_retry_routed(ks, encoded_hint.as_deref(), None, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.put(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let achieved_durability =
            verify_achieved_durability(requested_durability, resp.achieved_durability)?;
        Ok(PutOutcome {
            version: version_from_proto(resp.version),
            previous: resp.previous.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
            achieved_durability,
            attempts,
        })
    }

    /// Guarded atomic JSON-path `Patch` with automatic `UUIDv7` idempotency.
    pub async fn patch(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        ops: &[PatchOp],
        options: PatchOptions,
    ) -> Result<PatchOutcome, ClientError> {
        validate_ttl_seconds(options.ttl_seconds)?;
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let requested_durability = options.durability;
        let req_proto = v1::PatchRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            ops: ops.iter().map(patch_op_to_proto).collect(),
            precondition_cel: options.precondition_cel,
            if_version: options.if_version.map(version_to_proto),
            idempotency_key,
            ttl_seconds: options.ttl_seconds,
            return_document: options.return_document,
            durability: durability_to_proto(requested_durability),
            never_expire: options.never_expire,
        };
        let (resp, attempts) = self
            .execute_with_retry_routed(ks, encoded_hint.as_deref(), None, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.patch(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let achieved_durability =
            verify_achieved_durability(requested_durability, resp.achieved_durability)?;
        Ok(PatchOutcome {
            version: version_from_proto(resp.version),
            document: resp.document.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
            achieved_durability,
            attempts,
        })
    }

    /// Deletes a document returning its exact previous image when present (`I14`).
    pub async fn delete(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        options: DeleteOptions,
    ) -> Result<DeleteOutcome, ClientError> {
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let requested_durability = options.durability;
        let req_proto = v1::DeleteRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            if_version: options.if_version.map(version_to_proto),
            idempotency_key,
            durability: durability_to_proto(requested_durability),
        };
        let (resp, attempts) = self
            .execute_with_retry_routed(ks, encoded_hint.as_deref(), None, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.delete(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let achieved_durability =
            verify_achieved_durability(requested_durability, resp.achieved_durability)?;
        Ok(DeleteOutcome {
            deleted: resp.deleted,
            version: resp.version.map(|v| DocVersion {
                epoch: v.epoch,
                position: v.position,
            }),
            previous: resp.previous.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
            achieved_durability,
            attempts,
        })
    }

    /// Bounded half-open range deletion `[start_key, end_key)` routed by `start_key` (`I14`).
    pub async fn delete_range(
        &self,
        ks: &KeyspaceRef,
        start_key: Option<&[KeyElement]>,
        end_key: Option<&[KeyElement]>,
        max_deletes: u32,
        durability: Option<WriteDurability>,
    ) -> Result<schema_types::DeleteRangeOutcome, ClientError> {
        let encoded_hint = match start_key {
            Some(k) => strata_keys::encode_tuple(k).map_err(|e| ClientError::InvalidRequest {
                message: format!("encode delete_range start_key: {e}"),
            })?,
            None => Bytes::new(),
        };
        let req_proto = v1::DeleteRangeRequest {
            keyspace: Some(ks_to_proto(ks)),
            start_key: start_key.map(tuple_to_proto).transpose()?,
            end_key: end_key.map(tuple_to_proto).transpose()?,
            max_deletes,
            durability: durability_to_proto(durability),
            start_key_encoded: None,
        };
        self.execute_delete_range_proto(ks, encoded_hint, durability, req_proto)
            .await
    }

    /// Resumes a bounded range deletion from a lossless `DeleteRangeOutcome.next_start_key` cursor.
    pub async fn delete_range_from_cursor(
        &self,
        ks: &KeyspaceRef,
        start_key_encoded: Bytes,
        end_key: Option<&[KeyElement]>,
        max_deletes: u32,
        durability: Option<WriteDurability>,
    ) -> Result<schema_types::DeleteRangeOutcome, ClientError> {
        let req_proto = v1::DeleteRangeRequest {
            keyspace: Some(ks_to_proto(ks)),
            start_key: None,
            end_key: end_key.map(tuple_to_proto).transpose()?,
            max_deletes,
            durability: durability_to_proto(durability),
            start_key_encoded: (!start_key_encoded.is_empty()).then_some(start_key_encoded.clone()),
        };
        self.execute_delete_range_proto(ks, start_key_encoded, durability, req_proto)
            .await
    }

    async fn execute_delete_range_proto(
        &self,
        ks: &KeyspaceRef,
        encoded_hint: Bytes,
        durability: Option<WriteDurability>,
        req_proto: v1::DeleteRangeRequest,
    ) -> Result<schema_types::DeleteRangeOutcome, ClientError> {
        let (resp, attempts) = self
            .execute_non_idempotent_write(ks, Some(encoded_hint.as_ref()), |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.delete_range(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let achieved_durability = verify_achieved_durability(durability, resp.achieved_durability)?;
        let next_start_key_tuple = (!resp.next_start_key.is_empty())
            .then(|| {
                strata_keys::decode_tuple(&resp.next_start_key)
                    .ok()
                    .map(|t| t.0)
            })
            .flatten();
        Ok(schema_types::DeleteRangeOutcome {
            deleted_count: resp.deleted_count,
            has_more: resp.has_more,
            next_start_key: resp.next_start_key,
            next_start_key_tuple,
            committed_versions: resp
                .committed_versions
                .into_iter()
                .map(|v| DocVersion {
                    epoch: v.epoch,
                    position: v.position,
                })
                .collect(),
            achieved_durability,
            attempts,
        })
    }

    /// Executes an atomic transaction-group `Batch`.
    pub async fn batch(
        &self,
        ks: &KeyspaceRef,
        mutations: &[BatchMutation],
        idempotency_key: Option<String>,
        durability: Option<WriteDurability>,
    ) -> Result<BatchOutcome, ClientError> {
        let encoded_hint = mutations
            .first()
            .and_then(|m| strata_keys::encode_tuple(batch_mutation_key(m)).ok());
        let mut ops = Vec::with_capacity(mutations.len());
        for m in mutations {
            match m {
                BatchMutation::Put { json, options, .. } => {
                    validate_doc_size(json.len())?;
                    validate_ttl_seconds(options.ttl_seconds)?;
                }
                BatchMutation::Patch { options, .. } => {
                    validate_ttl_seconds(options.ttl_seconds)?;
                }
                BatchMutation::Delete { .. } => {}
            }
            ops.push(batch_op_to_proto(ks, m)?);
        }
        let req_proto = v1::BatchRequest {
            keyspace: Some(ks_to_proto(ks)),
            ops,
            idempotency_key: idempotency_key.unwrap_or_else(generate_uuidv7),
            durability: durability_to_proto(durability),
        };
        let (resp, attempts) = self
            .execute_with_retry_routed(ks, encoded_hint.as_deref(), None, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.batch(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let achieved_durability = verify_achieved_durability(durability, resp.achieved_durability)?;
        Ok(BatchOutcome {
            version: version_from_proto(resp.version),
            deduplicated: resp.deduplicated,
            result_count: resp.results.len(),
            achieved_durability,
            attempts,
        })
    }
}

fn batch_mutation_key(m: &BatchMutation) -> &[KeyElement] {
    match m {
        BatchMutation::Put { key, .. }
        | BatchMutation::Patch { key, .. }
        | BatchMutation::Delete { key, .. } => key,
    }
}

fn validate_doc_size(len: usize) -> Result<(), ClientError> {
    if len > MAX_CLIENT_DOC_BYTES {
        return Err(ClientError::LimitExceeded {
            field: "document_json".to_owned(),
            size: len as u64,
            limit: MAX_CLIENT_DOC_BYTES as u64,
            message: format!("document ({len} bytes) exceeds 2 MiB client limit"),
        });
    }
    Ok(())
}
