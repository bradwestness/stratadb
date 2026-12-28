//! First-class Rust client (`StrataClient`) implementing routing cache, retries,
//! automatic `UUIDv7` idempotency keys, `GetMany`, `Scan`, `Explain`, index pre-checks,
//! and local `QueryRecommendation` advice (`specs/client-behavior.md`).

mod admin;
mod query;

use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use tokio::sync::RwLock;
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{ClientConfig, MAX_IMMEDIATE_REDIRECTS, RoutingCache, compute_backoff};
use crate::types::{
    BatchMutation, BatchOutcome, DeleteOptions, DeleteOutcome, DocVersion, Document, KeyspaceRef,
    MAX_CLIENT_DOC_BYTES, PatchOp, PatchOptions, PatchOutcome, PutOptions, PutOutcome, ReadMode,
    WriteDurability, generate_uuidv7,
};
use crate::wire::{
    batch_op_to_proto, consistency_to_proto, doc_from_proto, durability_to_proto, ks_to_proto,
    patch_op_to_proto, tuple_to_proto, version_from_proto, version_to_proto,
};

/// Result of a `Health` check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HealthStatus {
    pub node_id: String,
    pub zone: String,
    pub ready: bool,
    pub version: String,
}

/// Result of `Explain`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExplainPlan {
    pub mode: String,
    pub routing_version: u64,
    pub pruned_partition_ids: Vec<String>,
    pub reverse: bool,
}

/// Result of `EnsureConsumer`.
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
    pub(super) channel: Channel,
    pub(super) routing: Arc<RwLock<RoutingCache>>,
}

impl StrataClient {
    /// Connects to `config.endpoint` and optionally validates pre-registered keyspaces
    /// (`validate_on_start = true`).
    pub async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let channel = Channel::from_shared(config.endpoint.clone())
            .map_err(|e| ClientError::InvalidRequest {
                message: format!("invalid endpoint {:?}: {e}", config.endpoint),
            })?
            .connect_timeout(config.attempt_timeout)
            .timeout(config.attempt_timeout)
            .connect()
            .await
            .map_err(|e| ClientError::Internal {
                message: format!("connect failed: {e}"),
            })?;
        let client = Self {
            config: Arc::new(config),
            channel,
            routing: Arc::new(RwLock::new(RoutingCache::default())),
        };
        if client.config.validate_on_start {
            for raw_ks in &client.config.pre_registered_keyspaces {
                let ks = KeyspaceRef::resolve(raw_ks, &client.config.default_namespace);
                client.describe_keyspace_exists(&ks).await?;
            }
        }
        Ok(client)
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
        };
        let (resp, _attempts) = self
            .execute_with_retry(ks, false, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.get(authorized_req(req, token.as_deref()))
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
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
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let req_proto = v1::PutRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            json,
            if_version: options.if_version.map(version_to_proto),
            if_not_exists: options.if_not_exists,
            idempotency_key,
            ttl_seconds: options.ttl_seconds,
            return_previous: options.return_previous,
            durability: durability_to_proto(options.durability),
            never_expire: options.never_expire,
        };
        let (resp, attempts) = self
            .execute_with_retry(ks, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.put(authorized_req(req, token.as_deref()))
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Ok(PutOutcome {
            version: version_from_proto(resp.version),
            previous: resp.previous.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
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
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let req_proto = v1::PatchRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            ops: ops.iter().map(patch_op_to_proto).collect(),
            precondition_cel: options.precondition_cel,
            if_version: options.if_version.map(version_to_proto),
            idempotency_key,
            ttl_seconds: options.ttl_seconds,
            return_document: options.return_document,
            durability: durability_to_proto(options.durability),
            never_expire: options.never_expire,
        };
        let (resp, attempts) = self
            .execute_with_retry(ks, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.patch(authorized_req(req, token.as_deref()))
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Ok(PatchOutcome {
            version: version_from_proto(resp.version),
            document: resp.document.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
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
        let idempotency_key = options.idempotency_key.unwrap_or_else(generate_uuidv7);
        let req_proto = v1::DeleteRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            if_version: options.if_version.map(version_to_proto),
            idempotency_key,
            durability: durability_to_proto(options.durability),
        };
        let (resp, attempts) = self
            .execute_with_retry(ks, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.delete(authorized_req(req, token.as_deref()))
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Ok(DeleteOutcome {
            deleted: resp.deleted,
            version: resp.version.map(|v| DocVersion {
                epoch: v.epoch,
                position: v.position,
            }),
            previous: resp.previous.map(doc_from_proto).transpose()?,
            deduplicated: resp.deduplicated,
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
        let mut ops = Vec::with_capacity(mutations.len());
        for m in mutations {
            if let BatchMutation::Put { json, .. } = m {
                validate_doc_size(json.len())?;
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
            .execute_with_retry(ks, true, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.batch(authorized_req(req, token.as_deref()))
                        .await
                        .map(tonic::Response::into_inner)
                }
            })
            .await?;
        Ok(BatchOutcome {
            version: version_from_proto(resp.version),
            deduplicated: resp.deduplicated,
            result_count: resp.results.len(),
            attempts,
        })
    }

    pub(super) fn authorized<T>(&self, msg: T) -> Request<T> {
        authorized_req(msg, self.config.bearer_token.as_deref())
    }

    pub(super) async fn execute_with_retry<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        is_write: bool,
        mut op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, tonic::Status>>,
    {
        let start = Instant::now();
        let deadline = if is_write {
            self.config
                .operation_timeout
                .min(self.config.write_retry_window)
        } else {
            self.config.operation_timeout
        };
        let mut attempts = 0_u32;
        let mut immediate_redirects = 0_u32;
        let mut transmitted = false;
        let mut last_error = String::new();

        while attempts < self.config.max_attempts && start.elapsed() < deadline {
            attempts += 1;
            transmitted = true;
            match op(self.channel.clone(), self.config.bearer_token.clone()).await {
                Ok(val) => {
                    self.routing
                        .write()
                        .await
                        .record_node_success(&self.config.endpoint);
                    return Ok((val, attempts));
                }
                Err(status) => {
                    if let Some(err) = self
                        .handle_retry_failure(
                            ks,
                            &status,
                            attempts,
                            &mut immediate_redirects,
                            &mut last_error,
                        )
                        .await
                    {
                        return Err(err);
                    }
                }
            }
        }
        Err(ClientError::Timeout {
            outcome_unknown: is_write && transmitted,
            last_error,
        })
    }

    async fn handle_retry_failure(
        &self,
        ks: &KeyspaceRef,
        status: &tonic::Status,
        attempts: u32,
        immediate_redirects: &mut u32,
        last_error: &mut String,
    ) -> Option<ClientError> {
        match classify_status(status) {
            WireFailure::Final(err) => Some(err),
            WireFailure::Moved { routing_version } => {
                status.message().clone_into(last_error);
                let _ = self.refresh_routing(ks, Some(routing_version)).await;
                self.delay_or_redirect(attempts, immediate_redirects).await;
                None
            }
            WireFailure::NotOwner => {
                status.message().clone_into(last_error);
                let _ = self.refresh_routing(ks, None).await;
                self.delay_or_redirect(attempts, immediate_redirects).await;
                None
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                *last_error = message;
                let should_refresh = self
                    .routing
                    .write()
                    .await
                    .record_node_failure(&self.config.endpoint);
                if should_refresh {
                    let _ = self.refresh_routing(ks, None).await;
                }
                tokio::time::sleep(compute_backoff(attempts, retry_after_ms)).await;
                None
            }
        }
    }

    async fn delay_or_redirect(&self, attempts: u32, immediate_redirects: &mut u32) {
        if *immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
            *immediate_redirects += 1;
        } else {
            tokio::time::sleep(compute_backoff(attempts, None)).await;
        }
    }
}

pub(super) fn authorized_req<T>(msg: T, token: Option<&str>) -> Request<T> {
    let mut req = Request::new(msg);
    if let Some(tok) = token
        && let Ok(val) = MetadataValue::try_from(format!("Bearer {tok}"))
    {
        req.metadata_mut().insert("authorization", val);
    }
    req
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

pub(super) fn map_final_or_internal(status: &tonic::Status) -> ClientError {
    match classify_status(status) {
        WireFailure::Final(err) => err,
        WireFailure::Retryable { message, .. } => ClientError::Internal { message },
        WireFailure::Moved { .. } | WireFailure::NotOwner => ClientError::Internal {
            message: status.message().to_owned(),
        },
    }
}
