//! Multi-key point fetch (`GetMany`) with partition-aware grouping, `MAX_GET_MANY_KEYS`
//! chunking, 16-stream concurrency cap, and `Moved` / `NotOwner` / transport / auth retry
//! (`specs/client-behavior.md` §4).

use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use strata_keys::KeyElement;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::validate::MAX_GET_MANY_KEYS;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, compute_backoff};
use crate::types::{Document, KeyspaceRef, ReadMode};
use crate::wire::{consistency_to_proto, doc_from_proto, ks_to_proto, tuple_to_proto};

use super::StrataClient;
use super::retry::{RpcError, authorized_req};

/// Maximum concurrent per-partition `GetMany` streams in flight (`specs/client-behavior.md` §4).
pub const MAX_GET_MANY_CONCURRENCY: usize = 16;

#[derive(Clone)]
struct KeyItem {
    orig_idx: usize,
    encoded: Bytes,
    proto: v1::TupleKey,
}

#[derive(Default)]
enum BatchToken {
    #[default]
    Fetch,
    Refreshed(Option<String>),
}

impl BatchToken {
    const fn is_refreshed(&self) -> bool {
        matches!(self, Self::Refreshed(_))
    }
}

struct BatchTask {
    endpoint: String,
    items: Vec<KeyItem>,
    attempts: u32,
    immediate_redirects: u32,
    auth_refreshed: bool,
    pending_token: BatchToken,
    last_error: String,
}

enum BatchOutcome {
    Done(Vec<(usize, Option<Document>)>),
    ReScatter(Vec<BatchTask>),
    Retry(BatchTask),
    Fatal(ClientError),
}

impl StrataClient {
    /// Batch point fetch (`GetMany`) grouped by partition (up to 16 concurrent streams),
    /// chunked to `MAX_GET_MANY_KEYS` (`100`), preserving exact input order, `None` for missing
    /// keys, and duplicated inputs, re-scattering on `Moved`/`NotOwner`, and failing
    /// all-or-nothing on any final error (`specs/client-behavior.md` §4).
    pub async fn get_many(
        &self,
        ks: &KeyspaceRef,
        keys: &[Vec<KeyElement>],
        filter_cel: Option<String>,
        consistency: Option<ReadMode>,
    ) -> Result<Vec<Option<Document>>, ClientError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let items = encode_key_items(keys)?;
        let initial = self
            .partition_and_chunk_items(ks, items, consistency, 0, 0, false, None, None)
            .await;
        let mut pending: VecDeque<BatchTask> = initial.into();
        let mut out = vec![None; keys.len()];
        let start = Instant::now();
        let deadline = self.config.operation_timeout;
        let mut in_flight = FuturesUnordered::new();

        while !pending.is_empty() || !in_flight.is_empty() {
            while in_flight.len() < MAX_GET_MANY_CONCURRENCY
                && let Some(task) = pending.pop_front()
            {
                let filter = filter_cel.clone();
                in_flight.push(self.run_get_many_task(
                    ks,
                    task,
                    filter,
                    consistency,
                    start,
                    deadline,
                ));
            }
            if let Some(outcome) = in_flight.next().await {
                match outcome {
                    BatchOutcome::Done(results) => {
                        for (orig_idx, doc) in results {
                            if orig_idx < out.len() {
                                out[orig_idx] = doc;
                            }
                        }
                    }
                    BatchOutcome::ReScatter(sub_tasks) => {
                        for sub in sub_tasks {
                            pending.push_back(sub);
                        }
                    }
                    BatchOutcome::Retry(task) => pending.push_back(task),
                    BatchOutcome::Fatal(err) => return Err(err),
                }
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    async fn partition_and_chunk_items(
        &self,
        ks: &KeyspaceRef,
        items: Vec<KeyItem>,
        consistency: Option<ReadMode>,
        attempts: u32,
        immediate_redirects: u32,
        auth_refreshed: bool,
        fallback_override: Option<String>,
        avoid_eventual_ep: Option<&str>,
    ) -> Vec<BatchTask> {
        let routing_guard = self.routing.read().await;
        let table = routing_guard.get(ks);
        let default_ep =
            fallback_override.unwrap_or_else(|| self.pool.primary_endpoint().to_owned());
        let mut groups: BTreeMap<(Option<String>, String), Vec<KeyItem>> = BTreeMap::new();
        for item in items {
            let group_key = table
                .and_then(|t| t.partition_for_key(&item.encoded))
                .map_or_else(
                    || (None, default_ep.clone()),
                    |part| {
                        let mut ep = part
                            .preferred_endpoint(consistency, self.config.zone.as_deref())
                            .map_or_else(|| default_ep.clone(), str::to_owned);
                        if consistency == Some(ReadMode::Eventual)
                            && avoid_eventual_ep == Some(ep.as_str())
                            && let Some(owner_ep) =
                                part.preferred_endpoint(None, self.config.zone.as_deref())
                        {
                            owner_ep.clone_into(&mut ep);
                        }
                        (Some(part.partition_id.clone()), ep)
                    },
                );
            groups.entry(group_key).or_default().push(item);
        }
        drop(routing_guard);

        let mut tasks = Vec::new();
        for ((_, endpoint), group_items) in groups {
            let mut iter = group_items.into_iter();
            loop {
                let chunk: Vec<KeyItem> = iter.by_ref().take(MAX_GET_MANY_KEYS).collect();
                if chunk.is_empty() {
                    break;
                }
                tasks.push(BatchTask {
                    endpoint: endpoint.clone(),
                    items: chunk,
                    attempts,
                    immediate_redirects,
                    auth_refreshed,
                    pending_token: BatchToken::Fetch,
                    last_error: String::new(),
                });
            }
        }
        tasks
    }

    async fn run_get_many_task(
        &self,
        ks: &KeyspaceRef,
        mut task: BatchTask,
        filter_cel: Option<String>,
        consistency: Option<ReadMode>,
        start: Instant,
        deadline: Duration,
    ) -> BatchOutcome {
        let can_try = (task.attempts < self.config.max_attempts
            || task.pending_token.is_refreshed())
            && start.elapsed() < deadline;
        if !can_try {
            return BatchOutcome::Fatal(ClientError::Timeout {
                outcome_unknown: false,
                last_error: task.last_error,
            });
        }
        task.attempts += 1;
        let token = match self.take_batch_token(&mut task).await {
            Ok(tok) => tok,
            Err(err) => return BatchOutcome::Fatal(err),
        };
        let remaining = deadline.saturating_sub(start.elapsed());
        let chan = match self.pool.channel_for(&task.endpoint).await {
            Ok(c) => c,
            Err(err) => {
                return self
                    .retry_get_many_transport(
                        ks,
                        task,
                        err.to_string(),
                        None,
                        consistency,
                        remaining,
                    )
                    .await;
            }
        };
        let req_proto = v1::GetManyRequest {
            keyspace: Some(ks_to_proto(ks)),
            keys: task.items.iter().map(|i| i.proto.clone()).collect(),
            filter_cel,
            consistency: consistency_to_proto(consistency),
        };
        let budget = self
            .config
            .attempt_timeout
            .min(remaining.max(Duration::from_millis(1)));
        match tokio::time::timeout(
            budget,
            run_get_many_once(chan, req_proto, token.as_deref(), task.items.len()),
        )
        .await
        {
            Ok(Ok(docs)) => {
                self.record_endpoint_success(&task.endpoint).await;
                let pairs = task
                    .items
                    .iter()
                    .zip(docs)
                    .map(|(item, doc)| (item.orig_idx, doc))
                    .collect();
                BatchOutcome::Done(pairs)
            }
            Ok(Err(RpcError::Client(err))) => BatchOutcome::Fatal(err),
            Ok(Err(RpcError::Status(status))) => {
                let rem = deadline.saturating_sub(start.elapsed());
                self.handle_get_many_status(ks, task, &status, token.as_deref(), consistency, rem)
                    .await
            }
            Err(_) => {
                let rem = deadline.saturating_sub(start.elapsed());
                self.retry_get_many_transport(
                    ks,
                    task,
                    "attempt timed out".to_owned(),
                    None,
                    consistency,
                    rem,
                )
                .await
            }
        }
    }

    async fn take_batch_token(&self, task: &mut BatchTask) -> Result<Option<String>, ClientError> {
        match std::mem::take(&mut task.pending_token) {
            BatchToken::Refreshed(tok) => Ok(tok),
            BatchToken::Fetch => self.tokens.get_token(false).await,
        }
    }

    async fn handle_get_many_status(
        &self,
        ks: &KeyspaceRef,
        mut task: BatchTask,
        status: &tonic::Status,
        used_token: Option<&str>,
        consistency: Option<ReadMode>,
        remaining: Duration,
    ) -> BatchOutcome {
        if status.code() == tonic::Code::Unauthenticated
            && self.tokens.can_refresh()
            && !task.auth_refreshed
        {
            task.auth_refreshed = true;
            status.message().clone_into(&mut task.last_error);
            match self.tokens.refresh_if_matches(used_token).await {
                Ok(fresh) => {
                    task.pending_token = BatchToken::Refreshed(fresh);
                    return BatchOutcome::Retry(task);
                }
                Err(err) => return BatchOutcome::Fatal(err),
            }
        }
        match classify_status(status) {
            WireFailure::Final(err) => BatchOutcome::Fatal(err),
            WireFailure::Moved {
                routing_version,
                partitions,
            } => {
                status.message().clone_into(&mut task.last_error);
                self.apply_moved_routing(ks, routing_version, partitions)
                    .await;
                self.rescatter_get_many(ks, task, consistency, None, remaining)
                    .await
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                status.message().clone_into(&mut task.last_error);
                let _ = self.refresh_routing(ks, None).await;
                let hint = if owner_node.is_empty() {
                    replica_hints.into_iter().find(|s| !s.is_empty())
                } else {
                    Some(owner_node)
                };
                self.rescatter_get_many(ks, task, consistency, hint, remaining)
                    .await
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                self.retry_get_many_transport(
                    ks,
                    task,
                    message,
                    retry_after_ms,
                    consistency,
                    remaining,
                )
                .await
            }
        }
    }

    async fn rescatter_get_many(
        &self,
        ks: &KeyspaceRef,
        mut task: BatchTask,
        consistency: Option<ReadMode>,
        fallback_hint: Option<String>,
        remaining: Duration,
    ) -> BatchOutcome {
        if task.immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
            task.immediate_redirects += 1;
        } else {
            let delay = compute_backoff(task.attempts, None).min(remaining);
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
        let prev_ep = task.endpoint.clone();
        let sub_tasks = self
            .partition_and_chunk_items(
                ks,
                task.items,
                consistency,
                task.attempts,
                task.immediate_redirects,
                task.auth_refreshed,
                fallback_hint,
                Some(&prev_ep),
            )
            .await;
        BatchOutcome::ReScatter(sub_tasks)
    }

    async fn retry_get_many_transport(
        &self,
        ks: &KeyspaceRef,
        mut task: BatchTask,
        message: String,
        retry_after_ms: Option<u64>,
        consistency: Option<ReadMode>,
        remaining: Duration,
    ) -> BatchOutcome {
        task.last_error = message;
        let should_refresh = self
            .routing
            .write()
            .await
            .record_node_failure(&task.endpoint);
        let delay = compute_backoff(task.attempts, retry_after_ms).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if should_refresh {
            let _ = self.refresh_routing(ks, None).await;
            let alt = self.pool.alternate_seed(&task.endpoint);
            let sub_tasks = self
                .partition_and_chunk_items(
                    ks,
                    task.items,
                    consistency,
                    task.attempts,
                    task.immediate_redirects,
                    task.auth_refreshed,
                    alt,
                    None,
                )
                .await;
            return BatchOutcome::ReScatter(sub_tasks);
        }
        BatchOutcome::Retry(task)
    }
}

fn encode_key_items(keys: &[Vec<KeyElement>]) -> Result<Vec<KeyItem>, ClientError> {
    let mut items = Vec::with_capacity(keys.len());
    for (orig_idx, key) in keys.iter().enumerate() {
        let proto = tuple_to_proto(key)?;
        let encoded = strata_keys::encode_tuple(key).map_err(|e| ClientError::InvalidRequest {
            message: format!("invalid tuple key at index {orig_idx}: {e}"),
        })?;
        items.push(KeyItem {
            orig_idx,
            encoded,
            proto,
        });
    }
    Ok(items)
}

async fn run_get_many_once(
    chan: tonic::transport::Channel,
    req_proto: v1::GetManyRequest,
    token: Option<&str>,
    expected_len: usize,
) -> Result<Vec<Option<Document>>, RpcError> {
    let mut data = StrataDataClient::new(chan);
    let mut stream = data
        .get_many(authorized_req(req_proto, token)?)
        .await?
        .into_inner();
    let mut out = vec![None; expected_len];
    while let Some(item) = stream.next().await {
        let item = item.map_err(RpcError::Status)?;
        let idx = item.request_index as usize;
        if idx < out.len() {
            out[idx] = item.document.map(doc_from_proto).transpose()?;
        }
    }
    Ok(out)
}
