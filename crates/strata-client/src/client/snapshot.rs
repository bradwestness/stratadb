//! Consistent `Snapshot -> Subscribe` handoff (`snapshot_with_handoff`) with partition-owner
//! routing, `NotOwner`/`Moved` redirects, mid-stream JWT expiry resumability, truncated-EOF
//! detection, and `StrataFeed::Checkpoint` (`specs/client-behavior.md` §5).

use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use strata_node::feed::SnapshotHandoffBuilder;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use strata_proto::validate::MAX_SNAPSHOT_BATCH_SIZE;
use strata_substrate::LogPosition;
use tonic::Streaming;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, PartitionRouteEntry, compute_backoff};
use crate::types::{Document, KeyspaceRef};
use crate::wire::{doc_from_proto, ks_to_proto};

use super::StrataClient;
use super::retry::{PendingToken, RpcError, authorized_req};

const MAX_TRUNCATED_SNAPSHOT_RETRIES: u32 = 3;

struct SnapshotPartitionState {
    partition_id: String,
    endpoint: String,
    batch_size: u32,
    resume_after: Option<Bytes>,
    prev_resume: Option<Bytes>,
    consecutive_unauth: u32,
    consecutive_errors: u32,
    truncated_retries: u32,
    immediate_redirects: u32,
    last_token: Option<String>,
    pending_fresh_token: PendingToken,
}

impl SnapshotPartitionState {
    fn new(part: &PartitionRouteEntry, endpoint: String, batch_size: u32) -> Self {
        Self {
            partition_id: part.partition_id.clone(),
            endpoint,
            batch_size,
            resume_after: None,
            prev_resume: None,
            consecutive_unauth: 0,
            consecutive_errors: 0,
            truncated_retries: 0,
            immediate_redirects: 0,
            last_token: None,
            pending_fresh_token: PendingToken::Fetch,
        }
    }

    fn reset_progress_counters(&mut self) {
        self.consecutive_unauth = 0;
        self.consecutive_errors = 0;
        self.immediate_redirects = 0;
    }
}

impl StrataClient {
    /// Streams a consistent `Snapshot` across all partitions of `ks` and returns both the
    /// documents and a portable `"v1.<base64url>"` `CursorSet` token for gap-free
    /// `Snapshot -> Subscribe` handoff (`specs/client-behavior.md` §5).
    pub async fn snapshot_with_handoff(
        &self,
        ks: &KeyspaceRef,
        batch_size: u32,
    ) -> Result<crate::feed::SnapshotHandoffResult, ClientError> {
        let clamped_batch = batch_size.clamp(1, MAX_SNAPSHOT_BATCH_SIZE);
        let table = self.refresh_routing(ks, None).await?;
        let mut builder = SnapshotHandoffBuilder::new();
        let mut documents = Vec::new();
        for part in &table.partitions {
            self.stream_partition_snapshot(ks, part, clamped_batch, &mut builder, &mut documents)
                .await?;
        }
        let cursor_token = builder
            .finish()
            .encode_token()
            .map_err(|e| ClientError::Internal {
                message: format!("encode snapshot handoff cursor: {e}"),
            })?;
        Ok(crate::feed::SnapshotHandoffResult {
            documents,
            cursor_token,
        })
    }

    async fn stream_partition_snapshot(
        &self,
        ks: &KeyspaceRef,
        part: &PartitionRouteEntry,
        batch_size: u32,
        builder: &mut SnapshotHandoffBuilder,
        documents: &mut Vec<Document>,
    ) -> Result<(), ClientError> {
        let initial_ep = part
            .preferred_endpoint(None, self.config.zone.as_deref())
            .map_or_else(|| self.pool.primary_endpoint().to_owned(), str::to_owned);
        let mut state = SnapshotPartitionState::new(part, initial_ep, batch_size);

        loop {
            let Some(mut stream) = self.open_snapshot_stream(ks, &mut state).await? else {
                continue;
            };
            if self
                .drain_snapshot_stream(ks, &mut stream, &mut state, builder, documents)
                .await?
            {
                return Ok(());
            }
        }
    }

    async fn open_snapshot_stream(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
    ) -> Result<Option<Streaming<v1::SnapshotBatch>>, ClientError> {
        let token = match std::mem::take(&mut state.pending_fresh_token) {
            PendingToken::Refreshed(tok) => tok,
            PendingToken::Fetch => self.tokens.get_token(false).await?,
        };
        state.last_token.clone_from(&token);
        let chan = match self.pool.channel_for(&state.endpoint).await {
            Ok(c) => c,
            Err(err) => {
                self.handle_snapshot_transport_error(ks, state, err.to_string(), None)
                    .await?;
                return Ok(None);
            }
        };
        let req = v1::SnapshotRequest {
            keyspace: Some(ks_to_proto(ks)),
            partition_id: state.partition_id.clone(),
            resume_after: state.resume_after.clone().unwrap_or_default(),
            batch_size: state.batch_size,
        };
        let auth_req = authorized_req(req, token.as_deref())?;
        let mut data = StrataDataClient::new(chan);
        match tokio::time::timeout(self.config.attempt_timeout, data.snapshot(auth_req)).await {
            Ok(Ok(resp)) => Ok(Some(resp.into_inner())),
            Ok(Err(status)) => {
                self.handle_snapshot_status(ks, state, &status).await?;
                Ok(None)
            }
            Err(_) => {
                self.handle_snapshot_transport_error(
                    ks,
                    state,
                    "snapshot open timed out".to_owned(),
                    None,
                )
                .await?;
                Ok(None)
            }
        }
    }

    /// Drains `stream`, returning `Ok(true)` only when a batch with `done == true` is received.
    async fn drain_snapshot_stream(
        &self,
        ks: &KeyspaceRef,
        stream: &mut Streaming<v1::SnapshotBatch>,
        state: &mut SnapshotPartitionState,
        builder: &mut SnapshotHandoffBuilder,
        documents: &mut Vec<Document>,
    ) -> Result<bool, ClientError> {
        loop {
            match tokio::time::timeout(self.config.attempt_timeout, stream.next()).await {
                Ok(Some(Ok(batch))) => {
                    let prev_cursor = state.resume_after.clone();
                    state.reset_progress_counters();
                    self.record_endpoint_success(&state.endpoint).await;
                    let done = record_snapshot_batch(state, batch, builder, documents)?;
                    if done || state.resume_after != prev_cursor {
                        state.truncated_retries = 0;
                    }
                    if done {
                        return Ok(true);
                    }
                }
                Ok(Some(Err(status))) => {
                    self.handle_snapshot_status(ks, state, &status).await?;
                    return Ok(false);
                }
                Ok(None) => {
                    self.handle_truncated_eof(ks, state).await?;
                    return Ok(false);
                }
                Err(_) => {
                    self.handle_snapshot_transport_error(
                        ks,
                        state,
                        "snapshot batch timed out".to_owned(),
                        None,
                    )
                    .await?;
                    return Ok(false);
                }
            }
        }
    }

    async fn handle_truncated_eof(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
    ) -> Result<(), ClientError> {
        state.truncated_retries += 1;
        let cap = MAX_TRUNCATED_SNAPSHOT_RETRIES.min(self.config.max_attempts.max(1));
        if state.truncated_retries > cap {
            return Err(ClientError::Internal {
                message: format!(
                    "snapshot stream for partition {:?} ended before done=true",
                    state.partition_id
                ),
            });
        }
        let _ = self.refresh_routing(ks, None).await;
        state.endpoint = self
            .resolve_partition_endpoint(ks, &state.partition_id)
            .await;
        tokio::time::sleep(compute_backoff(state.truncated_retries, None)).await;
        Ok(())
    }

    async fn handle_snapshot_status(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
        status: &tonic::Status,
    ) -> Result<(), ClientError> {
        if status.code() == tonic::Code::Unauthenticated {
            if self.tokens.can_refresh() && state.consecutive_unauth == 0 {
                state.consecutive_unauth += 1;
                let fresh = self
                    .tokens
                    .refresh_if_matches(state.last_token.as_deref())
                    .await?;
                state.pending_fresh_token = PendingToken::Refreshed(fresh);
                return Ok(());
            }
            return Err(ClientError::Unauthenticated {
                message: status.message().to_owned(),
            });
        }
        match classify_status(status) {
            WireFailure::Final(err) => Err(err),
            WireFailure::Moved {
                routing_version,
                partitions,
            } => {
                self.apply_moved_routing(ks, routing_version, partitions)
                    .await;
                self.advance_snapshot_redirect(ks, state, String::new(), Vec::new())
                    .await
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                let _ = self.refresh_routing(ks, None).await;
                self.advance_snapshot_redirect(ks, state, owner_node, replica_hints)
                    .await
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                self.handle_snapshot_transport_error(ks, state, message, retry_after_ms)
                    .await
            }
        }
    }

    async fn advance_snapshot_redirect(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
        owner_node: String,
        replica_hints: Vec<String>,
    ) -> Result<(), ClientError> {
        state.consecutive_errors += 1;
        if state.consecutive_errors > self.config.max_attempts.max(1) {
            return Err(ClientError::Timeout {
                outcome_unknown: false,
                last_error: format!(
                    "snapshot redirect limit exceeded for partition {:?}",
                    state.partition_id
                ),
            });
        }
        if !owner_node.is_empty() {
            state.endpoint = owner_node;
        } else if let Some(hint) = replica_hints.into_iter().find(|s| !s.is_empty()) {
            state.endpoint = hint;
        } else {
            let guard = self.routing.read().await;
            let ep = guard
                .get(ks)
                .and_then(|t| {
                    t.endpoint_for_partition(&state.partition_id, self.config.zone.as_deref())
                })
                .map(str::to_owned);
            drop(guard);
            let Some(ep) = ep else {
                return Err(ClientError::Internal {
                    message: format!(
                        "partition {:?} is no longer in routing table during snapshot",
                        state.partition_id
                    ),
                });
            };
            state.endpoint = ep;
        }
        if state.immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
            state.immediate_redirects += 1;
        } else {
            tokio::time::sleep(compute_backoff(state.consecutive_errors, None)).await;
        }
        Ok(())
    }

    async fn handle_snapshot_transport_error(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
        message: String,
        retry_after_ms: Option<u64>,
    ) -> Result<(), ClientError> {
        state.consecutive_errors += 1;
        if state.consecutive_errors >= self.config.max_attempts.max(1) {
            return Err(ClientError::Timeout {
                outcome_unknown: false,
                last_error: message,
            });
        }
        let should_refresh = self
            .routing
            .write()
            .await
            .record_node_failure(&state.endpoint);
        if should_refresh {
            let _ = self.refresh_routing(ks, None).await;
            let refreshed = self
                .resolve_partition_endpoint(ks, &state.partition_id)
                .await;
            if refreshed != state.endpoint {
                state.endpoint = refreshed;
            } else if let Some(alt) = self.pool.alternate_seed(&state.endpoint) {
                state.endpoint = alt;
            }
        }
        let delay =
            compute_backoff(state.consecutive_errors, retry_after_ms).min(Duration::from_secs(2));
        tokio::time::sleep(delay).await;
        Ok(())
    }

    /// Persists consumer-group checkpoints via `StrataFeed::Checkpoint`.
    pub async fn checkpoint(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        cursors: &[(String, u64, u64)],
    ) -> Result<u64, ClientError> {
        let proto_cursors = cursors
            .iter()
            .map(|(pid, epoch, pos)| v1::FeedCursor {
                partition_id: pid.clone(),
                epoch: *epoch,
                position: *pos,
            })
            .collect();
        let req_proto = v1::CheckpointRequest {
            keyspace: Some(ks_to_proto(ks)),
            consumer_group: consumer_group.to_owned(),
            cursors: proto_cursors,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut feed = StrataFeedClient::new(chan);
                    feed.checkpoint(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.updated_count)
    }
}

fn record_snapshot_batch(
    state: &mut SnapshotPartitionState,
    batch: v1::SnapshotBatch,
    builder: &mut SnapshotHandoffBuilder,
    documents: &mut Vec<Document>,
) -> Result<bool, ClientError> {
    let snap_pos = LogPosition(batch.snapshot_position.map_or(0, |v| v.position));
    let last_key = batch
        .documents
        .last()
        .map(|d| d.encoded_key.clone())
        .or_else(|| (!batch.resume_after.is_empty()).then(|| batch.resume_after.clone()));
    builder.record_batch(
        &state.partition_id,
        state.prev_resume.as_deref(),
        last_key.as_deref(),
        snap_pos,
        batch.done,
    );
    for d in batch.documents {
        documents.push(doc_from_proto(d)?);
    }
    if last_key.is_some() {
        state.prev_resume.clone_from(&last_key);
        state.resume_after = last_key;
    }
    Ok(batch.done)
}
