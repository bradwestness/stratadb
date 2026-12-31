//! Consistent `Snapshot -> Subscribe` handoff (`snapshot_with_handoff`) with partition-owner
//! routing, `NotOwner`/`Moved` redirects, mid-stream JWT expiry resumability, truncated-EOF
//! detection, and `StrataFeed::Checkpoint` (`specs/client-behavior.md` §5).

mod helpers;

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use futures::StreamExt;
use strata_node::feed::SnapshotHandoffBuilder;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::validate::MAX_SNAPSHOT_BATCH_SIZE;
use tonic::Streaming;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, PartitionRouteEntry, compute_backoff};
use crate::types::{Document, KeyspaceRef};
use crate::wire::ks_to_proto;

use self::helpers::{SnapshotPartitionState, enqueue_split_children, record_snapshot_batch};
use super::StrataClient;
use super::retry::{PendingToken, authorized_req};

const MAX_TRUNCATED_SNAPSHOT_RETRIES: u32 = 3;

enum SnapshotPartitionOutcome {
    Done,
    Split { min_version: Option<u64> },
}

enum SnapshotStreamAction {
    Opened(Streaming<v1::SnapshotBatch>),
    Retry,
    Split { min_version: Option<u64> },
}

enum SnapshotStatusOutcome {
    Retry,
    Split { min_version: Option<u64> },
}

impl StrataClient {
    /// Streams a consistent `Snapshot` across all partitions of `ks` (automatically resuming on
    /// child partitions if a partition splits mid-snapshot) and returns both the documents and a
    /// portable `"v1.<base64url>"` `CursorSet` token for gap-free `Snapshot -> Subscribe` handoff
    /// (`specs/client-behavior.md` §5).
    pub async fn snapshot_with_handoff(
        &self,
        ks: &KeyspaceRef,
        batch_size: u32,
    ) -> Result<crate::feed::SnapshotHandoffResult, ClientError> {
        let clamped_batch = batch_size.clamp(1, MAX_SNAPSHOT_BATCH_SIZE);
        let table = self.refresh_routing(ks, None).await?;
        if table.partitions.is_empty() {
            return Err(ClientError::Internal {
                message: format!("snapshot_with_handoff: routing table for {ks:?} is empty"),
            });
        }
        let mut builder = SnapshotHandoffBuilder::new();
        let mut documents = Vec::new();
        let mut queue: VecDeque<PartitionRouteEntry> = table.partitions.into_iter().collect();
        let mut completed = BTreeSet::new();
        let mut split_resumes = 0u32;
        let max_splits = self.config.max_attempts.max(1);

        while let Some(part) = queue.pop_front() {
            if completed.contains(&part.partition_id) {
                continue;
            }
            let docs_before_part = documents.len();
            match self
                .stream_partition_snapshot(ks, &part, clamped_batch, &mut builder, &mut documents)
                .await?
            {
                SnapshotPartitionOutcome::Done => {
                    completed.insert(part.partition_id);
                }
                SnapshotPartitionOutcome::Split { min_version } => {
                    split_resumes += 1;
                    if split_resumes > max_splits {
                        return Err(ClientError::Timeout {
                            outcome_unknown: false,
                            last_error: "too many partition splits during snapshot_with_handoff"
                                .to_owned(),
                        });
                    }
                    // Discard partial parent docs & cursor segments so covering children each
                    // produce a clean, gap-free snapshot cut and cursor entry.
                    documents.truncate(docs_before_part);
                    builder.remove_partition(&part.partition_id);
                    let fresh = self.refresh_routing(ks, min_version).await?;
                    enqueue_split_children(&fresh, &part, &completed, &mut queue)?;
                }
            }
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
    ) -> Result<SnapshotPartitionOutcome, ClientError> {
        let initial_ep = part
            .preferred_endpoint(None, self.config.zone.as_deref())
            .map_or_else(|| self.pool.primary_endpoint().to_owned(), str::to_owned);
        let mut state = SnapshotPartitionState::new(part, initial_ep, batch_size, None);

        loop {
            let mut stream = match self.open_snapshot_stream(ks, &mut state).await? {
                SnapshotStreamAction::Opened(s) => s,
                SnapshotStreamAction::Retry => continue,
                SnapshotStreamAction::Split { min_version } => {
                    return Ok(SnapshotPartitionOutcome::Split { min_version });
                }
            };
            match self
                .drain_snapshot_stream(ks, &mut stream, &mut state, builder, documents)
                .await?
            {
                DrainOutcome::Done => return Ok(SnapshotPartitionOutcome::Done),
                DrainOutcome::Retry => {}
                DrainOutcome::Split { min_version } => {
                    return Ok(SnapshotPartitionOutcome::Split { min_version });
                }
            }
        }
    }

    async fn open_snapshot_stream(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
    ) -> Result<SnapshotStreamAction, ClientError> {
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
                return Ok(SnapshotStreamAction::Retry);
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
            Ok(Ok(resp)) => Ok(SnapshotStreamAction::Opened(resp.into_inner())),
            Ok(Err(status)) => match self.handle_snapshot_status(ks, state, &status).await? {
                SnapshotStatusOutcome::Retry => Ok(SnapshotStreamAction::Retry),
                SnapshotStatusOutcome::Split { min_version } => {
                    Ok(SnapshotStreamAction::Split { min_version })
                }
            },
            Err(_) => {
                self.handle_snapshot_transport_error(
                    ks,
                    state,
                    "snapshot open timed out".to_owned(),
                    None,
                )
                .await?;
                Ok(SnapshotStreamAction::Retry)
            }
        }
    }

    /// Drains `stream`, returning `DrainOutcome::Done` when `done == true` is received.
    async fn drain_snapshot_stream(
        &self,
        ks: &KeyspaceRef,
        stream: &mut Streaming<v1::SnapshotBatch>,
        state: &mut SnapshotPartitionState,
        builder: &mut SnapshotHandoffBuilder,
        documents: &mut Vec<Document>,
    ) -> Result<DrainOutcome, ClientError> {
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
                        return Ok(DrainOutcome::Done);
                    }
                }
                Ok(Some(Err(status))) => {
                    return match self.handle_snapshot_status(ks, state, &status).await? {
                        SnapshotStatusOutcome::Retry => Ok(DrainOutcome::Retry),
                        SnapshotStatusOutcome::Split { min_version } => {
                            Ok(DrainOutcome::Split { min_version })
                        }
                    };
                }
                Ok(None) => {
                    self.handle_truncated_eof(ks, state).await?;
                    return Ok(DrainOutcome::Retry);
                }
                Err(_) => {
                    self.handle_snapshot_transport_error(
                        ks,
                        state,
                        "snapshot batch timed out".to_owned(),
                        None,
                    )
                    .await?;
                    return Ok(DrainOutcome::Retry);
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
    ) -> Result<SnapshotStatusOutcome, ClientError> {
        if status.code() == tonic::Code::Unauthenticated {
            if self.tokens.can_refresh() && state.consecutive_unauth == 0 {
                state.consecutive_unauth += 1;
                let fresh = self
                    .tokens
                    .refresh_if_matches(state.last_token.as_deref())
                    .await?;
                state.pending_fresh_token = PendingToken::Refreshed(fresh);
                return Ok(SnapshotStatusOutcome::Retry);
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
                self.advance_snapshot_redirect(
                    ks,
                    state,
                    String::new(),
                    Vec::new(),
                    Some(routing_version),
                )
                .await
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                let _ = self.refresh_routing(ks, None).await;
                self.advance_snapshot_redirect(ks, state, owner_node, replica_hints, None)
                    .await
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                self.handle_snapshot_transport_error(ks, state, message, retry_after_ms)
                    .await?;
                Ok(SnapshotStatusOutcome::Retry)
            }
        }
    }

    async fn advance_snapshot_redirect(
        &self,
        ks: &KeyspaceRef,
        state: &mut SnapshotPartitionState,
        owner_node: String,
        replica_hints: Vec<String>,
        min_version: Option<u64>,
    ) -> Result<SnapshotStatusOutcome, ClientError> {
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
                // Partition was sealed & replaced by child partitions mid-snapshot.
                return Ok(SnapshotStatusOutcome::Split { min_version });
            };
            state.endpoint = ep;
        }
        if state.immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
            state.immediate_redirects += 1;
        } else {
            tokio::time::sleep(compute_backoff(state.consecutive_errors, None)).await;
        }
        Ok(SnapshotStatusOutcome::Retry)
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
}

enum DrainOutcome {
    Done,
    Retry,
    Split { min_version: Option<u64> },
}
