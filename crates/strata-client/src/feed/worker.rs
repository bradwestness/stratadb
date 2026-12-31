//! Per-partition background `Subscribe` worker handling partition-aware endpoint routing,
//! `NotOwner`/`Moved` redirects, bounded `UNAUTHENTICATED` (`AC-06`) and `PositionExpired`
//! reopen retries, and mid-batch replay deduplication without data loss.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use strata_proto::v1;
use strata_proto::v1::strata_feed_client::StrataFeedClient;
use tokio::sync::mpsc;
use tonic::Streaming;

use crate::client::StrataClient;
use crate::client::retry::{PendingToken, authorized_req, map_final_or_internal};
use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, compute_backoff};
use crate::types::KeyspaceRef;
use crate::wire::ks_to_proto;

use super::OnPositionExpired;
use super::replay::{BatchReplayTracker, PartitionStartSpec};

/// Maximum consecutive mid-stream `UNAUTHENTICATED` reopens without receiving a valid item.
const MAX_CONSECUTIVE_UNAUTH_REOPENS: u32 = 1;

/// Maximum consecutive `PositionExpired` restarts without receiving a valid item.
const MAX_CONSECUTIVE_EXPIRED_RESTARTS: u32 = 3;

pub(super) enum WorkerMsg {
    Item(v1::SubscribeItem),
    PartitionReset { partition_id: String },
    Closed { partition_id: String },
    Error { error: ClientError },
}

pub(super) struct WorkerParams {
    pub(super) client: StrataClient,
    pub(super) ks: KeyspaceRef,
    pub(super) consumer_group: String,
    pub(super) partition_id: String,
    pub(super) initial_endpoint: Option<String>,
    pub(super) start_spec: PartitionStartSpec,
    pub(super) on_expired: OnPositionExpired,
    pub(super) max_batch_size: u32,
    pub(super) tx: mpsc::Sender<WorkerMsg>,
    pub(super) open_attempts: Arc<AtomicU32>,
}

struct WorkerState {
    params: WorkerParams,
    endpoint: String,
    tracker: BatchReplayTracker,
    last_token: Option<String>,
    pending_fresh_token: PendingToken,
    consecutive_unauth: u32,
    consecutive_expired: u32,
    consecutive_errors: u32,
    immediate_redirects: u32,
}

impl WorkerState {
    fn reset_progress(&mut self) {
        self.consecutive_unauth = 0;
        self.consecutive_expired = 0;
        self.consecutive_errors = 0;
        self.immediate_redirects = 0;
    }
}

pub(super) async fn run_partition_worker(params: WorkerParams) {
    let endpoint = match params.initial_endpoint.clone() {
        Some(ep) if !ep.is_empty() => ep,
        _ => {
            params
                .client
                .resolve_partition_endpoint(&params.ks, &params.partition_id)
                .await
        }
    };
    let tracker = BatchReplayTracker::from_start(&params.start_spec);
    let mut state = WorkerState {
        params,
        endpoint,
        tracker,
        last_token: None,
        pending_fresh_token: PendingToken::Fetch,
        consecutive_unauth: 0,
        consecutive_expired: 0,
        consecutive_errors: 0,
        immediate_redirects: 0,
    };

    if let Err(error) = drive_worker(&mut state).await {
        let _ = state.params.tx.send(WorkerMsg::Error { error }).await;
    }
}

async fn drive_worker(state: &mut WorkerState) -> Result<(), ClientError> {
    loop {
        if state.params.tx.is_closed() {
            return Ok(());
        }
        let Some(mut stream) = open_stream(state).await? else {
            continue;
        };
        if drain_stream(state, &mut stream).await? {
            let _ = state
                .params
                .tx
                .send(WorkerMsg::Closed {
                    partition_id: state.params.partition_id.clone(),
                })
                .await;
            return Ok(());
        }
        state.tracker.prepare_reopen();
    }
}

async fn open_stream(
    state: &mut WorkerState,
) -> Result<Option<Streaming<v1::SubscribeItem>>, ClientError> {
    let token = match std::mem::take(&mut state.pending_fresh_token) {
        PendingToken::Refreshed(tok) => tok,
        PendingToken::Fetch => state.params.client.tokens.get_token(false).await?,
    };
    state.last_token.clone_from(&token);
    let chan = match state
        .params
        .client
        .channel_for_endpoint(&state.endpoint)
        .await
    {
        Ok(c) => c,
        Err(err) => {
            handle_transport_retry(state, err.to_string(), None).await?;
            return Ok(None);
        }
    };
    let req = v1::SubscribeRequest {
        keyspace: Some(ks_to_proto(&state.params.ks)),
        consumer_group: state.params.consumer_group.clone(),
        partition_id: state.params.partition_id.clone(),
        start_from: Some(
            state
                .tracker
                .build_start_from(&state.params.partition_id, &state.params.start_spec),
        ),
        max_batch_size: state.params.max_batch_size,
    };
    let auth_req = authorized_req(req, token.as_deref())?;
    state.params.open_attempts.fetch_add(1, Ordering::Relaxed);
    let mut feed = StrataFeedClient::new(chan);
    let timeout = state.params.client.config().attempt_timeout;
    match tokio::time::timeout(timeout, feed.subscribe(auth_req)).await {
        Ok(Ok(resp)) => Ok(Some(resp.into_inner())),
        Ok(Err(status)) => {
            handle_stream_status(state, &status).await?;
            Ok(None)
        }
        Err(_) => {
            handle_transport_retry(state, "subscribe open timed out".to_owned(), None).await?;
            Ok(None)
        }
    }
}

/// Drains `stream`, returning `Ok(true)` if the partition stream completed (`Sealed` or clean EOF)
/// and `Ok(false)` when it should be reopened.
async fn drain_stream(
    state: &mut WorkerState,
    stream: &mut Streaming<v1::SubscribeItem>,
) -> Result<bool, ClientError> {
    loop {
        let msg = tokio::select! {
            biased;
            () = state.params.tx.closed() => return Ok(true),
            res = stream.message() => res,
        };
        match msg {
            Ok(Some(item)) => {
                state.reset_progress();
                state
                    .params
                    .client
                    .record_endpoint_success(&state.endpoint)
                    .await;
                let is_sealed = matches!(
                    item.item.as_ref(),
                    Some(v1::subscribe_item::Item::Sealed(_))
                );
                if state.tracker.accept_item(&item)
                    && state.params.tx.send(WorkerMsg::Item(item)).await.is_err()
                {
                    return Ok(true);
                }
                if is_sealed {
                    return Ok(true);
                }
            }
            Ok(None) => return Ok(true),
            Err(status) => {
                handle_stream_status(state, &status).await?;
                return Ok(false);
            }
        }
    }
}

async fn handle_stream_status(
    state: &mut WorkerState,
    status: &tonic::Status,
) -> Result<(), ClientError> {
    if status.code() == tonic::Code::Unauthenticated {
        return handle_unauthenticated(state, status).await;
    }
    match classify_status(status) {
        WireFailure::Final(ClientError::PositionExpired { earliest_available }) => {
            handle_position_expired(state, earliest_available).await
        }
        WireFailure::Final(err) => Err(err),
        WireFailure::Moved {
            routing_version,
            partitions,
        } => {
            state
                .params
                .client
                .apply_moved_routing(&state.params.ks, routing_version, partitions)
                .await;
            handle_redirect(state, String::new(), Vec::new()).await
        }
        WireFailure::NotOwner {
            owner_node,
            replica_hints,
        } => {
            let _ = state
                .params
                .client
                .refresh_routing(&state.params.ks, None)
                .await;
            handle_redirect(state, owner_node, replica_hints).await
        }
        WireFailure::Retryable {
            retry_after_ms,
            message,
        } => handle_transport_retry(state, message, retry_after_ms).await,
    }
}

async fn handle_unauthenticated(
    state: &mut WorkerState,
    status: &tonic::Status,
) -> Result<(), ClientError> {
    if !state.params.client.tokens.can_refresh()
        || state.consecutive_unauth >= MAX_CONSECUTIVE_UNAUTH_REOPENS
    {
        return Err(ClientError::Unauthenticated {
            message: status.message().to_owned(),
        });
    }
    state.consecutive_unauth += 1;
    let fresh = state
        .params
        .client
        .tokens
        .refresh_if_matches(state.last_token.as_deref())
        .await?;
    state.pending_fresh_token = PendingToken::Refreshed(fresh);
    Ok(())
}

async fn handle_position_expired(
    state: &mut WorkerState,
    earliest_available: u64,
) -> Result<(), ClientError> {
    let next_spec = match state.params.on_expired {
        OnPositionExpired::Stop => {
            return Err(ClientError::PositionExpired { earliest_available });
        }
        OnPositionExpired::RestartFromEarliest => {
            tracing::warn!(
                keyspace = %state.params.ks.keyspace,
                partition_id = %state.params.partition_id,
                earliest_available,
                "strata.client.feed.position_expired_restarts (RestartFromEarliest)"
            );
            if earliest_available > 0 {
                PartitionStartSpec::Cursor {
                    position: earliest_available.saturating_sub(1),
                    epoch: 0,
                }
            } else {
                PartitionStartSpec::Beginning
            }
        }
        OnPositionExpired::RestartFromNow => {
            tracing::warn!(
                keyspace = %state.params.ks.keyspace,
                partition_id = %state.params.partition_id,
                earliest_available,
                "strata.client.feed.position_expired_restarts (RestartFromNow)"
            );
            PartitionStartSpec::Now
        }
    };
    state.consecutive_expired += 1;
    if state.consecutive_expired > MAX_CONSECUTIVE_EXPIRED_RESTARTS {
        return Err(ClientError::PositionExpired { earliest_available });
    }
    state.tracker = BatchReplayTracker::from_start(&next_spec);
    state.params.start_spec = next_spec;
    let _ = state
        .params
        .tx
        .send(WorkerMsg::PartitionReset {
            partition_id: state.params.partition_id.clone(),
        })
        .await;
    tokio::time::sleep(compute_backoff(state.consecutive_expired, None)).await;
    Ok(())
}

async fn handle_redirect(
    state: &mut WorkerState,
    owner_node: String,
    replica_hints: Vec<String>,
) -> Result<(), ClientError> {
    state.consecutive_errors += 1;
    let cap = state.params.client.config().max_attempts.max(1);
    if state.consecutive_errors > cap {
        return Err(ClientError::Internal {
            message: format!(
                "subscribe redirect limit exceeded for partition {:?}",
                state.params.partition_id
            ),
        });
    }
    let routed = state
        .params
        .client
        .lookup_partition_endpoint(&state.params.ks, &state.params.partition_id)
        .await;
    if let Some(ep) = routed.as_ref().filter(|ep| *ep != &state.endpoint) {
        state.endpoint.clone_from(ep);
    } else if !owner_node.is_empty() && owner_node.contains(':') {
        state.endpoint = owner_node;
    } else if let Some(hint) = replica_hints
        .into_iter()
        .find(|s| !s.is_empty() && s.contains(':'))
    {
        state.endpoint = hint;
    } else if let Some(ep) = routed {
        state.endpoint = ep;
    } else if !owner_node.is_empty() {
        state.endpoint = owner_node;
    }
    if state.immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
        state.immediate_redirects += 1;
    } else {
        tokio::time::sleep(compute_backoff(state.consecutive_errors, None)).await;
    }
    Ok(())
}

async fn handle_transport_retry(
    state: &mut WorkerState,
    message: String,
    retry_after_ms: Option<u64>,
) -> Result<(), ClientError> {
    state.consecutive_errors += 1;
    let cap = state.params.client.config().max_attempts.max(1);
    if state.consecutive_errors > cap {
        return Err(map_final_or_internal(&tonic::Status::unavailable(message)));
    }
    let should_refresh = state
        .params
        .client
        .record_feed_node_failure(&state.endpoint)
        .await;
    if should_refresh {
        let _ = state
            .params
            .client
            .refresh_routing(&state.params.ks, None)
            .await;
        let refreshed = state
            .params
            .client
            .resolve_partition_endpoint(&state.params.ks, &state.params.partition_id)
            .await;
        if refreshed != state.endpoint {
            state.endpoint = refreshed;
        } else if let Some(alt) = state.params.client.pool.alternate_seed(&state.endpoint) {
            state.endpoint = alt;
        }
    }
    tokio::time::sleep(compute_backoff(state.consecutive_errors, retry_after_ms)).await;
    Ok(())
}
