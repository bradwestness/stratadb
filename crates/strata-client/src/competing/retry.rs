//! Redirect, JWT refresh, alternate-seed failover, and drain-interruptible backoff helpers
//! for [`super::worker`] (`StrataFeed::Consume`).

use crate::client::retry::PendingToken;
use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, compute_backoff};

use super::worker::{PartitionCmd, WorkerState};

const MAX_CONSECUTIVE_UNAUTH_REOPENS: u32 = 1;

pub(super) async fn handle_status_retry(
    state: &mut WorkerState,
    status: &tonic::Status,
) -> Result<(), ClientError> {
    if status.code() == tonic::Code::Unauthenticated {
        return handle_unauthenticated(state, status).await;
    }
    match classify_status(status) {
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

async fn handle_redirect(
    state: &mut WorkerState,
    owner_node: String,
    replica_hints: Vec<String>,
) -> Result<(), ClientError> {
    let routed = state
        .params
        .client
        .lookup_partition_endpoint(&state.params.ks, &state.params.partition_id)
        .await;
    if let Some(ep) = routed.as_deref().filter(|ep| *ep != state.endpoint) {
        ep.clone_into(&mut state.endpoint);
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
        sleep_backoff_interruptible(state, None).await?;
    }
    Ok(())
}

pub(super) async fn handle_transport_retry(
    state: &mut WorkerState,
    message: String,
    retry_after_ms: Option<u64>,
) -> Result<(), ClientError> {
    if state
        .params
        .client
        .record_feed_node_failure(&state.endpoint)
        .await
    {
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
    sleep_backoff_interruptible(state, retry_after_ms)
        .await
        .map_err(|_| ClientError::Internal { message })
}

async fn sleep_backoff_interruptible(
    state: &mut WorkerState,
    retry_after_ms: Option<u64>,
) -> Result<(), ClientError> {
    state.consecutive_errors += 1;
    let max_attempts = state.params.client.config().max_attempts.max(1);
    if state.consecutive_errors > max_attempts {
        return Err(ClientError::Internal {
            message: format!("consume stream exhausted {max_attempts} retries"),
        });
    }
    let delay = compute_backoff(state.consecutive_errors, retry_after_ms);
    tokio::select! {
        biased;
        () = state.params.event_tx.closed() => {
            state.draining = true;
        }
        cmd = state.params.cmd_rx.recv() => {
            if matches!(cmd, None | Some(PartitionCmd::Drain)) {
                state.draining = true;
            }
        }
        () = tokio::time::sleep(delay) => {}
    }
    Ok(())
}
