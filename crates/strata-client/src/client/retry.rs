//! Retry, redirect, authorization metadata, and single-flight auth-refresh execution helpers
//! for [`super::StrataClient`].

use std::time::Instant;

use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::auth::validate_bearer_token;
use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, compute_backoff};
use crate::types::KeyspaceRef;

use super::StrataClient;

/// Internal error produced by RPC closures, separating local validation errors from gRPC statuses.
pub(super) enum RpcError {
    Status(tonic::Status),
    Client(ClientError),
}

impl From<tonic::Status> for RpcError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(status)
    }
}

impl From<ClientError> for RpcError {
    fn from(err: ClientError) -> Self {
        Self::Client(err)
    }
}

#[derive(Default)]
enum PendingToken {
    #[default]
    Fetch,
    Refreshed(Option<String>),
}

impl PendingToken {
    const fn is_refreshed(&self) -> bool {
        matches!(self, Self::Refreshed(_))
    }
}

#[derive(Default)]
struct RetryState {
    attempts: u32,
    immediate_redirects: u32,
    auth_refreshed: bool,
    ambiguous_write: bool,
    pending_token: PendingToken,
    last_error: String,
}

impl StrataClient {
    /// Executes an RPC once, retrying a single time after a coalesced forced token refresh
    /// if the server rejects the request with `UNAUTHENTICATED`.
    pub(super) async fn execute_with_auth_retry<T, F, Fut>(
        &self,
        mut op: F,
    ) -> Result<T, ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let token = self.tokens.get_token(false).await?;
        match op(self.channel.clone(), token.clone()).await {
            Ok(val) => Ok(val),
            Err(RpcError::Client(err)) => Err(err),
            Err(RpcError::Status(status))
                if status.code() == tonic::Code::Unauthenticated && self.tokens.can_refresh() =>
            {
                let fresh = self.tokens.refresh_if_matches(token.as_deref()).await?;
                match op(self.channel.clone(), fresh).await {
                    Ok(val) => Ok(val),
                    Err(RpcError::Client(err)) => Err(err),
                    Err(RpcError::Status(s)) => Err(map_final_or_internal(&s)),
                }
            }
            Err(RpcError::Status(status)) => Err(map_final_or_internal(&status)),
        }
    }

    pub(super) async fn execute_with_retry<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        is_write: bool,
        mut op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let start = Instant::now();
        let deadline = if is_write {
            self.config
                .operation_timeout
                .min(self.config.write_retry_window)
        } else {
            self.config.operation_timeout
        };
        let mut state = RetryState::default();

        while (state.attempts < self.config.max_attempts || state.pending_token.is_refreshed())
            && start.elapsed() < deadline
        {
            state.attempts += 1;
            let token = match std::mem::take(&mut state.pending_token) {
                PendingToken::Refreshed(tok) => tok,
                PendingToken::Fetch => self.tokens.get_token(false).await?,
            };
            match op(self.channel.clone(), token.clone()).await {
                Ok(val) => {
                    self.routing
                        .write()
                        .await
                        .record_node_success(&self.config.endpoint);
                    return Ok((val, state.attempts));
                }
                Err(RpcError::Client(err)) => return Err(err),
                Err(RpcError::Status(status)) => {
                    self.handle_attempt_status(ks, is_write, &status, token.as_deref(), &mut state)
                        .await?;
                }
            }
        }
        Err(ClientError::Timeout {
            outcome_unknown: is_write && state.ambiguous_write,
            last_error: state.last_error,
        })
    }

    async fn handle_attempt_status(
        &self,
        ks: &KeyspaceRef,
        is_write: bool,
        status: &tonic::Status,
        used_token: Option<&str>,
        state: &mut RetryState,
    ) -> Result<(), ClientError> {
        if status.code() == tonic::Code::Unauthenticated
            && self.tokens.can_refresh()
            && !state.auth_refreshed
        {
            state.auth_refreshed = true;
            status.message().clone_into(&mut state.last_error);
            let fresh = self.tokens.refresh_if_matches(used_token).await?;
            state.pending_token = PendingToken::Refreshed(fresh);
            return Ok(());
        }
        if let Some(err) = self.handle_retry_failure(ks, is_write, status, state).await {
            return Err(err);
        }
        Ok(())
    }

    async fn handle_retry_failure(
        &self,
        ks: &KeyspaceRef,
        is_write: bool,
        status: &tonic::Status,
        state: &mut RetryState,
    ) -> Option<ClientError> {
        match classify_status(status) {
            WireFailure::Final(err) => Some(err),
            WireFailure::Moved { routing_version } => {
                status.message().clone_into(&mut state.last_error);
                let _ = self.refresh_routing(ks, Some(routing_version)).await;
                self.delay_or_redirect(state.attempts, &mut state.immediate_redirects)
                    .await;
                None
            }
            WireFailure::NotOwner => {
                status.message().clone_into(&mut state.last_error);
                let _ = self.refresh_routing(ks, None).await;
                self.delay_or_redirect(state.attempts, &mut state.immediate_redirects)
                    .await;
                None
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                state.ambiguous_write |= is_write;
                state.last_error = message;
                let should_refresh = self
                    .routing
                    .write()
                    .await
                    .record_node_failure(&self.config.endpoint);
                if should_refresh {
                    let _ = self.refresh_routing(ks, None).await;
                }
                tokio::time::sleep(compute_backoff(state.attempts, retry_after_ms)).await;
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

pub(super) fn authorized_req<T>(msg: T, token: Option<&str>) -> Result<Request<T>, ClientError> {
    let mut req = Request::new(msg);
    if let Some(tok) = token {
        validate_bearer_token(tok)?;
        let val = MetadataValue::try_from(format!("Bearer {tok}")).map_err(|_| {
            ClientError::Unauthenticated {
                message: "bearer token cannot be encoded as authorization metadata".to_owned(),
            }
        })?;
        req.metadata_mut().insert("authorization", val);
    }
    Ok(req)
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
