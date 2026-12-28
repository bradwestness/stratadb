//! Unary RPC executor with live seed failover, per-attempt timeouts, authorization metadata
//! injection, and single-flight `UNAUTHENTICATED` refresh retry.

use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::auth::validate_bearer_token;
use crate::error::{ClientError, WireFailure, classify_status};

use super::StrataClient;

/// Internal error produced by RPC closures, separating local validation errors from gRPC statuses.
pub(crate) enum RpcError {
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

enum SeedAttempt<T> {
    Ok(T),
    RetryNextSeed(ClientError),
    Fatal(ClientError),
}

impl StrataClient {
    /// Executes a unary RPC with live seed failover on transport/timeout failures and a single
    /// coalesced forced token refresh if the server rejects the request with `UNAUTHENTICATED`.
    pub(crate) async fn execute_with_auth_retry<T, F, Fut>(
        &self,
        mut op: F,
    ) -> Result<T, ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let seeds = self.pool.ordered_seeds();
        let mut last_err = None;
        for seed in &seeds {
            match self.execute_unary_on_seed(seed, &mut op).await {
                SeedAttempt::Ok(val) => {
                    self.pool.mark_seed_healthy(seed);
                    return Ok(val);
                }
                SeedAttempt::Fatal(err) => return Err(err),
                SeedAttempt::RetryNextSeed(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| ClientError::Internal {
            message: "no reachable seed endpoints".to_owned(),
        }))
    }

    async fn execute_unary_on_seed<T, F, Fut>(&self, seed: &str, op: &mut F) -> SeedAttempt<T>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let chan = match self.pool.channel_for(seed).await {
            Ok(c) => c,
            Err(err) => return SeedAttempt::RetryNextSeed(err),
        };
        let token = match self.tokens.get_token(false).await {
            Ok(t) => t,
            Err(err) => return SeedAttempt::Fatal(err),
        };
        match self
            .run_timed_attempt(chan.clone(), token.clone(), op)
            .await
        {
            Ok(val) => SeedAttempt::Ok(val),
            Err(RpcError::Client(err)) => SeedAttempt::Fatal(err),
            Err(RpcError::Status(status))
                if status.code() == tonic::Code::Unauthenticated && self.tokens.can_refresh() =>
            {
                self.retry_unary_after_auth_refresh(chan, token.as_deref(), op)
                    .await
            }
            Err(RpcError::Status(status)) => classify_seed_status(&status),
        }
    }

    async fn retry_unary_after_auth_refresh<T, F, Fut>(
        &self,
        chan: Channel,
        failed_token: Option<&str>,
        op: &mut F,
    ) -> SeedAttempt<T>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let fresh = match self.tokens.refresh_if_matches(failed_token).await {
            Ok(t) => t,
            Err(err) => return SeedAttempt::Fatal(err),
        };
        match self.run_timed_attempt(chan, fresh, op).await {
            Ok(val) => SeedAttempt::Ok(val),
            Err(RpcError::Client(err)) => SeedAttempt::Fatal(err),
            Err(RpcError::Status(status)) => classify_seed_status(&status),
        }
    }

    async fn run_timed_attempt<T, F, Fut>(
        &self,
        chan: Channel,
        token: Option<String>,
        op: &mut F,
    ) -> Result<T, RpcError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        match tokio::time::timeout(self.config.attempt_timeout, op(chan, token)).await {
            Ok(res) => res,
            Err(_) => Err(RpcError::Status(tonic::Status::deadline_exceeded(
                "attempt timed out",
            ))),
        }
    }
}

fn classify_seed_status<T>(status: &tonic::Status) -> SeedAttempt<T> {
    match classify_status(status) {
        WireFailure::Retryable { message, .. } => {
            if status.code() == tonic::Code::DeadlineExceeded {
                SeedAttempt::RetryNextSeed(ClientError::Timeout {
                    outcome_unknown: false,
                    last_error: message,
                })
            } else {
                SeedAttempt::RetryNextSeed(ClientError::Internal { message })
            }
        }
        WireFailure::Final(err) => SeedAttempt::Fatal(err),
        WireFailure::Moved { .. } | WireFailure::NotOwner { .. } => {
            SeedAttempt::Fatal(ClientError::Internal {
                message: status.message().to_owned(),
            })
        }
    }
}

pub(crate) fn authorized_req<T>(msg: T, token: Option<&str>) -> Result<Request<T>, ClientError> {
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

pub(crate) fn map_final_or_internal(status: &tonic::Status) -> ClientError {
    match classify_status(status) {
        WireFailure::Final(err) => err,
        WireFailure::Retryable { message, .. } => ClientError::Internal { message },
        WireFailure::Moved { .. } | WireFailure::NotOwner { .. } => ClientError::Internal {
            message: status.message().to_owned(),
        },
    }
}
