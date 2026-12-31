//! Unary RPC executor with live seed failover, per-attempt timeouts, authorization metadata
//! injection, and single-flight `UNAUTHENTICATED` refresh retry.

use std::time::{Duration, Instant};

use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

use crate::auth::validate_bearer_token;
use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::compute_backoff;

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
    RetryNextSeed {
        err: ClientError,
        retry_after_ms: Option<u64>,
        ambiguous_timeout: bool,
    },
    Fatal(ClientError),
}

impl StrataClient {
    /// Executes a unary RPC with live seed failover, bounded transient retry backoff,
    /// per-attempt timeouts clamped to `operation_timeout`, and a single coalesced forced
    /// token refresh if the server rejects the request with `UNAUTHENTICATED`.
    pub(crate) async fn execute_with_auth_retry<T, F, Fut>(
        &self,
        mut op: F,
    ) -> Result<T, ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let max_attempts = self.config.max_attempts.max(1);
        let started = Instant::now();
        let mut attempts = 0_u32;
        let mut last_err = None;
        while attempts < max_attempts {
            let remaining = self
                .config
                .operation_timeout
                .saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            let seeds = self.pool.ordered_seeds();
            let mut retry_after_ms: Option<u64> = None;
            let mut any_non_timeout_retryable = false;
            for seed in &seeds {
                let rem = self
                    .config
                    .operation_timeout
                    .saturating_sub(started.elapsed());
                if attempts >= max_attempts || rem.is_zero() {
                    break;
                }
                attempts = attempts.saturating_add(1);
                match self.execute_unary_on_seed(seed, rem, &mut op).await {
                    SeedAttempt::Ok(val) => {
                        self.pool.mark_seed_healthy(seed);
                        return Ok(val);
                    }
                    SeedAttempt::Fatal(err) => return Err(err),
                    SeedAttempt::RetryNextSeed {
                        err,
                        retry_after_ms: hint_ms,
                        ambiguous_timeout,
                    } => {
                        last_err = Some(err);
                        retry_after_ms = retry_after_ms.max(hint_ms);
                        if !ambiguous_timeout {
                            any_non_timeout_retryable = true;
                        }
                    }
                }
            }
            if !any_non_timeout_retryable || attempts >= max_attempts {
                break;
            }
            let rem = self
                .config
                .operation_timeout
                .saturating_sub(started.elapsed());
            if rem.is_zero() {
                break;
            }
            let delay = compute_backoff(attempts, retry_after_ms).min(rem);
            tokio::time::sleep(delay).await;
        }
        Err(last_err.unwrap_or_else(|| ClientError::Internal {
            message: "no reachable seed endpoints".to_owned(),
        }))
    }

    async fn execute_unary_on_seed<T, F, Fut>(
        &self,
        seed: &str,
        remaining: Duration,
        op: &mut F,
    ) -> SeedAttempt<T>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let chan = match self.pool.channel_for(seed).await {
            Ok(c) => c,
            Err(err) => {
                return SeedAttempt::RetryNextSeed {
                    err,
                    retry_after_ms: None,
                    ambiguous_timeout: false,
                };
            }
        };
        let token = match self.tokens.get_token(false).await {
            Ok(t) => t,
            Err(err) => return SeedAttempt::Fatal(err),
        };
        match self
            .run_timed_attempt(chan.clone(), token.clone(), remaining, op)
            .await
        {
            Ok(val) => SeedAttempt::Ok(val),
            Err(RpcError::Client(err)) => SeedAttempt::Fatal(err),
            Err(RpcError::Status(status))
                if status.code() == tonic::Code::Unauthenticated && self.tokens.can_refresh() =>
            {
                self.retry_unary_after_auth_refresh(chan, token.as_deref(), remaining, op)
                    .await
            }
            Err(RpcError::Status(status)) => classify_seed_status(&status),
        }
    }

    async fn retry_unary_after_auth_refresh<T, F, Fut>(
        &self,
        chan: Channel,
        failed_token: Option<&str>,
        remaining: Duration,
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
        match self.run_timed_attempt(chan, fresh, remaining, op).await {
            Ok(val) => SeedAttempt::Ok(val),
            Err(RpcError::Client(err)) => SeedAttempt::Fatal(err),
            Err(RpcError::Status(status)) => classify_seed_status(&status),
        }
    }

    async fn run_timed_attempt<T, F, Fut>(
        &self,
        chan: Channel,
        token: Option<String>,
        remaining: Duration,
        op: &mut F,
    ) -> Result<T, RpcError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let budget = self.config.attempt_timeout.min(remaining);
        match tokio::time::timeout(budget, op(chan, token)).await {
            Ok(res) => res,
            Err(_) => Err(RpcError::Status(tonic::Status::deadline_exceeded(
                "attempt timed out",
            ))),
        }
    }
}

fn classify_seed_status<T>(status: &tonic::Status) -> SeedAttempt<T> {
    match classify_status(status) {
        WireFailure::Retryable {
            retry_after_ms,
            message,
        } => {
            if status.code() == tonic::Code::DeadlineExceeded {
                SeedAttempt::RetryNextSeed {
                    err: ClientError::Timeout {
                        outcome_unknown: false,
                        last_error: message,
                    },
                    retry_after_ms,
                    ambiguous_timeout: true,
                }
            } else {
                SeedAttempt::RetryNextSeed {
                    err: ClientError::Internal { message },
                    retry_after_ms,
                    ambiguous_timeout: false,
                }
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
