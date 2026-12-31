//! Routed retry, multi-node redirect (`Moved`/`NotOwner`), per-attempt timeout enforcement,
//! and single-flight auth-refresh execution helpers for [`super::StrataClient`].

mod state;

use std::time::{Duration, Instant};

use strata_proto::v1;
use tonic::transport::Channel;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::compute_backoff;
use crate::types::{KeyspaceRef, ReadMode};
use crate::wire::routing_from_proto;

pub(crate) use self::state::PendingToken;
use self::state::{RetryState, RetryTarget, delay_or_redirect};
use super::StrataClient;
pub(crate) use super::unary::{RpcError, authorized_req, map_final_or_internal};

impl StrataClient {
    pub(super) async fn execute_with_retry<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        is_write: bool,
        op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        self.execute_with_retry_routed(ks, None, None, is_write, op)
            .await
    }

    /// Executes an RPC with partition-aware endpoint selection, multi-node `Moved`/`NotOwner`
    /// redirect dialing, 2-failure seed failover, per-attempt timeout enforcement, and one-time
    /// `UNAUTHENTICATED` refresh retry.
    pub(super) async fn execute_with_retry_routed<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        key_hint: Option<&[u8]>,
        read_mode: Option<ReadMode>,
        is_write: bool,
        op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let initial = self.select_initial_endpoint(ks, key_hint, read_mode).await;
        self.execute_with_retry_targeted(ks, key_hint, read_mode, is_write, initial, op)
            .await
    }

    /// Executes a non-idempotent write RPC (such as `DeleteRange`, which has no
    /// `idempotency_key`): retries pre-execution rejections (`Moved`, `NotOwner`,
    /// `Unauthenticated`, `SplitInProgress`, `RetryAfter`), but fails immediately with
    /// `Timeout { outcome_unknown: true }` on ambiguous transport/timeout failures.
    pub(super) async fn execute_non_idempotent_write<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        key_hint: Option<&[u8]>,
        op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let initial = self.select_initial_endpoint(ks, key_hint, None).await;
        let target = RetryTarget {
            ks,
            key_hint,
            partition_hint: None,
            read_mode: None,
            is_write: true,
            idempotent: false,
        };
        self.execute_retry_loop(target, initial, op).await
    }

    /// Executes an RPC targeting a specific `partition_id` with routing lookup, `Moved`/`NotOwner`
    /// redirects, seed failover, per-attempt timeout enforcement, and `UNAUTHENTICATED` refresh.
    pub(super) async fn execute_with_retry_for_partition<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        partition_id: &str,
        is_write: bool,
        op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let initial = self.resolve_partition_endpoint(ks, partition_id).await;
        let target = RetryTarget {
            ks,
            key_hint: None,
            partition_hint: Some(partition_id),
            read_mode: None,
            is_write,
            idempotent: true,
        };
        self.execute_retry_loop(target, initial, op).await
    }

    /// Executes an RPC starting at `initial_endpoint` with full redirect/retry/auth handling.
    pub(super) async fn execute_with_retry_targeted<T, F, Fut>(
        &self,
        ks: &KeyspaceRef,
        key_hint: Option<&[u8]>,
        read_mode: Option<ReadMode>,
        is_write: bool,
        initial_endpoint: String,
        op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let target = RetryTarget {
            ks,
            key_hint,
            partition_hint: None,
            read_mode,
            is_write,
            idempotent: true,
        };
        self.execute_retry_loop(target, initial_endpoint, op).await
    }

    async fn execute_retry_loop<T, F, Fut>(
        &self,
        target: RetryTarget<'_>,
        initial_endpoint: String,
        mut op: F,
    ) -> Result<(T, u32), ClientError>
    where
        F: FnMut(Channel, Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<T, RpcError>>,
    {
        let start = Instant::now();
        let deadline = self.operation_deadline(target.is_write);
        let mut state = RetryState {
            target_endpoint: initial_endpoint,
            ..RetryState::default()
        };

        while self.can_attempt(&state, start, deadline) {
            state.attempts += 1;
            let token = self.next_attempt_token(&mut state).await?;
            let remaining = deadline.saturating_sub(start.elapsed());
            let chan = match self.pool.channel_for(&state.target_endpoint).await {
                Ok(c) => c,
                Err(err) => {
                    self.handle_transport_failure(
                        &target,
                        err.to_string(),
                        None,
                        false,
                        &mut state,
                        remaining,
                    )
                    .await;
                    continue;
                }
            };
            let budget = self
                .config
                .attempt_timeout
                .min(remaining.max(Duration::from_millis(1)));
            match tokio::time::timeout(budget, op(chan, token.clone())).await {
                Ok(Ok(val)) => {
                    self.record_endpoint_success(&state.target_endpoint).await;
                    return Ok((val, state.attempts));
                }
                Ok(Err(RpcError::Client(err))) => return Err(err),
                Ok(Err(RpcError::Status(status))) => {
                    let rem = deadline.saturating_sub(start.elapsed());
                    self.handle_attempt_status(&target, &status, token.as_deref(), &mut state, rem)
                        .await?;
                }
                Err(_) => {
                    if !target.idempotent {
                        return Err(ClientError::Timeout {
                            outcome_unknown: true,
                            last_error: "non-idempotent write attempt timed out".to_owned(),
                        });
                    }
                    let rem = deadline.saturating_sub(start.elapsed());
                    self.handle_transport_failure(
                        &target,
                        "attempt timed out".to_owned(),
                        None,
                        target.is_write,
                        &mut state,
                        rem,
                    )
                    .await;
                }
            }
        }
        Err(ClientError::Timeout {
            outcome_unknown: target.is_write && state.ambiguous_write,
            last_error: state.last_error,
        })
    }

    fn operation_deadline(&self, is_write: bool) -> Duration {
        if is_write {
            self.config
                .operation_timeout
                .min(self.config.write_retry_window)
        } else {
            self.config.operation_timeout
        }
    }

    fn can_attempt(&self, state: &RetryState, start: Instant, deadline: Duration) -> bool {
        (state.attempts < self.config.max_attempts || state.pending_token.is_refreshed())
            && start.elapsed() < deadline
    }

    async fn next_attempt_token(
        &self,
        state: &mut RetryState,
    ) -> Result<Option<String>, ClientError> {
        match std::mem::take(&mut state.pending_token) {
            PendingToken::Refreshed(tok) => Ok(tok),
            PendingToken::Fetch => self.tokens.get_token(false).await,
        }
    }

    pub(crate) async fn record_endpoint_success(&self, endpoint: &str) {
        self.routing.write().await.record_node_success(endpoint);
        self.pool.mark_seed_healthy(endpoint);
    }

    pub(crate) async fn apply_moved_routing(
        &self,
        ks: &KeyspaceRef,
        routing_version: u64,
        partitions: Vec<v1::PartitionRoute>,
    ) {
        let table = routing_from_proto(v1::GetRoutingResponse {
            routing_version,
            unchanged: false,
            partitions,
        });
        if table.partitions.is_empty() {
            let _ = self.refresh_routing(ks, Some(routing_version)).await;
        } else {
            self.routing.write().await.update(ks.clone(), table);
        }
    }

    pub(crate) async fn lookup_partition_endpoint(
        &self,
        ks: &KeyspaceRef,
        partition_id: &str,
    ) -> Option<String> {
        self.routing
            .read()
            .await
            .get(ks)
            .and_then(|t| t.endpoint_for_partition(partition_id, self.config.zone.as_deref()))
            .map(str::to_owned)
    }

    pub(crate) async fn resolve_partition_endpoint(
        &self,
        ks: &KeyspaceRef,
        partition_id: &str,
    ) -> String {
        if let Some(ep) = self.lookup_partition_endpoint(ks, partition_id).await {
            return ep;
        }
        self.pool.primary_endpoint().to_owned()
    }

    async fn select_initial_endpoint(
        &self,
        ks: &KeyspaceRef,
        key_hint: Option<&[u8]>,
        read_mode: Option<ReadMode>,
    ) -> String {
        if let Some(key) = key_hint
            && let Some(ep) = self
                .routing
                .read()
                .await
                .get(ks)
                .and_then(|t| t.select_endpoint(key, read_mode, self.config.zone.as_deref()))
                .map(str::to_owned)
        {
            return ep;
        }
        self.pool.primary_endpoint().to_owned()
    }

    async fn select_target_endpoint(&self, target: &RetryTarget<'_>) -> String {
        if let Some(pid) = target.partition_hint {
            return self.resolve_partition_endpoint(target.ks, pid).await;
        }
        self.select_initial_endpoint(target.ks, target.key_hint, target.read_mode)
            .await
    }

    async fn select_owner_fallback(&self, target: &RetryTarget<'_>, current: String) -> String {
        if let Some(pid) = target.partition_hint {
            return self.resolve_partition_endpoint(target.ks, pid).await;
        }
        if let Some(key) = target.key_hint
            && let Some(owner) = self
                .routing
                .read()
                .await
                .get(target.ks)
                .and_then(|t| t.select_endpoint(key, None, self.config.zone.as_deref()))
                .map(str::to_owned)
        {
            return owner;
        }
        current
    }

    async fn handle_attempt_status(
        &self,
        target: &RetryTarget<'_>,
        status: &tonic::Status,
        used_token: Option<&str>,
        state: &mut RetryState,
        remaining: Duration,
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
        if let Some(err) = self
            .handle_retry_failure(target, status, state, remaining)
            .await
        {
            return Err(err);
        }
        Ok(())
    }

    async fn handle_retry_failure(
        &self,
        target: &RetryTarget<'_>,
        status: &tonic::Status,
        state: &mut RetryState,
        remaining: Duration,
    ) -> Option<ClientError> {
        match classify_status(status) {
            WireFailure::Final(err) => Some(err),
            WireFailure::Moved {
                routing_version,
                partitions,
            } => {
                let prev_ep = state.target_endpoint.clone();
                status.message().clone_into(&mut state.last_error);
                self.apply_moved_routing(target.ks, routing_version, partitions)
                    .await;
                let next_ep = self.select_target_endpoint(target).await;
                state.target_endpoint =
                    if target.read_mode == Some(ReadMode::Eventual) && next_ep == prev_ep {
                        self.select_owner_fallback(target, next_ep).await
                    } else {
                        next_ep
                    };
                delay_or_redirect(state.attempts, &mut state.immediate_redirects, remaining).await;
                None
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                let prev_ep = state.target_endpoint.clone();
                status.message().clone_into(&mut state.last_error);
                let _ = self.refresh_routing(target.ks, None).await;
                let next_ep = self
                    .pick_not_owner_endpoint(target, owner_node, replica_hints)
                    .await;
                state.target_endpoint =
                    if target.read_mode == Some(ReadMode::Eventual) && next_ep == prev_ep {
                        self.select_owner_fallback(target, next_ep).await
                    } else {
                        next_ep
                    };
                delay_or_redirect(state.attempts, &mut state.immediate_redirects, remaining).await;
                None
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                // Non-idempotent writes (`DeleteRange`) may retry explicit pre-execution
                // throttling (`retry_after_ms.is_some()` / SplitInProgress / Backpressure),
                // but must fail closed with `outcome_unknown = true` on ambiguous transport errors.
                if !target.idempotent && retry_after_ms.is_none() {
                    return Some(ClientError::Timeout {
                        outcome_unknown: true,
                        last_error: message,
                    });
                }
                self.handle_transport_failure(
                    target,
                    message,
                    retry_after_ms,
                    target.is_write,
                    state,
                    remaining,
                )
                .await;
                None
            }
        }
    }

    async fn pick_not_owner_endpoint(
        &self,
        target: &RetryTarget<'_>,
        owner_node: String,
        replica_hints: Vec<String>,
    ) -> String {
        if !owner_node.is_empty() {
            return owner_node;
        }
        if let Some(hint) = replica_hints.into_iter().find(|s| !s.is_empty()) {
            return hint;
        }
        self.select_target_endpoint(target).await
    }

    async fn handle_transport_failure(
        &self,
        target: &RetryTarget<'_>,
        message: String,
        retry_after_ms: Option<u64>,
        mark_ambiguous: bool,
        state: &mut RetryState,
        remaining: Duration,
    ) {
        state.ambiguous_write |= mark_ambiguous;
        state.last_error = message;
        let should_refresh = self
            .routing
            .write()
            .await
            .record_node_failure(&state.target_endpoint);
        if should_refresh {
            let _ = self.refresh_routing(target.ks, None).await;
            let refreshed = self.select_target_endpoint(target).await;
            let has_route_hint = target.key_hint.is_some() || target.partition_hint.is_some();
            if refreshed != state.target_endpoint && has_route_hint {
                state.target_endpoint = refreshed;
            } else if let Some(alt) = self.pool.alternate_seed(&state.target_endpoint) {
                state.target_endpoint = alt;
            }
        }
        let delay = compute_backoff(state.attempts, retry_after_ms).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}
