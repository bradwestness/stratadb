//! Multi-partition scatter-merge execution for [`super::StrataClient::aggregate`].

use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_keys::{KeyPattern, RangePlan, plan_pattern};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{MAX_IMMEDIATE_REDIRECTS, PartitionRouteEntry, compute_backoff};
use crate::types::{KeyspaceRef, ReadMode};

use super::StrataClient;
use super::aggregate_merge::AggregateMerger;
use super::query_ext::{
    AggregateOp, AggregateOptions, AggregateResult, build_aggregate_request,
    decode_aggregate_response,
};
use super::retry::{PendingToken, RpcError, authorized_req};

struct AggregateAttemptState {
    endpoint: String,
    attempts: u32,
    immediate_redirects: u32,
    auth_refreshed: bool,
    pending_fresh: PendingToken,
    last_error: String,
}

#[derive(Clone, Copy)]
enum AggregateTarget<'a> {
    Single {
        start_key: &'a [u8],
        end_key: Option<&'a [u8]>,
    },
    Partition {
        part: &'a PartitionRouteEntry,
    },
}

#[derive(Clone, Copy)]
struct AggregateCallCtx<'a> {
    ks: &'a KeyspaceRef,
    target: AggregateTarget<'a>,
    consistency: Option<ReadMode>,
}

enum AggregateCallOutcome {
    Done(v1::AggregateResponse),
    SwitchToMulti(Vec<PartitionRouteEntry>),
    PartitionMoved,
}

enum StatusDecision {
    Retry,
    SwitchToMulti(Vec<PartitionRouteEntry>),
    PartitionMoved,
}

impl StrataClient {
    /// Executes `Aggregate` on a single partition when possible and automatically fans out and
    /// merges partial buckets across overlapping partitions on multi-node partitioned keyspaces.
    pub(super) async fn execute_aggregate(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: AggregateOptions,
    ) -> Result<AggregateResult, ClientError> {
        let metric_ops: Vec<(String, AggregateOp)> = options
            .metrics
            .iter()
            .map(|m| (m.alias.clone(), m.op))
            .collect();
        let consistency = options.consistency;
        let req_proto = build_aggregate_request(ks, pattern, options)?;
        let (start_key, end_key) = pattern_aggregate_bounds(pattern)?;
        let cached = self
            .overlapping_aggregate_partitions(ks, &start_key, end_key.as_deref())
            .await;
        if cached.len() > 1 {
            return self
                .aggregate_across_partitions(
                    ks,
                    &req_proto,
                    &metric_ops,
                    consistency,
                    (&start_key, end_key.as_deref()),
                    cached,
                )
                .await;
        }
        let call = AggregateCallCtx {
            ks,
            target: AggregateTarget::Single {
                start_key: &start_key,
                end_key: end_key.as_deref(),
            },
            consistency,
        };
        match self.run_aggregate_call(call, &req_proto).await? {
            AggregateCallOutcome::Done(resp) => Ok(decode_aggregate_response(resp)),
            AggregateCallOutcome::SwitchToMulti(parts) => {
                self.aggregate_across_partitions(
                    ks,
                    &req_proto,
                    &metric_ops,
                    consistency,
                    (&start_key, end_key.as_deref()),
                    parts,
                )
                .await
            }
            AggregateCallOutcome::PartitionMoved => Err(ClientError::Internal {
                message: "unexpected partition-moved outcome on single-endpoint aggregate"
                    .to_owned(),
            }),
        }
    }

    async fn overlapping_aggregate_partitions(
        &self,
        ks: &KeyspaceRef,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Vec<PartitionRouteEntry> {
        self.routing.read().await.get(ks).map_or_default(|table| {
            table
                .overlapping_partitions_range(start, end)
                .into_iter()
                .cloned()
                .collect()
        })
    }

    async fn aggregate_across_partitions(
        &self,
        ks: &KeyspaceRef,
        base_req: &v1::AggregateRequest,
        metric_ops: &[(String, AggregateOp)],
        consistency: Option<ReadMode>,
        bounds: (&[u8], Option<&[u8]>),
        mut parts: Vec<PartitionRouteEntry>,
    ) -> Result<AggregateResult, ClientError> {
        let mut split_rebuilds = 0_u32;
        let max_rebuilds = self.config.max_attempts.max(1);
        loop {
            let mut merger = AggregateMerger::new(metric_ops.to_vec());
            let mut rebuilt = false;
            for part in &parts {
                let mut part_req = base_req.clone();
                part_req.partition_id = Some(part.partition_id.clone());
                let call = AggregateCallCtx {
                    ks,
                    target: AggregateTarget::Partition { part },
                    consistency,
                };
                match self.run_aggregate_call(call, &part_req).await? {
                    AggregateCallOutcome::Done(resp) => merger.merge_response(resp)?,
                    AggregateCallOutcome::PartitionMoved
                    | AggregateCallOutcome::SwitchToMulti(_) => {
                        rebuilt = true;
                        break;
                    }
                }
            }
            if !rebuilt {
                return Ok(merger.finish(base_req.include_metrics));
            }
            split_rebuilds += 1;
            if split_rebuilds > max_rebuilds {
                return Err(ClientError::Timeout {
                    outcome_unknown: false,
                    last_error: "too many partition splits during aggregate".to_owned(),
                });
            }
            if split_rebuilds > MAX_IMMEDIATE_REDIRECTS {
                tokio::time::sleep(compute_backoff(split_rebuilds, None)).await;
            }
            parts = self
                .refresh_overlapping_partitions(ks, bounds.0, bounds.1)
                .await;
            if parts.is_empty() {
                return Ok(merger.finish(base_req.include_metrics));
            }
        }
    }

    async fn refresh_overlapping_partitions(
        &self,
        ks: &KeyspaceRef,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Vec<PartitionRouteEntry> {
        let parts = self.overlapping_aggregate_partitions(ks, start, end).await;
        if !parts.is_empty() {
            return parts;
        }
        let _ = self.refresh_routing(ks, None).await;
        self.overlapping_aggregate_partitions(ks, start, end).await
    }

    async fn run_aggregate_call(
        &self,
        call: AggregateCallCtx<'_>,
        req_proto: &v1::AggregateRequest,
    ) -> Result<AggregateCallOutcome, ClientError> {
        let start = Instant::now();
        let deadline = self.config.operation_timeout;
        let mut state = AggregateAttemptState {
            endpoint: self.select_aggregate_endpoint(call).await,
            attempts: 0,
            immediate_redirects: 0,
            auth_refreshed: false,
            pending_fresh: PendingToken::Fetch,
            last_error: String::new(),
        };

        while (state.attempts < self.config.max_attempts || state.pending_fresh.is_refreshed())
            && start.elapsed() < deadline
        {
            state.attempts += 1;
            let token = match std::mem::take(&mut state.pending_fresh) {
                PendingToken::Refreshed(tok) => tok,
                PendingToken::Fetch => self.tokens.get_token(false).await?,
            };
            let rem = deadline.saturating_sub(start.elapsed());
            match self
                .send_aggregate_attempt(call.ks, req_proto, &mut state, token.as_deref(), rem)
                .await
            {
                Ok(Ok(resp)) => return Ok(AggregateCallOutcome::Done(resp)),
                Ok(Err(RpcError::Client(err))) => return Err(err),
                Ok(Err(RpcError::Status(status))) => {
                    let rem = deadline.saturating_sub(start.elapsed());
                    match self
                        .handle_aggregate_status(call, &status, token.as_deref(), &mut state, rem)
                        .await?
                    {
                        StatusDecision::Retry => {}
                        StatusDecision::SwitchToMulti(parts) => {
                            return Ok(AggregateCallOutcome::SwitchToMulti(parts));
                        }
                        StatusDecision::PartitionMoved => {
                            return Ok(AggregateCallOutcome::PartitionMoved);
                        }
                    }
                }
                Err(()) => {}
            }
        }
        Err(ClientError::Timeout {
            outcome_unknown: false,
            last_error: state.last_error,
        })
    }

    async fn handle_aggregate_status(
        &self,
        call: AggregateCallCtx<'_>,
        status: &tonic::Status,
        used_token: Option<&str>,
        state: &mut AggregateAttemptState,
        remaining: Duration,
    ) -> Result<StatusDecision, ClientError> {
        if status.code() == tonic::Code::Unauthenticated
            && self.tokens.can_refresh()
            && !state.auth_refreshed
        {
            state.auth_refreshed = true;
            status.message().clone_into(&mut state.last_error);
            state.pending_fresh =
                PendingToken::Refreshed(self.tokens.refresh_if_matches(used_token).await?);
            return Ok(StatusDecision::Retry);
        }
        match classify_status(status) {
            WireFailure::Final(err) => Err(err),
            WireFailure::Moved {
                routing_version,
                partitions,
            } => {
                status.message().clone_into(&mut state.last_error);
                self.apply_moved_routing(call.ks, routing_version, partitions)
                    .await;
                self.decide_after_moved(call, state, remaining).await
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                status.message().clone_into(&mut state.last_error);
                let _ = self.refresh_routing(call.ks, None).await;
                self.decide_after_not_owner(call, owner_node, replica_hints, state, remaining)
                    .await
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                state.last_error = message;
                self.backoff_aggregate_transport(call.ks, state, retry_after_ms, remaining)
                    .await;
                Ok(StatusDecision::Retry)
            }
        }
    }

    async fn decide_after_moved(
        &self,
        call: AggregateCallCtx<'_>,
        state: &mut AggregateAttemptState,
        remaining: Duration,
    ) -> Result<StatusDecision, ClientError> {
        match call.target {
            AggregateTarget::Partition { .. } => Ok(StatusDecision::PartitionMoved),
            AggregateTarget::Single { start_key, end_key } => {
                let fresh = self
                    .overlapping_aggregate_partitions(call.ks, start_key, end_key)
                    .await;
                if fresh.len() > 1 {
                    return Ok(StatusDecision::SwitchToMulti(fresh));
                }
                state.endpoint = self.select_aggregate_endpoint(call).await;
                delay_redirect_or_backoff(
                    state.attempts,
                    &mut state.immediate_redirects,
                    remaining,
                )
                .await;
                Ok(StatusDecision::Retry)
            }
        }
    }

    async fn decide_after_not_owner(
        &self,
        call: AggregateCallCtx<'_>,
        owner_node: String,
        replica_hints: Vec<String>,
        state: &mut AggregateAttemptState,
        remaining: Duration,
    ) -> Result<StatusDecision, ClientError> {
        if let AggregateTarget::Single { start_key, end_key } = call.target {
            let fresh = self
                .overlapping_aggregate_partitions(call.ks, start_key, end_key)
                .await;
            if fresh.len() > 1 {
                return Ok(StatusDecision::SwitchToMulti(fresh));
            }
        }
        state.endpoint = if !owner_node.is_empty() {
            owner_node
        } else if let Some(hint) = replica_hints.into_iter().find(|s| !s.is_empty()) {
            hint
        } else {
            self.select_aggregate_endpoint(call).await
        };
        delay_redirect_or_backoff(state.attempts, &mut state.immediate_redirects, remaining).await;
        Ok(StatusDecision::Retry)
    }

    async fn send_aggregate_attempt(
        &self,
        ks: &KeyspaceRef,
        req_proto: &v1::AggregateRequest,
        state: &mut AggregateAttemptState,
        token: Option<&str>,
        remaining: Duration,
    ) -> Result<Result<v1::AggregateResponse, RpcError>, ()> {
        let chan = match self.pool.channel_for(&state.endpoint).await {
            Ok(c) => c,
            Err(err) => {
                state.last_error = err.to_string();
                self.backoff_aggregate_transport(ks, state, None, remaining)
                    .await;
                return Err(());
            }
        };
        let budget = self
            .config
            .attempt_timeout
            .min(remaining.max(Duration::from_millis(1)));
        let req = req_proto.clone();
        match tokio::time::timeout(budget, async move {
            let mut data = StrataDataClient::new(chan);
            data.aggregate(authorized_req(req, token)?)
                .await
                .map(tonic::Response::into_inner)
                .map_err(RpcError::from)
        })
        .await
        {
            Ok(Ok(resp)) => {
                self.record_endpoint_success(&state.endpoint).await;
                Ok(Ok(resp))
            }
            Ok(Err(err)) => Ok(Err(err)),
            Err(_) => {
                "attempt timed out".clone_into(&mut state.last_error);
                self.backoff_aggregate_transport(ks, state, None, remaining)
                    .await;
                Err(())
            }
        }
    }

    async fn select_aggregate_endpoint(&self, call: AggregateCallCtx<'_>) -> String {
        let zone = self.config.zone.as_deref();
        match call.target {
            AggregateTarget::Partition { part } => {
                let cached = self
                    .routing
                    .read()
                    .await
                    .get(call.ks)
                    .and_then(|t| {
                        t.partitions
                            .iter()
                            .find(|p| p.partition_id == part.partition_id)
                            .and_then(|p| p.preferred_endpoint(call.consistency, zone))
                    })
                    .map(str::to_owned);
                cached.unwrap_or_else(|| {
                    part.preferred_endpoint(call.consistency, zone)
                        .map_or_else(|| self.pool.primary_endpoint().to_owned(), str::to_owned)
                })
            }
            AggregateTarget::Single { start_key, .. } => self
                .routing
                .read()
                .await
                .get(call.ks)
                .and_then(|t| t.select_endpoint(start_key, call.consistency, zone))
                .map_or_else(|| self.pool.primary_endpoint().to_owned(), str::to_owned),
        }
    }

    async fn backoff_aggregate_transport(
        &self,
        ks: &KeyspaceRef,
        state: &mut AggregateAttemptState,
        retry_after_ms: Option<u64>,
        remaining: Duration,
    ) {
        let should_refresh = self
            .routing
            .write()
            .await
            .record_node_failure(&state.endpoint);
        if should_refresh {
            let _ = self.refresh_routing(ks, None).await;
            if let Some(alt) = self.pool.alternate_seed(&state.endpoint) {
                state.endpoint = alt;
            }
        }
        let delay = compute_backoff(state.attempts, retry_after_ms).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}

fn pattern_aggregate_bounds(pattern: &KeyPattern) -> Result<(Bytes, Option<Bytes>), ClientError> {
    match plan_pattern(pattern, 0).map_err(|e| ClientError::InvalidRequest {
        message: format!("invalid aggregate key pattern: {e}"),
    })? {
        RangePlan::Exact { key } => {
            let mut end = Vec::with_capacity(key.len() + 1);
            end.extend_from_slice(&key);
            end.push(0x00);
            Ok((key, Some(Bytes::from(end))))
        }
        RangePlan::Prefix { start, end } | RangePlan::SkipScan { start, end, .. } => {
            Ok((start, end))
        }
    }
}

async fn delay_redirect_or_backoff(
    attempts: u32,
    immediate_redirects: &mut u32,
    remaining: Duration,
) {
    if *immediate_redirects < MAX_IMMEDIATE_REDIRECTS {
        *immediate_redirects += 1;
    } else {
        let delay = compute_backoff(attempts, None).min(remaining);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
}
