//! Multi-partition fan-out scan (`scan_all_partitions`) with prefix-based partition pruning,
//! global key ordering (forward & reverse), per-partition owner/replica routing, and live split
//! resume (`specs/client-behavior.md` §4).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use bytes::Bytes;
use strata_keys::{KeyPattern, RangePlan, plan_pattern};

use crate::error::{ClientError, WireFailure, classify_status};
use crate::routing::{
    CachedRoutingTable, MAX_IMMEDIATE_REDIRECTS, PartitionRouteEntry, compute_backoff,
};
use crate::types::{Document, KeyspaceRef, ScanOptions, ScanPage};

use super::StrataClient;
use super::query::{build_scan_request, decode_scan_page, send_scan_once};
use super::retry::{PendingToken, RpcError};

enum PartitionScanPage {
    Page(ScanPage),
    Split,
}

struct PageAttemptState {
    endpoint: String,
    attempts: u32,
    immediate_redirects: u32,
    auth_refreshed: bool,
    pending_fresh: PendingToken,
    last_error: String,
}

enum StatusAction {
    Retry,
    Split,
}

impl StrataClient {
    /// Scans across all overlapping partitions of `ks` in global key order, pruning partitions
    /// outside `pattern`'s exact prefix and following pagination and live splits cleanly
    /// (`specs/client-behavior.md` §4).
    pub async fn scan_all_partitions(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<Vec<Document>, ClientError> {
        let (start_key, end_key) = pattern_scan_bounds(pattern)?;
        let table = self.ensure_routing_table(ks).await?;
        if table.partitions.is_empty() {
            return self.scan_single_partition_all(ks, pattern, options).await;
        }
        let mut queue =
            select_overlapping_partitions(&table, &start_key, end_key.as_deref(), options.reverse);
        let max_total = (options.limit > 0).then_some(options.limit as usize);
        let mut out = Vec::new();
        let mut initial_token = Some(options.page_token.clone());
        let mut split_rebuilds = 0u32;
        let max_rebuilds = self.config.max_attempts.max(1);

        let mut last_emitted: Option<Bytes> = None;
        while let Some(part) = queue.pop_front() {
            let mut page_token = initial_token.take().unwrap_or_default();
            let mut last_key = last_emitted.clone();
            loop {
                let Some(page_opts) =
                    build_next_page_options(&options, &page_token, max_total, out.len())
                else {
                    return Ok(out);
                };
                match self
                    .scan_partition_page(ks, &part, pattern, page_opts)
                    .await?
                {
                    PartitionScanPage::Page(page) => {
                        for doc in page.documents {
                            if !doc_in_partition_and_unseen(
                                &doc.encoded_key,
                                &part,
                                last_emitted.as_deref(),
                                options.reverse,
                            ) {
                                continue;
                            }
                            last_key = Some(doc.encoded_key.clone());
                            last_emitted = last_key.clone();
                            out.push(doc);
                            if max_total.is_some_and(|lim| out.len() >= lim) {
                                return Ok(out);
                            }
                        }
                        if page.next_page_token.is_empty() {
                            break;
                        }
                        page_token = page.next_page_token;
                    }
                    PartitionScanPage::Split => {
                        split_rebuilds += 1;
                        if split_rebuilds > max_rebuilds {
                            return Err(ClientError::Timeout {
                                outcome_unknown: false,
                                last_error: "too many partition splits during scan_all_partitions"
                                    .to_owned(),
                            });
                        }
                        let fresh = self.ensure_routing_table(ks).await?;
                        queue = rebuild_remaining_partitions(
                            &fresh,
                            &start_key,
                            end_key.as_deref(),
                            &part,
                            last_key.as_deref(),
                            options.reverse,
                        );
                        initial_token = last_key;
                        break;
                    }
                }
            }
        }
        Ok(out)
    }

    async fn ensure_routing_table(
        &self,
        ks: &KeyspaceRef,
    ) -> Result<CachedRoutingTable, ClientError> {
        if let Some(table) = self.routing.read().await.get(ks).cloned()
            && !table.partitions.is_empty()
        {
            return Ok(table);
        }
        self.refresh_routing(ks, None).await
    }

    async fn scan_single_partition_all(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<Vec<Document>, ClientError> {
        let mut out = Vec::new();
        let mut page_token = options.page_token.clone();
        let max_total = (options.limit > 0).then_some(options.limit as usize);
        loop {
            let Some(page_opts) =
                build_next_page_options(&options, &page_token, max_total, out.len())
            else {
                return Ok(out);
            };
            let page = self.scan(ks, pattern, page_opts).await?;
            for doc in page.documents {
                out.push(doc);
                if max_total.is_some_and(|lim| out.len() >= lim) {
                    return Ok(out);
                }
            }
            if page.next_page_token.is_empty() {
                break;
            }
            page_token = page.next_page_token;
        }
        Ok(out)
    }

    async fn scan_partition_page(
        &self,
        ks: &KeyspaceRef,
        part: &PartitionRouteEntry,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<PartitionScanPage, ClientError> {
        let filter_for_log = options.filter_cel.clone();
        let consistency = options.consistency;
        let endpoint = part
            .preferred_endpoint(consistency, self.config.zone.as_deref())
            .map_or_else(|| self.pool.primary_endpoint().to_owned(), str::to_owned);
        let req_proto = build_scan_request(ks, pattern, options)?;
        let start = Instant::now();
        let deadline = self.config.operation_timeout;
        let mut state = PageAttemptState {
            endpoint,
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
            let chan = match self.pool.channel_for(&state.endpoint).await {
                Ok(c) => c,
                Err(err) => {
                    state.last_error = err.to_string();
                    self.backoff_scan_transport(ks, &mut state, None, rem).await;
                    continue;
                }
            };
            let budget = self
                .config
                .attempt_timeout
                .min(rem.max(Duration::from_millis(1)));
            match tokio::time::timeout(
                budget,
                send_scan_once(chan, req_proto.clone(), token.as_deref()),
            )
            .await
            {
                Ok(Ok((resp, filter_errors))) => {
                    self.record_endpoint_success(&state.endpoint).await;
                    let page = decode_scan_page(
                        ks,
                        filter_for_log.as_deref(),
                        resp,
                        filter_errors,
                        state.attempts,
                    )?;
                    return Ok(PartitionScanPage::Page(page));
                }
                Ok(Err(RpcError::Client(err))) => return Err(err),
                Ok(Err(RpcError::Status(status))) => {
                    let rem = deadline.saturating_sub(start.elapsed());
                    if matches!(
                        self.handle_scan_page_status(
                            ks,
                            &part.partition_id,
                            consistency,
                            &status,
                            token.as_deref(),
                            &mut state,
                            rem,
                        )
                        .await?,
                        StatusAction::Split
                    ) {
                        return Ok(PartitionScanPage::Split);
                    }
                }
                Err(_) => {
                    "attempt timed out".clone_into(&mut state.last_error);
                    let rem = deadline.saturating_sub(start.elapsed());
                    self.backoff_scan_transport(ks, &mut state, None, rem).await;
                }
            }
        }
        Err(ClientError::Timeout {
            outcome_unknown: false,
            last_error: state.last_error,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_scan_page_status(
        &self,
        ks: &KeyspaceRef,
        partition_id: &str,
        consistency: Option<crate::types::ReadMode>,
        status: &tonic::Status,
        used_token: Option<&str>,
        state: &mut PageAttemptState,
        remaining: Duration,
    ) -> Result<StatusAction, ClientError> {
        if status.code() == tonic::Code::Unauthenticated
            && self.tokens.can_refresh()
            && !state.auth_refreshed
        {
            state.auth_refreshed = true;
            status.message().clone_into(&mut state.last_error);
            state.pending_fresh =
                PendingToken::Refreshed(self.tokens.refresh_if_matches(used_token).await?);
            return Ok(StatusAction::Retry);
        }
        match classify_status(status) {
            WireFailure::Final(err) => Err(err),
            WireFailure::Moved {
                routing_version,
                partitions,
            } => {
                let prev_ep = state.endpoint.clone();
                self.apply_moved_routing(ks, routing_version, partitions)
                    .await;
                if consistency == Some(crate::types::ReadMode::Eventual)
                    && let Some(owner_ep) = self.lookup_partition_endpoint(ks, partition_id).await
                    && owner_ep != prev_ep
                {
                    state.endpoint = owner_ep;
                    delay_redirect_or_backoff(
                        state.attempts,
                        &mut state.immediate_redirects,
                        remaining,
                    )
                    .await;
                    return Ok(StatusAction::Retry);
                }
                Ok(StatusAction::Split)
            }
            WireFailure::NotOwner {
                owner_node,
                replica_hints,
            } => {
                let prev_ep = state.endpoint.clone();
                status.message().clone_into(&mut state.last_error);
                let _ = self.refresh_routing(ks, None).await;
                let mut next_ep = self
                    .resolve_scan_not_owner(ks, partition_id, owner_node, replica_hints)
                    .await;
                if consistency == Some(crate::types::ReadMode::Eventual)
                    && next_ep == prev_ep
                    && let Some(owner_ep) = self.lookup_partition_endpoint(ks, partition_id).await
                {
                    next_ep = owner_ep;
                }
                state.endpoint = next_ep;
                delay_redirect_or_backoff(
                    state.attempts,
                    &mut state.immediate_redirects,
                    remaining,
                )
                .await;
                Ok(StatusAction::Retry)
            }
            WireFailure::Retryable {
                retry_after_ms,
                message,
            } => {
                state.last_error = message;
                self.backoff_scan_transport(ks, state, retry_after_ms, remaining)
                    .await;
                Ok(StatusAction::Retry)
            }
        }
    }

    async fn resolve_scan_not_owner(
        &self,
        ks: &KeyspaceRef,
        partition_id: &str,
        owner_node: String,
        replica_hints: Vec<String>,
    ) -> String {
        if !owner_node.is_empty() {
            return owner_node;
        }
        if let Some(hint) = replica_hints.into_iter().find(|s| !s.is_empty()) {
            return hint;
        }
        self.resolve_partition_endpoint(ks, partition_id).await
    }

    async fn backoff_scan_transport(
        &self,
        ks: &KeyspaceRef,
        state: &mut PageAttemptState,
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

fn pattern_scan_bounds(pattern: &KeyPattern) -> Result<(Bytes, Option<Bytes>), ClientError> {
    match plan_pattern(pattern, 0).map_err(|e| ClientError::InvalidRequest {
        message: format!("invalid scan key pattern: {e}"),
    })? {
        RangePlan::Exact { key } => Ok((key, None)),
        RangePlan::Prefix { start, end } | RangePlan::SkipScan { start, end, .. } => {
            Ok((start, end))
        }
    }
}

fn select_overlapping_partitions(
    table: &CachedRoutingTable,
    start: &[u8],
    end: Option<&[u8]>,
    reverse: bool,
) -> VecDeque<PartitionRouteEntry> {
    let mut parts: Vec<PartitionRouteEntry> = table
        .overlapping_partitions_range(start, end)
        .into_iter()
        .cloned()
        .collect();
    if reverse {
        parts.reverse();
    }
    parts.into()
}

fn rebuild_remaining_partitions(
    table: &CachedRoutingTable,
    start: &[u8],
    end: Option<&[u8]>,
    split_part: &PartitionRouteEntry,
    last_key: Option<&[u8]>,
    reverse: bool,
) -> VecDeque<PartitionRouteEntry> {
    let all = select_overlapping_partitions(table, start, end, reverse);
    all.into_iter()
        .filter(|p| {
            if reverse {
                let bound = last_key.or_else(|| {
                    (!split_part.max_key.is_empty()).then_some(split_part.max_key.as_ref())
                });
                bound.is_none_or(|b| p.min_key.as_ref() < b)
            } else {
                let bound = last_key.unwrap_or(split_part.min_key.as_ref());
                p.max_key.is_empty() || p.max_key.as_ref() > bound
            }
        })
        .collect()
}

fn doc_in_partition_and_unseen(
    key: &[u8],
    part: &PartitionRouteEntry,
    last_emitted: Option<&[u8]>,
    reverse: bool,
) -> bool {
    if !part.min_key.is_empty() && key < part.min_key.as_ref() {
        return false;
    }
    if !part.max_key.is_empty() && key >= part.max_key.as_ref() {
        return false;
    }
    if let Some(prev) = last_emitted {
        if reverse {
            if key >= prev {
                return false;
            }
        } else if key <= prev {
            return false;
        }
    }
    true
}

fn build_next_page_options(
    base: &ScanOptions,
    page_token: &Bytes,
    max_total: Option<usize>,
    already_collected: usize,
) -> Option<ScanOptions> {
    let mut opts = base.clone();
    opts.page_token = page_token.clone();
    if let Some(lim) = max_total {
        let rem = lim.saturating_sub(already_collected);
        if rem == 0 {
            return None;
        }
        opts.limit = u32::try_from(rem).unwrap_or(u32::MAX);
    }
    Some(opts)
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
