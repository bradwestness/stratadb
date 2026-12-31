//! Prefix/skip-scan (`Scan` with single-warning `filter_errors` logging) and plan inspection
//! (`Explain`) methods on [`super::StrataClient`].

use strata_keys::KeyPattern;
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;

use crate::error::ClientError;
use crate::types::{KeyspaceRef, ScanOptions, ScanPage};
use crate::wire::{
    consistency_to_proto, doc_from_proto, ks_to_proto, metrics_from_proto, pattern_to_proto,
};

use super::StrataClient;
pub use super::get_many::MAX_GET_MANY_CONCURRENCY;
use super::retry::{RpcError, authorized_req};

impl StrataClient {
    /// Executes a prefix or wildcard skip-scan with optional CEL pushdown, metrics, and
    /// single-warning logging when `filter_errors > 0` (`specs/client-behavior.md` §4).
    pub async fn scan(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<ScanPage, ClientError> {
        let filter_for_log = options.filter_cel.clone();
        let req_proto = build_scan_request(ks, pattern, options)?;
        let ((resp, filter_errors), attempts) = self
            .execute_with_retry(ks, false, |chan, token| {
                let req = req_proto.clone();
                async move { send_scan_once(chan, req, token.as_deref()).await }
            })
            .await?;
        decode_scan_page(ks, filter_for_log.as_deref(), resp, filter_errors, attempts)
    }

    /// Inspects query plan and partition pruning via `Explain`.
    pub async fn explain(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        filter_cel: Option<String>,
        reverse: bool,
    ) -> Result<super::ExplainPlan, ClientError> {
        let req_proto = v1::ExplainRequest {
            keyspace: Some(ks_to_proto(ks)),
            pattern: Some(pattern_to_proto(pattern)?),
            filter_cel,
            index_hint: None,
            reverse,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    data.explain(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let parsed_mode =
            v1::ScanPlanMode::try_from(resp.mode).map_err(|_| ClientError::Internal {
                message: format!("server returned unknown ScanPlanMode {}", resp.mode),
            })?;
        if matches!(parsed_mode, v1::ScanPlanMode::Unspecified) {
            return Err(ClientError::Internal {
                message: "server returned UNSPECIFIED ScanPlanMode".to_owned(),
            });
        }
        let mode = format!("{parsed_mode:?}");
        Ok(super::ExplainPlan {
            mode,
            routing_version: resp.routing_version,
            pruned_partition_ids: resp.pruned_partition_ids,
            reverse: resp.reverse,
        })
    }
}

pub(super) fn build_scan_request(
    ks: &KeyspaceRef,
    pattern: &KeyPattern,
    options: ScanOptions,
) -> Result<v1::ScanRequest, ClientError> {
    Ok(v1::ScanRequest {
        keyspace: Some(ks_to_proto(ks)),
        pattern: Some(pattern_to_proto(pattern)?),
        filter_cel: options.filter_cel,
        limit: options.limit,
        page_token: options.page_token,
        consistency: consistency_to_proto(options.consistency),
        include_metrics: options.populate_metrics,
        index_hint: options.index_hint,
        reverse: options.reverse,
    })
}

pub(super) async fn send_scan_once(
    chan: tonic::transport::Channel,
    req: v1::ScanRequest,
    token: Option<&str>,
) -> Result<(v1::ScanResponse, u64), RpcError> {
    let mut data = StrataDataClient::new(chan);
    let full = data.scan(authorized_req(req, token)?).await?;
    let errs = full
        .metadata()
        .get("strata-filter-errors")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    Ok((full.into_inner(), errs))
}

pub(super) fn decode_scan_page(
    ks: &KeyspaceRef,
    filter_for_log: Option<&str>,
    resp: v1::ScanResponse,
    filter_errors: u64,
    attempts: u32,
) -> Result<ScanPage, ClientError> {
    if filter_errors > 0 {
        tracing::warn!(
            keyspace = %ks.keyspace,
            filter = ?filter_for_log,
            filter_errors,
            "strata.client.scan.filter_errors"
        );
    }
    let mut documents = Vec::with_capacity(resp.documents.len());
    for d in resp.documents {
        documents.push(doc_from_proto(d)?);
    }
    let metrics = resp
        .metrics
        .as_ref()
        .map(|m| metrics_from_proto(m, filter_errors, false));
    Ok(ScanPage {
        documents,
        next_page_token: resp.next_page_token,
        metrics,
        filter_errors,
        attempts,
    })
}
