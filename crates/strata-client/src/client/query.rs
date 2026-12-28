//! Multi-key read (`GetMany`), prefix/skip-scan (`Scan`), and plan inspection (`Explain`)
//! methods on [`super::StrataClient`].

use futures::StreamExt;
use strata_keys::{KeyElement, KeyPattern};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;

use crate::error::ClientError;
use crate::types::{Document, KeyspaceRef, ReadMode, ScanOptions, ScanPage};
use crate::wire::{
    consistency_to_proto, doc_from_proto, ks_to_proto, metrics_from_proto, pattern_to_proto,
    tuple_to_proto,
};

use super::retry::{RpcError, authorized_req, map_final_or_internal};
use super::{ExplainPlan, StrataClient};

impl StrataClient {
    /// Batch point fetch (`GetMany`) preserving input order, `None` for missing keys, and duplicates.
    pub async fn get_many(
        &self,
        ks: &KeyspaceRef,
        keys: &[Vec<KeyElement>],
        filter_cel: Option<String>,
        consistency: Option<ReadMode>,
    ) -> Result<Vec<Option<Document>>, ClientError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut proto_keys = Vec::with_capacity(keys.len());
        for k in keys {
            proto_keys.push(tuple_to_proto(k)?);
        }
        let req_proto = v1::GetManyRequest {
            keyspace: Some(ks_to_proto(ks)),
            keys: proto_keys,
            filter_cel,
            consistency: consistency_to_proto(consistency),
        };
        let expected_len = keys.len();
        self.execute_with_auth_retry(|chan, token| {
            let req = req_proto.clone();
            async move {
                let mut data = StrataDataClient::new(chan);
                let mut stream = data
                    .get_many(authorized_req(req, token.as_deref())?)
                    .await?
                    .into_inner();
                let mut out = vec![None; expected_len];
                let mut received_any = false;
                while let Some(item) = stream.next().await {
                    let item = match item {
                        Ok(i) => i,
                        Err(s) if !received_any => return Err(RpcError::Status(s)),
                        Err(s) => return Err(RpcError::Client(map_final_or_internal(&s))),
                    };
                    received_any = true;
                    let idx = item.request_index as usize;
                    if idx < out.len() {
                        out[idx] = item.document.map(doc_from_proto).transpose()?;
                    }
                }
                Ok(out)
            }
        })
        .await
    }

    /// Executes a prefix or wildcard skip-scan with optional CEL pushdown and metrics.
    pub async fn scan(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: ScanOptions,
    ) -> Result<ScanPage, ClientError> {
        let req_proto = v1::ScanRequest {
            keyspace: Some(ks_to_proto(ks)),
            pattern: Some(pattern_to_proto(pattern)?),
            filter_cel: options.filter_cel,
            limit: options.limit,
            page_token: options.page_token,
            consistency: consistency_to_proto(options.consistency),
            include_metrics: options.populate_metrics,
            index_hint: options.index_hint,
            reverse: options.reverse,
        };
        let ((resp, filter_errors), attempts) = self
            .execute_with_retry(ks, false, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut data = StrataDataClient::new(chan);
                    let full = data.scan(authorized_req(req, token.as_deref())?).await?;
                    let errs = full
                        .metadata()
                        .get("strata-filter-errors")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    Ok((full.into_inner(), errs))
                }
            })
            .await?;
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

    /// Inspects query plan and partition pruning via `Explain`.
    pub async fn explain(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        filter_cel: Option<String>,
        reverse: bool,
    ) -> Result<ExplainPlan, ClientError> {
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
        let mode = format!("{:?}", v1::ScanPlanMode::try_from(resp.mode).ok());
        Ok(ExplainPlan {
            mode,
            routing_version: resp.routing_version,
            pruned_partition_ids: resp.pruned_partition_ids,
            reverse: resp.reverse,
        })
    }
}
