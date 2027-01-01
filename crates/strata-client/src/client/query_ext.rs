//! Time-travel `Get(as_of_micros)`, `History`, server-side `Aggregate` pushdown, and
//! live-query `Watch` stream methods on [`super::StrataClient`].

use std::collections::BTreeMap;

use bytes::Bytes;
use strata_keys::{KeyElement, KeyPattern};
use strata_proto::v1;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;

use crate::error::ClientError;
use crate::types::{
    ClientDeleteReason, DocVersion, Document, KeyspaceRef, QueryMetricsSummary, ReadMode,
};
use crate::wire::{
    consistency_to_proto, delete_reason_from_proto, doc_from_proto, key_elem_from_proto,
    ks_to_proto, metrics_from_proto, pattern_to_proto, tuple_to_proto, version_from_proto,
};

use super::StrataClient;
use super::retry::{RpcError, authorized_req};
use super::unary::map_final_or_internal;

/// Options for [`StrataClient::history`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryOptions {
    pub as_of_micros: Option<i64>,
    pub since_micros: Option<i64>,
    pub limit: u32,
    pub reverse: bool,
}

/// One historical committed version or tombstone returned by [`StrataClient::history`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryEntry {
    pub version: DocVersion,
    pub committed_at_micros: i64,
    pub deleted: bool,
    pub json: Option<Bytes>,
    pub expires_at_micros: Option<i64>,
    pub delete_reason: Option<ClientDeleteReason>,
}

/// Result of [`StrataClient::history`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryPage {
    pub entries: Vec<HistoryEntry>,
    pub read_position: u64,
}

/// Supported server-side aggregate operations.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateOp {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// Single metric specification inside [`AggregateOptions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregateSpec {
    pub alias: String,
    pub op: AggregateOp,
    pub field_path: String,
}

/// Options for [`StrataClient::aggregate`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AggregateOptions {
    pub filter_cel: Option<String>,
    pub group_by: Vec<String>,
    pub metrics: Vec<AggregateSpec>,
    pub consistency: Option<ReadMode>,
    pub include_metrics: bool,
}

/// Scalar aggregate value inside an [`AggregateBucket`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AggregateScalar {
    Int(i64),
    Float(f64),
    Null,
}

/// One grouped aggregate bucket returned by [`StrataClient::aggregate`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateBucket {
    pub group_values: Vec<String>,
    pub values: BTreeMap<String, AggregateScalar>,
    pub matched_docs: u64,
}

/// Result of [`StrataClient::aggregate`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq)]
pub struct AggregateResult {
    pub buckets: Vec<AggregateBucket>,
    pub total_matched_docs: u64,
    pub filter_errors: u64,
    pub metrics: Option<QueryMetricsSummary>,
}

/// Live-query transition kind emitted by [`WatchStream`].
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchTransitionKind {
    Entered,
    Updated,
    Left,
}

/// Options for [`StrataClient::watch`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchOptions {
    pub filter_cel: Option<String>,
    pub partition_id: String,
    pub include_initial: bool,
    pub max_batch_size: u32,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            filter_cel: None,
            partition_id: String::new(),
            include_initial: false,
            max_batch_size: 100,
        }
    }
}

/// One state-transition event emitted by [`WatchStream`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchChangeEvent {
    pub transition: WatchTransitionKind,
    pub partition_id: String,
    pub epoch: u64,
    pub position: u64,
    pub key: Vec<KeyElement>,
    pub encoded_key: Bytes,
    pub committed_at_micros: i64,
    pub old_json: Option<Bytes>,
    pub new_json: Option<Bytes>,
    pub version: Option<DocVersion>,
}

/// One item yielded by [`WatchStream::next_item`].
#[non_exhaustive]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchItemEvent {
    Event(WatchChangeEvent),
    Sealed {
        partition_id: String,
        split_at_position: u64,
        child_partition_ids: Vec<String>,
    },
    Heartbeat {
        partition_id: String,
        epoch: u64,
        position: u64,
    },
    InitialSyncComplete,
}

/// Live-query subscription stream opened by [`StrataClient::watch`].
pub struct WatchStream {
    inner: tonic::Streaming<v1::WatchItem>,
}

impl WatchStream {
    /// Reads the next item from the live-query stream (`None` when cleanly closed).
    pub async fn next_item(&mut self) -> Result<Option<WatchItemEvent>, ClientError> {
        let Some(raw) = self
            .inner
            .message()
            .await
            .map_err(|s| map_final_or_internal(&s))?
        else {
            return Ok(None);
        };
        watch_item_from_proto(raw).map(Some)
    }
}

impl StrataClient {
    /// Performs a point-in-time `Get` at `as_of_micros` (UTC microseconds).
    pub async fn get_as_of(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        as_of_micros: i64,
        consistency: Option<ReadMode>,
    ) -> Result<Option<Document>, ClientError> {
        let req_proto = v1::GetRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            consistency: consistency_to_proto(consistency),
            as_of_micros: Some(as_of_micros),
        };
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let (resp, _) = self
            .execute_with_retry_routed(
                ks,
                encoded_hint.as_deref(),
                consistency,
                false,
                |chan, token| {
                    let req = req_proto.clone();
                    async move {
                        let mut data = StrataDataClient::new(chan);
                        data.get(authorized_req(req, token.as_deref())?)
                            .await
                            .map(tonic::Response::into_inner)
                            .map_err(RpcError::from)
                    }
                },
            )
            .await?;
        resp.document.map(doc_from_proto).transpose()
    }

    /// Reads ordered historical versions and delete tombstones for an exact key.
    pub async fn history(
        &self,
        ks: &KeyspaceRef,
        key: &[KeyElement],
        options: HistoryOptions,
    ) -> Result<HistoryPage, ClientError> {
        let req_proto = v1::HistoryRequest {
            keyspace: Some(ks_to_proto(ks)),
            key: Some(tuple_to_proto(key)?),
            as_of_micros: options.as_of_micros,
            since_micros: options.since_micros,
            limit: options.limit,
            reverse: options.reverse,
        };
        let encoded_hint = strata_keys::encode_tuple(key).ok();
        let (resp, _) = self
            .execute_with_retry_routed(
                ks,
                encoded_hint.as_deref(),
                Some(ReadMode::Linearizable),
                false,
                |chan, token| {
                    let req = req_proto.clone();
                    async move {
                        let mut data = StrataDataClient::new(chan);
                        data.history(authorized_req(req, token.as_deref())?)
                            .await
                            .map(tonic::Response::into_inner)
                            .map_err(RpcError::from)
                    }
                },
            )
            .await?;
        let entries = resp
            .entries
            .into_iter()
            .map(|e| HistoryEntry {
                version: version_from_proto(e.version),
                committed_at_micros: e.committed_at_micros,
                deleted: e.deleted,
                json: e.json,
                expires_at_micros: e.expires_at_micros,
                delete_reason: delete_reason_from_proto(e.delete_reason),
            })
            .collect();
        Ok(HistoryPage {
            entries,
            read_position: resp.read_position,
        })
    }

    /// Executes server-side `COUNT`/`SUM`/`MIN`/`MAX`/`AVG` + optional `GROUP BY` pushdown,
    /// automatically scattering and merging across overlapping partitions on multi-node keyspaces.
    pub async fn aggregate(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: AggregateOptions,
    ) -> Result<AggregateResult, ClientError> {
        self.execute_aggregate(ks, pattern, options).await
    }

    /// Opens a live-query (`StrataFeed::Watch`) stream emitting `ENTERED` / `UPDATED` / `LEFT`
    /// transitions for `pattern` and optional `filter_cel`.
    pub async fn watch(
        &self,
        ks: &KeyspaceRef,
        pattern: &KeyPattern,
        options: WatchOptions,
    ) -> Result<WatchStream, ClientError> {
        let partition_id = if options.partition_id.is_empty() {
            let table = self.refresh_routing(ks, None).await?;
            let prefix_elems: Vec<KeyElement> = pattern
                .0
                .iter()
                .map_while(|el| match el {
                    strata_keys::PatternElem::Eq(k) => Some(k.clone()),
                    strata_keys::PatternElem::Any => None,
                })
                .collect();
            let prefix_bytes = if prefix_elems.is_empty() {
                Bytes::new()
            } else {
                strata_keys::encode_tuple(&prefix_elems).unwrap_or_default()
            };
            let matched = if prefix_bytes.is_empty() {
                table.partitions.first()
            } else {
                table
                    .partition_for_key(&prefix_bytes)
                    .or_else(|| table.partitions.first())
            };
            matched.map_or_else(|| "p0".to_owned(), |p| p.partition_id.clone())
        } else {
            options.partition_id
        };
        let req_proto = v1::WatchRequest {
            keyspace: Some(ks_to_proto(ks)),
            pattern: Some(pattern_to_proto(pattern)?),
            filter_cel: options.filter_cel,
            partition_id: partition_id.clone(),
            include_initial: options.include_initial,
            max_batch_size: options.max_batch_size,
        };
        let (inner, _) = self
            .execute_with_retry_for_partition(ks, &partition_id, false, |chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut feed = StrataFeedClient::new(chan);
                    feed.watch(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(WatchStream { inner })
    }
}

pub(super) fn build_aggregate_request(
    ks: &KeyspaceRef,
    pattern: &KeyPattern,
    options: AggregateOptions,
) -> Result<v1::AggregateRequest, ClientError> {
    let metrics = options
        .metrics
        .into_iter()
        .map(|m| v1::AggregateSpec {
            alias: m.alias,
            op: match m.op {
                AggregateOp::Count => v1::AggregateOp::Count as i32,
                AggregateOp::Sum => v1::AggregateOp::Sum as i32,
                AggregateOp::Min => v1::AggregateOp::Min as i32,
                AggregateOp::Max => v1::AggregateOp::Max as i32,
                AggregateOp::Avg => v1::AggregateOp::Avg as i32,
            },
            field_path: m.field_path,
        })
        .collect();
    Ok(v1::AggregateRequest {
        keyspace: Some(ks_to_proto(ks)),
        pattern: Some(pattern_to_proto(pattern)?),
        filter_cel: options.filter_cel,
        group_by: options.group_by,
        metrics,
        consistency: consistency_to_proto(options.consistency),
        include_metrics: options.include_metrics,
        partition_id: None,
    })
}

pub(super) fn decode_aggregate_response(resp: v1::AggregateResponse) -> AggregateResult {
    let buckets = resp.buckets.into_iter().map(bucket_from_proto).collect();
    let summary = resp
        .metrics
        .as_ref()
        .map(|m| metrics_from_proto(m, resp.filter_errors, false));
    AggregateResult {
        buckets,
        total_matched_docs: resp.total_matched_docs,
        filter_errors: resp.filter_errors,
        metrics: summary,
    }
}

fn bucket_from_proto(bucket: v1::AggregateBucket) -> AggregateBucket {
    let mut values = BTreeMap::new();
    for (alias, val) in bucket.values {
        let scalar = match val.value {
            Some(v1::aggregate_value::Value::IntValue(i)) => AggregateScalar::Int(i),
            Some(v1::aggregate_value::Value::FloatValue(f)) => AggregateScalar::Float(f),
            Some(v1::aggregate_value::Value::IsNull(_)) | None => AggregateScalar::Null,
        };
        values.insert(alias, scalar);
    }
    AggregateBucket {
        group_values: bucket.group_values,
        values,
        matched_docs: bucket.matched_docs,
    }
}

fn watch_item_from_proto(raw: v1::WatchItem) -> Result<WatchItemEvent, ClientError> {
    match raw.item {
        Some(v1::watch_item::Item::Event(ev)) => {
            let transition = match v1::WatchTransition::try_from(ev.transition) {
                Ok(v1::WatchTransition::Entered) => WatchTransitionKind::Entered,
                Ok(v1::WatchTransition::Updated) => WatchTransitionKind::Updated,
                Ok(v1::WatchTransition::Left) => WatchTransitionKind::Left,
                _ => {
                    return Err(ClientError::Deserialization {
                        message: format!("unknown watch transition {}", ev.transition),
                    });
                }
            };
            let mut key = Vec::new();
            if let Some(tk) = ev.key {
                key.reserve(tk.components.len());
                for c in tk.components {
                    key.push(key_elem_from_proto(c)?);
                }
            }
            let (partition_id, epoch, position) = ev.cursor.map_or_else(
                || (String::new(), 0, 0),
                |c| (c.partition_id, c.epoch, c.position),
            );
            Ok(WatchItemEvent::Event(WatchChangeEvent {
                transition,
                partition_id,
                epoch,
                position,
                key,
                encoded_key: ev.encoded_key,
                committed_at_micros: ev.committed_at_micros,
                old_json: ev.old_json,
                new_json: ev.new_json,
                version: ev.version.map(|v| version_from_proto(Some(v))),
            }))
        }
        Some(v1::watch_item::Item::Sealed(s)) => Ok(WatchItemEvent::Sealed {
            partition_id: s.partition_id,
            split_at_position: s.split_at_position,
            child_partition_ids: s.child_partition_ids,
        }),
        Some(v1::watch_item::Item::Heartbeat(hb)) => Ok(WatchItemEvent::Heartbeat {
            partition_id: hb.partition_id,
            epoch: hb.epoch,
            position: hb.position,
        }),
        Some(v1::watch_item::Item::InitialSyncComplete(_)) => {
            Ok(WatchItemEvent::InitialSyncComplete)
        }
        None => Err(ClientError::Deserialization {
            message: "empty WatchItem oneof".to_owned(),
        }),
    }
}
