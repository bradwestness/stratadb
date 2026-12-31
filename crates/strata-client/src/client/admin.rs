//! Admin, routing, index queryability, consumer registration, and local query advice
//! methods on [`super::StrataClient`].

use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;

use crate::error::{ClientError, IndexQueryState};
use crate::routing::CachedRoutingTable;
use crate::types::{KeyspaceRef, QueryMetricsSummary};
use crate::wire::{ks_to_proto, routing_from_proto};

use super::retry::{RpcError, authorized_req};
use super::schema_types::{ClientIndexScope, IndexRecommendation, KeyspaceSpec};
use super::{ConsumerRegistration, HealthStatus, StrataClient};

impl StrataClient {
    /// Checks server node health via `StrataAdmin::Health`.
    pub async fn health(&self) -> Result<HealthStatus, ClientError> {
        let resp = self
            .execute_with_auth_retry(|chan, token| async move {
                let mut admin = StrataAdminClient::new(chan);
                admin
                    .health(authorized_req(v1::HealthRequest {}, token.as_deref())?)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(RpcError::from)
            })
            .await?;
        Ok(HealthStatus {
            node_id: resp.node_id,
            zone: resp.zone,
            ready: resp.ready,
            version: resp.version,
        })
    }

    /// Refreshes and caches the routing table for `ks`.
    pub async fn refresh_routing(
        &self,
        ks: &KeyspaceRef,
        min_version: Option<u64>,
    ) -> Result<CachedRoutingTable, ClientError> {
        let req_proto = v1::GetRoutingRequest {
            keyspace: Some(ks_to_proto(ks)),
            known_version: None,
            min_version,
            version: None,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .get_routing(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let table = routing_from_proto(resp);
        let mut cache = self.routing.write().await;
        cache.update(ks.clone(), table.clone());
        Ok(cache.get(ks).cloned().unwrap_or(table))
    }

    /// Fetches a specific historical routing table version (e.g. `version = 1` for
    /// `FeedStartMode::Beginning` root-partition discovery) without overwriting latest cache.
    pub async fn get_routing_version(
        &self,
        ks: &KeyspaceRef,
        version: u64,
    ) -> Result<CachedRoutingTable, ClientError> {
        let req_proto = v1::GetRoutingRequest {
            keyspace: Some(ks_to_proto(ks)),
            known_version: None,
            min_version: None,
            version: Some(version),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .get_routing(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(routing_from_proto(resp))
    }

    /// Checks whether `ks` exists via `DescribeKeyspace`.
    pub async fn describe_keyspace_exists(&self, ks: &KeyspaceRef) -> Result<(), ClientError> {
        let req_proto = v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let _ = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .describe_keyspace(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(())
    }

    /// Checks index queryability (`specs/client-behavior.md` §4), failing closed on `Building`
    /// (unless `allow_partial = true`), `Dropping`, `Missing`, or `Unknown`.
    pub async fn check_index_queryable(
        &self,
        ks: &KeyspaceRef,
        index_name: &str,
        allow_partial: bool,
    ) -> Result<(), ClientError> {
        let req_proto = v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let desc = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .describe_keyspace(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        let Some(spec) = desc.spec else {
            return Err(ClientError::IndexNotQueryable {
                index: index_name.to_owned(),
                state: IndexQueryState::Missing,
            });
        };
        let Some(idx) = spec.indexes.into_iter().find(|i| i.name == index_name) else {
            return Err(ClientError::IndexNotQueryable {
                index: index_name.to_owned(),
                state: IndexQueryState::Missing,
            });
        };
        match v1::IndexState::try_from(idx.state).ok() {
            Some(v1::IndexState::Active) => Ok(()),
            Some(v1::IndexState::Building) if allow_partial => Ok(()),
            Some(v1::IndexState::Building) => Err(ClientError::IndexNotQueryable {
                index: index_name.to_owned(),
                state: IndexQueryState::Building,
            }),
            Some(v1::IndexState::Dropping) => Err(ClientError::IndexNotQueryable {
                index: index_name.to_owned(),
                state: IndexQueryState::Dropping,
            }),
            _ => Err(ClientError::IndexNotQueryable {
                index: index_name.to_owned(),
                state: IndexQueryState::Unknown,
            }),
        }
    }

    /// Registers a consumer group and returns its provisioned lease/dead-letter keyspace names.
    pub async fn ensure_consumer(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        principal: &str,
    ) -> Result<ConsumerRegistration, ClientError> {
        let req_proto = v1::EnsureConsumerRequest {
            keyspace: Some(ks_to_proto(ks)),
            consumer_group: consumer_group.to_owned(),
            principal: principal.to_owned(),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .ensure_consumer(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(ConsumerRegistration {
            consumer_group: resp.consumer_group,
            lease_keyspace: resp.lease_keyspace,
            deadletter_keyspace: resp.deadletter_keyspace,
            created: resp.created,
            recreated: resp.recreated,
        })
    }

    /// Persists consumer-group checkpoints via `StrataFeed::Checkpoint`.
    pub async fn checkpoint(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        cursors: &[(String, u64, u64)],
    ) -> Result<u64, ClientError> {
        let proto_cursors = cursors
            .iter()
            .map(|(pid, epoch, pos)| v1::FeedCursor {
                partition_id: pid.clone(),
                epoch: *epoch,
                position: *pos,
            })
            .collect();
        let req_proto = v1::CheckpointRequest {
            keyspace: Some(ks_to_proto(ks)),
            consumer_group: consumer_group.to_owned(),
            cursors: proto_cursors,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut feed = StrataFeedClient::new(chan);
                    feed.checkpoint(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.updated_count)
    }

    /// Fetches persisted consumer-group checkpoints.
    pub async fn get_checkpoints(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
    ) -> Result<Vec<(String, u64, u64)>, ClientError> {
        let req_proto = v1::GetCheckpointsRequest {
            keyspace: Some(ks_to_proto(ks)),
            consumer_group: consumer_group.to_owned(),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut feed = StrataFeedClient::new(chan);
                    feed.get_checkpoints(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp
            .cursors
            .into_iter()
            .map(|c| (c.partition_id, c.epoch, c.position))
            .collect())
    }

    /// Computes non-mutating local client-side index recommendations from observed query metrics
    /// without exposing internal engine types.
    #[must_use]
    pub fn local_query_advice(
        spec: &KeyspaceSpec,
        pattern_exact_prefix_len: usize,
        filter_cel: Option<&str>,
        metrics: &QueryMetricsSummary,
    ) -> Vec<IndexRecommendation> {
        if metrics.keys_examined < 100
            || metrics.documents_returned.saturating_mul(10) >= metrics.keys_examined
        {
            return Vec::new();
        }
        let scope = if spec.group_depth > 0 && pattern_exact_prefix_len >= spec.group_depth as usize
        {
            ClientIndexScope::Local
        } else {
            ClientIndexScope::Global
        };
        let rationale = match filter_cel {
            Some(expr) => format!(
                "low selectivity ({}/{}) with filter {expr:?}",
                metrics.documents_returned, metrics.keys_examined
            ),
            None => format!(
                "low selectivity ({}/{}) with prefix depth {pattern_exact_prefix_len}",
                metrics.documents_returned, metrics.keys_examined
            ),
        };
        vec![IndexRecommendation {
            suggested_name: format!("idx_{}_auto", spec.keyspace.keyspace),
            recommended_scope: scope,
            key_levels: Vec::new(),
            rationale,
            observed_scans: 1,
        }]
    }
}
