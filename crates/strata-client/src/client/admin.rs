//! Admin, routing, index queryability, consumer registration, and local query advice
//! methods on [`super::StrataClient`].

use strata_node::advice::{
    QueryMetricsSummary as NodeQueryMetricsSummary, QueryRecommendation, analyze_query,
};
use strata_node::catalog::KeyspaceSchema;
use strata_node::cel::CelProgram;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_feed_client::StrataFeedClient;

use crate::error::{ClientError, IndexQueryState};
use crate::routing::CachedRoutingTable;
use crate::types::KeyspaceRef;
use crate::wire::{ks_to_proto, routing_from_proto};

use super::retry::{RpcError, authorized_req};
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
        self.routing.write().await.update(ks.clone(), table.clone());
        Ok(table)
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

    /// Computes non-mutating local client-side `QueryRecommendation` items from observed metrics.
    #[must_use]
    pub fn local_query_advice(
        schema: &KeyspaceSchema,
        pattern_exact_prefix_len: usize,
        filter: Option<&CelProgram>,
        metrics: &NodeQueryMetricsSummary,
    ) -> Vec<QueryRecommendation> {
        analyze_query(schema, pattern_exact_prefix_len, filter, metrics)
    }
}
