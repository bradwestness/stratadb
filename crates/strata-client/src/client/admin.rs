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

use crate::error::{ClientError, IndexQueryState, WireFailure, classify_status};
use crate::routing::CachedRoutingTable;
use crate::types::KeyspaceRef;
use crate::wire::{ks_to_proto, routing_from_proto};

use super::{ConsumerRegistration, HealthStatus, StrataClient, map_final_or_internal};

impl StrataClient {
    /// Checks server node health via `StrataAdmin::Health`.
    pub async fn health(&self) -> Result<HealthStatus, ClientError> {
        let mut admin = StrataAdminClient::new(self.channel.clone());
        let resp = admin
            .health(self.authorized(v1::HealthRequest {}))
            .await
            .map_err(|s| match classify_status(&s) {
                WireFailure::Final(err) => err,
                WireFailure::Retryable { message, .. } => ClientError::Internal { message },
                WireFailure::Moved { .. } | WireFailure::NotOwner => ClientError::Internal {
                    message: s.message().to_owned(),
                },
            })?
            .into_inner();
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
        let mut admin = StrataAdminClient::new(self.channel.clone());
        let resp = admin
            .get_routing(self.authorized(v1::GetRoutingRequest {
                keyspace: Some(ks_to_proto(ks)),
                known_version: None,
                min_version,
                version: None,
            }))
            .await
            .map_err(|s| map_final_or_internal(&s))?
            .into_inner();
        let table = routing_from_proto(resp);
        self.routing.write().await.update(ks.clone(), table.clone());
        Ok(table)
    }

    /// Checks whether `ks` exists via `DescribeKeyspace`.
    pub async fn describe_keyspace_exists(&self, ks: &KeyspaceRef) -> Result<(), ClientError> {
        let mut admin = StrataAdminClient::new(self.channel.clone());
        admin
            .describe_keyspace(self.authorized(v1::DescribeKeyspaceRequest {
                keyspace: Some(ks_to_proto(ks)),
            }))
            .await
            .map_err(|s| map_final_or_internal(&s))?;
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
        let mut admin = StrataAdminClient::new(self.channel.clone());
        let desc = admin
            .describe_keyspace(self.authorized(v1::DescribeKeyspaceRequest {
                keyspace: Some(ks_to_proto(ks)),
            }))
            .await
            .map_err(|s| map_final_or_internal(&s))?
            .into_inner();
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
        let mut admin = StrataAdminClient::new(self.channel.clone());
        let resp = admin
            .ensure_consumer(self.authorized(v1::EnsureConsumerRequest {
                keyspace: Some(ks_to_proto(ks)),
                consumer_group: consumer_group.to_owned(),
                principal: principal.to_owned(),
            }))
            .await
            .map_err(|s| map_final_or_internal(&s))?
            .into_inner();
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
        let mut feed = StrataFeedClient::new(self.channel.clone());
        let resp = feed
            .get_checkpoints(self.authorized(v1::GetCheckpointsRequest {
                keyspace: Some(ks_to_proto(ks)),
                consumer_group: consumer_group.to_owned(),
            }))
            .await
            .map_err(|s| map_final_or_internal(&s))?
            .into_inner();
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
