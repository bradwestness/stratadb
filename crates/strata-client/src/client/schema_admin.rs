//! Application-level keyspace schema, consumer lifecycle, and index-advice admin RPCs on
//! [`super::StrataClient`].

use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;

use crate::error::ClientError;
use crate::types::KeyspaceRef;
use crate::wire::ks_to_proto;

use super::StrataClient;
use super::retry::{RpcError, authorized_req};

impl StrataClient {
    /// Creates a keyspace via `StrataAdmin::CreateKeyspace`.
    ///
    /// Returns `Ok(true)` if the keyspace was newly created, or `Ok(false)` when
    /// `if_not_exists = true` and the keyspace already existed.
    pub async fn create_keyspace(
        &self,
        spec: v1::KeyspaceSpec,
        if_not_exists: bool,
    ) -> Result<bool, ClientError> {
        let req_proto = v1::CreateKeyspaceRequest {
            spec: Some(spec),
            if_not_exists,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .create_keyspace(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.created)
    }

    /// Declaratively applies a namespace schema via `StrataAdmin::ApplySchema`.
    pub async fn apply_schema(
        &self,
        request: v1::ApplySchemaRequest,
    ) -> Result<v1::ApplySchemaResponse, ClientError> {
        self.execute_with_auth_retry(|chan, token| {
            let req = request.clone();
            async move {
                let mut admin = StrataAdminClient::new(chan);
                admin
                    .apply_schema(authorized_req(req, token.as_deref())?)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(RpcError::from)
            }
        })
        .await
    }

    /// Lists keyspaces in `namespace` via `StrataAdmin::ListKeyspaces`.
    pub async fn list_keyspaces(
        &self,
        namespace: &str,
    ) -> Result<Vec<v1::KeyspaceSpec>, ClientError> {
        let req_proto = v1::ListKeyspacesRequest {
            namespace: namespace.to_owned(),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .list_keyspaces(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.keyspaces)
    }

    /// Soft-drops `ks` via `StrataAdmin::DropKeyspace`.
    pub async fn drop_keyspace(
        &self,
        ks: &KeyspaceRef,
        grace_period_seconds: Option<u64>,
    ) -> Result<v1::DropKeyspaceResponse, ClientError> {
        let req_proto = v1::DropKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
            grace_period_seconds,
        };
        self.execute_with_auth_retry(|chan, token| {
            let req = req_proto.clone();
            async move {
                let mut admin = StrataAdminClient::new(chan);
                admin
                    .drop_keyspace(authorized_req(req, token.as_deref())?)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(RpcError::from)
            }
        })
        .await
    }

    /// Restores a soft-dropped keyspace during its grace window via `StrataAdmin::UndropKeyspace`.
    pub async fn undrop_keyspace(&self, ks: &KeyspaceRef) -> Result<bool, ClientError> {
        let req_proto = v1::UndropKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .undrop_keyspace(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.restored)
    }

    /// Lists registered change-feed consumers on `ks` via `StrataAdmin::ListConsumers`.
    pub async fn list_consumers(
        &self,
        ks: &KeyspaceRef,
    ) -> Result<Vec<v1::ConsumerInfo>, ClientError> {
        let req_proto = v1::ListConsumersRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .list_consumers(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.consumers)
    }

    /// Drops a registered change-feed consumer group via `StrataAdmin::DropConsumer`.
    pub async fn drop_consumer(
        &self,
        ks: &KeyspaceRef,
        consumer_group: &str,
        force: bool,
    ) -> Result<bool, ClientError> {
        let req_proto = v1::DropConsumerRequest {
            keyspace: Some(ks_to_proto(ks)),
            consumer_group: consumer_group.to_owned(),
            force,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .drop_consumer(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.dropped)
    }

    /// Fetches server-side index recommendations for `ks` via `StrataAdmin::GetIndexAdvice`.
    pub async fn get_index_advice(
        &self,
        ks: &KeyspaceRef,
    ) -> Result<Vec<v1::IndexRecommendation>, ClientError> {
        let req_proto = v1::GetIndexAdviceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .get_index_advice(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(resp.recommendations)
    }
}
