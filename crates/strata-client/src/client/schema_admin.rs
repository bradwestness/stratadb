//! Application-level keyspace schema, consumer lifecycle, upgrade-gate, and index-advice
//! admin RPCs on [`super::StrataClient`] using clean domain types (no protobuf leakage).

use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;

use crate::error::ClientError;
use crate::types::KeyspaceRef;
use crate::wire::ks_to_proto;

use super::StrataClient;
use super::retry::{RpcError, authorized_req};
use super::schema_types::{
    ApplySchemaRequest, ApplySchemaResponse, ConsumerInfo, DropKeyspaceOutcome,
    IndexRecommendation, KeyspaceSpec, SchemaChange, UpgradeGateStatus, index_rec_from_proto,
    keyspace_spec_from_proto, keyspace_spec_to_proto,
};

impl StrataClient {
    /// Creates a keyspace via `StrataAdmin::CreateKeyspace`.
    pub async fn create_keyspace(
        &self,
        spec: &KeyspaceSpec,
        if_not_exists: bool,
    ) -> Result<bool, ClientError> {
        let req_proto = v1::CreateKeyspaceRequest {
            spec: Some(keyspace_spec_to_proto(spec)),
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

    /// Declaratively applies a namespace schema (and optional RBAC `access` policy) via
    /// `StrataAdmin::ApplySchema`.
    pub async fn apply_schema(
        &self,
        request: &ApplySchemaRequest,
    ) -> Result<ApplySchemaResponse, ClientError> {
        let req_proto = v1::ApplySchemaRequest {
            namespace: request.namespace.clone(),
            keyspaces: request
                .keyspaces
                .iter()
                .map(keyspace_spec_to_proto)
                .collect(),
            dry_run: request.dry_run,
            expected_schema_versions: request
                .expected_schema_versions
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
            drop_keyspaces: request.drop_keyspaces.clone(),
            drop_grace_seconds: request.drop_grace_seconds,
            access: request.access.as_ref().map(|a| v1::NamespaceAccessSpec {
                read: a.read.clone(),
                write: a.write.clone(),
                admin: a.admin.clone(),
            }),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .apply_schema(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(ApplySchemaResponse {
            applied: resp.applied,
            changes: resp
                .changes
                .into_iter()
                .map(|c| SchemaChange {
                    target: c.target,
                    action: c.action,
                    detail: c.detail,
                })
                .collect(),
        })
    }

    /// Describes a single keyspace via `StrataAdmin::DescribeKeyspace`.
    pub async fn describe_keyspace(&self, ks: &KeyspaceRef) -> Result<KeyspaceSpec, ClientError> {
        Ok(self.describe_keyspace_full(ks).await?.spec)
    }

    /// Describes a single keyspace including its `routing_version` and `schema_version`
    /// (for optimistic `ApplySchemaRequest.expected_schema_versions` guards).
    pub async fn describe_keyspace_full(
        &self,
        ks: &KeyspaceRef,
    ) -> Result<super::schema_types::KeyspaceDescription, ClientError> {
        let req_proto = v1::DescribeKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
        };
        let resp = self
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
        let spec = resp.spec.ok_or_else(|| ClientError::Internal {
            message: "DescribeKeyspace response missing spec".to_owned(),
        })?;
        Ok(super::schema_types::KeyspaceDescription {
            spec: keyspace_spec_from_proto(spec),
            routing_version: resp.routing_version,
            schema_version: resp.schema_version,
        })
    }

    /// Lists keyspaces in `namespace` via `StrataAdmin::ListKeyspaces`.
    pub async fn list_keyspaces(&self, namespace: &str) -> Result<Vec<KeyspaceSpec>, ClientError> {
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
        Ok(resp
            .keyspaces
            .into_iter()
            .map(keyspace_spec_from_proto)
            .collect())
    }

    /// Soft-drops `ks` via `StrataAdmin::DropKeyspace`.
    pub async fn drop_keyspace(
        &self,
        ks: &KeyspaceRef,
        grace_period_seconds: Option<u64>,
    ) -> Result<DropKeyspaceOutcome, ClientError> {
        let req_proto = v1::DropKeyspaceRequest {
            keyspace: Some(ks_to_proto(ks)),
            grace_period_seconds,
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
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
            .await?;
        Ok(DropKeyspaceOutcome {
            dropped: resp.dropped,
            purge_after_ms: resp.purge_after_ms,
        })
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
    pub async fn list_consumers(&self, ks: &KeyspaceRef) -> Result<Vec<ConsumerInfo>, ClientError> {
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
        Ok(resp
            .consumers
            .into_iter()
            .map(|c| ConsumerInfo {
                consumer_group: c.consumer_group,
                created_by: c.created_by,
                recent_principals: c.recent_principals,
                last_active_at_ms: c.last_active_at_ms,
                lag: c.lag,
                dead_letter_count: c.dead_letter_count,
                drop_after_ms: c.drop_after_ms,
                drop_pending: c.drop_pending,
                dropping: c.dropping,
            })
            .collect())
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
    ) -> Result<Vec<IndexRecommendation>, ClientError> {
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
        Ok(resp
            .recommendations
            .into_iter()
            .map(index_rec_from_proto)
            .collect())
    }

    /// Configures the cluster rolling-upgrade automation gate via `StrataAdmin::SetUpgradeGate`.
    pub async fn set_upgrade_gate(
        &self,
        paused: bool,
        target_version: &str,
        reason: &str,
    ) -> Result<UpgradeGateStatus, ClientError> {
        let req_proto = v1::SetUpgradeGateRequest {
            paused,
            target_version: target_version.to_owned(),
            reason: reason.to_owned(),
        };
        let resp = self
            .execute_with_auth_retry(|chan, token| {
                let req = req_proto.clone();
                async move {
                    let mut admin = StrataAdminClient::new(chan);
                    admin
                        .set_upgrade_gate(authorized_req(req, token.as_deref())?)
                        .await
                        .map(tonic::Response::into_inner)
                        .map_err(RpcError::from)
                }
            })
            .await?;
        Ok(UpgradeGateStatus {
            configured: true,
            paused: resp.paused,
            target_version: resp.target_version,
            updated_at_micros: resp.updated_at_micros,
            reason: resp.reason,
            audit_record_path: Some(resp.audit_record_path),
        })
    }

    /// Reads the current rolling-upgrade automation gate status via `StrataAdmin::GetUpgradeGate`.
    pub async fn get_upgrade_gate(&self) -> Result<UpgradeGateStatus, ClientError> {
        let resp = self
            .execute_with_auth_retry(|chan, token| async move {
                let mut admin = StrataAdminClient::new(chan);
                admin
                    .get_upgrade_gate(authorized_req(
                        v1::GetUpgradeGateRequest {},
                        token.as_deref(),
                    )?)
                    .await
                    .map(tonic::Response::into_inner)
                    .map_err(RpcError::from)
            })
            .await?;
        Ok(UpgradeGateStatus {
            configured: resp.configured,
            paused: resp.paused,
            target_version: resp.target_version,
            updated_at_micros: resp.updated_at_micros,
            reason: resp.reason,
            audit_record_path: None,
        })
    }
}
