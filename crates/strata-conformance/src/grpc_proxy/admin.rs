//! Forwarding `StrataAdmin` service for [`super::GrpcFaultProxy`].

use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;
use strata_proto::v1::strata_admin_server::StrataAdmin;
use tonic::{Request, Response, Status};

use super::{GrpcProxyInner, forward_req, forward_resp};

pub(super) struct ProxyAdmin(pub(super) GrpcProxyInner);

macro_rules! impl_proxy_admin {
    ($(($fn_name:ident, $path:literal, $req:ty, $resp:ty)),* $(,)?) => {
        #[tonic::async_trait]
        impl StrataAdmin for ProxyAdmin {
            async fn get_routing(
                &self,
                request: Request<v1::GetRoutingRequest>,
            ) -> Result<Response<v1::GetRoutingResponse>, Status> {
                let _ = self.0.before_rpc("/strata.v1.StrataAdmin/GetRouting").await?;
                let mut client = StrataAdminClient::new(self.0.channel.clone());
                let resp = client.get_routing(forward_req(request)).await?;
                let (meta, mut body, _ext) = resp.into_parts();
                let proxy_url = format!("http://{}", self.0.proxy_addr);
                if !body.partitions.is_empty() {
                    let mut rewrote = false;
                    for part in &mut body.partitions {
                        if !part.owner_addr.is_empty() {
                            part.owner_addr.clone_from(&proxy_url);
                            rewrote = true;
                        }
                        for rep in &mut part.replica_addrs {
                            if !rep.is_empty() {
                                rep.clone_from(&proxy_url);
                                rewrote = true;
                            }
                        }
                    }
                    if rewrote {
                        self.0.shared.record_routing_rewrite();
                    }
                }
                let mut out = Response::new(body);
                *out.metadata_mut() = meta;
                Ok(out)
            }

            $(
                async fn $fn_name(&self, request: Request<$req>) -> Result<Response<$resp>, Status> {
                    let _ = self.0.before_rpc($path).await?;
                    let mut client = StrataAdminClient::new(self.0.channel.clone());
                    let resp = client.$fn_name(forward_req(request)).await?;
                    Ok(forward_resp(resp))
                }
            )*
        }
    };
}

impl_proxy_admin!(
    (
        create_keyspace,
        "/strata.v1.StrataAdmin/CreateKeyspace",
        v1::CreateKeyspaceRequest,
        v1::CreateKeyspaceResponse
    ),
    (
        describe_keyspace,
        "/strata.v1.StrataAdmin/DescribeKeyspace",
        v1::DescribeKeyspaceRequest,
        v1::DescribeKeyspaceResponse
    ),
    (
        list_keyspaces,
        "/strata.v1.StrataAdmin/ListKeyspaces",
        v1::ListKeyspacesRequest,
        v1::ListKeyspacesResponse
    ),
    (
        apply_schema,
        "/strata.v1.StrataAdmin/ApplySchema",
        v1::ApplySchemaRequest,
        v1::ApplySchemaResponse
    ),
    (
        drop_keyspace,
        "/strata.v1.StrataAdmin/DropKeyspace",
        v1::DropKeyspaceRequest,
        v1::DropKeyspaceResponse
    ),
    (
        undrop_keyspace,
        "/strata.v1.StrataAdmin/UndropKeyspace",
        v1::UndropKeyspaceRequest,
        v1::UndropKeyspaceResponse
    ),
    (
        get_index_advice,
        "/strata.v1.StrataAdmin/GetIndexAdvice",
        v1::GetIndexAdviceRequest,
        v1::GetIndexAdviceResponse
    ),
    (
        split_partition,
        "/strata.v1.StrataAdmin/SplitPartition",
        v1::SplitPartitionRequest,
        v1::SplitPartitionResponse
    ),
    (
        ensure_consumer,
        "/strata.v1.StrataAdmin/EnsureConsumer",
        v1::EnsureConsumerRequest,
        v1::EnsureConsumerResponse
    ),
    (
        list_consumers,
        "/strata.v1.StrataAdmin/ListConsumers",
        v1::ListConsumersRequest,
        v1::ListConsumersResponse
    ),
    (
        drop_consumer,
        "/strata.v1.StrataAdmin/DropConsumer",
        v1::DropConsumerRequest,
        v1::DropConsumerResponse
    ),
    (
        drain_node,
        "/strata.v1.StrataAdmin/DrainNode",
        v1::DrainNodeRequest,
        v1::DrainNodeResponse
    ),
    (
        scrub,
        "/strata.v1.StrataAdmin/Scrub",
        v1::ScrubRequest,
        v1::ScrubResponse
    ),
    (
        restore_to_point,
        "/strata.v1.StrataAdmin/RestoreToPoint",
        v1::RestoreToPointRequest,
        v1::RestoreToPointResponse
    ),
    (
        restore_cluster,
        "/strata.v1.StrataAdmin/RestoreCluster",
        v1::RestoreClusterRequest,
        v1::RestoreClusterResponse
    ),
    (
        unsafe_recover,
        "/strata.v1.StrataAdmin/UnsafeRecover",
        v1::UnsafeRecoverRequest,
        v1::UnsafeRecoverResponse
    ),
    (
        set_upgrade_gate,
        "/strata.v1.StrataAdmin/SetUpgradeGate",
        v1::SetUpgradeGateRequest,
        v1::SetUpgradeGateResponse
    ),
    (
        get_upgrade_gate,
        "/strata.v1.StrataAdmin/GetUpgradeGate",
        v1::GetUpgradeGateRequest,
        v1::GetUpgradeGateResponse
    ),
    (
        health,
        "/strata.v1.StrataAdmin/Health",
        v1::HealthRequest,
        v1::HealthResponse
    ),
    (
        get_dr_status,
        "/strata.v1.StrataAdmin/GetDrStatus",
        v1::GetDrStatusRequest,
        v1::GetDrStatusResponse
    ),
    (
        freeze_region,
        "/strata.v1.StrataAdmin/FreezeRegion",
        v1::FreezeRegionRequest,
        v1::FreezeRegionResponse
    ),
    (
        promote_region,
        "/strata.v1.StrataAdmin/PromoteRegion",
        v1::PromoteRegionRequest,
        v1::PromoteRegionResponse
    ),
);
