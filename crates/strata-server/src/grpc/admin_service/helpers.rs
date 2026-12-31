//! Shared authorization and head-loading helpers for [`super::StrataAdminService`].

use strata_node::coord::{PartitionHead, load_head};
use strata_node::security::AccessLevel;
use strata_proto::v1;
use strata_substrate::{ObjectStore, VersionToken};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::auth::{GrpcPeerInfo, VerifiedCaller};
use crate::grpc::data_service::replica_ops::ensure_not_read_replica;
use crate::grpc::{ServerContext, map_coord_error, wait_for_shutdown};

pub(super) async fn auth_ks(
    ctx: &ServerContext,
    meta: &tonic::metadata::MetadataMap,
    peer: &GrpcPeerInfo,
    ks: Option<&v1::KeyspaceRef>,
    level: AccessLevel,
) -> Result<(), Status> {
    let ns = ks
        .map(|k| k.namespace.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(strata_proto::validate::DEFAULT_NAMESPACE);
    ctx.authorize_grpc(meta, peer, ns, None, level).await?;
    if level != AccessLevel::Read {
        ensure_not_read_replica(ctx)?;
    }
    Ok(())
}

pub(super) async fn auth_ns(
    ctx: &ServerContext,
    meta: &tonic::metadata::MetadataMap,
    peer: &GrpcPeerInfo,
    namespace: &str,
    level: AccessLevel,
) -> Result<Option<VerifiedCaller>, Status> {
    let ns = if namespace.is_empty() {
        strata_proto::validate::DEFAULT_NAMESPACE
    } else {
        namespace
    };
    let caller = ctx.authorize_grpc(meta, peer, ns, None, level).await?;
    if level != AccessLevel::Read {
        ensure_not_read_replica(ctx)?;
    }
    Ok(caller)
}

pub(super) async fn load_head_or_shutdown<S: ObjectStore>(
    store: &S,
    partition_id: &str,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<(PartitionHead, VersionToken), Status> {
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    let head_fut = load_head(store, partition_id);
    let result = tokio::select! {
        biased;
        () = wait_for_shutdown(shutdown_rx) => {
            return Err(Status::unavailable("server shutting down"));
        }
        res = head_fut => res.map_err(|e| map_coord_error(&e))?,
    };
    if *shutdown_rx.borrow() {
        return Err(Status::unavailable("server shutting down"));
    }
    Ok(result)
}
