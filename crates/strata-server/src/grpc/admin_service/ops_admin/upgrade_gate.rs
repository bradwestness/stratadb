//! Rolling-upgrade gate control-plane handlers (`SetUpgradeGate`, `GetUpgradeGate`).

use strata_node::ops::{UpgradeGate, load_upgrade_gate, set_upgrade_gate};
use strata_proto::v1;
use strata_substrate::{Clock, Env};
use tokio::sync::watch;
use tonic::Status;

use crate::grpc::ServerContext;
use crate::grpc::auth::VerifiedCaller;

use super::{actor_from_caller, map_ops_error, run_or_shutdown};

pub(in crate::grpc::admin_service) async fn set_upgrade_gate_op(
    ctx: &ServerContext,
    req: v1::SetUpgradeGateRequest,
    caller: Option<&VerifiedCaller>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::SetUpgradeGateResponse, Status> {
    if req.reason.trim().is_empty() {
        return Err(Status::invalid_argument(
            "SetUpgradeGate requires a non-empty reason",
        ));
    }
    let updated_at_us = ctx.env.clock().wall().0;
    let gate = UpgradeGate {
        paused: req.paused,
        target_version: req.target_version,
        updated_at_us,
        reason: req.reason,
    };
    let audit_path = run_or_shutdown(
        shutdown_rx,
        set_upgrade_gate(
            ctx.env.primary_store(),
            ctx.generation().get(),
            &gate,
            actor_from_caller(caller),
        ),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(v1::SetUpgradeGateResponse {
        paused: gate.paused,
        target_version: gate.target_version,
        updated_at_micros: i64::try_from(gate.updated_at_us).unwrap_or(i64::MAX),
        reason: gate.reason,
        audit_record_path: audit_path.as_str().to_owned(),
    })
}

pub(in crate::grpc::admin_service) async fn get_upgrade_gate_op(
    ctx: &ServerContext,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<v1::GetUpgradeGateResponse, Status> {
    let gate = run_or_shutdown(
        shutdown_rx,
        load_upgrade_gate(ctx.env.primary_store(), ctx.generation().get()),
    )
    .await?
    .map_err(|e| map_ops_error(&e))?;
    Ok(match gate {
        Some(g) => v1::GetUpgradeGateResponse {
            configured: true,
            paused: g.paused,
            target_version: g.target_version,
            updated_at_micros: i64::try_from(g.updated_at_us).unwrap_or(i64::MAX),
            reason: g.reason,
        },
        None => v1::GetUpgradeGateResponse {
            configured: false,
            paused: false,
            target_version: String::new(),
            updated_at_micros: 0,
            reason: String::new(),
        },
    })
}
