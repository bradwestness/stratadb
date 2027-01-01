//! Cross-region disaster recovery orchestration CLI (`strata-cli dr`).
//!
//! Supports `status`, `freeze`, `promote`, and planned RPO-0 `switchover` (`freeze -> drain ->
//! converge standby -> promote gen-(g+1)`), emitting machine-readable JSON on stdout.

use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde_json::json;
use strata_proto::v1;
use strata_proto::v1::strata_admin_client::StrataAdminClient;

use crate::rpc_client::{ConnectionAuthArgs, authed_request, connect_admin};

const STANDBY_POLL_STEP: Duration = Duration::from_millis(500);

#[derive(Debug, Args)]
pub(crate) struct DrArgs {
    #[command(subcommand)]
    pub(crate) action: DrAction,
}

#[derive(Debug, Args)]
pub(crate) struct PromoteCliArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    endpoint: String,
    #[arg(long, default_value = "")]
    region_id: String,
    #[arg(long)]
    new_owner: String,
    /// Replica node IDs in the newly promoted region (repeatable).
    #[arg(long = "replica")]
    replicas: Vec<String>,
    /// Optional endpoint advertised for the newly active region.
    #[arg(long)]
    active_region_endpoint: Option<String>,
    #[arg(long)]
    reason: String,
    /// Plan promotion without mutating object storage.
    #[arg(long, default_value_t = false)]
    dry_run: bool,
}

#[derive(Debug, Args)]
pub(crate) struct SwitchoverCliArgs {
    #[arg(long)]
    primary_endpoint: String,
    #[arg(long)]
    standby_endpoint: String,
    #[arg(long, default_value = "")]
    old_region_id: String,
    #[arg(long, default_value = "")]
    new_region_id: String,
    #[arg(long)]
    new_owner: String,
    /// Replica node IDs in the newly promoted region (repeatable).
    #[arg(long = "replica")]
    replicas: Vec<String>,
    #[arg(long)]
    reason: String,
    /// Maximum seconds to wait for standby replica lag to stabilize before promoting.
    #[arg(long, default_value_t = 30)]
    converge_timeout_secs: u64,
    /// Required unchanged standby duration (ms) before switchover promotes.
    #[arg(long, default_value_t = 2_500)]
    settle_window_ms: u64,
    /// Plan switchover without freezing or promoting.
    #[arg(long, default_value_t = false)]
    dry_run: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum DrAction {
    /// Prints a node's DR role, generation, freeze status, mirror backlog, and replica lag.
    Status {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
    },
    /// Freezes an active region against new writes and optionally flushes pending DR mirrors.
    Freeze {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, default_value = "")]
        region_id: String,
        #[arg(long)]
        reason: String,
        /// Flush pending DR secondary mirrors synchronously after freezing (RPO-0).
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        flush_mirror: bool,
    },
    /// Promotes a standby region from generation `g` to `g + 1`.
    Promote(PromoteCliArgs),
    /// Planned RPO-0 switchover: freeze primary, drain mirrors, wait for standby, promote standby.
    Switchover(SwitchoverCliArgs),
}

pub(crate) async fn run_dr(args: DrArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    match args.action {
        DrAction::Status { endpoint } => run_status(&endpoint, auth).await,
        DrAction::Freeze {
            endpoint,
            region_id,
            reason,
            flush_mirror,
        } => run_freeze(&endpoint, region_id, reason, flush_mirror, auth).await,
        DrAction::Promote(opts) => run_promote(opts, auth).await,
        DrAction::Switchover(opts) => run_switchover(opts, auth).await,
    }
}

async fn run_status(endpoint: &str, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .get_dr_status(authed_request(v1::GetDrStatusRequest {}, auth)?)
        .await
        .context("GetDrStatus RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "role": resp.role,
            "generation": resp.generation,
            "frozen": resp.frozen,
            "mirror_pending_items": resp.mirror_pending_items,
            "replica_lag_ms": resp.replica_lag_ms,
            "replica_applied_position": resp.replica_applied_position,
            "replica_applied_epoch": resp.replica_applied_epoch,
            "active_region_endpoint": resp.active_region_endpoint,
        })
    );
    Ok(())
}

async fn run_freeze(
    endpoint: &str,
    region_id: String,
    reason: String,
    flush_mirror: bool,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .freeze_region(authed_request(
            v1::FreezeRegionRequest {
                region_id,
                reason,
                flush_mirror,
            },
            auth,
        )?)
        .await
        .context("FreezeRegion RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "region_id": resp.region_id,
            "generation": resp.generation,
            "frozen_at_micros": resp.frozen_at_micros,
            "already_frozen": resp.already_frozen,
            "flushed_mirror_objects": resp.flushed_mirror_objects,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

async fn run_promote(opts: PromoteCliArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut client = connect_admin(&opts.endpoint, auth).await?;
    let resp = client
        .promote_region(authed_request(
            v1::PromoteRegionRequest {
                region_id: opts.region_id,
                target_owner_node_id: opts.new_owner,
                new_replicas: opts.replicas,
                active_region_endpoint: opts.active_region_endpoint,
                reason: opts.reason,
                dry_run: opts.dry_run,
            },
            auth,
        )?)
        .await
        .context("PromoteRegion RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "region_id": resp.region_id,
            "previous_generation": resp.previous_generation,
            "new_generation": resp.new_generation,
            "promoted_partitions": resp.promoted_partitions,
            "promoted_schemas": resp.promoted_schemas,
            "materialized_documents": resp.materialized_documents,
            "applied_position": resp.applied_position,
            "dry_run": resp.dry_run,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

async fn run_switchover(opts: SwitchoverCliArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut primary = connect_admin(&opts.primary_endpoint, auth).await?;
    let mut standby = connect_admin(&opts.standby_endpoint, auth).await?;

    let p_status = primary
        .get_dr_status(authed_request(v1::GetDrStatusRequest {}, auth)?)
        .await
        .context("query primary DR status")?
        .into_inner();
    let s_status = standby
        .get_dr_status(authed_request(v1::GetDrStatusRequest {}, auth)?)
        .await
        .context("query standby DR status")?
        .into_inner();
    if p_status.role != "active" {
        bail!(
            "primary endpoint {} has DR role {:?}, expected \"active\"",
            opts.primary_endpoint,
            p_status.role
        );
    }
    if s_status.role != "read-replica" {
        bail!(
            "standby endpoint {} has DR role {:?}, expected \"read-replica\"",
            opts.standby_endpoint,
            s_status.role
        );
    }

    let freeze_resp = if opts.dry_run {
        None
    } else {
        let resp = primary
            .freeze_region(authed_request(
                v1::FreezeRegionRequest {
                    region_id: opts.old_region_id,
                    reason: opts.reason.clone(),
                    flush_mirror: true,
                },
                auth,
            )?)
            .await
            .context("freeze primary region")?
            .into_inner();
        wait_for_standby_settle(
            &mut standby,
            auth,
            opts.converge_timeout_secs,
            Duration::from_millis(opts.settle_window_ms.max(500)),
        )
        .await?;
        Some(resp)
    };

    let promo = standby
        .promote_region(authed_request(
            v1::PromoteRegionRequest {
                region_id: opts.new_region_id,
                target_owner_node_id: opts.new_owner,
                new_replicas: opts.replicas,
                active_region_endpoint: Some(opts.standby_endpoint),
                reason: opts.reason,
                dry_run: opts.dry_run,
            },
            auth,
        )?)
        .await
        .context("promote standby region")?
        .into_inner();

    println!(
        "{}",
        json!({
            "dry_run": opts.dry_run,
            "freeze": freeze_resp.map(|f| json!({
                "region_id": f.region_id,
                "generation": f.generation,
                "flushed_mirror_objects": f.flushed_mirror_objects,
                "audit_record_path": f.audit_record_path,
            })),
            "promotion": {
                "region_id": promo.region_id,
                "previous_generation": promo.previous_generation,
                "new_generation": promo.new_generation,
                "promoted_partitions": promo.promoted_partitions,
                "promoted_schemas": promo.promoted_schemas,
                "materialized_documents": promo.materialized_documents,
                "applied_position": promo.applied_position,
                "audit_record_path": promo.audit_record_path,
            }
        })
    );
    Ok(())
}

async fn wait_for_standby_settle(
    standby: &mut StrataAdminClient<tonic::transport::Channel>,
    auth: &ConnectionAuthArgs,
    timeout_secs: u64,
    settle_window: Duration,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(3));
    let mut last_pos: Option<u64> = None;
    let mut stable_since: Option<Instant> = None;
    while Instant::now() < deadline {
        let st = standby
            .get_dr_status(authed_request(v1::GetDrStatusRequest {}, auth)?)
            .await
            .context("poll standby DR status during switchover")?
            .into_inner();
        let now = Instant::now();
        if last_pos == Some(st.replica_applied_position) {
            let since = *stable_since.get_or_insert(now);
            if now.saturating_duration_since(since) >= settle_window {
                return Ok(());
            }
        } else {
            last_pos = Some(st.replica_applied_position);
            stable_since = Some(now);
        }
        tokio::time::sleep(STANDBY_POLL_STEP).await;
    }
    bail!(
        "standby replica did not settle within {timeout_secs}s (last applied position: {last_pos:?})"
    )
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Debug, Parser)]
    struct Wrapper {
        #[command(flatten)]
        dr: DrArgs,
    }

    #[test]
    fn parses_dr_status_freeze_promote_and_switchover() {
        let st = Wrapper::try_parse_from(["dr", "status", "--endpoint", "http://a:7000"])
            .expect("parse status");
        assert!(
            matches!(st.dr.action, DrAction::Status { endpoint } if endpoint == "http://a:7000")
        );

        let fr = Wrapper::try_parse_from([
            "dr",
            "freeze",
            "--endpoint",
            "http://a:7000",
            "--region-id",
            "us-east-1",
            "--reason",
            "maintenance",
        ])
        .expect("parse freeze");
        assert!(matches!(
            fr.dr.action,
            DrAction::Freeze {
                flush_mirror: true,
                ..
            }
        ));

        let pr = Wrapper::try_parse_from([
            "dr",
            "promote",
            "--endpoint",
            "http://b:7000",
            "--new-owner",
            "node-b1",
            "--replica",
            "node-b1",
            "--replica",
            "node-b2",
            "--reason",
            "failover",
            "--dry-run",
        ])
        .expect("parse promote");
        assert!(matches!(
            pr.dr.action,
            DrAction::Promote(PromoteCliArgs {
                dry_run: true,
                replicas,
                ..
            }) if replicas.len() == 2
        ));

        let sw = Wrapper::try_parse_from([
            "dr",
            "switchover",
            "--primary-endpoint",
            "http://a:7000",
            "--standby-endpoint",
            "http://b:7000",
            "--new-owner",
            "node-b1",
            "--reason",
            "planned",
            "--converge-timeout-secs",
            "15",
        ])
        .expect("parse switchover");
        assert!(matches!(
            sw.dr.action,
            DrAction::Switchover(SwitchoverCliArgs {
                converge_timeout_secs: 15,
                dry_run: false,
                ..
            })
        ));
    }
}
