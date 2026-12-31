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

#[derive(Debug, Args)]
pub(crate) struct DrArgs {
    #[command(subcommand)]
    pub(crate) action: DrAction,
}

#[derive(Debug, Args)]
pub(crate) struct PromoteCliArgs {
    #[arg(long, default_value = "http://127.0.0.1:7000")]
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
    /// Plan switchover without freezing or promoting.
    #[arg(long, default_value_t = false)]
    dry_run: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum DrAction {
    /// Prints a node's DR role, generation, freeze status, mirror backlog, and replica lag.
    Status {
        #[arg(long, default_value = "http://127.0.0.1:7000")]
        endpoint: String,
    },
    /// Freezes an active region against new writes and optionally flushes pending DR mirrors.
    Freeze {
        #[arg(long, default_value = "http://127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, default_value = "")]
        region_id: String,
        #[arg(long)]
        reason: String,
        /// Flush pending DR secondary mirrors synchronously after freezing (RPO-0).
        #[arg(long, default_value_t = true)]
        flush_mirror: bool,
    },
    /// Promotes a standby region from generation `g` to `g + 1`.
    Promote(PromoteCliArgs),
    /// Planned RPO-0 switchover: freeze primary, drain mirrors, wait for standby, promote standby.
    Switchover(SwitchoverCliArgs),
}

pub(crate) async fn run_dr(args: DrArgs) -> Result<()> {
    match args.action {
        DrAction::Status { endpoint } => run_status(&endpoint).await,
        DrAction::Freeze {
            endpoint,
            region_id,
            reason,
            flush_mirror,
        } => run_freeze(&endpoint, region_id, reason, flush_mirror).await,
        DrAction::Promote(opts) => run_promote(opts).await,
        DrAction::Switchover(opts) => run_switchover(opts).await,
    }
}

async fn run_status(endpoint: &str) -> Result<()> {
    let mut client = StrataAdminClient::connect(endpoint.to_owned())
        .await
        .with_context(|| format!("connect StrataAdmin at {endpoint}"))?;
    let resp = client
        .get_dr_status(v1::GetDrStatusRequest {})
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
) -> Result<()> {
    let mut client = StrataAdminClient::connect(endpoint.to_owned())
        .await
        .with_context(|| format!("connect StrataAdmin at {endpoint}"))?;
    let resp = client
        .freeze_region(v1::FreezeRegionRequest {
            region_id,
            reason,
            flush_mirror,
        })
        .await
        .context("FreezeRegion RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "region_id": resp.region_id,
            "generation": resp.generation,
            "frozen_at_us": resp.frozen_at_us,
            "already_frozen": resp.already_frozen,
            "flushed_mirror_objects": resp.flushed_mirror_objects,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

async fn run_promote(opts: PromoteCliArgs) -> Result<()> {
    let mut client = StrataAdminClient::connect(opts.endpoint.clone())
        .await
        .with_context(|| format!("connect StrataAdmin at {}", opts.endpoint))?;
    let resp = client
        .promote_region(v1::PromoteRegionRequest {
            region_id: opts.region_id,
            target_owner_node_id: opts.new_owner,
            new_replicas: opts.replicas,
            active_region_endpoint: opts.active_region_endpoint,
            reason: opts.reason,
            dry_run: opts.dry_run,
        })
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

async fn run_switchover(opts: SwitchoverCliArgs) -> Result<()> {
    let mut primary = StrataAdminClient::connect(opts.primary_endpoint.clone())
        .await
        .with_context(|| format!("connect primary StrataAdmin at {}", opts.primary_endpoint))?;
    let mut standby = StrataAdminClient::connect(opts.standby_endpoint.clone())
        .await
        .with_context(|| format!("connect standby StrataAdmin at {}", opts.standby_endpoint))?;

    let p_status = primary
        .get_dr_status(v1::GetDrStatusRequest {})
        .await
        .context("query primary DR status")?
        .into_inner();
    let s_status = standby
        .get_dr_status(v1::GetDrStatusRequest {})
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
            .freeze_region(v1::FreezeRegionRequest {
                region_id: opts.old_region_id,
                reason: opts.reason.clone(),
                flush_mirror: true,
            })
            .await
            .context("freeze primary region")?
            .into_inner();
        wait_for_standby_settle(&mut standby, opts.converge_timeout_secs).await?;
        Some(resp)
    };

    let promo = standby
        .promote_region(v1::PromoteRegionRequest {
            region_id: opts.new_region_id,
            target_owner_node_id: opts.new_owner,
            new_replicas: opts.replicas,
            active_region_endpoint: Some(opts.standby_endpoint),
            reason: opts.reason,
            dry_run: opts.dry_run,
        })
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
    timeout_secs: u64,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
    let mut last_pos = None;
    let mut stable_ticks = 0_u8;
    while Instant::now() < deadline {
        let st = standby
            .get_dr_status(v1::GetDrStatusRequest {})
            .await
            .context("poll standby DR status during switchover")?
            .into_inner();
        if last_pos == Some(st.replica_applied_position) {
            stable_ticks += 1;
            if stable_ticks >= 2 {
                return Ok(());
            }
        } else {
            last_pos = Some(st.replica_applied_position);
            stable_ticks = 0;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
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
