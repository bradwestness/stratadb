//! Cluster operator control-plane CLI subcommands (`drain`, `upgrade-gate`, `scrub`,
//! `restore-to-point`, `restore-cluster`, `unsafe-recover`, and `split`).

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde_json::json;
use strata_keys::encode_tuple;
use strata_proto::v1;
use stratadb_client::{KeyspaceRef, PatternElem, parse_key_pattern_string};

use crate::rpc_client::{ConnectionAuthArgs, authed_request, connect_admin};

#[derive(Debug, Args)]
pub(crate) struct DrainArgs {
    /// Target node ID to drain (defaults to the contacted node when omitted).
    #[arg(default_value = "")]
    pub(crate) node_id: String,
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    /// Clear draining mode instead of draining the node.
    #[arg(long, default_value_t = false)]
    pub(crate) resume: bool,
    #[arg(long, default_value = "operator drain")]
    pub(crate) reason: String,
}

#[derive(Debug, Args)]
pub(crate) struct UpgradeGateArgs {
    #[command(subcommand)]
    pub(crate) action: UpgradeGateAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum UpgradeGateAction {
    /// Reads the current cluster rolling-upgrade automation gate state.
    Get {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
    },
    /// Pauses or resumes automated membership/rebalance/split background loops.
    Set {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, action = clap::ArgAction::Set)]
        paused: bool,
        #[arg(long, default_value = "")]
        target_version: String,
        #[arg(long, default_value = "rolling upgrade")]
        reason: String,
    },
}

#[derive(Debug, Args)]
pub(crate) struct ScrubArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    /// Partition ID to scrub (defaults to the node's bootstrap partition when omitted).
    #[arg(long, default_value = "")]
    pub(crate) partition_id: String,
    /// Cluster generation to scrub (defaults to the node's active generation).
    #[arg(long)]
    pub(crate) generation: Option<u64>,
}

#[derive(Debug, Args)]
pub(crate) struct RestoreToPointArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    #[arg(long, default_value = "")]
    pub(crate) source_partition_id: String,
    #[arg(long, default_value = "")]
    pub(crate) target_partition_id: String,
    /// Inclusive UTC Unix timestamp in microseconds to restore up to.
    #[arg(long, alias = "target-timestamp-us")]
    pub(crate) target_timestamp_micros: i64,
    #[arg(long, default_value = "point-in-time recovery")]
    pub(crate) reason: String,
}

#[derive(Debug, Args)]
pub(crate) struct RestoreClusterArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    #[arg(long)]
    pub(crate) generation: Option<u64>,
    #[arg(long, default_value_t = false)]
    pub(crate) dry_run: bool,
    #[arg(long, default_value = "cluster restore")]
    pub(crate) reason: String,
}

#[derive(Debug, Args)]
pub(crate) struct UnsafeRecoverArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    #[arg(long, default_value = "")]
    pub(crate) partition_id: String,
    #[arg(long, default_value = "")]
    pub(crate) new_owner: String,
    #[arg(long)]
    pub(crate) reason: String,
}

#[derive(Debug, Args)]
pub(crate) struct SplitArgs {
    #[arg(long, default_value = "127.0.0.1:7000")]
    pub(crate) endpoint: String,
    #[arg(long, default_value = "default/default")]
    pub(crate) keyspace: String,
    #[arg(long)]
    pub(crate) partition_id: String,
    #[arg(long)]
    pub(crate) left_child_id: String,
    #[arg(long)]
    pub(crate) right_child_id: String,
    /// Optional explicit colon-separated tuple split key (e.g. `tenant:m`).
    #[arg(long)]
    pub(crate) split_key: Option<String>,
}

pub(crate) async fn run_drain(args: DrainArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let resp = client
        .drain_node(authed_request(
            v1::DrainNodeRequest {
                node_id: args.node_id,
                drain: !args.resume,
                reason: args.reason,
            },
            auth,
        )?)
        .await
        .context("DrainNode RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "node_id": resp.node_id,
            "draining": resp.draining,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

pub(crate) async fn run_upgrade_gate(
    args: UpgradeGateArgs,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    match args.action {
        UpgradeGateAction::Get { endpoint } => {
            let mut client = connect_admin(&endpoint, auth).await?;
            let resp = client
                .get_upgrade_gate(authed_request(v1::GetUpgradeGateRequest {}, auth)?)
                .await
                .context("GetUpgradeGate RPC failed")?
                .into_inner();
            println!(
                "{}",
                json!({
                    "configured": resp.configured,
                    "paused": resp.paused,
                    "target_version": resp.target_version,
                    "updated_at_micros": resp.updated_at_micros,
                    "reason": resp.reason,
                })
            );
        }
        UpgradeGateAction::Set {
            endpoint,
            paused,
            target_version,
            reason,
        } => {
            let mut client = connect_admin(&endpoint, auth).await?;
            let resp = client
                .set_upgrade_gate(authed_request(
                    v1::SetUpgradeGateRequest {
                        paused,
                        target_version,
                        reason,
                    },
                    auth,
                )?)
                .await
                .context("SetUpgradeGate RPC failed")?
                .into_inner();
            println!(
                "{}",
                json!({
                    "paused": resp.paused,
                    "target_version": resp.target_version,
                    "updated_at_micros": resp.updated_at_micros,
                    "reason": resp.reason,
                    "audit_record_path": resp.audit_record_path,
                })
            );
        }
    }
    Ok(())
}

pub(crate) async fn run_scrub(args: ScrubArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let resp = client
        .scrub(authed_request(
            v1::ScrubRequest {
                partition_id: args.partition_id,
                generation: args.generation,
            },
            auth,
        )?)
        .await
        .context("Scrub RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "partition_id": resp.partition_id,
            "ssts_checked": resp.ssts_checked,
            "bytes_checked": resp.bytes_checked,
            "issues": resp.issues,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

pub(crate) async fn run_restore_to_point(
    args: RestoreToPointArgs,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let resp = client
        .restore_to_point(authed_request(
            v1::RestoreToPointRequest {
                source_partition_id: args.source_partition_id,
                target_partition_id: args.target_partition_id,
                target_timestamp_micros: args.target_timestamp_micros,
                reason: args.reason,
            },
            auth,
        )?)
        .await
        .context("RestoreToPoint RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "restored_documents": resp.restored_documents,
            "skipped_after_target": resp.skipped_after_target,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

pub(crate) async fn run_restore_cluster(
    args: RestoreClusterArgs,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let resp = client
        .restore_cluster(authed_request(
            v1::RestoreClusterRequest {
                generation: args.generation,
                dry_run: args.dry_run,
                reason: args.reason,
            },
            auth,
        )?)
        .await
        .context("RestoreCluster RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "restored_heads": resp.restored_heads,
            "restored_schemas": resp.restored_schemas,
            "copied_objects": resp.copied_objects,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

pub(crate) async fn run_unsafe_recover(
    args: UnsafeRecoverArgs,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let resp = client
        .unsafe_recover(authed_request(
            v1::UnsafeRecoverRequest {
                partition_id: args.partition_id,
                new_owner: args.new_owner,
                reason: args.reason,
            },
            auth,
        )?)
        .await
        .context("UnsafeRecover RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "partition_id": resp.partition_id,
            "previous_epoch": resp.previous_epoch,
            "new_epoch": resp.new_epoch,
            "new_owner": resp.new_owner,
            "audit_record_path": resp.audit_record_path,
        })
    );
    Ok(())
}

pub(crate) async fn run_split(args: SplitArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    let mut client = connect_admin(&args.endpoint, auth).await?;
    let ks = KeyspaceRef::resolve(&args.keyspace, "default");
    let split_key = args
        .split_key
        .as_deref()
        .map(encode_exact_key_tuple)
        .transpose()?;
    let resp = client
        .split_partition(authed_request(
            v1::SplitPartitionRequest {
                keyspace: Some(v1::KeyspaceRef {
                    namespace: ks.namespace,
                    keyspace: ks.keyspace,
                }),
                partition_id: args.partition_id,
                left_child_id: args.left_child_id,
                right_child_id: args.right_child_id,
                split_key,
            },
            auth,
        )?)
        .await
        .context("SplitPartition RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "parent_partition_id": resp.parent_partition_id,
            "left_child_id": resp.left_child_id,
            "right_child_id": resp.right_child_id,
            "seal_position": resp.seal_position,
            "routing_version": resp.routing_version,
        })
    );
    Ok(())
}

fn encode_exact_key_tuple(raw: &str) -> Result<bytes::Bytes> {
    let pat = parse_key_pattern_string(raw)?;
    let mut elems = Vec::with_capacity(pat.0.len());
    for elem in pat.0 {
        match elem {
            PatternElem::Eq(k) => elems.push(k),
            PatternElem::Any => bail!("wildcards ('*') are not allowed in --split-key"),
        }
    }
    Ok(encode_tuple(&elems)?)
}
