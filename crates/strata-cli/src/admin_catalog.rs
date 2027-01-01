//! Catalog, declarative schema, and consumer-group operator subcommands
//! (`schema apply`, `keyspace list|describe|drop|undrop`, and `consumer list|drop`).

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use strata_proto::v1;
use stratadb_client::KeyspaceRef;

use crate::rpc_client::{ConnectionAuthArgs, authed_request, connect_admin};
use crate::schema_file::{SchemaFile, build_apply_schema_request};

#[derive(Debug, Args)]
pub(crate) struct SchemaArgs {
    #[command(subcommand)]
    pub(crate) action: SchemaAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum SchemaAction {
    /// Applies (or plans via `--dry-run`) a declarative JSON schema file (`ApplySchema`).
    Apply {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        file: PathBuf,
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },
}

#[derive(Debug, Args)]
pub(crate) struct KeyspaceArgs {
    #[command(subcommand)]
    pub(crate) action: KeyspaceAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum KeyspaceAction {
    /// Lists keyspaces in a namespace.
    List {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, default_value = "default")]
        namespace: String,
    },
    /// Describes a keyspace's schema and routing version.
    Describe {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        keyspace: String,
    },
    /// Soft-drops a keyspace with an optional grace period before physical purge.
    Drop {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        keyspace: String,
        #[arg(long)]
        grace_period_seconds: Option<u64>,
    },
    /// Restores a soft-dropped keyspace prior to its purge deadline.
    Undrop {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        keyspace: String,
    },
}

#[derive(Debug, Args)]
pub(crate) struct ConsumerArgs {
    #[command(subcommand)]
    pub(crate) action: ConsumerAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ConsumerAction {
    /// Lists registered consumer groups for a keyspace.
    List {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        keyspace: String,
    },
    /// Drops a consumer group and its internal lease/dead-letter keyspaces.
    Drop {
        #[arg(long, default_value = "127.0.0.1:7000")]
        endpoint: String,
        #[arg(long)]
        keyspace: String,
        #[arg(long)]
        consumer_group: String,
        #[arg(long, default_value_t = false)]
        force: bool,
    },
}

pub(crate) async fn run_schema(args: SchemaArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    match args.action {
        SchemaAction::Apply {
            endpoint,
            file,
            dry_run,
        } => {
            let raw = std::fs::read_to_string(&file)
                .with_context(|| format!("read schema file {}", file.display()))?;
            let parsed: SchemaFile = serde_json::from_str(&raw)
                .with_context(|| format!("parse JSON schema file {}", file.display()))?;
            let req = build_apply_schema_request(parsed, dry_run)?;
            let mut client = connect_admin(&endpoint, auth).await?;
            let resp = client
                .apply_schema(authed_request(req, auth)?)
                .await
                .context("ApplySchema RPC failed")?
                .into_inner();
            let changes: Vec<Value> = resp
                .changes
                .into_iter()
                .map(|c| json!({"target": c.target, "action": c.action, "detail": c.detail}))
                .collect();
            println!("{}", json!({ "applied": resp.applied, "changes": changes }));
            Ok(())
        }
    }
}

pub(crate) async fn run_keyspace(args: KeyspaceArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    match args.action {
        KeyspaceAction::List {
            endpoint,
            namespace,
        } => run_keyspace_list(&endpoint, namespace, auth).await,
        KeyspaceAction::Describe { endpoint, keyspace } => {
            run_keyspace_describe(&endpoint, &keyspace, auth).await
        }
        KeyspaceAction::Drop {
            endpoint,
            keyspace,
            grace_period_seconds,
        } => run_keyspace_drop(&endpoint, &keyspace, grace_period_seconds, auth).await,
        KeyspaceAction::Undrop { endpoint, keyspace } => {
            run_keyspace_undrop(&endpoint, &keyspace, auth).await
        }
    }
}

async fn run_keyspace_list(
    endpoint: &str,
    namespace: String,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .list_keyspaces(authed_request(
            v1::ListKeyspacesRequest { namespace },
            auth,
        )?)
        .await
        .context("ListKeyspaces RPC failed")?
        .into_inner();
    let items: Vec<Value> = resp.keyspaces.iter().map(keyspace_spec_to_json).collect();
    println!("{}", json!({ "keyspaces": items }));
    Ok(())
}

async fn run_keyspace_describe(
    endpoint: &str,
    keyspace: &str,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .describe_keyspace(authed_request(
            v1::DescribeKeyspaceRequest {
                keyspace: Some(proto_ks_ref(keyspace)),
            },
            auth,
        )?)
        .await
        .context("DescribeKeyspace RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({
            "routing_version": resp.routing_version,
            "schema_version": resp.schema_version,
            "spec": resp.spec.as_ref().map(keyspace_spec_to_json),
        })
    );
    Ok(())
}

async fn run_keyspace_drop(
    endpoint: &str,
    keyspace: &str,
    grace_period_seconds: Option<u64>,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .drop_keyspace(authed_request(
            v1::DropKeyspaceRequest {
                keyspace: Some(proto_ks_ref(keyspace)),
                grace_period_seconds,
            },
            auth,
        )?)
        .await
        .context("DropKeyspace RPC failed")?
        .into_inner();
    println!(
        "{}",
        json!({ "dropped": resp.dropped, "purge_after_ms": resp.purge_after_ms })
    );
    Ok(())
}

async fn run_keyspace_undrop(
    endpoint: &str,
    keyspace: &str,
    auth: &ConnectionAuthArgs,
) -> Result<()> {
    let mut client = connect_admin(endpoint, auth).await?;
    let resp = client
        .undrop_keyspace(authed_request(
            v1::UndropKeyspaceRequest {
                keyspace: Some(proto_ks_ref(keyspace)),
            },
            auth,
        )?)
        .await
        .context("UndropKeyspace RPC failed")?
        .into_inner();
    println!("{}", json!({ "restored": resp.restored }));
    Ok(())
}

pub(crate) async fn run_consumer(args: ConsumerArgs, auth: &ConnectionAuthArgs) -> Result<()> {
    match args.action {
        ConsumerAction::List { endpoint, keyspace } => {
            let mut client = connect_admin(&endpoint, auth).await?;
            let resp = client
                .list_consumers(authed_request(
                    v1::ListConsumersRequest {
                        keyspace: Some(proto_ks_ref(&keyspace)),
                    },
                    auth,
                )?)
                .await
                .context("ListConsumers RPC failed")?
                .into_inner();
            let items: Vec<Value> = resp
                .consumers
                .into_iter()
                .map(|c| {
                    json!({
                        "consumer_group": c.consumer_group,
                        "created_by": c.created_by,
                        "last_active_at_ms": c.last_active_at_ms,
                        "lag": c.lag,
                        "dead_letter_count": c.dead_letter_count,
                        "drop_pending": c.drop_pending,
                        "dropping": c.dropping,
                    })
                })
                .collect();
            println!("{}", json!({ "consumers": items }));
        }
        ConsumerAction::Drop {
            endpoint,
            keyspace,
            consumer_group,
            force,
        } => {
            let mut client = connect_admin(&endpoint, auth).await?;
            let resp = client
                .drop_consumer(authed_request(
                    v1::DropConsumerRequest {
                        keyspace: Some(proto_ks_ref(&keyspace)),
                        consumer_group,
                        force,
                    },
                    auth,
                )?)
                .await
                .context("DropConsumer RPC failed")?
                .into_inner();
            println!("{}", json!({ "dropped": resp.dropped }));
        }
    }
    Ok(())
}

fn proto_ks_ref(raw: &str) -> v1::KeyspaceRef {
    let ks = KeyspaceRef::resolve(raw, "default");
    v1::KeyspaceRef {
        namespace: ks.namespace,
        keyspace: ks.keyspace,
    }
}

fn keyspace_spec_to_json(spec: &v1::KeyspaceSpec) -> Value {
    let ks = spec.keyspace.as_ref();
    json!({
        "namespace": ks.map_or("", |k| k.namespace.as_str()),
        "keyspace": ks.map_or("", |k| k.keyspace.as_str()),
        "tier_profile": spec.tier_profile,
        "group_depth": spec.group_depth,
        "default_ttl_seconds": spec.default_ttl_seconds,
        "max_group_bytes": spec.max_group_bytes,
        "indexes": spec.indexes.len(),
    })
}
