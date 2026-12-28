//! JSON-lines (`NDJSON`) cluster and document inspection subcommands (`strata-cli inspect`).

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use strata_keys::encode_tuple;
use stratadb_client::{
    ClientConfig, KeyElement, KeyspaceRef, PatternElem, ScanOptions, StrataClient,
    parse_key_pattern_string,
};

#[derive(Debug, Args)]
pub(crate) struct InspectArgs {
    #[command(subcommand)]
    pub(crate) action: InspectAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum InspectAction {
    /// Prints node health as a single JSON line.
    Health {
        #[arg(long, default_value = "http://127.0.0.1:7000")]
        endpoint: String,
    },
    /// Point-fetches a document by colon-separated key (`a:b`) and prints one JSON line.
    Get {
        #[arg(long, default_value = "http://127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, default_value = "default/default")]
        keyspace: String,
        #[arg(long)]
        key: String,
    },
    /// Scans matching documents and prints one NDJSON line per document.
    Scan {
        #[arg(long, default_value = "http://127.0.0.1:7000")]
        endpoint: String,
        #[arg(long, default_value = "default/default")]
        keyspace: String,
        #[arg(long, default_value = "*")]
        pattern: String,
        #[arg(long)]
        filter_cel: Option<String>,
        #[arg(long, default_value_t = 100)]
        limit: u32,
    },
    /// Encodes a colon-separated key tuple into order-preserving hex bytes (`strata-keys`).
    EncodeKey {
        #[arg(long)]
        key: String,
    },
}

pub(crate) async fn run_inspect(args: InspectArgs) -> Result<()> {
    match args.action {
        InspectAction::Health { endpoint } => run_health(endpoint).await,
        InspectAction::Get {
            endpoint,
            keyspace,
            key,
        } => run_get(endpoint, keyspace, key).await,
        InspectAction::Scan {
            endpoint,
            keyspace,
            pattern,
            filter_cel,
            limit,
        } => run_scan(endpoint, keyspace, pattern, filter_cel, limit).await,
        InspectAction::EncodeKey { key } => run_encode_key(&key),
    }
}

async fn run_health(endpoint: String) -> Result<()> {
    let client = StrataClient::connect(ClientConfig::new(endpoint))
        .await
        .context("connect to strata-node")?;
    let h = client.health().await?;
    println!(
        "{}",
        json!({
            "node_id": h.node_id,
            "zone": h.zone,
            "ready": h.ready,
            "version": h.version,
        })
    );
    Ok(())
}

async fn run_get(endpoint: String, keyspace: String, key: String) -> Result<()> {
    let client = StrataClient::connect(ClientConfig::new(endpoint)).await?;
    let ks = KeyspaceRef::resolve(&keyspace, "default");
    let elems = exact_key_from_pattern(&key)?;
    let doc = client.get(&ks, &elems, None).await?;
    let out = doc.map_or_else(
        || json!({"found": false}),
        |d| {
            let body: Value = serde_json::from_slice(&d.json).unwrap_or(Value::Null);
            json!({
                "found": true,
                "version": {"epoch": d.version.epoch, "position": d.version.position},
                "json": body,
            })
        },
    );
    println!("{out}");
    Ok(())
}

async fn run_scan(
    endpoint: String,
    keyspace: String,
    pattern: String,
    filter_cel: Option<String>,
    limit: u32,
) -> Result<()> {
    let client = StrataClient::connect(ClientConfig::new(endpoint)).await?;
    let ks = KeyspaceRef::resolve(&keyspace, "default");
    let pat = parse_key_pattern_string(&pattern)?;
    let page = client
        .scan(
            &ks,
            &pat,
            ScanOptions {
                filter_cel,
                limit,
                ..ScanOptions::default()
            },
        )
        .await?;
    for d in page.documents {
        let body: Value = serde_json::from_slice(&d.json).unwrap_or(Value::Null);
        println!(
            "{}",
            json!({
                "version": {"epoch": d.version.epoch, "position": d.version.position},
                "json": body,
            })
        );
    }
    Ok(())
}

fn run_encode_key(key: &str) -> Result<()> {
    let elems = exact_key_from_pattern(key)?;
    let bytes = encode_tuple(&elems)?;
    let mut hex = String::with_capacity(bytes.len() * 2);
    for b in &bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    println!("{}", json!({"key": key, "hex": hex, "len": bytes.len()}));
    Ok(())
}

fn exact_key_from_pattern(raw: &str) -> Result<Vec<KeyElement>> {
    let pat = parse_key_pattern_string(raw)?;
    let mut elems = Vec::with_capacity(pat.0.len());
    for elem in pat.0 {
        match elem {
            PatternElem::Eq(k) => elems.push(k),
            PatternElem::Any => bail!("wildcards ('*') are not allowed in an exact key"),
        }
    }
    Ok(elems)
}
