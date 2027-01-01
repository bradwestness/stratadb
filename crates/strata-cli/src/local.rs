//! Local multi-node cluster configuration generator (`strata-cli local up/status/down`).
//!
//! `local up` provisions a shared filesystem store, per-node journals, ready-to-run TOML
//! configs, and exact `strata-node start --config ...` commands in `cluster.json`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};

#[derive(Debug, Args)]
pub(crate) struct LocalArgs {
    #[command(subcommand)]
    pub(crate) action: LocalAction,
}

#[derive(Debug, Subcommand)]
pub(crate) enum LocalAction {
    /// Generates a ready-to-run multi-node local cluster layout (`--nodes 2` or `3`) with
    /// shared filesystem object storage and per-node journals, emitting JSON cluster metadata.
    Up(LocalUpArgs),
    /// Reads and prints the JSON manifest of a local cluster directory.
    Status {
        #[arg(long, default_value = ".strata-local")]
        dir: PathBuf,
    },
    /// Cleans up generated local cluster configuration and manifest files.
    Down {
        #[arg(long, default_value = ".strata-local")]
        dir: PathBuf,
    },
}

#[derive(Debug, Args)]
pub(crate) struct LocalUpArgs {
    /// Number of local cluster nodes to provision (1..=3).
    #[arg(long, default_value_t = 2)]
    pub(crate) nodes: u8,
    /// Root directory holding shared store, per-node journals, and generated configs.
    #[arg(long, default_value = ".strata-local")]
    pub(crate) dir: PathBuf,
    /// Starting TCP port for node 1 (`node-i` uses `base_port + i - 1`).
    #[arg(long, default_value_t = 7100)]
    pub(crate) base_port: u16,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct LocalClusterManifest {
    pub(crate) store_dir: PathBuf,
    pub(crate) nodes: Vec<LocalNodeEntry>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct LocalNodeEntry {
    pub(crate) node_id: String,
    pub(crate) zone: String,
    pub(crate) listen_addr: String,
    pub(crate) http_listen_addr: String,
    pub(crate) config_path: PathBuf,
    pub(crate) journal_dir: PathBuf,
    pub(crate) start_command: String,
}

pub(crate) fn run_local(args: LocalArgs) -> Result<()> {
    match args.action {
        LocalAction::Up(up) => run_local_up(&up),
        LocalAction::Status { dir } => run_local_status(&dir),
        LocalAction::Down { dir } => run_local_down(&dir),
    }
}

fn run_local_up(args: &LocalUpArgs) -> Result<()> {
    if !(1..=3).contains(&args.nodes) {
        bail!("--nodes must be between 1 and 3 (got {})", args.nodes);
    }
    let root = &args.dir;
    let store_dir = root.join("store");
    std::fs::create_dir_all(&store_dir)
        .with_context(|| format!("create store dir {}", store_dir.display()))?;

    let mut entries = Vec::with_capacity(usize::from(args.nodes));
    let mut peer_map = BTreeMap::new();
    let mut replica_ids = Vec::with_capacity(usize::from(args.nodes));
    for idx in 1..=args.nodes {
        let node_id = format!("node-{idx}");
        let port = args.base_port.saturating_add(u16::from(idx - 1));
        let addr = format!("127.0.0.1:{port}");
        peer_map.insert(node_id.clone(), addr.clone());
        replica_ids.push(node_id);
    }

    for idx in 1..=args.nodes {
        let node_id = format!("node-{idx}");
        let zone = format!("zone-{}", (b'a' + (idx - 1)) as char);
        let listen_addr = peer_map[&node_id].clone();
        let http_port = args.base_port.saturating_add(100 + u16::from(idx - 1));
        let http_listen_addr = format!("127.0.0.1:{http_port}");
        let journal_dir = root.join(format!("journal-{node_id}"));
        std::fs::create_dir_all(&journal_dir)?;
        let config_path = root.join(format!("{node_id}.toml"));
        let toml_body = render_node_toml(
            &node_id,
            &zone,
            &listen_addr,
            &http_listen_addr,
            &store_dir,
            &journal_dir,
            &replica_ids,
            &peer_map,
        );
        std::fs::write(&config_path, toml_body)?;
        let start_command = format!("strata-node start --config {}", config_path.display());
        entries.push(LocalNodeEntry {
            node_id,
            zone,
            listen_addr,
            http_listen_addr,
            config_path,
            journal_dir,
            start_command,
        });
    }

    let manifest = LocalClusterManifest {
        store_dir,
        nodes: entries,
    };
    let manifest_path = root.join("cluster.json");
    let encoded = serde_json::to_string_pretty(&manifest)?;
    std::fs::write(&manifest_path, &encoded)?;
    println!("{encoded}");
    Ok(())
}

fn run_local_status(dir: &Path) -> Result<()> {
    let manifest_path = dir.join("cluster.json");
    let raw = std::fs::read_to_string(&manifest_path)
        .with_context(|| format!("read {}", manifest_path.display()))?;
    println!("{raw}");
    Ok(())
}

fn run_local_down(dir: &Path) -> Result<()> {
    if dir.exists() {
        std::fs::remove_dir_all(dir).with_context(|| format!("remove {}", dir.display()))?;
    }
    println!(
        "{}",
        serde_json::json!({"removed": dir.display().to_string(), "ok": true})
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn render_node_toml(
    node_id: &str,
    zone: &str,
    listen_addr: &str,
    http_listen_addr: &str,
    store_dir: &Path,
    journal_dir: &Path,
    replicas: &[String],
    peers: &BTreeMap<String, String>,
) -> String {
    let replicas_toml = replicas
        .iter()
        .map(|r| format!("{r:?}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut peer_lines = String::new();
    for (pid, addr) in peers {
        if pid != node_id {
            use std::fmt::Write;
            let _ = writeln!(&mut peer_lines, "{pid} = {addr:?}");
        }
    }
    format!(
        "[node]\n\
         node_id = {node_id:?}\n\
         zone = {zone:?}\n\
         default_profile = \"full\"\n\n\
         [substrate.primary]\n\
         adapter = \"filesystem\"\n\
         path = {:?}\n\n\
         [substrate.log]\n\
         adapter = \"local-file\"\n\
         path = {:?}\n\n\
         [network]\n\
         listen_addr = {listen_addr:?}\n\
         http_listen_addr = {http_listen_addr:?}\n\
         advertise_addr = \"http://{listen_addr}\"\n\
         partition_id = \"p0\"\n\
         namespace = \"default\"\n\
         keyspace = \"default\"\n\
         replicas = [{replicas_toml}]\n\n\
         [network.peers]\n\
         {peer_lines}",
        store_dir.display().to_string(),
        journal_dir.display().to_string(),
    )
}
