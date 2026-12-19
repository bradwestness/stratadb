use strata_node::coord::load_head;
use strata_proto::v1::strata_data_client::StrataDataClient;
use strata_server::{LogAdapterKind, RunningNode, boot_node};
use strata_substrate::{Env, Epoch, LogDevice, LogPoint, LogPosition, ReplicaMeta};
use tempfile::TempDir;

use super::{config, put};

#[tokio::test]
async fn owner_restart_rejects_missing_document_prefix_before_advancing_head() {
    let dir = TempDir::new().unwrap();
    let cluster_config = || {
        let mut cfg = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
        cfg.network.initial_owner = Some(cfg.node.node_id.clone());
        cfg.network.replicas = [cfg.node.node_id.clone(), "peer".into()].into();
        cfg
    };
    let mut peer_cfg = cluster_config();
    peer_cfg.node.node_id = "peer".into();
    peer_cfg.substrate.log.as_mut().unwrap().path = dir.path().join("peer-journal");
    let peer = RunningNode::start(peer_cfg).await.unwrap();
    let owner_config = || {
        let mut cfg = cluster_config();
        cfg.network.peers.insert("peer".into(), peer.endpoint_uri());
        cfg
    };

    let owner = RunningNode::start(owner_config()).await.unwrap();
    let mut client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    client.put(put()).await.unwrap();
    owner.shutdown().await.unwrap();
    RunningNode::start(owner_config())
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();

    let node = boot_node(&owner_config()).unwrap();
    let before = load_head(node.env().primary_store(), "p0").await.unwrap();
    assert!(before.0.activated);
    let log = node.env().log_device().unwrap();
    let entries = log.read(LogPosition(2), 10).await.unwrap();
    let base = LogPoint {
        position: entries[0].position,
        epoch: entries[0].epoch,
    };
    assert!(before.0.epoch > base.epoch);
    assert_eq!(entries[1].epoch, before.0.epoch);
    log.reset(base).await.unwrap();
    log.append(None, &entries[1..]).await.unwrap();
    drop(node);

    let Err(error) = RunningNode::start(owner_config()).await else {
        panic!("owner unexpectedly started with an incomplete document prefix");
    };
    assert!(
        error
            .to_string()
            .contains("server startup requires document and metadata history")
    );
    let node = boot_node(&owner_config()).unwrap();
    assert_eq!(
        load_head(node.env().primary_store(), "p0").await.unwrap(),
        before
    );
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn passive_restart_rejects_missing_document_prefix_before_starting_takeover() {
    let dir = TempDir::new().unwrap();
    let passive_config = || {
        let mut cfg = config(dir.path(), LogAdapterKind::SharedVolumeFile, "p0");
        cfg.network.initial_owner = Some("peer".into());
        cfg.network.replicas = [cfg.node.node_id.clone(), "peer".into()].into();
        cfg
    };
    RunningNode::start(passive_config())
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();

    let node = boot_node(&passive_config()).unwrap();
    let before = load_head(node.env().primary_store(), "p0").await.unwrap();
    assert_eq!(before.0.owner, "peer");
    let log = node.env().log_device().unwrap();
    log.save_meta(&ReplicaMeta {
        promised_epoch: Epoch(1),
        ..ReplicaMeta::default()
    })
    .await
    .unwrap();
    log.reset(LogPoint {
        position: LogPosition(2),
        epoch: Epoch(1),
    })
    .await
    .unwrap();
    drop(node);

    let Err(error) = RunningNode::start(passive_config()).await else {
        panic!("replica unexpectedly started with an incomplete document prefix");
    };
    assert!(
        error
            .to_string()
            .contains("server startup requires document and metadata history")
    );
    let node = boot_node(&passive_config()).unwrap();
    assert_eq!(
        load_head(node.env().primary_store(), "p0").await.unwrap(),
        before
    );
}
