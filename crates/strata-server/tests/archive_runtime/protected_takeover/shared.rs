use strata_node::coord::A5ArchiveMode;
use strata_substrate::StoreError;

use super::*;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn shared_a5_bootstrap_and_replacement_serve_without_legacy_mutation_copies() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(shared_config("node-a", dir.path()))
        .await
        .unwrap();
    let first_head = shared_head(&owner).await;
    let version = put_document(&owner, "shared-before-replacement").await;
    assert_shared_mutation(&owner, &first_head, &version).await;

    let standby = RunningNode::start(shared_config("node-b", dir.path()))
        .await
        .unwrap();
    owner.shutdown().await.unwrap();
    delete_legacy_a5_uploads(standby.env().primary_store()).await;
    renew_other_boot(&standby, "node-a").await;
    wait_for_owner(&standby).await;

    let next = shared_head(&standby).await;
    assert_eq!(next.shared_a5_since_epoch, Some(NonZeroU64::MIN));
    assert_eq!(next.epoch, Epoch(first_head.epoch.0 + 1));
    let mut client = StrataDataClient::connect(standby.endpoint_uri())
        .await
        .unwrap();
    assert_document(&mut client, &put_request("shared-before-replacement")).await;
    let version = put_document(&standby, "shared-after-replacement").await;
    assert_shared_mutation(&standby, &next, &version).await;
    standby.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn protected_takeover_enables_shared_a5_before_serving_a_legacy_partition() {
    let dir = tempfile::tempdir().unwrap();
    let owner = RunningNode::start(config("node-a", dir.path()))
        .await
        .unwrap();
    let previous = put_document(&owner, "before-live-cutover").await;
    let standby = RunningNode::start(shared_config("node-b", dir.path()))
        .await
        .unwrap();
    owner.shutdown().await.unwrap();
    renew_other_boot(&standby, "node-a").await;
    wait_for_owner(&standby).await;
    let head = shared_head(&standby).await;
    assert_eq!(head.epoch, Epoch(previous.epoch + 1));
    assert_eq!(head.shared_a5_since_epoch, NonZeroU64::new(head.epoch.0));
    let version = put_document(&standby, "after-live-cutover").await;
    assert_shared_mutation(&standby, &head, &version).await;
    standby.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_a5_cuts_over_during_first_shrink_of_a_quorum_owner() {
    let dir = tempfile::tempdir().unwrap();
    let follower = RunningNode::start(rf2_config("node-b", "b", dir.path()))
        .await
        .unwrap();
    let mut config = rf2_config("node-a", "a", dir.path());
    config.network.shared_only_a5 = true;
    config.network.protected_archive = shared_config("node-a", dir.path())
        .network
        .protected_archive;
    config
        .network
        .peers
        .insert("node-b".into(), follower.endpoint_uri());
    let owner = RunningNode::start(config).await.unwrap();
    let initial = put_document(&owner, "before-shrink-cutover").await;
    let env = owner.env();
    let store = owner.context().owner_store().await.unwrap();
    store
        .lock()
        .await
        .owner_mut()
        .shrink_to_degraded(env.as_ref())
        .await
        .unwrap();
    let head = shared_head(&owner).await;
    assert_eq!(head.epoch, Epoch(initial.epoch + 1));
    let version = put_document(&owner, "after-shrink-cutover").await;
    assert_shared_mutation(&owner, &head, &version).await;
    owner.shutdown().await.unwrap();
    follower.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_a5_setting_requires_a_protected_archive() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = shared_config("node-a", dir.path());
    config.network.protected_archive = None;
    let Err(error) = RunningNode::start(config).await else {
        panic!("expected shared A5 configuration to require archive protection");
    };
    assert!(error.to_string().contains("network.protected_archive"));
}

fn shared_config(node: &str, dir: &Path) -> ServerConfig {
    let mut cfg = protected_config(node, dir);
    cfg.network.shared_only_a5 = true;
    cfg.network.require_degraded_archive = false;
    cfg
}

async fn shared_head(node: &RunningNode) -> PartitionHead {
    let (head, _) = load_head(node.env().primary_store(), "p0").await.unwrap();
    assert!(node.context().is_ready());
    assert!(head.activated && head.degraded);
    assert_eq!(head.a5_archive_mode(), A5ArchiveMode::Shared);
    head
}

async fn assert_shared_mutation(
    node: &RunningNode,
    head: &PartitionHead,
    version: &DocumentVersion,
) {
    let position = LogPosition(version.position);
    let path = degraded_segment_path("p0", head.epoch, position, position).unwrap();
    assert!(matches!(
        node.env().primary_store().get(&path, None).await,
        Err(StoreError::NotFound(_))
    ));
    staged::assert_staged_through(node, head, position, StleKind::Write).await;
}
