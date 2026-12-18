use strata_node::coord::head_path;

use super::*;

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn regrown_owner_rechecks_the_exact_segment_for_a_pre_watermark_retry() {
    let dir = tempfile::tempdir().unwrap();
    let config = |node, zone| {
        let mut cfg = rf2_config(node, zone, dir.path());
        cfg.network.replicas = ["node-a".into()].into();
        cfg
    };
    let follower = RunningNode::start(config("node-b", "b")).await.unwrap();
    let owner_config = |require_archive| {
        let mut cfg = config("node-a", "a");
        cfg.network
            .peers
            .insert("node-b".into(), follower.endpoint_uri());
        cfg.network.require_degraded_archive = require_archive;
        cfg
    };
    let owner = RunningNode::start(owner_config(false)).await.unwrap();
    let request = put_request("pre-watermark");
    let version = client(&owner)
        .await
        .put(PutRequest {
            durability: ARCHIVED,
            ..request.clone()
        })
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    let segment = segment_containing(&owner, &version).await;
    let env = Arc::clone(owner.env());
    regrow(&owner).await;
    owner.shutdown().await.unwrap();
    write_legacy_history(env.primary_store(), version.epoch).await;
    drop(env);

    let owner = RunningNode::start(owner_config(true)).await.unwrap();
    assert_deduplicated(&owner, request.clone(), &version).await;
    client(&owner)
        .await
        .put(PutRequest {
            durability: ARCHIVED,
            ..put_request("after-regrow")
        })
        .await
        .unwrap();

    owner.env().primary_store().delete(&segment).await.unwrap();
    let status = client(&owner).await.put(request).await.unwrap_err();
    assert_no_archive_quorum(&status);
    owner.shutdown().await.unwrap();
    follower.shutdown().await.unwrap();
}

async fn regrow(node: &RunningNode) {
    let handle = node.context().owner_store().await.unwrap();
    let mut store = handle.lock().await;
    let owner = store.owner_mut();
    owner
        .add_learner(node.env().as_ref(), "node-b")
        .await
        .unwrap();
    owner
        .promote_learner(node.env().as_ref(), "node-b")
        .await
        .unwrap();
    assert!(owner.head().activated && !owner.head().degraded);
}

async fn write_legacy_history(store: &impl ObjectStore, epoch: u64) {
    let (mut head, token) = load_head(store, "p0").await.unwrap();
    // Keep the journal and activation positions. Older A5 writers did not
    // publish the watermark or carry it into the regrown head as a fence.
    let history = head.owner_history.get_mut(&epoch).unwrap();
    assert!(history.first_position.is_some());
    assert!(history.last_position.take().is_some());
    head.archive_fence = None;
    store
        .put(
            &head_path("p0").unwrap(),
            head.to_json_bytes().unwrap(),
            PutMode::Update(token),
        )
        .await
        .unwrap();
}
