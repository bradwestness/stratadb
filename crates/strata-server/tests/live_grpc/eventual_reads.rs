use strata_node::{
    coord::{HeadCasOutcome, cas_update_head, load_head},
    doc::{DocStoreConfig, PartitionDocumentStore},
    repl::{PartitionOwner, ReconfigPolicy},
};
use strata_proto::v1::strata_data_server::StrataData;
use strata_server::grpc::data_service::StrataDataService;
use strata_substrate::LogPosition;

use super::*;

#[path = "eventual_reads/heartbeat.rs"]
mod heartbeat;

#[tokio::test]
async fn owner_eventual_miss_includes_the_locally_applied_position() {
    let dir = TempDir::new().unwrap();
    let mut cfg = dev_config("dev-mem".into(), "local".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut cfg.network.listen_addr);
    let node = RunningNode::start(cfg).await.unwrap();
    let mut client = StrataDataClient::connect(node.endpoint_uri())
        .await
        .unwrap();
    let local = node.context().owner_store().await.unwrap();
    let applied = local.lock().await.applied_position().0;
    let read = client
        .get(v1::GetRequest {
            keyspace: Some(ks_ref("default", "default")),
            key: Some(str_key(&["missing"])),
            consistency: v1::ReadConsistency::Eventual as i32,
            as_of_micros: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(read.document.is_none());
    assert_eq!(read.read_position, applied);
    node.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn passive_replica_eventually_reads_the_final_commit_during_owner_idle() {
    let dir = TempDir::new().unwrap();
    let (owner, follower) = start_rf2_pair(&dir).await;
    let key = str_key(&["tenant", "doc"]);
    let mut writer = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let position = writer
        .put(v1::PutRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(key.clone()),
            json: Bytes::from_static(br#"{"value":42}"#),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap()
        .position;
    let mut reader = StrataDataClient::connect(follower.endpoint_uri())
        .await
        .unwrap();
    let read = get_at(&mut reader, &key, position).await;
    let row = read.document.unwrap();
    assert_eq!(row.json.as_ref(), br#"{"value":42}"#);
    assert_eq!(row.version.unwrap().position, position);

    let deleted_at = writer
        .delete(v1::DeleteRequest {
            keyspace: Some(ks_ref("default", "orders")),
            key: Some(key.clone()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap()
        .position;
    assert!(
        get_at(&mut reader, &key, deleted_at)
            .await
            .document
            .is_none()
    );
    owner.shutdown().await.unwrap();
    assert!(
        get_at(&mut reader, &key, deleted_at)
            .await
            .document
            .is_none()
    );
    assert!(follower.context().owner_store().await.is_none());
    follower.shutdown().await.unwrap();
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn graceful_owner_shutdown_advertises_the_last_acknowledged_write() {
    let dir = TempDir::new().unwrap();
    let (owner, follower) = start_rf2_pair(&dir).await;
    let key = str_key(&["tenant", "shutdown"]);
    let mut writer = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let stalled_peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport = owner.env().transport().clone();
    let replica = follower.context().replica.as_ref().unwrap();
    let position = tokio::time::timeout(Duration::from_secs(2), async {
        // Park the periodic heartbeat in a separate connection while the real peer
        // remains available for the write and the shutdown heartbeat.
        transport
            .set_peer_addr(
                "node-2".into(),
                &stalled_peer.local_addr().unwrap().to_string(),
            )
            .unwrap();
        let (_held_connection, _) = stalled_peer.accept().await.unwrap();
        transport
            .set_peer_addr("node-2".into(), &follower.endpoint_uri())
            .unwrap();
        let position = writer
            .put(v1::PutRequest {
                keyspace: Some(ks_ref("default", "orders")),
                key: Some(key.clone()),
                json: Bytes::from_static(br#"{"value":42}"#),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .version
            .unwrap()
            .position;
        assert_eq!(replica.last_point().await.position, LogPosition(position));
        assert!(replica.commit_index().await < LogPosition(position));
        owner.shutdown().await.unwrap();
        position
    })
    .await
    .expect("write and shutdown finish while the periodic heartbeat is still parked");
    let mut reader = StrataDataClient::connect(follower.endpoint_uri())
        .await
        .unwrap();
    let read = get_at(&mut reader, &key, position).await;
    let document = read.document.unwrap();
    assert_eq!(document.version.unwrap().position, position);
    assert_eq!(document.json.as_ref(), br#"{"value":42}"#);
    follower.shutdown().await.unwrap();
}

async fn start_rf2_pair(dir: &TempDir) -> (RunningNode, RunningNode) {
    let shared = dir.path().join("shared");
    let owner_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let owner_endpoint = format!("http://{}", owner_listener.local_addr().unwrap());
    let follower = RunningNode::start(rf2_node_config(
        "node-2",
        "zone-b",
        &shared,
        &dir.path().join("follower"),
        "node-1",
        BTreeMap::from([("node-1".into(), owner_endpoint)]),
    ))
    .await
    .unwrap();
    let owner = RunningNode::start_with_listener(
        rf2_node_config(
            "node-1",
            "zone-a",
            &shared,
            &dir.path().join("owner"),
            "node-1",
            BTreeMap::from([("node-2".into(), follower.endpoint_uri())]),
        ),
        owner_listener,
    )
    .await
    .unwrap();
    (owner, follower)
}

async fn take_over_and_regrow(successor: &RunningNode, previous_owner: &RunningNode) {
    let env = successor.env().as_ref();
    let primary = env.primary_store();
    let (head, token) = load_head(primary, "p0").await.unwrap();
    let node_id = &successor.context().node_id;
    let boot = env.local_node_epoch(node_id).unwrap();
    let claimed = head
        .next_takeover_with_node_epoch(node_id, boot.get(), head.write_nonce.wrapping_add(1), None)
        .unwrap();
    let HeadCasOutcome::Committed {
        head: claimed,
        token,
    } = cas_update_head(primary, &token, &claimed).await.unwrap()
    else {
        panic!("takeover claim did not commit");
    };
    let replica = Arc::clone(successor.context().replica.as_ref().unwrap());
    let mut owner = PartitionOwner::new(node_id.clone(), claimed, token, replica).unwrap();
    owner.recover_and_activate(env).await.unwrap();
    let learner = &previous_owner.context().node_id;
    assert!(owner.add_learner(env, learner).await.unwrap());
    let progress = owner
        .catch_up_learner(env, learner, &ReconfigPolicy::default())
        .await
        .unwrap();
    assert!(progress.ready_to_promote);
    owner.promote_learner(env, learner).await.unwrap();
    let store = PartitionDocumentStore::open_recovered(owner, DocStoreConfig::default())
        .await
        .unwrap();
    successor.context().set_owner_store(store).await;
}

#[cfg_attr(not(unix), ignore = "requires the Unix filesystem object store")]
#[tokio::test]
async fn eventual_get_follows_new_commits_after_live_owner_demotion_and_regrow() {
    let dir = TempDir::new().unwrap();
    let (owner, successor) = start_rf2_pair(&dir).await;
    let key = str_key(&["tenant", "doc"]);
    let mut old_client = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    let mut request = v1::PutRequest {
        keyspace: Some(ks_ref("default", "orders")),
        key: Some(key.clone()),
        json: Bytes::from_static(br#"{"value":1}"#),
        ..Default::default()
    };
    let before = old_client
        .put(request.clone())
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    assert_eq!(
        get_at(&mut old_client, &key, before.position)
            .await
            .document
            .unwrap()
            .json,
        br#"{"value":1}"#[..]
    );
    let (peer, entered, _, release, peer_task) = spawn_stalling_peer().await;
    owner
        .env()
        .transport()
        .set_peer_addr("node-2".into(), &peer)
        .unwrap();
    let stalled = stall_owner_read(old_client.clone(), key.clone(), &entered).await;
    let old_store = owner.context().owner_store().await.unwrap();

    let old_service = StrataDataService::new(Arc::downgrade(owner.context()));
    let mut waiting = Box::pin(old_service.get(Request::new(eventual_request(&key))));
    assert!(futures::poll!(&mut waiting).is_pending());

    take_over_and_regrow(&successor, &owner).await;

    let mut new_client = StrataDataClient::connect(successor.endpoint_uri())
        .await
        .unwrap();
    request.json = Bytes::from_static(br#"{"value":2}"#);
    let after = new_client
        .put(request)
        .await
        .unwrap()
        .into_inner()
        .version
        .unwrap();
    assert!(after.epoch > before.epoch);
    let local = get_at(&mut old_client, &key, after.position).await;
    let queued = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the queued Eventual Get switches to the follower before the old round finishes")
        .unwrap()
        .into_inner();
    assert!(queued.read_position >= after.position);
    assert!(
        old_store.try_lock().is_err(),
        "old read still holds the store"
    );
    let row = local.document.unwrap();
    assert_eq!(row.version, Some(after));
    assert_eq!(row.json, br#"{"value":2}"#[..]);
    assert_eq!(
        get_at(&mut new_client, &key, local.read_position)
            .await
            .document
            .unwrap()
            .json,
        row.json
    );

    release.notify_waiters();
    stalled.await.unwrap();
    peer_task.abort();
    drop(old_store);
    owner.shutdown().await.unwrap();
    successor.shutdown().await.unwrap();
}

async fn stall_owner_read(
    mut client: StrataDataClient<tonic::transport::Channel>,
    key: v1::TupleKey,
    entered: &Notify,
) -> tokio::task::JoinHandle<()> {
    let started = entered.notified();
    tokio::pin!(started);
    started.as_mut().enable();
    let task = tokio::spawn(async move {
        let _ = client
            .get(v1::GetRequest {
                keyspace: Some(ks_ref("default", "orders")),
                key: Some(key),
                consistency: v1::ReadConsistency::Linearizable as i32,
                as_of_micros: None,
            })
            .await;
    });
    tokio::time::timeout(Duration::from_secs(2), started)
        .await
        .unwrap();
    task
}

async fn get_at(
    client: &mut StrataDataClient<tonic::transport::Channel>,
    key: &v1::TupleKey,
    position: u64,
) -> v1::GetResponse {
    let request = eventual_request(key);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client.get(request.clone()).await {
                Ok(response) if response.get_ref().read_position >= position => {
                    return response.into_inner();
                }
                Err(error) if error.code() != Code::Unavailable => panic!("{error}"),
                _ => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .expect("replica applied the committed prefix")
}

fn eventual_request(key: &v1::TupleKey) -> v1::GetRequest {
    v1::GetRequest {
        keyspace: Some(ks_ref("default", "orders")),
        key: Some(key.clone()),
        consistency: v1::ReadConsistency::Eventual as i32,
        as_of_micros: None,
    }
}
