use strata_host::FilesystemObjectStore;
use strata_node::coord::{HeadCasOutcome, cas_update_head, head_path, liveness_path};
use strata_node::sst::manifest::ManifestScope;
use strata_proto::v1::{self, strata_data_client::StrataDataClient};
use strata_substrate::{ObjectPath, PutMode, StoreError};

use crate::{LogAdapterKind, RunningNode, ServerConfig, dev_config};

use super::*;

#[tokio::test]
async fn passive_runtime_reads_the_reclaimed_prefix_and_retained_suffix() {
    for folded_suffix in [false, true] {
        let fixture =
            Fixture::with_epoch_restart(Duration::from_secs(301), folded_suffix, !folded_suffix)
                .await;
        let dir = tempfile::tempdir().unwrap();
        let store = copy_store(&fixture, dir.path()).await;
        let before = load_head(&store, PARTITION).await.unwrap();
        fixture
            .reclaim_bound_journal(&journal_path(dir.path(), PEER))
            .await;

        let replica = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
        assert!(replica.context().owner_store().await.is_none());
        let mut reader = StrataDataClient::connect(replica.endpoint_uri())
            .await
            .unwrap();
        assert_reads_both_documents(&mut reader, &fixture).await;
        assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
        replica.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn quorum_owner_restarts_from_a_reclaimed_journal_with_a_retained_barrier() {
    for reclaimed_peer in [false, true] {
        assert_quorum_restart(reclaimed_peer).await;
    }
}

async fn assert_quorum_restart(reclaimed_peer: bool) {
    let fixture = Fixture::new(Duration::from_secs(301), reclaimed_peer).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (before, _) = load_head(&store, PARTITION).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let peer_journal = journal_path(dir.path(), PEER);
    if reclaimed_peer {
        fixture.reclaim_bound_journal(&peer_journal).await;
    } else {
        fixture.write_bound_journal(&peer_journal).await;
    }
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();

    let owner = RunningNode::start(owner_config(dir.path(), &peer))
        .await
        .unwrap();
    assert!(owner.context().owner_store().await.is_some());
    let (head, _) = load_head(&store, PARTITION).await.unwrap();
    assert!(head.activated);
    assert_eq!(head.epoch, Epoch(before.epoch.0 + 1));
    assert_eq!(head.owner, OWNER);
    assert!(head.owner_node_epoch > before.owner_node_epoch);
    let published_barrier = head.owner_history[&head.epoch.0].first_position.unwrap();
    assert_eq!(
        peer.context().replica.as_ref().unwrap().last_point().await,
        LogPoint {
            position: published_barrier,
            epoch: head.epoch
        }
    );
    let mut reader = StrataDataClient::connect(owner.endpoint_uri())
        .await
        .unwrap();
    assert_reads_both_documents(&mut reader, &fixture).await;

    owner.shutdown().await.unwrap();
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_owner_requires_current_before_boot_admission() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    let scope =
        ManifestScope::new(NonZeroU64::new(before.0.generation).unwrap(), PARTITION).unwrap();
    store.delete(&scope.current_path().unwrap()).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    fixture
        .write_bound_journal(&journal_path(dir.path(), PEER))
        .await;
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let peer_before = peer.context().replica.as_ref().unwrap().last_point().await;

    let Err(error) = RunningNode::start(owner_config(dir.path(), &peer)).await else {
        panic!("reclaimed owner started without CURRENT");
    };
    assert!(matches!(
        error.downcast_ref::<DocError>(),
        Some(DocError::ReclaimedReplay(ReclaimedReplayError::BaseCoverage(point))) if *point == fixture.cut
    ));
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    assert_not_admitted(&store, OWNER).await;
    assert_eq!(
        peer.context().replica.as_ref().unwrap().last_point().await,
        peer_before
    );
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_reclaimed_owner_proves_prior_quorum_before_replacing_its_claim() {
    for reclaimed_peer in [false, true] {
        assert_pending_quorum_restart(reclaimed_peer).await;
    }
}

async fn assert_pending_quorum_restart(reclaimed_peer: bool) {
    // The serving fold covers the expiry entry, but both reclaimed journals
    // lost the prior quorum's barrier in the cut.
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), true, false).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let (head, token) = load_head(&store, PARTITION).await.unwrap();
    let mut pending = head
        .next_shrink_degraded(OWNER, head.write_nonce.wrapping_add(1))
        .unwrap();
    pending.degraded = false;
    pending.replicas = head.replicas;
    pending.standby = head.standby;
    assert!(matches!(
        cas_update_head(&store, &token, &pending).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    let before = load_head(&store, PARTITION).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;
    let peer_path = journal_path(dir.path(), PEER);
    if reclaimed_peer {
        fixture.reclaim_bound_journal(&peer_path).await;
    } else {
        fixture.write_bound_journal(&peer_path).await;
    }
    let peer = RunningNode::start(config(dir.path(), PEER)).await.unwrap();
    let result = RunningNode::start(owner_config(dir.path(), &peer)).await;
    if reclaimed_peer {
        let Err(error) = result else {
            panic!("pending owner started without a prior-quorum witness");
        };
        assert!(format!("{error:#}").contains("failed to fence and recover prior quorum"));
        assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    } else {
        let owner = result.unwrap();
        let (head, _) = load_head(&store, PARTITION).await.unwrap();
        assert!(head.activated);
        assert_eq!(head.epoch, Epoch(before.0.epoch.0 + 1));
        owner.shutdown().await.unwrap();
    }
    peer.shutdown().await.unwrap();
}

#[tokio::test]
async fn reclaimed_runtime_cannot_create_a_head_for_an_existing_cut() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let head = head_path(PARTITION).unwrap();
    store.delete(&head).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;

    let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
        panic!("reclaimed journal bootstrapped a fresh head");
    };
    assert!(matches!(
        error.downcast_ref::<DocError>(),
        Some(DocError::Repl(ReplError::Coord(
            strata_node::coord::CoordError::HeadNotFound(_)
        )))
    ));
    assert!(matches!(
        store.head(&head).await,
        Err(StoreError::NotFound(_))
    ));
    assert_not_admitted(&store, OWNER).await;
}

#[tokio::test]
async fn owner_recovery_before_liveness_requires_its_activation_barrier() {
    let fixture = Fixture::with_epoch_restart(Duration::from_secs(301), true, false).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    fixture
        .reclaim_bound_journal(&journal_path(dir.path(), OWNER))
        .await;

    let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
        panic!("owner started without its activated epoch's barrier");
    };
    assert!(
        format!("{error:#}").contains("restarting owner requires an intact activation barrier")
    );
    assert_not_admitted(&store, OWNER).await;
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
}

#[tokio::test]
async fn reclaimed_owner_with_an_incomplete_suffix_cannot_witness_its_prior_quorum() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let store = copy_store(&fixture, dir.path()).await;
    let before = load_head(&store, PARTITION).await.unwrap();
    let path = journal_path(dir.path(), OWNER);
    fixture.reclaim_bound_journal(&path).await;
    let barrier = before.0.owner_history[&before.0.epoch.0]
        .first_position
        .unwrap();
    NodeJournal::open(&path, SEGMENT_LIMIT)
        .unwrap()
        .save_replica_meta(
            0,
            &ReplicaMeta {
                promised_epoch: before.0.epoch,
                min_witness_point: LogPoint {
                    position: LogPosition(barrier.0 + 1),
                    epoch: before.0.epoch,
                },
            },
        )
        .unwrap();

    let Err(error) = RunningNode::start(config(dir.path(), OWNER)).await else {
        panic!("owner started with a suffix below its durable witness floor");
    };
    assert!(
        format!("{error:#}").contains("restarting owner requires an intact activation barrier")
    );
    assert_eq!(load_head(&store, PARTITION).await.unwrap(), before);
    assert_not_admitted(&store, OWNER).await;
}

async fn copy_store(fixture: &Fixture, dir: &Path) -> FilesystemObjectStore {
    let source = fixture.env.primary_store();
    let destination = FilesystemObjectStore::open(dir.join("store")).unwrap();
    for meta in source.list(None, None).await.unwrap() {
        let object = source.get(&meta.path, None).await.unwrap();
        destination
            .put(&meta.path, object.bytes, PutMode::Create)
            .await
            .unwrap();
    }
    destination
}

fn journal_path(dir: &Path, node_id: &str) -> std::path::PathBuf {
    dir.join(format!("{node_id}-journal"))
}

fn config(dir: &Path, node_id: &str) -> ServerConfig {
    let mut config = dev_config(node_id.into(), "local".into(), dir, false);
    config.network.listen_addr = "127.0.0.1:0".into();
    config.network.partition_id = PARTITION.into();
    let journal = config.substrate.log.as_mut().unwrap();
    journal.adapter = LogAdapterKind::SharedVolumeFile;
    journal.path = journal_path(dir, node_id);
    config
}

fn owner_config(dir: &Path, peer: &RunningNode) -> ServerConfig {
    let mut config = config(dir, OWNER);
    config
        .network
        .peers
        .insert(PEER.into(), peer.endpoint_uri());
    config
}

async fn assert_reads_both_documents(
    reader: &mut StrataDataClient<tonic::transport::Channel>,
    fixture: &Fixture,
) {
    for (key, point) in [("old", fixture.cut), ("recent", fixture.expiration)] {
        let request = v1::GetRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".into(),
                keyspace: "default".into(),
            }),
            key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue(key.into())),
                }],
            }),
            consistency: v1::ReadConsistency::Eventual as i32,
        };
        let response = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match reader.get(request.clone()).await {
                    Ok(response)
                        if response.get_ref().read_position >= fixture.expiration.position.0 =>
                    {
                        break response.into_inner();
                    }
                    Err(error) if error.code() != tonic::Code::Unavailable => panic!("{error}"),
                    _ => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("runtime applied the committed document prefix");
        let document = response.document.unwrap();
        assert_eq!(document.json.as_ref(), br#"{"value":1}"#);
        let version = document.version.unwrap();
        assert_eq!(version.position, point.position.0);
        assert_eq!(version.epoch, point.epoch.0);
    }
}

async fn assert_not_admitted(store: &FilesystemObjectStore, node_id: &str) {
    let liveness = liveness_path(node_id).unwrap();
    let incarnation = ObjectPath::parse(format!("cluster/node-incarnations/{node_id}")).unwrap();
    for path in [liveness, incarnation] {
        assert!(matches!(
            store.head(&path).await,
            Err(StoreError::NotFound(_))
        ));
    }
}
