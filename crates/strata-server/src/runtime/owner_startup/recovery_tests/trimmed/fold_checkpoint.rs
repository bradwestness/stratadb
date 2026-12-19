use std::time::Duration;

use std::sync::Arc;

use strata_node::coord::{HeadCasOutcome, cas_update_head, load_head};
use strata_node::doc::{DocError, DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::ReplicaState;
use strata_node::sst::{SstStoreError, manifest::ManifestError};
use strata_substrate::memory::MemoryLogDevice;
use strata_substrate::{Env, LogDevice, LogPosition};

use super::{Fixture, OWNER, PARTITION, PEER, TestEnv, TestPeer, activate};

#[tokio::test]
async fn trimmed_replica_recovers_after_a_complete_replica_advances_the_fold() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let (mut trimmed, owner) = fixture.reopen(dir.path()).await;
    assert_eq!(owner.local_replica().replay_base().await, fixture.cut);
    drop(owner);

    let peer_log = &fixture.env.peer.log;
    let log = MemoryLogDevice::new();
    let entries = peer_log.read(LogPosition(1), 10).await.unwrap();
    log.append(None, &entries).await.unwrap();
    log.save_meta(&peer_log.load_meta().await.unwrap().unwrap())
        .await
        .unwrap();
    let TestEnv {
        store,
        clock,
        rng,
        log,
        boot,
        ..
    } = fixture.env.replace_log(log);
    let complete = TestEnv {
        store,
        clock,
        rng,
        log,
        boot,
        node: PEER,
        peer: Arc::new(TestPeer {
            node: OWNER,
            replica: ReplicaState::open(PARTITION, &trimmed.log).await.unwrap(),
            log: trimmed.log.clone(),
        }),
    };
    transfer_quorum(&complete, PEER).await;
    let owner = activate(&complete).await;
    assert_eq!(
        owner.local_replica().replay_base().await.position,
        LogPosition(0)
    );
    let documents = PartitionDocumentStore::open_recovered_with_overlay(
        owner,
        &complete,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    let advanced = documents
        .capture_fold()
        .unwrap()
        .publish(&complete)
        .await
        .unwrap()
        .unwrap();
    assert!(advanced.current.applied_position > fixture.cut.position);

    drop(documents);
    trimmed.peer = Arc::new(TestPeer {
        node: PEER,
        replica: ReplicaState::open(PARTITION, &complete.log).await.unwrap(),
        log: complete.log,
    });
    transfer_quorum(&trimmed, OWNER).await;
    let owner = activate(&trimmed).await;
    assert_eq!(owner.local_replica().replay_base().await, fixture.cut);
    let mut documents = PartitionDocumentStore::open_recovered_with_overlay(
        owner,
        &trimmed,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        documents.last_mutation_position(),
        fixture.expiration.position
    );
    assert_eq!(documents.idempotency_count(), 1);
    let old = documents
        .get(&trimmed, &fixture.expired.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.version.position, fixture.cut.position);
    assert!(
        documents
            .put(&trimmed, fixture.live.clone())
            .await
            .unwrap()
            .deduplicated
    );
}

async fn transfer_quorum(env: &impl Env, node: &str) {
    let store = env.primary_store();
    let (head, token) = load_head(store, PARTITION).await.unwrap();
    let mut next = head
        .next_takeover(node, head.write_nonce.wrapping_add(1), None)
        .unwrap();
    // Keep both replicas in the test quorum so each handoff commits its barrier on both logs.
    next.replicas.clone_from(&head.replicas);
    next.standby.clone_from(&head.standby);
    next.degraded = false;
    assert!(matches!(
        cas_update_head(store, &token, &next).await.unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
}

#[tokio::test]
async fn exact_cut_recovery_checks_the_checkpoint_checksum() {
    let fixture = Fixture::new(Duration::from_secs(301), false).await;
    let dir = tempfile::tempdir().unwrap();
    let mut context = fixture.context.encode().to_vec();
    context[72] ^= 1;
    let (env, owner) = fixture.reopen_with_context(dir.path(), &context).await;
    assert!(matches!(
        PartitionDocumentStore::open_recovered_with_overlay(owner, &env, DocStoreConfig::default())
            .await,
        Err(DocError::BaseStore(SstStoreError::Metadata(
            ManifestError::Checksum(_)
        )))
    ));
}
