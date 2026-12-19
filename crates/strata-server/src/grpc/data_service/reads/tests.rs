use std::time::Duration;

use futures::poll;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{HeadCasOutcome, cas_update_head, load_head};
use strata_node::doc::{
    CommittedMutation, DocLogRecord, DocRecordKind, DocStoreConfig, PutRequest,
};
use strata_node::repl::ReconfigPolicy;
use strata_proto::v1::{self, strata_data_server::StrataData};
use tokio::time::timeout;

use crate::grpc::mutation_durability::cancellation::setup_with_config;
use crate::{RunningNode, dev_config, grpc::data_service::StrataDataService};

use super::*;

const PEER_TIMEOUT: Duration = Duration::from_millis(100);

#[tokio::test]
async fn owner_eventual_read_applies_a_commit_left_before_document_replay() {
    let (ctx, env) = setup_with_config(true, DocStoreConfig::default()).await;
    let key = encode_tuple(&[KeyElement::str("committed")]).unwrap();
    let json = Bytes::from_static(br#"{"value":42}"#);
    let payload = DocLogRecord {
        kind: DocRecordKind::Put,
        updated_at_micros: 42,
        request_fingerprint: 0,
        idempotency_key: None,
        mutations: vec![CommittedMutation::Put {
            key: key.clone(),
            new_json: json.clone(),
            previous: None,
        }],
    }
    .encode()
    .unwrap();
    let handle = ctx.owner_store().await.unwrap();
    let expected = {
        let mut store = handle.lock().await;
        // Leave the journal in the state of a caller canceled after replication
        // but before it applies the document locally.
        let positions = store
            .owner_mut()
            .commit_batch(&env, vec![payload])
            .await
            .unwrap();
        let committed = positions[0];
        assert!(store.applied_position() < committed);
        committed
    };
    let read = capture_eventual(&ctx, &key).await.unwrap();
    assert_eq!(read.position(), expected);
    assert_eq!(read.resolve().await.unwrap().unwrap().json, json);
}

fn shrink_config() -> DocStoreConfig {
    DocStoreConfig {
        reconfig_policy: Some(ReconfigPolicy {
            peer_ack_timeout: PEER_TIMEOUT,
            retry_backoff: PEER_TIMEOUT,
            ..ReconfigPolicy::default()
        }),
        ..DocStoreConfig::default()
    }
}

async fn put(
    env: &impl Env,
    owner: &mut strata_node::doc::PartitionDocumentStore,
    key: Bytes,
    json: &'static [u8],
) -> u64 {
    owner
        .put(
            env,
            PutRequest {
                key,
                json: Bytes::from_static(json),
                if_version: None,
                if_not_exists: false,
                idempotency_key: None,
            },
        )
        .await
        .unwrap()
        .version
        .position
        .0
}

fn enqueue(ctx: &Arc<ServerContext>, key: Bytes) -> mpsc::Receiver<Result<OwnerRead, Status>> {
    let (reply, result) = mpsc::channel(1);
    ctx.read_rounds.enqueue(ctx, Lookup { key, reply }).unwrap();
    result
}

async fn wait_until_round_starts(ctx: &ServerContext) {
    timeout(Duration::from_secs(5), async {
        loop {
            let taken = {
                let pending = ctx.read_rounds.0.lock().unwrap();
                pending.driving && pending.reads.is_empty()
            };
            if taken {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reads_arriving_during_a_round_share_the_next_applied_view() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let owner = ctx.owner_store().await.unwrap();
    let key = encode_tuple(&[KeyElement::str("doc")]).unwrap();
    let missing = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let mut held = owner.lock().await;
    let original = put(ctx.env.as_ref(), &mut held, key.clone(), b"{}").await;
    let mut first = enqueue(ctx, key.clone());
    wait_until_round_starts(ctx).await;

    let mut next_present = enqueue(ctx, key.clone());
    let mut next_missing = enqueue(ctx, missing);
    let mut between = Box::pin(owner.lock());
    assert!(poll!(&mut between).is_pending());
    drop(held);
    let mut between = between.await;
    let first = first.recv().await.unwrap().unwrap();
    assert_eq!(first.position().0, original);
    assert!(next_present.is_empty());
    assert!(next_missing.is_empty());
    let updated = put(ctx.env.as_ref(), &mut between, key, br#"{"v":1}"#).await;
    drop(between);

    let next_present = next_present.recv().await.unwrap().unwrap();
    let next_missing = next_missing.recv().await.unwrap().unwrap();
    assert_eq!(next_present.position().0, updated);
    assert_eq!(next_missing.position().0, updated);
    assert_eq!(
        next_present.resolve().await.unwrap().unwrap().json.as_ref(),
        br#"{"v":1}"#
    );
    assert!(next_missing.resolve().await.unwrap().is_none());
    drop(owner);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn abandoning_the_round_advances_the_queue_without_waiting_for_the_owner_lock() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let owner = ctx.owner_store().await.unwrap();
    let held = owner.lock().await;
    let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let abandoned = enqueue(ctx, key.clone());
    wait_until_round_starts(ctx).await;
    let mut next = enqueue(ctx, key);
    drop(abandoned);
    wait_until_round_starts(ctx).await;
    assert!(next.is_empty());

    let applied = held.applied_position();
    drop(held);
    let read = next.recv().await.unwrap().unwrap();
    assert_eq!(read.position(), applied);
    drop(owner);
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn grpc_get_reports_the_applied_position_even_for_a_missing_key() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = dev_config("node-a".into(), "zone-a".into(), dir.path(), true);
    "127.0.0.1:0".clone_into(&mut config.network.listen_addr);
    let node = RunningNode::start(config).await.unwrap();
    let ctx = node.context();
    let owner = ctx.owner_store().await.unwrap();
    let applied = owner.lock().await.applied_position().0;
    let service = StrataDataService::new(Arc::downgrade(ctx));
    let result = service
        .get(tonic::Request::new(v1::GetRequest {
            keyspace: Some(v1::KeyspaceRef {
                namespace: "default".into(),
                keyspace: "default".into(),
            }),
            key: Some(v1::TupleKey {
                components: vec![v1::KeyValue {
                    value: Some(v1::key_value::Value::StringValue("missing".into())),
                }],
            }),
            ..v1::GetRequest::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert!(result.document.is_none());
    assert_eq!(result.read_position, applied);
    drop(owner);
    node.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn stalled_read_only_confirmations_release_the_lock_after_the_last_reader_disconnects() {
    for rf2 in [false, true] {
        let (ctx, env) = setup_with_config(rf2, DocStoreConfig::default()).await;
        let owner = ctx.owner_store().await.unwrap();
        let started = if rf2 {
            env.hold_peer_read_index()
        } else {
            env.hold_head_read_after(1)
        };
        let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
        let (first, first_result) = mpsc::channel(1);
        let (last, last_result) = mpsc::channel(1);
        let mut reads = vec![
            Lookup {
                key: key.clone(),
                reply: first,
            },
            Lookup {
                key: key.clone(),
                reply: last,
            },
        ];
        let round = run_round(&ctx, &env, &mut reads);
        tokio::pin!(round);
        assert!(poll!(&mut round).is_pending());
        timeout(Duration::from_secs(1), started.notified())
            .await
            .unwrap();

        drop(first_result);
        assert!(poll!(&mut round).is_pending());
        assert!(owner.try_lock().is_err());
        drop(last_result);
        assert!(poll!(&mut round).is_ready());
        let mut store = owner.try_lock().unwrap();
        if rf2 {
            // Append is available while ReadIndex stays blocked.
            put(&env, &mut store, key, b"{}").await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn abandoning_shrink_preflight_does_not_leave_a_pending_reconfiguration() {
    let (ctx, env) = setup_with_config(true, shrink_config()).await;
    let owner = ctx.owner_store().await.unwrap();
    let before = load_head(env.primary_store(), "p0").await.unwrap();
    env.disconnect_peer();
    let started = env.hold_head_read_after(1);
    let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let (reply, result) = mpsc::channel(1);
    let mut reads = vec![Lookup { key, reply }];
    let round = run_round(&ctx, &env, &mut reads);
    tokio::pin!(round);
    assert!(poll!(&mut round).is_pending());
    env.clock().advance(PEER_TIMEOUT);
    assert!(poll!(&mut round).is_pending());
    timeout(Duration::from_secs(1), started.notified())
        .await
        .unwrap();

    drop(result);
    assert!(poll!(&mut round).is_ready());
    let store = owner.try_lock().unwrap();
    assert!(store.owner().is_ready());
    assert_eq!(store.owner().head(), &before.0);
}

#[tokio::test(start_paused = true)]
async fn a_submitted_shrink_finishes_after_the_last_reader_disconnects() {
    let (ctx, mut env) = setup_with_config(true, shrink_config()).await;
    let owner = ctx.owner_store().await.unwrap();
    let before = load_head(env.primary_store(), "p0").await.unwrap();
    let head_update = env.defer_next_head_update();
    env.disconnect_peer();
    let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let (reply, result) = mpsc::channel(1);
    let mut reads = vec![Lookup {
        key: key.clone(),
        reply,
    }];
    let round = run_round(&ctx, &env, &mut reads);
    tokio::pin!(round);
    assert!(poll!(&mut round).is_pending());
    env.clock().advance(PEER_TIMEOUT);
    tokio::select! {
        biased;
        outcome = &mut round => panic!("shrink must await the CAS: {outcome:?}"),
        result = timeout(Duration::from_secs(1), head_update.submitted.notified()) => result.unwrap(),
    }
    assert_eq!(load_head(env.primary_store(), "p0").await.unwrap(), before);

    drop(result);
    assert!(poll!(&mut round).is_pending());
    assert!(owner.try_lock().is_err());
    head_update.release.notify_one();
    round.await.unwrap();

    let head = load_head(env.primary_store(), "p0").await.unwrap().0;
    assert!(head.degraded && head.activated);
    assert_eq!(head.epoch.0, before.0.epoch.0 + 1);
    let (reply, mut result) = mpsc::channel(1);
    run_round(&ctx, &env, &mut vec![Lookup { key, reply }])
        .await
        .unwrap();
    let next = result.recv().await.unwrap().unwrap();
    assert_eq!(
        Some(next.position()),
        head.owner_history[&head.epoch.0].last_position
    );
    assert!(next.resolve().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn abandoning_shrink_retry_releases_the_ready_owner_after_a_conflict() {
    let (ctx, mut env) = setup_with_config(true, shrink_config()).await;
    let owner = ctx.owner_store().await.unwrap();
    let (head, token) = load_head(env.primary_store(), "p0").await.unwrap();
    let head_update = env.defer_next_head_update();
    env.disconnect_peer();
    let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let (reply, result) = mpsc::channel(1);
    let mut reads = vec![Lookup { key, reply }];
    let round = run_round(&ctx, &env, &mut reads);
    tokio::pin!(round);
    assert!(poll!(&mut round).is_pending());
    env.clock().advance(PEER_TIMEOUT);
    wait_for_stalled_round(&mut round, &head_update.submitted).await;

    let updated = head
        .next_add_learner("learner", head.write_nonce.wrapping_add(1))
        .unwrap();
    assert!(matches!(
        cas_update_head(ctx.env.primary_store(), &token, &updated)
            .await
            .unwrap(),
        HeadCasOutcome::Committed { .. }
    ));
    // The first GET resolves the CAS conflict. The second starts retry preflight.
    let preflight = env.hold_head_read_after(2);
    head_update.release.notify_one();
    wait_for_stalled_round(&mut round, preflight).await;

    drop(result);
    timeout(Duration::from_secs(1), &mut round)
        .await
        .unwrap()
        .unwrap();
    let store = owner.try_lock().unwrap();
    assert!(store.owner().is_ready());
    assert_eq!(store.owner().head(), &updated);
}

#[tokio::test(start_paused = true)]
async fn abandoning_final_liveness_check_releases_the_activated_and_applied_owner() {
    let (ctx, env) = setup_with_config(true, shrink_config()).await;
    let owner = ctx.owner_store().await.unwrap();
    let before = owner.lock().await.applied_position();
    env.disconnect_peer();
    let liveness = env.hold_activated_liveness();
    let key = encode_tuple(&[KeyElement::str("missing")]).unwrap();
    let (reply, result) = mpsc::channel(1);
    let mut reads = vec![Lookup {
        key: key.clone(),
        reply,
    }];
    let round = run_round(&ctx, &env, &mut reads);
    tokio::pin!(round);
    assert!(poll!(&mut round).is_pending());
    env.clock().advance(PEER_TIMEOUT);
    wait_for_stalled_round(&mut round, liveness).await;
    assert!(owner.try_lock().is_err());

    drop(result);
    timeout(Duration::from_secs(1), &mut round)
        .await
        .unwrap()
        .unwrap();
    let (head, _) = load_head(env.primary_store(), "p0").await.unwrap();
    let applied = {
        let store = owner.try_lock().unwrap();
        assert!(store.owner().is_ready());
        assert_eq!(store.owner().head(), &head);
        assert!(store.applied_position() > before);
        assert_eq!(store.applied_position(), store.owner().commit_index());
        store.applied_position()
    };
    let (reply, mut next) = mpsc::channel(1);
    run_round(&ctx, &env, &mut vec![Lookup { key, reply }])
        .await
        .unwrap();
    assert_eq!(next.recv().await.unwrap().unwrap().position(), applied);
}

async fn wait_for_stalled_round(
    round: impl Future<Output = Result<(), Status>>,
    started: &tokio::sync::Notify,
) {
    tokio::select! {
        biased;
        outcome = round => panic!("expected the round to stall, got {outcome:?}"),
        result = timeout(Duration::from_secs(1), started.notified()) => result.unwrap(),
    }
}
