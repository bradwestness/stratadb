//! Shared simulation helpers for stateless `oblog` folding, TTL expiry, and split tests.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, KeyLevelDef, KeyLevelKind, create_keyspace_catalog,
};
use strata_node::coord::{LivenessRenewer, PartitionHead, RetentionClass, create_head};
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocRecordKind, DocumentExpiry, DocumentVersion,
    PreviousDocSnapshot,
};
use strata_node::oblog::{OblogConfig, OblogOwner, takeover_oblog_partition};
use strata_sim::{SimEnv, SimObjectStore};
use strata_substrate::{Env, Epoch, LogPosition, Redundancy};

pub(crate) const GEN: NonZeroU64 = NonZeroU64::MIN;
pub(crate) const PARTITION: &str = "0000000000000001";

pub(crate) fn make_sim_env(
    seed: u64,
    node_id: &str,
    boot: u64,
) -> (Arc<SimObjectStore>, Arc<SimEnv>) {
    let store = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let inc = NonZeroU64::new(boot).unwrap();
    let env = Arc::new(
        SimEnv::for_node(node_id, "az-a", seed + 1, &store, false).with_boot_incarnation(inc),
    );
    (store, env)
}

pub(crate) async fn publish_liveness(env: &SimEnv, node_id: &str, boot: u64) {
    LivenessRenewer::new(node_id, "az-a", "http://127.0.0.1:7000", boot)
        .unwrap()
        .renew(env)
        .await
        .unwrap();
}

pub(crate) fn start_clock_driver(
    store: &Arc<SimObjectStore>,
) -> (Arc<AtomicBool>, tokio::task::JoinHandle<()>) {
    let driver_store = Arc::clone(store);
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let handle = tokio::spawn(async move {
        while !flag.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
            driver_store
                .world_clock()
                .advance(Duration::from_millis(30));
            tokio::task::yield_now().await;
        }
    });
    (stop, handle)
}

pub(crate) async fn stop_clock_driver(stop: Arc<AtomicBool>, handle: tokio::task::JoinHandle<()>) {
    stop.store(true, Ordering::SeqCst);
    let _ = handle.await;
}

pub(crate) fn encode_key(tenant: &str, kind: &str, id: &str) -> Bytes {
    encode_tuple(&[
        KeyElement::String(tenant.to_owned()),
        KeyElement::String(kind.to_owned()),
        KeyElement::String(id.to_owned()),
    ])
    .unwrap()
}

pub(crate) fn put_payload(key: Bytes, json: &str, now_us: i64, expiry: DocumentExpiry) -> Bytes {
    let rec = DocLogRecord {
        kind: DocRecordKind::Put,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Put {
            key,
            new_json: Bytes::from(json.as_bytes().to_vec()),
            previous: None,
            expiry,
        }],
    };
    rec.encode().unwrap()
}

pub(crate) fn delete_payload(key: Bytes, now_us: i64) -> Bytes {
    let rec = DocLogRecord {
        kind: DocRecordKind::Delete,
        idempotency_key: None,
        request_fingerprint: 0,
        updated_at_micros: now_us,
        mutations: vec![CommittedMutation::Delete {
            key,
            previous: PreviousDocSnapshot {
                json: Bytes::from_static(b"{}"),
                version: DocumentVersion {
                    epoch: Epoch(1),
                    position: LogPosition(1),
                },
                updated_at_micros: now_us,
                expiry: DocumentExpiry::default(),
            },
            reason: DeleteReason::Write,
        }],
    };
    rec.encode().unwrap()
}

pub(crate) fn fast_cfg() -> OblogConfig {
    OblogConfig {
        flush_tick: Duration::from_millis(25),
        max_in_flight: 4,
        retention_class: RetentionClass::Standard,
    }
}

pub(crate) async fn boot_owner(
    env: &Arc<SimEnv>,
    node_id: &str,
    incarnation: u64,
    partition_id: &str,
) -> (OblogOwner, tokio::task::JoinHandle<()>) {
    publish_liveness(env.as_ref(), node_id, incarnation).await;
    let inc = NonZeroU64::new(incarnation).unwrap();
    let head = PartitionHead::initial_stateless(
        partition_id.to_owned(),
        node_id.to_owned(),
        inc,
        TierProfile::Object,
        RetentionClass::Standard,
        Vec::new(),
        1,
    )
    .unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let (handle, uploader) = fast_cfg()
        .spawn_uploader(Arc::clone(env), GEN, node_id, inc, Some(partition_id))
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = uploader.run().await;
    });
    let mut owner = OblogOwner::new(node_id, inc, head, token, handle, Vec::new()).unwrap();
    owner.activate(env.as_ref()).await.unwrap();
    (owner, task)
}

pub(crate) async fn takeover_in_sim(
    store: &Arc<SimObjectStore>,
    node_id: &str,
    incarnation: u64,
    partition_id: &str,
) -> (Arc<SimEnv>, OblogOwner, tokio::task::JoinHandle<()>) {
    let inc = NonZeroU64::new(incarnation).unwrap();
    let env = Arc::new(
        SimEnv::for_node(node_id, "az-a", 900 + incarnation, store, false)
            .with_boot_incarnation(inc),
    );
    publish_liveness(env.as_ref(), node_id, incarnation).await;
    let (h, u) = fast_cfg()
        .spawn_uploader(Arc::clone(&env), GEN, node_id, inc, Some(partition_id))
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = u.run().await;
    });
    let (owner, _) = takeover_oblog_partition(env.as_ref(), node_id, inc, partition_id, h)
        .await
        .unwrap();
    (env, owner, task)
}

pub(crate) async fn create_orders_catalog(env: &Arc<SimEnv>) {
    let created = create_keyspace_catalog(
        env.as_ref(),
        CreateKeyspaceParams {
            generation: GEN,
            namespace: "default".into(),
            keyspace: "orders".into(),
            tier_profile: TierProfile::Object,
            retention_class: RetentionClass::Standard,
            key_levels: vec![
                KeyLevelDef {
                    name: "tenant".into(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "kind".into(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "id".into(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes: Vec::new(),
            initial_partition_id: PARTITION.into(),
            owner_node_id: "n1".into(),
            replica_node_ids: vec!["n1".into()],
            if_not_exists: true,
        },
    )
    .await
    .unwrap();
    assert_eq!(created.routing.partitions[0].partition_id, PARTITION);
}
