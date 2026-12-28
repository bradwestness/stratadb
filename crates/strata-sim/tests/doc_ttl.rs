//! Deterministic simulation tests for document TTL v2 semantics (`specs/proto.md` §2.4, `T1`):
//! keyspace defaults, per-write overrides, `never_expire`, `Patch` clock restart, immediate
//! read hiding (memtable + SST v2 base), `IfNotExists` over expired docs, and `Patch` `NotFound`.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{
    BatchMutation, BatchRequest, DeleteRequest, DocError, DocStoreConfig, PartitionDocumentStore,
    PatchOp, PatchRequest, PutRequest, TtlMode, WriteExpiry,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{Env, Redundancy, SharedPrimaryStore};

const PID: &str = "0000000000000001";
const OWNER: &str = "owner-a";

struct PartitionEnv {
    sim: SimEnv,
    partition: String,
}

impl Env for PartitionEnv {
    type PrimaryStore = NodeObjectStore;
    type Log = SimLogDevice;
    type PeerTransport = SimTransport;
    type EnvClock = SimClock;
    type Rng = rand::rngs::SmallRng;

    fn primary_store(&self) -> &Self::PrimaryStore {
        self.sim.primary_store()
    }

    fn log_device(&self) -> Option<&Self::Log> {
        self.sim.log_device()
    }

    fn log_device_for_partition(&self, partition_id: &str) -> Option<&Self::Log> {
        (partition_id == self.partition)
            .then(|| self.sim.log_device())
            .flatten()
    }

    fn transport(&self) -> &Self::PeerTransport {
        self.sim.transport()
    }

    fn clock(&self) -> &Self::EnvClock {
        self.sim.clock()
    }

    fn local_node_epoch(&self, node_id: &str) -> Option<NonZeroU64> {
        self.sim.local_node_epoch(node_id)
    }

    fn with_rng<T>(&self, f: impl FnOnce(&mut Self::Rng) -> T) -> T {
        self.sim.with_rng(f)
    }
}

impl SharedPrimaryStore for PartitionEnv {
    fn shared_primary_store(&self) -> Arc<Self::PrimaryStore> {
        Arc::new(self.sim.primary_store().clone())
    }

    fn shared_clock(&self) -> Arc<Self::EnvClock> {
        Arc::new(self.sim.clock().clone())
    }
}

fn key(name: &str) -> Bytes {
    encode_tuple(&[KeyElement::str(name)]).unwrap()
}

async fn open_ttl_store(
    seed: u64,
    default_ttl_s: Option<u32>,
) -> (Arc<SimObjectStore>, PartitionEnv, PartitionDocumentStore) {
    let store_backend = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let sim = SimEnv::for_node(OWNER, "az-a", seed + 1, &store_backend, true)
        .with_boot_incarnation(NonZeroU64::MIN);
    let env = PartitionEnv {
        sim,
        partition: PID.into(),
    };
    let head = PartitionHead::initial(PID, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(PID, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let cfg = DocStoreConfig {
        default_ttl_s,
        ..DocStoreConfig::default()
    };
    let docs = PartitionDocumentStore::open_and_activate(owner, &env, cfg)
        .await
        .unwrap();
    (store_backend, env, docs)
}

async fn put_doc(
    docs: &mut PartitionDocumentStore,
    env: &PartitionEnv,
    k: &Bytes,
    json: &'static [u8],
    expiry: Option<WriteExpiry>,
) {
    docs.put(
        env,
        PutRequest {
            key: k.clone(),
            json: Bytes::from_static(json),
            expiry,
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn ttl_default_override_never_expire_patch_restart_and_sst_v2_hiding() {
    let (store_backend, env, mut docs) = open_ttl_store(8801, Some(60)).await;
    let (k_def, k_short, k_never) = (key("default"), key("short"), key("never"));

    put_doc(&mut docs, &env, &k_def, br#"{"kind":"default"}"#, None).await;
    put_doc(
        &mut docs,
        &env,
        &k_short,
        br#"{"kind":"short"}"#,
        Some(WriteExpiry::TtlSeconds(10)),
    )
    .await;
    put_doc(
        &mut docs,
        &env,
        &k_never,
        br#"{"kind":"never"}"#,
        Some(WriteExpiry::NeverExpire),
    )
    .await;

    let got_def = docs.get(&env, &k_def).await.unwrap().unwrap();
    let got_short = docs.get(&env, &k_short).await.unwrap().unwrap();
    let got_never = docs.get(&env, &k_never).await.unwrap().unwrap();
    assert_eq!(
        (got_def.expiry.ttl_mode, got_def.expiry.ttl_s),
        (TtlMode::Default, 60)
    );
    assert_eq!(
        (got_short.expiry.ttl_mode, got_short.expiry.ttl_s),
        (TtlMode::Duration, 10)
    );
    assert_eq!(
        (got_never.expiry.ttl_mode, got_never.expiry.expires_at_us),
        (TtlMode::Never, 0)
    );

    // Fold to SST v2 and verify SstRef.min_expires_at_us == k_short's expiry.
    let published = docs
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let sst_min = published
        .manifest
        .as_ref()
        .unwrap()
        .levels
        .iter()
        .flatten()
        .filter_map(|r| r.min_expires_at_us)
        .min();
    assert_eq!(sst_min, Some(got_short.expiry.expires_at_us));

    // Reopen with SST overlay so k_short is served directly from the SST v2 base.
    let mut docs = PartitionDocumentStore::open_recovered_with_overlay(
        docs.into_owner(),
        &env,
        DocStoreConfig {
            default_ttl_s: Some(60),
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(docs.doc_count(), 0);
    assert!(docs.get(&env, &k_short).await.unwrap().is_some());

    // Advance 5s and Patch k_default with unset expiry: restarts 60s clock.
    store_backend.world_clock().advance(Duration::from_secs(5));
    let patched = docs
        .patch(
            &env,
            PatchRequest {
                key: k_def.clone(),
                ops: vec![PatchOp::Set {
                    path: "/patched".into(),
                    value: Bytes::from_static(b"true"),
                }],
                return_document: true,
                ..PatchRequest::default()
            },
        )
        .await
        .unwrap()
        .document
        .unwrap();
    assert_eq!(patched.expiry.ttl_s, 60);
    assert!(patched.expiry.expires_at_us >= got_def.expiry.expires_at_us + 5_000_000);

    // Advance 6s (total 11s): k_short disappears immediately on owner & eventual reads from SST!
    store_backend.world_clock().advance(Duration::from_secs(6));
    assert_eq!(docs.get(&env, &k_short).await.unwrap(), None);
    let ev = docs
        .capture_eventual_at(&k_short, docs.effective_expiry_now_us(&env))
        .unwrap()
        .resolve()
        .await
        .unwrap();
    assert_eq!(ev, None);
    assert!(docs.get(&env, &k_def).await.unwrap().is_some());
    assert!(docs.get(&env, &k_never).await.unwrap().is_some());

    // Advance 120s: k_default expires while k_never remains live.
    store_backend
        .world_clock()
        .advance(Duration::from_secs(120));
    assert_eq!(docs.get(&env, &k_def).await.unwrap(), None);
    assert!(docs.get(&env, &k_never).await.unwrap().is_some());
}

#[tokio::test]
async fn ttl_if_not_exists_patch_not_found_delete_and_batch_propagation() {
    let (store_backend, env, mut docs) = open_ttl_store(8810, Some(60)).await;
    let k_exp = key("ephemeral");
    docs.put(
        &env,
        PutRequest {
            key: k_exp.clone(),
            json: Bytes::from_static(br#"{"v":1}"#),
            expiry: Some(WriteExpiry::TtlSeconds(10)),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();

    store_backend.world_clock().advance(Duration::from_secs(11));

    // Patch on expired doc returns NotFound; Delete returns deleted=false.
    let patch_err = docs
        .patch(
            &env,
            PatchRequest {
                key: k_exp.clone(),
                ops: vec![PatchOp::Set {
                    path: "/v".into(),
                    value: Bytes::from_static(b"2"),
                }],
                ..PatchRequest::default()
            },
        )
        .await;
    assert!(matches!(patch_err, Err(DocError::NotFound)));

    let del = docs
        .delete(
            &env,
            DeleteRequest {
                key: k_exp.clone(),
                if_version: None,
                idempotency_key: None,
            },
        )
        .await
        .unwrap();
    assert!(!del.deleted);

    // IfNotExists Put succeeds over expired doc with previous = None.
    let reborn = docs
        .put(
            &env,
            PutRequest {
                key: k_exp.clone(),
                json: Bytes::from_static(br#"{"reborn":true}"#),
                if_not_exists: true,
                expiry: Some(WriteExpiry::NeverExpire),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();
    assert!(reborn.previous.is_none());
    assert_eq!(
        docs.get(&env, &k_exp)
            .await
            .unwrap()
            .unwrap()
            .expiry
            .ttl_mode,
        TtlMode::Never
    );

    // Batch Put(15s) -> Patch(unset expiry) propagates 15s TTL across intra-batch ops.
    let k_batch = key("batch");
    docs.batch(
        &env,
        BatchRequest {
            ops: vec![
                BatchMutation::Put(PutRequest {
                    key: k_batch.clone(),
                    json: Bytes::from_static(br#"{"count":1}"#),
                    expiry: Some(WriteExpiry::TtlSeconds(15)),
                    ..PutRequest::default()
                }),
                BatchMutation::Patch(PatchRequest {
                    key: k_batch.clone(),
                    ops: vec![PatchOp::Set {
                        path: "/count".into(),
                        value: Bytes::from_static(b"2"),
                    }],
                    return_document: true,
                    ..PatchRequest::default()
                }),
            ],
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    let batch_doc = docs.get(&env, &k_batch).await.unwrap().unwrap();
    assert_eq!(
        (batch_doc.expiry.ttl_mode, batch_doc.expiry.ttl_s),
        (TtlMode::Duration, 15)
    );
    store_backend.world_clock().advance(Duration::from_secs(16));
    assert_eq!(docs.get(&env, &k_batch).await.unwrap(), None);
    assert!(docs.get(&env, &k_exp).await.unwrap().is_some());
}
