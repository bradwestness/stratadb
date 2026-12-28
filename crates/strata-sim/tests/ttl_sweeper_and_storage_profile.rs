//! Deterministic simulation tests for the background TTL expiry sweeper (`T1`, `I8`, `I14`)
//! and bounded `DeleteRange` across memtable and SST v2 bases.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{
    CommittedMutation, DeleteRangeRequest, DeleteReason, DocLogRecord, DocStoreConfig,
    ExpirySweepConfig, PartitionDocumentStore, PutRequest, WriteExpiry,
};
use strata_node::repl::{LogRecord, PartitionOwner, ReplicaState};
use strata_node::sst::SST_BLOCK_TARGET;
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

async fn open_store(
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
    json: Bytes,
    expiry: Option<WriteExpiry>,
) {
    docs.put(
        env,
        PutRequest {
            key: k.clone(),
            json,
            expiry,
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
}

async fn fold_and_reopen(
    docs: PartitionDocumentStore,
    env: &PartitionEnv,
) -> PartitionDocumentStore {
    let _ = docs
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let reopened = PartitionDocumentStore::open_recovered_with_overlay(
        docs.into_owner(),
        env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.doc_count(), 0);
    reopened
}

#[tokio::test]
async fn ttl_sweeper_skips_unaffected_sst_v2_blocks_and_emits_expired_before_images_t1() {
    let (store_backend, env, mut docs) = open_store(9101, None).await;
    // Block 0: large never-expiring doc (> SST_BLOCK_TARGET) so Block 0 has min_expires_at_us = 0.
    let big_pad = "x".repeat(SST_BLOCK_TARGET);
    let big_json = Bytes::from(format!(r#"{{"pad":"{big_pad}"}}"#));
    let (k_block0, k_exp1, k_exp2, k_shadowed) = (
        key("a-never-block0"),
        key("z-exp-1"),
        key("z-exp-2"),
        key("z-exp-shadowed"),
    );
    let exp1_json = Bytes::from_static(br#"{"id":"exp1","v":1}"#);
    let exp2_json = Bytes::from_static(br#"{"id":"exp2","v":2}"#);
    put_doc(
        &mut docs,
        &env,
        &k_block0,
        big_json,
        Some(WriteExpiry::NeverExpire),
    )
    .await;
    put_doc(
        &mut docs,
        &env,
        &k_exp1,
        exp1_json.clone(),
        Some(WriteExpiry::TtlSeconds(10)),
    )
    .await;
    put_doc(
        &mut docs,
        &env,
        &k_exp2,
        exp2_json.clone(),
        Some(WriteExpiry::TtlSeconds(10)),
    )
    .await;
    put_doc(
        &mut docs,
        &env,
        &k_shadowed,
        Bytes::from_static(br#"{"old":true}"#),
        Some(WriteExpiry::TtlSeconds(10)),
    )
    .await;

    let orig_exp1 = docs.get(&env, &k_exp1).await.unwrap().unwrap();
    let orig_exp2 = docs.get(&env, &k_exp2).await.unwrap().unwrap();

    // Reopen with overlay so docs live in SST v2, then overwrite k_shadowed in memtable.
    let mut docs = fold_and_reopen(docs, &env).await;
    let fresh = Bytes::from_static(br#"{"fresh":true}"#);
    put_doc(
        &mut docs,
        &env,
        &k_shadowed,
        fresh,
        Some(WriteExpiry::NeverExpire),
    )
    .await;

    // Advance past 10s TTL and run background TTL sweeper.
    store_backend.world_clock().advance(Duration::from_secs(11));
    let report = docs
        .sweep_expired(&env, &ExpirySweepConfig::default())
        .await
        .unwrap();
    assert_eq!(report.sst_tables_scanned, 1);
    assert!(
        report.sst_blocks_skipped >= 1,
        "Block 0 (never-expire) must be skipped without decompression"
    );
    assert_eq!(report.sst_blocks_scanned, 1);
    assert_eq!(report.deleted_count, 2);
    assert_eq!(report.committed_versions.len(), 1);

    // Verify committed log entry carries DeleteReason::Expired and exact before-images (I8/I14/T1).
    let commit_pos = report.committed_versions[0].position;
    let entries = docs
        .owner()
        .local_replica()
        .entries_from(commit_pos, 1)
        .await;
    assert_expired_log_record(
        &entries[0].payload,
        &[
            (&k_exp1, &exp1_json, orig_exp1.version),
            (&k_exp2, &exp2_json, orig_exp2.version),
        ],
    );

    // Shadowed key and Block 0 key remain live!
    assert!(docs.get(&env, &k_block0).await.unwrap().is_some());
    assert_eq!(
        docs.get(&env, &k_shadowed).await.unwrap().unwrap().json,
        Bytes::from_static(br#"{"fresh":true}"#)
    );

    // Second sweep is an idempotent zero-write no-op!
    let second = docs
        .sweep_expired(&env, &ExpirySweepConfig::default())
        .await
        .unwrap();
    assert_eq!(second.deleted_count, 0);
    assert_eq!(second.committed_versions.len(), 0);
}

fn assert_expired_log_record(
    raw_entry: &[u8],
    expected: &[(&Bytes, &Bytes, strata_node::doc::DocumentVersion)],
) {
    let LogRecord::Data { payload } = LogRecord::decode(raw_entry).unwrap() else {
        panic!("expected Data log record for EXPIRED sweep");
    };
    let rec = DocLogRecord::decode(&payload).unwrap();
    assert_eq!(rec.mutations.len(), expected.len());
    for (mutation, &(exp_key, exp_json, exp_ver)) in rec.mutations.iter().zip(expected) {
        match mutation {
            CommittedMutation::Delete {
                key,
                previous,
                reason,
            } => {
                assert_eq!(*reason, DeleteReason::Expired);
                assert_eq!(key, exp_key);
                assert_eq!(&previous.json, exp_json);
                assert_eq!(previous.version, exp_ver);
            }
            other => panic!("expected Delete(Expired), got {other:?}"),
        }
    }
}

#[tokio::test]
async fn delete_range_deletes_half_open_bounds_across_sst_and_memtable_with_pagination() {
    let (store_backend, env, mut docs) = open_store(9201, None).await;
    for (name, val, ttl) in [
        ("a", br#"{"k":"a"}"#.as_slice(), None),
        ("b", br#"{"k":"b"}"#.as_slice(), None),
        (
            "c",
            br#"{"k":"c"}"#.as_slice(),
            Some(WriteExpiry::TtlSeconds(5)),
        ),
        ("d", br#"{"k":"d"}"#.as_slice(), None),
    ] {
        put_doc(&mut docs, &env, &key(name), Bytes::from_static(val), ttl).await;
    }
    let _ = docs
        .capture_fold()
        .unwrap()
        .publish(&env)
        .await
        .unwrap()
        .unwrap();
    let mut docs = PartitionDocumentStore::open_recovered_with_overlay(
        docs.into_owner(),
        &env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap();
    put_doc(
        &mut docs,
        &env,
        &key("e"),
        Bytes::from_static(br#"{"k":"e"}"#),
        None,
    )
    .await;
    put_doc(
        &mut docs,
        &env,
        &key("f"),
        Bytes::from_static(br#"{"k":"f"}"#),
        None,
    )
    .await;

    // Expire "c" before DeleteRange: DeleteRange skips logically expired docs.
    store_backend.world_clock().advance(Duration::from_secs(6));

    // Range ["b", "f") has live keys "b", "d", "e" ("c" is expired, "a" & "f" are out of bounds).
    let page1 = docs
        .delete_range(
            &env,
            &DeleteRangeRequest {
                start_key: key("b"),
                end_key: key("f"),
                max_deletes: 2,
            },
        )
        .await
        .unwrap();
    assert_eq!(page1.deleted_count, 2);
    assert!(page1.has_more);
    assert_eq!(page1.next_start_key, Some(key("e")));
    assert_eq!(page1.deleted_previous[0].key, key("b"));
    assert_eq!(
        page1.deleted_previous[0].json,
        Bytes::from_static(br#"{"k":"b"}"#)
    );
    assert_eq!(page1.deleted_previous[1].key, key("d"));
    assert_eq!(
        page1.deleted_previous[1].json,
        Bytes::from_static(br#"{"k":"d"}"#)
    );

    let page2 = docs
        .delete_range(
            &env,
            &DeleteRangeRequest {
                start_key: page1.next_start_key.unwrap(),
                end_key: key("f"),
                max_deletes: 2,
            },
        )
        .await
        .unwrap();
    assert_eq!(page2.deleted_count, 1);
    assert!(!page2.has_more);
    assert_eq!(page2.deleted_previous[0].key, key("e"));

    // Keys outside [b, f) remain intact; keys inside are gone.
    assert!(docs.get(&env, &key("a")).await.unwrap().is_some());
    assert!(docs.get(&env, &key("f")).await.unwrap().is_some());
    for deleted in ["b", "c", "d", "e"] {
        assert_eq!(docs.get(&env, &key(deleted)).await.unwrap(), None);
    }
}
