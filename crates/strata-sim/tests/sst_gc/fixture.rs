use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{DeleteRequest, DocStoreConfig, PartitionDocumentStore, PutRequest};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::sst::manifest::{ManifestScope, ManifestSnapshot, ManifestStore};
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{Env, ObjectPath, ObjectStore, Redundancy};

pub(super) const GEN: NonZeroU64 = NonZeroU64::MIN;
pub(super) const PARTITION_A: &str = "p0";
pub(super) const PARTITION_B: &str = "p1";
pub(super) const OWNER: &str = "owner-a";

pub(super) struct PartitionEnv {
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

pub(super) fn key(name: &str) -> Bytes {
    encode_tuple(&[KeyElement::str(name)]).unwrap()
}

pub(super) fn put_req(name: &str, json: &'static [u8]) -> PutRequest {
    PutRequest {
        key: key(name),
        json: Bytes::from_static(json),
        if_version: None,
        if_not_exists: false,
        idempotency_key: None,
        expiry: None,
    }
}

pub(super) async fn open_owner(
    seed: u64,
    partition_id: &str,
) -> (
    Arc<SimObjectStore>,
    PartitionEnv,
    PartitionDocumentStore,
    ManifestScope,
) {
    let store = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let sim =
        SimEnv::for_node(OWNER, "a", seed + 1, &store, true).with_boot_incarnation(NonZeroU64::MIN);
    let env = PartitionEnv {
        sim,
        partition: partition_id.into(),
    };
    let head =
        PartitionHead::initial(partition_id, OWNER, BTreeSet::from([OWNER.into()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(partition_id, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(OWNER, head, token, replica).unwrap();
    let docs = PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
        .await
        .unwrap();
    let scope = ManifestScope::new(GEN, partition_id).unwrap();
    (store, env, docs, scope)
}

pub(super) async fn fold_and_compact_overlap(
    env: &PartitionEnv,
    docs: &mut PartitionDocumentStore,
    scope: &ManifestScope,
) -> (ManifestSnapshot, ManifestSnapshot, ManifestSnapshot) {
    docs.put(env, put_req("alpha", br#"{"v":1}"#))
        .await
        .unwrap();
    let fold1 = docs
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let ms = ManifestStore::new(env, scope.clone()).unwrap();
    let mut promote = ms
        .reserve_compaction(docs.owner().head())
        .await
        .unwrap()
        .unwrap();
    promote.publish().await.unwrap();

    docs.put(env, put_req("alpha", br#"{"v":2}"#))
        .await
        .unwrap();
    docs.delete(
        env,
        DeleteRequest {
            key: key("alpha"),
            if_version: None,
            idempotency_key: Some("del-alpha".into()),
        },
    )
    .await
    .unwrap();
    docs.put(env, put_req("beta", br#"{"v":9}"#)).await.unwrap();
    let fold2 = docs
        .capture_fold()
        .unwrap()
        .publish(env)
        .await
        .unwrap()
        .unwrap();
    let mut rewrite = ms
        .reserve_compaction(docs.owner().head())
        .await
        .unwrap()
        .unwrap();
    let compacted = rewrite.publish().await.unwrap();
    (fold1, fold2, compacted)
}

pub(super) async fn exists(env: &PartitionEnv, path: &ObjectPath) -> bool {
    env.primary_store().head(path).await.is_ok()
}
