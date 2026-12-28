//! Deterministic `strata-sim` fixture helpers for Phase 5 verification (`I11`, `S2`, `X1`).

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, encode_tuple};
use strata_node::TierProfile;
use strata_node::catalog::{
    CreateKeyspaceParams, FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexScope, IndexState,
    KeyLevelDef, KeyLevelKind, KeyspaceSchema, create_keyspace_catalog,
};
use strata_node::coord::{PartitionHead, RetentionClass, create_head};
use strata_node::doc::{DocStoreConfig, PartitionDocumentStore};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_sim::{SimCluster, SimEnv};
use strata_substrate::{DurabilityClass, Env, Redundancy};

pub const GEN: NonZeroU64 = NonZeroU64::MIN;
pub const OWNER: &str = "node-0";
pub const INDEX_NODE: &str = "node-1";

pub struct SimFixture {
    pub cluster: SimCluster,
    pub owner_env: SimEnv,
    pub index_env: SimEnv,
}

impl SimFixture {
    pub fn env_for(&self, node_id: &str) -> &SimEnv {
        if node_id == OWNER {
            &self.owner_env
        } else {
            &self.index_env
        }
    }

    pub fn advance(&self, delta: Duration) {
        self.cluster.world_clock().advance(delta);
    }
}

pub fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts.iter().map(|s| KeyElement::str(*s)).collect();
    encode_tuple(&elems).expect("encode tuple")
}

pub fn make_cluster(seed: u64) -> SimFixture {
    let mut cluster = SimCluster::new(seed, Redundancy::MultiZone);
    let owner_env = cluster
        .add_node(OWNER, "az-a", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1
        .with_boot_incarnation(GEN);
    let index_env = cluster
        .add_node(INDEX_NODE, "az-b", DurabilityClass::Node, None)
        .unwrap()
        .into_parts()
        .1
        .with_boot_incarnation(GEN);
    SimFixture {
        cluster,
        owner_env,
        index_env,
    }
}

pub async fn open_partition_store(
    fx: &SimFixture,
    node_id: &str,
    pid: &str,
    group_depth: Option<usize>,
) -> (PartitionDocumentStore, Arc<ReplicaState>) {
    let env = fx.env_for(node_id);
    let head =
        PartitionHead::initial(pid, node_id, BTreeSet::from([node_id.to_owned()]), 1).unwrap();
    let token = create_head(env.primary_store(), &head).await.unwrap();
    let replica = Arc::new(
        ReplicaState::open(pid, env.log_device().unwrap())
            .await
            .unwrap(),
    );
    let owner = PartitionOwner::new(node_id, head, token, Arc::clone(&replica)).unwrap();
    let store = PartitionDocumentStore::open_and_activate(
        owner,
        env,
        DocStoreConfig {
            group_depth,
            ..DocStoreConfig::default()
        },
    )
    .await
    .unwrap();
    (store, replica)
}

pub async fn create_orders_schema(fx: &SimFixture, indexes: Vec<IndexDef>) -> KeyspaceSchema {
    let created = create_keyspace_catalog(
        &fx.owner_env,
        CreateKeyspaceParams {
            generation: GEN,
            namespace: "shop".into(),
            keyspace: "orders".into(),
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::default(),
            key_levels: vec![
                KeyLevelDef {
                    name: "tenant".into(),
                    level_type: KeyLevelKind::String,
                },
                KeyLevelDef {
                    name: "order_id".into(),
                    level_type: KeyLevelKind::String,
                },
            ],
            group_depth: 1,
            max_group_bytes: None,
            feed_images: FeedImagePolicy::NewAndOld,
            default_ttl_s: None,
            indexes,
            initial_partition_id: "p0".into(),
            owner_node_id: OWNER.into(),
            replica_node_ids: vec![OWNER.into()],
            if_not_exists: false,
        },
    )
    .await
    .unwrap();
    created.schema
}

pub fn local_status_index() -> IndexDef {
    IndexDef {
        name: "by_status_amount".into(),
        scope: IndexScope::Local,
        key_levels: vec![
            IndexKeyLevelDef {
                name: "tenant".into(),
                level_type: KeyLevelKind::String,
                source_expr: "$key.tenant".into(),
            },
            IndexKeyLevelDef {
                name: "status".into(),
                level_type: KeyLevelKind::String,
                source_expr: "$.status".into(),
            },
            IndexKeyLevelDef {
                name: "amount".into(),
                level_type: KeyLevelKind::Int64,
                source_expr: "$.amount".into(),
            },
        ],
        state: IndexState::Active,
    }
}

pub fn global_email_index(state: IndexState) -> IndexDef {
    IndexDef {
        name: "by_email".into(),
        scope: IndexScope::Global,
        key_levels: vec![IndexKeyLevelDef {
            name: "email".into(),
            level_type: KeyLevelKind::String,
            source_expr: "$.email".into(),
        }],
        state,
    }
}
