//! Deterministic `S1` scan & skip-scan oracle tests over memtables + SST v2 bases,
//! verifying exact, prefix, full, reverse, component-range, paginated, wildcard skip-scan,
//! SST block pruning, 64-empty-seek sequential fallback, TTL hiding, and `Explain` pruning.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::{KeyElement, KeyspaceId, decode_tuple, encode_tuple};
use strata_node::catalog::{PartitionRoutingEntry, RoutingTable, encode_hex};
use strata_node::coord::{PartitionHead, create_head};
use strata_node::doc::{
    DeleteRequest, DocStoreConfig, ExplainMode, PartitionDocumentStore, PutRequest,
    SKIP_SCAN_FALLBACK_EMPTY_SEEKS, ScanPattern, ScanRequest, WriteExpiry, explain_scan,
};
use strata_node::repl::{PartitionOwner, ReplicaState};
use strata_node::sst::SST_BLOCK_TARGET;
use strata_sim::{NodeObjectStore, SimClock, SimEnv, SimLogDevice, SimObjectStore, SimTransport};
use strata_substrate::{Env, Epoch, Redundancy, SharedPrimaryStore};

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

fn enc(parts: &[&str]) -> Bytes {
    let elems: Vec<KeyElement> = parts
        .iter()
        .map(|s| KeyElement::String((*s).to_owned()))
        .collect();
    encode_tuple(&elems).expect("encode tuple")
}

async fn open_store(seed: u64) -> (Arc<SimObjectStore>, PartitionEnv, PartitionDocumentStore) {
    let backend = Arc::new(SimObjectStore::new(seed, Redundancy::MultiZone));
    let sim = SimEnv::for_node(OWNER, "az-a", seed + 1, &backend, true)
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
    let docs = PartitionDocumentStore::open_and_activate(owner, &env, DocStoreConfig::default())
        .await
        .unwrap();
    (backend, env, docs)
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
    PartitionDocumentStore::open_recovered_with_overlay(
        docs.into_owner(),
        env,
        DocStoreConfig::default(),
    )
    .await
    .unwrap()
}

async fn put_doc(
    docs: &mut PartitionDocumentStore,
    env: &PartitionEnv,
    key: Bytes,
    json: Bytes,
    expiry: Option<WriteExpiry>,
) {
    docs.put(
        env,
        PutRequest {
            key,
            json,
            expiry,
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
}

async fn assert_matches_oracle(
    docs: &mut PartitionDocumentStore,
    env: &PartitionEnv,
    oracle: &BTreeMap<Bytes, Bytes>,
    pattern: ScanPattern,
    total_levels: usize,
    reverse: bool,
    page_size: usize,
) {
    let mut expected: Vec<(Bytes, Bytes)> = oracle
        .iter()
        .filter(|(k, _)| pattern.matches_tuple(&decode_tuple(k).unwrap()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if reverse {
        expected.reverse();
    }

    let mut collected = Vec::new();
    let mut page_token = None;
    loop {
        let page = docs
            .scan_linearizable(
                env,
                &ScanRequest {
                    pattern: pattern.clone(),
                    total_levels,
                    limit: page_size,
                    page_token: page_token.clone(),
                    reverse,
                    include_metrics: true,
                    filter_cel: None,
                },
            )
            .await
            .expect("scan page");
        assert!(page.documents.len() <= page_size);
        for doc in &page.documents {
            collected.push((doc.key.clone(), doc.json.clone()));
        }
        match page.next_page_token {
            Some(tok) => page_token = Some(tok),
            None => break,
        }
    }
    assert_eq!(collected, expected, "S1 oracle mismatch");
}

#[tokio::test]
async fn s1_scan_oracle_matches_across_sst_memtable_tombstones_ttl_and_pagination() {
    let (backend, env, mut docs) = open_store(3001).await;
    let mut oracle: BTreeMap<Bytes, Bytes> = BTreeMap::new();

    for region in ["eu", "us-east", "us-west"] {
        for cust in ["c1", "c2", "c3", "c4"] {
            for kind in ["header", "line-1", "line-2"] {
                let k = enc(&[region, cust, kind]);
                let v = Bytes::from(format!(r#"{{"r":"{region}","c":"{cust}","k":"{kind}"}}"#));
                let expiry =
                    (cust == "c2" && kind == "header").then_some(WriteExpiry::TtlSeconds(5));
                put_doc(&mut docs, &env, k.clone(), v.clone(), expiry).await;
                if expiry.is_none() {
                    oracle.insert(k, v);
                }
            }
        }
    }

    docs = fold_and_reopen(docs, &env).await;

    let del_key = enc(&["us-west", "c1", "header"]);
    docs.delete(
        &env,
        DeleteRequest {
            key: del_key.clone(),
            if_version: None,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    oracle.remove(&del_key);

    let upd_key = enc(&["us-west", "c3", "header"]);
    let upd_val = Bytes::from_static(br#"{"updated":true}"#);
    put_doc(&mut docs, &env, upd_key.clone(), upd_val.clone(), None).await;
    oracle.insert(upd_key, upd_val);

    let new_key = enc(&["us-west", "c5", "header"]);
    let new_val = Bytes::from_static(br#"{"fresh":true}"#);
    put_doc(&mut docs, &env, new_key.clone(), new_val.clone(), None).await;
    oracle.insert(new_key, new_val);

    backend.world_clock().advance(Duration::from_secs(10));

    let patterns = vec![
        ScanPattern::new(),
        ScanPattern::new()
            .eq(KeyElement::str("us-west"))
            .eq(KeyElement::str("c3"))
            .eq(KeyElement::str("header")),
        ScanPattern::new().eq(KeyElement::str("us-west")),
        ScanPattern::new()
            .eq(KeyElement::str("us-west"))
            .any()
            .eq(KeyElement::str("header")),
        ScanPattern::new().any().any().eq(KeyElement::str("header")),
        ScanPattern::new().eq(KeyElement::str("us-west")).range(
            Some((KeyElement::str("c2"), true)),
            Some((KeyElement::str("c4"), true)),
        ),
    ];

    for pattern in patterns {
        for reverse in [false, true] {
            for page_size in [1, 3, 7, 50] {
                assert_matches_oracle(
                    &mut docs,
                    &env,
                    &oracle,
                    pattern.clone(),
                    3,
                    reverse,
                    page_size,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn skip_scan_prunes_sst_blocks_compared_to_full_scan() {
    let (_backend, env, mut docs) = open_store(3002).await;
    let big_pad = "p".repeat(SST_BLOCK_TARGET / 2);

    for idx in 0..20 {
        let tenant = format!("t{idx:02}");
        for body in 0..3 {
            let k = enc(&["us", &tenant, &format!("body-{body}")]);
            let v = Bytes::from(format!(r#"{{"pad":"{big_pad}"}}"#));
            put_doc(&mut docs, &env, k, v, None).await;
        }
        if idx == 0 || idx == 19 {
            put_doc(
                &mut docs,
                &env,
                enc(&["us", &tenant, "header"]),
                Bytes::from_static(br#"{"kind":"header"}"#),
                None,
            )
            .await;
        }
    }
    docs = fold_and_reopen(docs, &env).await;

    let full = docs
        .scan_linearizable(
            &env,
            &ScanRequest {
                pattern: ScanPattern::new().eq(KeyElement::str("us")),
                total_levels: 3,
                limit: 100,
                include_metrics: true,
                ..ScanRequest::default()
            },
        )
        .await
        .unwrap();
    let skip = docs
        .scan_linearizable(
            &env,
            &ScanRequest {
                pattern: ScanPattern::new()
                    .eq(KeyElement::str("us"))
                    .any()
                    .eq(KeyElement::str("header")),
                total_levels: 3,
                limit: 100,
                include_metrics: true,
                ..ScanRequest::default()
            },
        )
        .await
        .unwrap();

    assert_eq!(skip.documents.len(), 2);
    assert!(skip.metrics.used_skip_scan);
    assert!(!skip.metrics.fallback_to_sequential);
    assert!(skip.metrics.keys_examined < full.metrics.keys_examined);
}

#[tokio::test]
async fn skip_scan_falls_back_to_sequential_after_64_empty_seeks_and_matches_oracle() {
    let (_backend, env, mut docs) = open_store(3003).await;
    let mut oracle = BTreeMap::new();

    for idx in 0..85 {
        let tenant = format!("t{idx:03}");
        let k_other = enc(&["r", &tenant, "other"]);
        let v_other = Bytes::from_static(br#"{"o":1}"#);
        put_doc(&mut docs, &env, k_other.clone(), v_other.clone(), None).await;
        oracle.insert(k_other, v_other);

        if idx >= 75 {
            let k_target = enc(&["r", &tenant, "target"]);
            let v_target = Bytes::from_static(br#"{"hit":true}"#);
            put_doc(&mut docs, &env, k_target.clone(), v_target.clone(), None).await;
            oracle.insert(k_target, v_target);
        }
    }
    docs = fold_and_reopen(docs, &env).await;

    let pattern = ScanPattern::new()
        .eq(KeyElement::str("r"))
        .any()
        .eq(KeyElement::str("target"));

    let single_page = docs
        .scan_linearizable(
            &env,
            &ScanRequest {
                pattern: pattern.clone(),
                total_levels: 3,
                limit: 50,
                include_metrics: true,
                ..ScanRequest::default()
            },
        )
        .await
        .unwrap();
    assert!(single_page.metrics.used_skip_scan);
    assert!(single_page.metrics.fallback_to_sequential);
    assert_eq!(single_page.documents.len(), 10);
    assert!(single_page.metrics.seeks >= SKIP_SCAN_FALLBACK_EMPTY_SEEKS);

    assert_matches_oracle(&mut docs, &env, &oracle, pattern, 3, false, 3).await;
}

fn route(id: &str, min_hex: String, max_hex: String, owner: &str) -> PartitionRoutingEntry {
    PartitionRoutingEntry {
        partition_id: id.to_owned(),
        min_key_hex: min_hex,
        max_key_hex: max_hex,
        epoch: Epoch(1),
        owner: owner.to_owned(),
        replicas: vec![owner.to_owned()],
        sealed: false,
        child_partition_ids: Vec::new(),
    }
}

#[test]
fn explain_scan_plans_modes_and_prunes_routing_partitions() {
    let split1 = encode_hex(&enc(&["eu"]));
    let split2 = encode_hex(&enc(&["us"]));
    let routing = RoutingTable {
        generation: NonZeroU64::MIN,
        keyspace_id: KeyspaceId::new(1).unwrap(),
        namespace: "shop".to_owned(),
        keyspace: "orders".to_owned(),
        version: NonZeroU64::new(4).unwrap(),
        updated_at_ms: 100,
        partitions: vec![
            route("p_ap", String::new(), split1.clone(), "n1"),
            route("p_eu", split1, split2.clone(), "n2"),
            route("p_us", split2, String::new(), "n3"),
        ],
    };

    let full = explain_scan(&ScanPattern::new(), 3, false, Some(&routing), None).unwrap();
    assert_eq!(full.mode, ExplainMode::Full);
    assert_eq!(full.routing_version, 4);
    assert_eq!(full.pruned_partition_ids, vec!["p_ap", "p_eu", "p_us"]);

    let skip = explain_scan(
        &ScanPattern::new()
            .eq(KeyElement::str("eu"))
            .any()
            .eq(KeyElement::str("header")),
        3,
        false,
        Some(&routing),
        None,
    )
    .unwrap();
    assert_eq!(skip.mode, ExplainMode::SkipScan);
    assert_eq!(skip.skip_levels, vec![1]);
    assert_eq!(skip.pruned_partition_ids, vec!["p_eu"]);

    let exact = explain_scan(
        &ScanPattern::new()
            .eq(KeyElement::str("us"))
            .eq(KeyElement::str("c1"))
            .eq(KeyElement::str("header")),
        3,
        false,
        Some(&routing),
        None,
    )
    .unwrap();
    assert_eq!(exact.mode, ExplainMode::Exact);
    assert_eq!(exact.pruned_partition_ids, vec!["p_us"]);
}
