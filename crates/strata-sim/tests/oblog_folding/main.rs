//! Deterministic simulation tests for stateless `oblog` SST folding, bounded LRU cache eviction,
//! merged prefix/skip-scan reads, TTL expiry sweeping, and metadata-only zero-copy splits.

mod helpers;
mod regressions;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::catalog::load_latest_routing;
use strata_node::coord::PartitionState;
use strata_node::doc::{
    CommittedMutation, DeleteReason, DocLogRecord, DocumentExpiry, ScanPattern, ScanRequest,
    WriteExpiry,
};
use strata_node::oblog::{OblogMemoryPolicy, OblogOwner};
use strata_node::repl::StleKind;
use strata_node::split::{SplitRequest, execute_stateless_split};
use strata_sim::SimEnv;
use strata_substrate::{Clock, Env};

use self::helpers::{
    GEN, PARTITION, boot_owner, create_orders_catalog, delete_payload, encode_key, make_sim_env,
    put_payload, start_clock_driver, stop_clock_driver, takeover_in_sim,
};

async fn verify_skip_scan_and_second_fold(
    env: &Arc<SimEnv>,
    owner: &mut OblogOwner,
    updated_key: &Bytes,
    deleted_key: &Bytes,
    ver1: Option<u64>,
) {
    let skip_page = owner
        .scan_merged(
            env.as_ref(),
            &ScanRequest {
                pattern: ScanPattern::new()
                    .any()
                    .eq(KeyElement::String("order".into()))
                    .eq(KeyElement::String("01".into())),
                total_levels: 3,
                limit: 100,
                ..ScanRequest::default()
            },
            env.clock().wall().0,
        )
        .await
        .unwrap();
    assert!(skip_page.metrics.used_skip_scan);
    assert_eq!(skip_page.documents.len(), 3);
    let t2_doc = skip_page
        .documents
        .iter()
        .find(|d| d.key == *updated_key)
        .unwrap();
    assert!(std::str::from_utf8(&t2_doc.json).unwrap().contains("999"));
    let ver2 = owner.fold_to_sst(env.as_ref()).await.unwrap();
    assert!(ver2 > ver1);
    assert!(
        owner
            .get_document_merged(env.as_ref(), deleted_key)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn oblog_fold_lru_eviction_and_merged_reads_and_scans() {
    let (store, env) = make_sim_env(77, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    owner.set_memory_policy(OblogMemoryPolicy {
        max_cached_bytes: 512,
        max_committed_frames: 16,
        fold_threshold_entries: 10,
        fold_threshold_bytes: 1024 * 1024,
    });

    let now_us = i64::try_from(env.clock().wall().0).unwrap();
    let mut batch = Vec::new();
    for t in ["t1", "t2", "t3"] {
        for kind in ["order", "invoice"] {
            for i in 0..5 {
                let k = encode_key(t, kind, &format!("{i:02}"));
                let json = format!(r#"{{"tenant":"{t}","kind":"{kind}","n":{i}}}"#);
                batch.push(put_payload(k, &json, now_us, DocumentExpiry::default()));
            }
        }
    }
    owner.commit_batch(env.as_ref(), batch).await.unwrap();
    assert!(owner.should_fold());
    let ver1 = owner.fold_to_sst(env.as_ref()).await.unwrap();
    assert!(ver1.is_some());
    assert!(owner.has_sst_base());
    assert_eq!(owner.overlay_len(), 0);
    assert_eq!(owner.overlay_bytes(), 0);
    assert!(owner.committed_frames().len() <= 16);

    for t in ["t1", "t2", "t3"] {
        for i in 0..5 {
            let k = encode_key(t, "order", &format!("{i:02}"));
            let doc = owner
                .get_document_merged(env.as_ref(), &k)
                .await
                .unwrap()
                .expect("folded doc readable");
            assert!(std::str::from_utf8(&doc.json).unwrap().contains(t));
        }
    }
    assert!(owner.read_cache_bytes() <= 512);
    assert!(owner.read_cache_evictions() > 0);

    let updated_key = encode_key("t2", "order", "01");
    let deleted_key = encode_key("t2", "order", "02");
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(
                    updated_key.clone(),
                    r#"{"tenant":"t2","kind":"order","n":999}"#,
                    now_us + 10,
                    DocumentExpiry::default(),
                ),
                delete_payload(deleted_key.clone(), now_us + 10),
            ],
        )
        .await
        .unwrap();

    verify_skip_scan_and_second_fold(&env, &mut owner, &updated_key, &deleted_key, ver1).await;
    uploader.abort();

    let (env2, mut owner2, t2) = takeover_in_sim(&store, "n2", 2, PARTITION).await;
    assert!(owner2.has_sst_base());
    assert!(
        owner2
            .get_document_merged(env2.as_ref(), &deleted_key)
            .await
            .unwrap()
            .is_none()
    );
    let recovered = owner2
        .get_document_merged(env2.as_ref(), &updated_key)
        .await
        .unwrap()
        .expect("updated doc survives second fold + takeover");
    assert!(
        std::str::from_utf8(&recovered.json)
            .unwrap()
            .contains("999")
    );
    t2.abort();
    stop_clock_driver(stop, clk).await;
}

#[tokio::test]
async fn oblog_ttl_expiry_sweep_emits_expired_events_across_sst_and_overlay() {
    let (store, env) = make_sim_env(88, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    let base_us = env.clock().wall().0;
    let short_exp = DocumentExpiry::resolve_put(Some(WriteExpiry::TtlSeconds(2)), None, base_us);
    let long_exp = DocumentExpiry::resolve_put(Some(WriteExpiry::TtlSeconds(60)), None, base_us);

    let k_sst_exp = encode_key("t1", "doc", "sst-exp");
    let k_sst_live = encode_key("t1", "doc", "sst-live");
    let k_ov_exp = encode_key("t1", "doc", "ov-exp");
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(
                    k_sst_exp.clone(),
                    r#"{"v":1}"#,
                    base_us.cast_signed(),
                    short_exp,
                ),
                put_payload(
                    k_sst_live.clone(),
                    r#"{"v":2}"#,
                    base_us.cast_signed(),
                    long_exp,
                ),
            ],
        )
        .await
        .unwrap();
    let _ = owner.fold_to_sst(env.as_ref()).await.unwrap();
    owner
        .commit_batch(
            env.as_ref(),
            vec![put_payload(
                k_ov_exp.clone(),
                r#"{"v":3}"#,
                base_us.cast_signed(),
                short_exp,
            )],
        )
        .await
        .unwrap();

    store.world_clock().advance(Duration::from_secs(5));
    let report = owner
        .sweep_expired(env.as_ref(), env.clock().wall().0, None, 64)
        .await
        .unwrap();
    assert_eq!(report.deleted_count, 2);
    assert!(
        owner
            .get_document_merged(env.as_ref(), &k_sst_exp)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        owner
            .get_document_merged(env.as_ref(), &k_ov_exp)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        owner
            .get_document_merged(env.as_ref(), &k_sst_live)
            .await
            .unwrap()
            .is_some()
    );

    let has_expired_event = owner.committed_frames().iter().any(|f| {
        f.kind == StleKind::Write
            && DocLogRecord::decode(&f.payload).is_ok_and(|r| {
                r.mutations.iter().any(|m| {
                    matches!(
                        m,
                        CommittedMutation::Delete {
                            reason: DeleteReason::Expired,
                            ..
                        }
                    )
                })
            })
    });
    assert!(has_expired_event, "expected EXPIRED delete event in oblog");
    uploader.abort();
    stop_clock_driver(stop, clk).await;
}

#[tokio::test]
async fn oblog_metadata_only_split_inherits_sst_zero_copy() {
    let (store, env) = make_sim_env(99, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    create_orders_catalog(&env).await;

    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    let now_us = i64::try_from(env.clock().wall().0).unwrap();
    let mut payloads = Vec::new();
    for tenant in ["alpha", "bravo", "charlie", "delta"] {
        let k = encode_key(tenant, "order", "1");
        payloads.push(put_payload(
            k,
            &format!(r#"{{"tenant":"{tenant}"}}"#),
            now_us,
            DocumentExpiry::default(),
        ));
    }
    owner.commit_batch(env.as_ref(), payloads).await.unwrap();

    let outcome = execute_stateless_split(
        env.as_ref(),
        &mut owner,
        SplitRequest {
            generation: GEN,
            namespace: "default".into(),
            keyspace: "orders".into(),
            left_child_id: "0000000000000002".into(),
            right_child_id: "0000000000000003".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: None,
            crash_after: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(owner.head().state, PartitionState::Split);
    assert!(owner.is_stepped_down());
    assert!(owner.find_split_seal().is_some());

    let (routing, _) = load_latest_routing(env.primary_store(), GEN, "default", "orders")
        .await
        .unwrap();
    assert_eq!(routing.version.get(), 2);
    assert_eq!(routing.partitions.len(), 3);
    uploader.abort();

    let (el, mut left, tl) = takeover_in_sim(&store, "n1", 2, &outcome.left_child_id).await;
    assert!(left.has_sst_base());
    assert!(
        left.get_document_merged(el.as_ref(), &encode_key("alpha", "order", "1"))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        left.get_document_merged(el.as_ref(), &encode_key("delta", "order", "1"))
            .await
            .unwrap()
            .is_none()
    );
    tl.abort();

    let (er, mut right, tr) = takeover_in_sim(&store, "n1", 3, &outcome.right_child_id).await;
    assert!(right.has_sst_base());
    assert!(
        right
            .get_document_merged(er.as_ref(), &encode_key("delta", "order", "1"))
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        right
            .get_document_merged(er.as_ref(), &encode_key("alpha", "order", "1"))
            .await
            .unwrap()
            .is_none()
    );
    tr.abort();
    stop_clock_driver(stop, clk).await;
}
