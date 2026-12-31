//! Regression tests for stateless `oblog` follower overlay monotonicity, inverted range scans,
//! self-fencing takeover guards, distinct split child owners, and post-Seal takeover fencing.

use std::sync::Arc;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_node::doc::{DocumentExpiry, ScanPattern, ScanRequest};
use strata_node::oblog::{OblogError, OblogFollower, takeover_oblog_partition};
use strata_node::split::{SplitCrashPoint, SplitRequest, execute_stateless_split};
use strata_substrate::{Clock, Env};

use super::helpers::{
    GEN, PARTITION, boot_owner, create_orders_catalog, encode_key, fast_cfg, make_sim_env,
    put_payload, start_clock_driver, stop_clock_driver, takeover_in_sim,
};

#[tokio::test]
async fn oblog_follower_never_regresses_to_stale_sst_and_inverted_scan_is_safe() {
    let (store, env) = make_sim_env(111, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    let now_us = i64::try_from(env.clock().wall().0).unwrap();
    let k1 = encode_key("t1", "doc", "k1");
    let k2 = encode_key("t1", "doc", "k2");
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(
                    k1.clone(),
                    r#"{"v":"v1"}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
                put_payload(
                    k2.clone(),
                    r#"{"v":"cold"}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
            ],
        )
        .await
        .unwrap();
    let _ = owner.fold_to_sst(env.as_ref()).await.unwrap();

    let mut follower =
        OblogFollower::new_at_base(PARTITION, owner.head().epoch, owner.base_applied_position())
            .unwrap();
    follower.set_max_cached_bytes(64);
    owner
        .commit_batch(
            env.as_ref(),
            vec![put_payload(
                k1.clone(),
                r#"{"v":"v2-unfolded"}"#,
                now_us + 10,
                DocumentExpiry::default(),
            )],
        )
        .await
        .unwrap();
    follower.catch_up_from_owner(&owner).unwrap();
    let _ = follower
        .get_eventual_merged(env.as_ref(), GEN, &k2)
        .await
        .unwrap();
    let got_k1 = follower
        .get_eventual_merged(env.as_ref(), GEN, &k1)
        .await
        .unwrap()
        .expect("k1 present");
    assert_eq!(got_k1.json, Bytes::from_static(br#"{"v":"v2-unfolded"}"#));

    let inverted = owner
        .scan_merged(
            env.as_ref(),
            &ScanRequest {
                pattern: ScanPattern::new().range(
                    Some((KeyElement::String("z".into()), true)),
                    Some((KeyElement::String("a".into()), true)),
                ),
                total_levels: 3,
                limit: 10,
                ..ScanRequest::default()
            },
            env.clock().wall().0,
        )
        .await
        .unwrap();
    assert_eq!(inverted.documents.len(), 0);

    let (h_self, u_self) = fast_cfg()
        .spawn_uploader(
            Arc::clone(&env),
            GEN,
            "n1",
            std::num::NonZeroU64::MIN,
            Some(PARTITION),
        )
        .unwrap();
    drop(u_self);
    let err = takeover_oblog_partition(
        env.as_ref(),
        "n1",
        std::num::NonZeroU64::MIN,
        PARTITION,
        h_self,
    )
    .await
    .err()
    .expect("self-takeover must fail");
    assert!(matches!(err, OblogError::Fenced));
    uploader.abort();
    stop_clock_driver(stop, clk).await;
}

#[tokio::test]
async fn oblog_post_seal_takeover_stays_fenced() {
    let (store, env) = make_sim_env(122, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    create_orders_catalog(&env).await;
    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    let now_us = i64::try_from(env.clock().wall().0).unwrap();
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(
                    encode_key("alpha", "order", "1"),
                    r#"{"a":1}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
                put_payload(
                    encode_key("zeta", "order", "2"),
                    r#"{"z":2}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
            ],
        )
        .await
        .unwrap();

    // Inject crash after Seal before child manifests: head is still Active, Seal is in oblog.
    let err = execute_stateless_split(
        env.as_ref(),
        &mut owner,
        SplitRequest {
            generation: GEN,
            namespace: "default".into(),
            keyspace: "orders".into(),
            left_child_id: "0000000000000020".into(),
            right_child_id: "0000000000000021".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: Some("n2".into()),
            crash_after: Some(SplitCrashPoint::AfterSealBeforeChildManifests),
        },
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("injected crash after Seal"));
    uploader.abort();

    // Taking over a split-sealed parent (still Active in head) must remain stepped down (H1).
    let (env2, mut sealed_owner, t2) = takeover_in_sim(&store, "n2", 2, PARTITION).await;
    assert!(sealed_owner.is_stepped_down());
    assert!(sealed_owner.find_split_seal().is_some());
    let write_err = sealed_owner
        .commit_batch(
            env2.as_ref(),
            vec![put_payload(
                encode_key("alpha", "order", "9"),
                r#"{"illegal":true}"#,
                now_us + 20,
                DocumentExpiry::default(),
            )],
        )
        .await
        .unwrap_err();
    assert!(matches!(write_err, OblogError::Fenced));
    t2.abort();
    stop_clock_driver(stop, clk).await;
}

#[tokio::test]
async fn oblog_split_with_distinct_right_owner_succeeds() {
    let (store, env) = make_sim_env(123, "n1", 1);
    let (stop, clk) = start_clock_driver(&store);
    create_orders_catalog(&env).await;
    let (mut owner, uploader) = boot_owner(&env, "n1", 1, PARTITION).await;
    let now_us = i64::try_from(env.clock().wall().0).unwrap();
    owner
        .commit_batch(
            env.as_ref(),
            vec![
                put_payload(
                    encode_key("alpha", "order", "1"),
                    r#"{"a":1}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
                put_payload(
                    encode_key("zeta", "order", "2"),
                    r#"{"z":2}"#,
                    now_us,
                    DocumentExpiry::default(),
                ),
            ],
        )
        .await
        .unwrap();
    let outcome = execute_stateless_split(
        env.as_ref(),
        &mut owner,
        SplitRequest {
            generation: GEN,
            namespace: "default".into(),
            keyspace: "orders".into(),
            left_child_id: "0000000000000022".into(),
            right_child_id: "0000000000000023".into(),
            group_depth: Some(1),
            explicit_split_key: None,
            right_child_owner: Some("n2".into()),
            crash_after: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(outcome.right_head.owner, "n2");
    assert!(outcome.right_head.replicas.contains("n2"));
    uploader.abort();
    stop_clock_driver(stop, clk).await;
}
