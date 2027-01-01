//! Fast deterministic live smoke tests exercising all 5 `strata-bench` workloads
//! (`oltp`, `query`, `stream`, `soak`, `verify-chaos`) against an embedded `strata-node`.

use std::time::Duration;

use strata_bench::chaos::{self, ChaosArgs};
use strata_bench::oltp::{self, OltpArgs};
use strata_bench::query_bench::{self, QueryBenchArgs};
use strata_bench::soak::{self, SoakArgs};
use strata_bench::stream_bench::{self, StreamBenchArgs};
use strata_bench::target::{BenchTarget, EmbeddedProfile, TargetArgs};
use strata_bench::workload::{KeyDistribution, catalog_key};
use stratadb_client::{DeleteOptions, KeyElement, ReadMode};

fn embedded_target_args(profile: EmbeddedProfile) -> TargetArgs {
    TargetArgs {
        endpoint: "http://127.0.0.1:7000".to_owned(),
        additional_endpoints: Vec::new(),
        metrics_url: None,
        bearer_token: None,
        ca_cert: None,
        client_cert: None,
        client_key: None,
        tls_domain: None,
        namespace: "default".to_owned(),
        keyspace: "default".to_owned(),
        embedded: Some(profile),
        json_out: None,
    }
}

#[tokio::test]
async fn strata_bench_oltp_query_and_stream_smoke_on_full_profile() {
    let target = BenchTarget::connect(&embedded_target_args(EmbeddedProfile::Full))
        .await
        .expect("connect embedded full");

    let oltp_rep = oltp::run(
        &target,
        &OltpArgs {
            workers: 4,
            duration_secs: 1,
            warmup_secs: 0,
            keys: 40,
            payload_bytes: 256,
            distribution: KeyDistribution::Zipf,
            read_pct: 50,
            patch_pct: 25,
            batch_pct: 5,
            eventual_reads: false,
            seed: 42,
        },
    )
    .await
    .expect("oltp run");
    assert!(oltp_rep.operations[0].ok_ops > 0);
    assert_eq!(oltp_rep.operations[0].error_ops, 0);
    assert!(oltp_rep.server_metrics_after.is_some());
    assert!(oltp_rep.render_table().contains("TOTAL"));

    let query_rep = query_bench::run(
        &target,
        &QueryBenchArgs {
            preload: 60,
            history_versions: 3,
            workers: 4,
            duration_secs: 1,
            payload_bytes: 256,
            seed: 99,
        },
    )
    .await
    .expect("query run");
    assert_eq!(query_rep.operations.len(), 5);
    assert!(query_rep.operations.iter().all(|o| o.error_ops == 0));

    let stream_rep = stream_bench::run(
        &target,
        &StreamBenchArgs {
            subscribers: 4,
            writers: 2,
            duration_secs: 1,
            partition_id: "p0".to_owned(),
            include_initial: true,
        },
    )
    .await
    .expect("stream run");
    assert!(stream_rep.operations[0].ok_ops > 0);
    assert!(stream_rep.operations[1].ok_ops > 0);
    assert_eq!(stream_rep.operations[2].ok_ops, 4);
    assert_eq!(stream_rep.operations[2].error_ops, 0);

    let bad_stream = stream_bench::run(
        &target,
        &StreamBenchArgs {
            subscribers: 3,
            writers: 1,
            duration_secs: 10,
            partition_id: "   ".to_owned(),
            include_initial: true,
        },
    )
    .await;
    let err = bad_stream.expect_err("blank partition_id must fail initial sync");
    let msg = err.to_string();
    assert!(msg.contains("zero watch subscribers"), "unexpected: {msg}");
    assert!(msg.contains("watch open failed"), "unexpected: {msg}");

    target.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn strata_bench_soak_and_chaos_verifier_smoke_on_memory_object_profile() {
    let target = BenchTarget::connect(&embedded_target_args(EmbeddedProfile::MemoryObject))
        .await
        .expect("connect embedded memory-object");

    let soak_rep = soak::run(
        &target,
        &SoakArgs {
            workers: 4,
            duration_secs: 1,
            report_interval_secs: 1,
            keys: 30,
            payload_bytes: 512,
            ttl_seconds: 2,
            seed: 7,
        },
    )
    .await
    .expect("soak run");
    assert!(soak_rep.operations[0].ok_ops > 0);
    assert_eq!(soak_rep.operations[0].error_ops, 0);

    let chaos_rep = chaos::run(
        &target,
        &ChaosArgs {
            registers: 4,
            duration_secs: 1,
            key_prefix: "chaos".to_owned(),
            verify_timeout_secs: 5,
            ready_file: None,
        },
    )
    .await
    .expect("chaos run");
    assert!(chaos_rep.operations[0].ok_ops > 0);
    assert!(chaos_rep.operations[1].ok_ops > 0);
    assert!(chaos_rep.notes[0].contains("0 lost acked writes"));

    target.shutdown().await.expect("shutdown");
}

async fn wait_for_doc_seq_at_least(target: &BenchTarget, key: &[KeyElement], min_seq: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(Some(doc)) = target
            .client
            .get(&target.keyspace, key, Some(ReadMode::Linearizable))
            .await
            && serde_json::from_slice::<serde_json::Value>(&doc.json)
                .ok()
                .and_then(|v| v.get("seq").and_then(serde_json::Value::as_u64))
                .is_some_and(|seq| seq >= min_seq)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for doc seq >= {min_seq}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn strata_bench_workloads_cancel_cleanly_without_leaking_tasks() {
    let target = BenchTarget::connect(&embedded_target_args(EmbeddedProfile::MemoryObject))
        .await
        .expect("connect embedded memory-object");
    let key0 = catalog_key(0);

    // 1. Cancel OLTP mid-warmup once workers have started writing (seq >= 2).
    let oltp_args = OltpArgs {
        workers: 4,
        duration_secs: 60,
        warmup_secs: 60,
        keys: 1,
        payload_bytes: 128,
        distribution: KeyDistribution::Uniform,
        read_pct: 0,
        patch_pct: 0,
        batch_pct: 0,
        eventual_reads: false,
        seed: 1,
    };
    tokio::select! {
        biased;
        () = wait_for_doc_seq_at_least(&target, &key0, 2) => {}
        res = oltp::run(&target, &oltp_args) => {
            panic!("oltp should not finish before cancellation: {res:?}");
        }
    }

    // 2. Cancel Query benchmark once preload + history setup reaches seq >= 3.
    target
        .client
        .delete(&target.keyspace, &key0, DeleteOptions::default())
        .await
        .expect("clear key0 before query cancel test");
    let query_args = QueryBenchArgs {
        preload: 4,
        history_versions: 3,
        workers: 4,
        duration_secs: 60,
        payload_bytes: 128,
        seed: 2,
    };
    tokio::select! {
        biased;
        () = wait_for_doc_seq_at_least(&target, &key0, 3) => {}
        res = query_bench::run(&target, &query_args) => {
            panic!("query_bench should not finish before cancellation: {res:?}");
        }
    }

    // 3. Cancel Soak benchmark once workers actively write seq >= 2.
    target
        .client
        .delete(&target.keyspace, &key0, DeleteOptions::default())
        .await
        .expect("clear key0 before soak cancel test");
    let soak_args = SoakArgs {
        workers: 4,
        duration_secs: 60,
        report_interval_secs: 60,
        keys: 1,
        payload_bytes: 128,
        ttl_seconds: 0,
        seed: 3,
    };
    tokio::select! {
        biased;
        () = wait_for_doc_seq_at_least(&target, &key0, 2) => {}
        res = soak::run(&target, &soak_args) => {
            panic!("soak should not finish before cancellation: {res:?}");
        }
    }

    // 4. Cancel Chaos verifier once register workers actively write seq >= 3.
    let ready_dir = tempfile::TempDir::new().expect("tempdir for chaos ready file");
    let ready_path = ready_dir.path().join("ready");
    let chaos_key0 = vec![KeyElement::str("cancel-chaos"), KeyElement::str("reg-0000")];
    let chaos_args = ChaosArgs {
        registers: 4,
        duration_secs: 60,
        key_prefix: "cancel-chaos".to_owned(),
        verify_timeout_secs: 5,
        ready_file: Some(ready_path.clone()),
    };
    tokio::select! {
        biased;
        () = wait_for_doc_seq_at_least(&target, &chaos_key0, 3) => {
            assert!(ready_path.exists(), "chaos ready file should exist before worker writes");
        }
        res = chaos::run(&target, &chaos_args) => {
            panic!("chaos should not finish before cancellation: {res:?}");
        }
    }

    target
        .shutdown()
        .await
        .expect("shutdown after cancellation");
}
