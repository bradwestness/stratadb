//! Global secondary index online backfill, feed maintenance, `sourceVersion` verification,
//! and dead-marker tests (`I11`, `X1`).

use std::num::NonZeroU64;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_substrate::Env;

use crate::catalog::{
    FeedImagePolicy, IndexDef, IndexKeyLevelDef, IndexScope, IndexState, KeyLevelKind,
    KeyspaceSchema, transition_index_state,
};
use crate::doc::{PartitionDocumentStore, PutRequest, ScanComponent};
use crate::feed::{FeedItem, FeedReadRequest, read_feed_batch};
use crate::index::{
    BackfillReport, GlobalIndexScanOptions, GlobalIndexScanResult,
    apply_feed_change_to_global_index, backfill_global_index_from_snapshot, load_index_checkpoint,
    scan_global_index,
};

use super::tests::{TestEnv, enc, open_store, orders_schema};

struct GlobalFixture {
    src_env: TestEnv,
    idx_env: TestEnv,
    schema: KeyspaceSchema,
    global_idx: IndexDef,
    src: PartitionDocumentStore,
    src_replica: std::sync::Arc<crate::repl::ReplicaState>,
    idx_store: PartitionDocumentStore,
    k1: Bytes,
    report: BackfillReport,
}

async fn build_global_fixture() -> GlobalFixture {
    let src_env = TestEnv::new();
    let idx_env = TestEnv::new();
    let global_idx = IndexDef {
        name: "by_email".into(),
        scope: IndexScope::Global,
        key_levels: vec![IndexKeyLevelDef {
            name: "email".into(),
            level_type: KeyLevelKind::String,
            source_expr: "$.email".into(),
        }],
        state: IndexState::Building,
    };
    let schema = orders_schema(&src_env, vec![global_idx.clone()]).await;
    let (mut src, src_replica) = open_store(&src_env, "p0", Some(1)).await;
    let (mut idx_store, _) = open_store(&idx_env, "p-idx-0", None).await;

    let k1 = enc(&["t1", "u1"]);
    let k2 = enc(&["t1", "u2"]);
    src.put(
        &src_env,
        PutRequest {
            key: k1.clone(),
            json: Bytes::from_static(br#"{"email":"a@example.com","tier":"pro"}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();
    src.put(
        &src_env,
        PutRequest {
            key: k2,
            json: Bytes::from_static(br#"{"email":"b@example.com","tier":"free"}"#),
            ..PutRequest::default()
        },
    )
    .await
    .unwrap();

    let report = backfill_global_index_from_snapshot(
        &mut src,
        &src_env,
        &mut idx_store,
        &idx_env,
        &schema,
        &global_idx,
        0,
    )
    .await
    .unwrap();
    assert_eq!(report.docs_scanned, 2);
    assert_eq!(report.entries_written, 2);
    let ckpt = load_index_checkpoint(&mut idx_store, &idx_env, schema.keyspace_id, 0)
        .await
        .unwrap()
        .expect("checkpoint saved");
    assert_eq!(ckpt.position, report.snapshot_position.position.0);
    GlobalFixture {
        src_env,
        idx_env,
        schema,
        global_idx,
        src,
        src_replica,
        idx_store,
        k1,
        report,
    }
}

impl GlobalFixture {
    async fn scan_email(
        &mut self,
        schema: &KeyspaceSchema,
        email: &str,
        verify: bool,
        filter_cel: Option<String>,
    ) -> GlobalIndexScanResult {
        scan_global_index(
            &mut self.src,
            &self.src_env,
            &mut self.idx_store,
            &self.idx_env,
            schema,
            "by_email",
            &GlobalIndexScanOptions {
                levels: vec![ScanComponent::Exact(KeyElement::str(email))],
                verify,
                filter_cel,
                ..GlobalIndexScanOptions::default()
            },
        )
        .await
        .unwrap()
    }

    async fn tail_feed(&mut self, schema: &KeyspaceSchema, after: strata_substrate::LogPosition) {
        let feed_batch = read_feed_batch(
            &self.src_env,
            Some(self.src.owner().head()),
            Some(self.src_replica.as_ref()),
            &FeedReadRequest {
                partition_id: "p0",
                after_position: after,
                max_entries: 64,
                feed_images: FeedImagePolicy::NewAndOld,
            },
        )
        .await
        .unwrap();
        for item in &feed_batch.items {
            if let FeedItem::Change(change) = item {
                apply_feed_change_to_global_index(
                    &mut self.idx_store,
                    &self.idx_env,
                    schema,
                    &self.global_idx,
                    change,
                )
                .await
                .unwrap();
            }
        }
    }
}

#[tokio::test]
async fn global_index_backfill_feed_verification_dead_markers_and_state_transition() {
    let mut fx = build_global_fixture().await;

    // Concurrent source mutation BEFORE feed catches up makes index entry for u1 stale.
    fx.src
        .put(
            &fx.src_env,
            PutRequest {
                key: fx.k1.clone(),
                json: Bytes::from_static(br#"{"email":"z@example.com","tier":"pro"}"#),
                ..PutRequest::default()
            },
        )
        .await
        .unwrap();

    // Transition Building -> Active bumps state_version ONLY (schema_version unchanged).
    let (active_schema, _) = transition_index_state(
        fx.src_env.primary_store(),
        NonZeroU64::MIN,
        "shop",
        "orders",
        "by_email",
        IndexState::Active,
        10_000,
    )
    .await
    .unwrap();
    assert_eq!(active_schema.schema_version, fx.schema.schema_version);
    assert_eq!(
        active_schema.state_version.get(),
        fx.schema.state_version.get() + 1
    );

    // Verified scan filters stale a@example.com and marks it dead; unverified leaks it.
    let unverified = fx
        .scan_email(&active_schema, "a@example.com", false, None)
        .await;
    assert_eq!(unverified.documents.len(), 1);

    let verified = fx
        .scan_email(&active_schema, "a@example.com", true, None)
        .await;
    assert_eq!(verified.documents.len(), 0);
    assert_eq!(verified.stale_entries_filtered, 1);

    // Next scan skips the dead marker without re-fetching from source.
    let second = fx
        .scan_email(&active_schema, "a@example.com", true, None)
        .await;
    assert_eq!(second.documents.len(), 0);
    assert_eq!(second.dead_entries_skipped, 1);

    // Tail change feed from snapshot checkpoint to apply u1's move to z@example.com.
    let snap_pos = fx.report.snapshot_position.position;
    fx.tail_feed(&active_schema, snap_pos).await;

    let z_scan = fx
        .scan_email(
            &active_schema,
            "z@example.com",
            true,
            Some("doc.tier == 'pro'".into()),
        )
        .await;
    assert_eq!(z_scan.documents.len(), 1);
    assert_eq!(z_scan.documents[0].key, fx.k1);
}
