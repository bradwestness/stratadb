//! End-to-end offline tests for Parquet encoding, typed projections, Iceberg v2 Avro manifests,
//! manifest lists, CAS commits, and plain Parquet export mode over `MemoryObjectStore`.

use std::sync::Arc;

use apache_avro::Reader as AvroReader;
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use strata_keys::KeyElement;
use strata_lakehouse::{
    ColumnProjection, ExportConfig, ExportFormat, ExportOp, ExportRecord, FIRST_PROJECTED_FIELD_ID,
    LakehouseExporter, TableMetadata, decode_manifest_list,
};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{ObjectPath, ObjectStore, Redundancy};

const DAY_2027_01_01_US: i64 = 1_798_761_600_000_000; // 2027-01-01T00:00:00Z
const DAY_2027_01_02_US: i64 = 1_798_848_000_000_000; // 2027-01-02T00:00:00Z

fn sample_record(
    tenant: &str,
    order_id: &str,
    op: ExportOp,
    pos: i64,
    ts_us: i64,
    doc: Option<&str>,
    reason: Option<&str>,
) -> ExportRecord {
    ExportRecord {
        key: vec![
            KeyElement::String(tenant.to_owned()),
            KeyElement::String(order_id.to_owned()),
        ],
        key_json: format!("[\"{tenant}\",\"{order_id}\"]"),
        namespace: "storefront".to_owned(),
        keyspace: "orders".to_owned(),
        partition_id: "p0".to_owned(),
        op,
        epoch: 1,
        position: pos,
        committed_at_micros: ts_us,
        delete_reason: reason.map(ToOwned::to_owned),
        document_json: doc.map(ToOwned::to_owned),
        previous_json: None,
    }
}

#[tokio::test]
async fn iceberg_v2_multi_commit_parquet_and_avro_roundtrip() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("storefront", "orders");
    cfg.base_uri = Some("s3://analytics-bucket".to_owned());
    cfg.projections = vec![
        ColumnProjection::parse_spec("tenant:string:@key.0", FIRST_PROJECTED_FIELD_ID).unwrap(),
        ColumnProjection::parse_spec(
            "total_cents:int64:pricing.total",
            FIRST_PROJECTED_FIELD_ID + 1,
        )
        .unwrap(),
        ColumnProjection::parse_spec("tax_rate:float64:pricing.tax", FIRST_PROJECTED_FIELD_ID + 2)
            .unwrap(),
        ColumnProjection::parse_spec("paid:bool:paid", FIRST_PROJECTED_FIELD_ID + 3).unwrap(),
        ColumnProjection::parse_spec(
            "created_us:timestamp:created_us",
            FIRST_PROJECTED_FIELD_ID + 4,
        )
        .unwrap(),
    ];

    let exporter = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    // Commit 1: two records across two distinct UTC days -> produces 2 Parquet data files.
    let batch1 = vec![
        sample_record(
            "acme",
            "ord-1",
            ExportOp::Snapshot,
            1,
            DAY_2027_01_01_US + 3_600_000_000,
            Some(
                r#"{"pricing":{"total":4200,"tax":0.08},"paid":true,"created_us":1798761600000000}"#,
            ),
            None,
        ),
        sample_record(
            "beta",
            "ord-2",
            ExportOp::Snapshot,
            2,
            DAY_2027_01_02_US + 7_200_000_000,
            Some(
                r#"{"pricing":{"total":9900,"tax":0.05},"paid":false,"created_us":1798848000000000}"#,
            ),
            None,
        ),
    ];

    let c1 = exporter
        .export_records(&batch1, Some("v1.cursor_snap_1".to_owned()))
        .await
        .unwrap()
        .expect("commit 1 outcome");
    assert_eq!(c1.metadata_version, 1);
    assert_eq!(c1.added_records, 2);
    assert_eq!(c1.data_file_paths.len(), 2);
    assert!(c1.data_file_paths[0].contains("/data/2027-01-01/"));
    assert!(c1.data_file_paths[1].contains("/data/2027-01-02/"));

    // Read back Parquet file #1 via Arrow Parquet reader and verify schema, field IDs & values.
    assert_first_parquet_file(&store, &c1.data_file_paths[0]).await;

    // Commit 2: incremental delete tombstone.
    let batch2 = vec![sample_record(
        "acme",
        "ord-1",
        ExportOp::Delete,
        3,
        DAY_2027_01_02_US + 9_000_000_000,
        None,
        Some("explicit"),
    )];
    let c2 = exporter
        .export_records(&batch2, Some("v1.cursor_live_3".to_owned()))
        .await
        .unwrap()
        .expect("commit 2 outcome");
    assert_eq!(c2.metadata_version, 2);
    assert_eq!(c2.added_records, 1);
    assert_eq!(c2.state.total_records, 3);
    assert_eq!(c2.state.total_files, 3);
    assert_eq!(c2.state.cursor_token.as_deref(), Some("v1.cursor_live_3"));

    assert_v2_iceberg_metadata(&store).await;

    // Reloading state from a fresh exporter instance must recover cursor_token & totals.
    let loaded = exporter.load_state().await.unwrap();
    assert_eq!(loaded, c2.state);
}

async fn assert_first_parquet_file(store: &MemoryObjectStore, uri: &str) {
    let rel_p1 = uri.strip_prefix("s3://analytics-bucket/").unwrap();
    let pq_obj = store
        .get(&ObjectPath::parse(rel_p1).unwrap(), None)
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(pq_obj.bytes)
        .unwrap()
        .build()
        .unwrap();
    let batches: Vec<_> = reader.map(Result::unwrap).collect();
    assert_eq!(batches.len(), 1);
    let rb = &batches[0];
    assert_eq!(rb.num_rows(), 1);

    for field in rb.schema().fields() {
        assert!(
            field.metadata().contains_key("PARQUET:field_id"),
            "missing PARQUET:field_id on field {}",
            field.name()
        );
    }
    let key_col = rb.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(key_col.value(0), "[\"acme\",\"ord-1\"]");
    let tenant_col = rb
        .column(12)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(tenant_col.value(0), "acme");
    let total_col = rb.column(13).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(total_col.value(0), 4200);
    let tax_col = rb
        .column(14)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!((tax_col.value(0) - 0.08).abs() < 1e-9);
    let paid_col = rb
        .column(15)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(paid_col.value(0));
    let created_col = rb
        .column(16)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(created_col.value(0), DAY_2027_01_01_US);
}

async fn assert_v2_iceberg_metadata(store: &MemoryObjectStore) {
    let hint = store
        .get(
            &ObjectPath::parse("lakehouse/storefront/orders/metadata/version-hint.text").unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(std::str::from_utf8(&hint.bytes).unwrap(), "2");

    let v2_obj = store
        .get(
            &ObjectPath::parse("lakehouse/storefront/orders/metadata/v2.metadata.json").unwrap(),
            None,
        )
        .await
        .unwrap();
    let meta: TableMetadata = serde_json::from_slice(&v2_obj.bytes).unwrap();
    assert_eq!(meta.format_version, 2);
    assert_eq!(meta.last_sequence_number, 2);
    assert_eq!(meta.snapshots.len(), 2);
    assert_eq!(meta.metadata_log.len(), 1);
    assert_eq!(
        meta.refs.get("main").map(|r| r.snapshot_id),
        meta.current_snapshot_id
    );
    assert_eq!(
        meta.snapshots[1].parent_snapshot_id,
        Some(meta.snapshots[0].snapshot_id)
    );

    let ml_rel = meta.snapshots[1]
        .manifest_list
        .strip_prefix("s3://analytics-bucket/")
        .unwrap();
    let ml_obj = store
        .get(&ObjectPath::parse(ml_rel).unwrap(), None)
        .await
        .unwrap();
    let entries = decode_manifest_list(&ml_obj.bytes).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].added_files_count, 2);
    assert_eq!(entries[0].added_rows_count, 2);
    assert_eq!(entries[1].added_files_count, 1);
    assert_eq!(entries[1].added_rows_count, 1);

    let manifest_rel = entries[0]
        .manifest_path
        .strip_prefix("s3://analytics-bucket/")
        .unwrap();
    let manifest_obj = store
        .get(&ObjectPath::parse(manifest_rel).unwrap(), None)
        .await
        .unwrap();
    let manifest_reader = AvroReader::new(manifest_obj.bytes.as_ref()).unwrap();
    assert_eq!(
        manifest_reader
            .user_metadata()
            .get("format-version")
            .map(Vec::as_slice),
        Some(b"2".as_slice())
    );
    assert_eq!(
        manifest_reader
            .user_metadata()
            .get("content")
            .map(Vec::as_slice),
        Some(b"data".as_slice())
    );
    assert_eq!(manifest_reader.count(), 2);
}

#[tokio::test]
async fn plain_parquet_mode_commits_hive_layout_and_state() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("analytics", "events");
    cfg.format = ExportFormat::Parquet;
    cfg.max_rows_per_file = 1;
    let exporter = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    let recs = vec![
        sample_record(
            "t1",
            "e1",
            ExportOp::Upsert,
            1,
            DAY_2027_01_01_US,
            Some(r#"{"x":1}"#),
            None,
        ),
        sample_record(
            "t1",
            "e2",
            ExportOp::Upsert,
            2,
            DAY_2027_01_01_US,
            Some(r#"{"x":2}"#),
            None,
        ),
    ];
    let out = exporter
        .export_records(&recs, Some("v1.pq_tok".to_owned()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(out.data_file_paths.len(), 2);
    assert_eq!(out.added_records, 2);
    assert_eq!(out.state.cursor_token.as_deref(), Some("v1.pq_tok"));
    assert_eq!(exporter.load_state().await.unwrap(), out.state);
}

#[tokio::test]
async fn concurrent_iceberg_commits_resolve_via_cas_without_losing_data() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let exp_a =
        LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("race", "tbl")).unwrap();
    let exp_b =
        LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("race", "tbl")).unwrap();

    let rows_a = vec![sample_record(
        "a",
        "1",
        ExportOp::Upsert,
        1,
        DAY_2027_01_01_US,
        Some(r#"{"v":1}"#),
        None,
    )];
    let rows_b = vec![sample_record(
        "b",
        "2",
        ExportOp::Upsert,
        2,
        DAY_2027_01_02_US,
        Some(r#"{"v":2}"#),
        None,
    )];

    let (res_a, res_b) = tokio::join!(
        exp_a.export_records(&rows_a, Some("v1.a".to_owned())),
        exp_b.export_records(&rows_b, Some("v1.b".to_owned())),
    );
    let out_a = res_a.unwrap().unwrap();
    let out_b = res_b.unwrap().unwrap();
    assert_ne!(out_a.metadata_version, out_b.metadata_version);

    let hint = store
        .get(
            &ObjectPath::parse("lakehouse/race/tbl/metadata/version-hint.text").unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(std::str::from_utf8(&hint.bytes).unwrap(), "2");

    let state = exp_a.load_state().await.unwrap();
    assert_eq!(state.total_records, 2);
    assert_eq!(state.total_files, 2);
}

#[test]
fn config_and_column_validation_rejects_invalid_inputs() {
    let mut bad_cg = ExportConfig::new("ns", "ks");
    bad_cg.consumer_group = "bad-hyphen".to_owned();
    assert!(bad_cg.validate().is_err());

    let mut bad_batch = ExportConfig::new("ns", "ks");
    bad_batch.rpc_batch_size = 1001;
    assert!(bad_batch.validate().is_err());

    assert!(ColumnProjection::parse_spec("strata_key:string:id", 100).is_err());
    assert!(ColumnProjection::parse_spec("tenant:unknown:id", 100).is_err());
    assert!(ColumnProjection::parse_spec("tenant:string:@key.abc", 100).is_err());
}
