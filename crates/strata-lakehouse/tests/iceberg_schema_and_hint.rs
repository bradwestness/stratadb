//! Regression tests for Iceberg v2 schema evolution (ICE-01), fail-closed missing snapshot
//! handling (ICE-02), and logarithmic `HEAD`-based metadata discovery with `list()` fallback
//! (ICE-05).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use apache_avro::Reader as AvroReader;
use bytes::Bytes;
use strata_keys::KeyElement;
use strata_lakehouse::{
    ColumnProjection, ExportConfig, ExportOp, ExportRecord, ExportSchema, ExportState,
    FIRST_PROJECTED_FIELD_ID, LakehouseError, LakehouseExporter, TableMetadata,
    decode_manifest_list,
};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};

const DAY_2027_01_01_US: i64 = 1_798_761_600_000_000;

fn sample_row(tenant: &str, id: &str, pos: i64, doc: &str) -> ExportRecord {
    ExportRecord {
        key: vec![
            KeyElement::String(tenant.to_owned()),
            KeyElement::String(id.to_owned()),
        ],
        key_json: format!("[\"{tenant}\",\"{id}\"]"),
        namespace: "ns".to_owned(),
        keyspace: "ks".to_owned(),
        partition_id: "p0".to_owned(),
        op: ExportOp::Upsert,
        epoch: 1,
        position: pos,
        committed_at_micros: DAY_2027_01_01_US,
        delete_reason: None,
        document_json: Some(doc.to_owned()),
        previous_json: None,
    }
}

async fn read_metadata(store: &impl ObjectStore, path: &str) -> TableMetadata {
    let obj = store
        .get(&ObjectPath::parse(path).unwrap(), None)
        .await
        .unwrap();
    serde_json::from_slice(&obj.bytes).unwrap()
}

async fn manifest_header(store: &impl ObjectStore, manifest_path: &str, key: &str) -> String {
    let obj = store
        .get(&ObjectPath::parse(manifest_path).unwrap(), None)
        .await
        .unwrap();
    let reader = AvroReader::new(obj.bytes.as_ref()).unwrap();
    let raw = reader.user_metadata().get(key).expect("manifest header");
    String::from_utf8(raw.clone()).unwrap()
}

#[tokio::test]
async fn ice01_additive_schema_evolution_and_multi_schema_avro_headers() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));

    // Commit 1: base 12 columns (schema-id 0, last-column-id 12).
    let exp_v0 = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();
    exp_v0
        .export_records(&[sample_row("acme", "1", 1, r#"{"total":10}"#)], None)
        .await
        .unwrap();

    // Commit 2: add projected column tenant:string:@key.0 (field_id = 100) -> schema-id 1.
    let mut cfg_v1 = ExportConfig::new("ns", "ks");
    cfg_v1.projections = vec![
        ColumnProjection::parse_spec("tenant:string:@key.0", FIRST_PROJECTED_FIELD_ID).unwrap(),
    ];
    let exp_v1 = LakehouseExporter::new(Arc::clone(&store), cfg_v1.clone()).unwrap();
    exp_v1
        .export_records(&[sample_row("acme", "2", 2, r#"{"total":20}"#)], None)
        .await
        .unwrap();

    let v2 = read_metadata(&*store, "lakehouse/ns/ks/metadata/v2.metadata.json").await;
    assert_eq!(v2.current_schema_id, 1);
    assert_eq!(v2.last_column_id, FIRST_PROJECTED_FIELD_ID);
    assert_eq!(v2.schemas.len(), 2);
    assert_eq!(v2.snapshots[1].schema_id, 1);

    let ml2 = store
        .get(
            &ObjectPath::parse(&v2.snapshots[1].manifest_list).unwrap(),
            None,
        )
        .await
        .unwrap();
    let entries2 = decode_manifest_list(&ml2.bytes).unwrap();
    assert_eq!(entries2.len(), 2);
    assert_eq!(
        manifest_header(&*store, &entries2[0].manifest_path, "schema-id").await,
        "0"
    );
    assert_eq!(
        manifest_header(&*store, &entries2[1].manifest_path, "schema-id").await,
        "1"
    );
    let m2_schema: serde_json::Value =
        serde_json::from_str(&manifest_header(&*store, &entries2[1].manifest_path, "schema").await)
            .unwrap();
    assert_eq!(m2_schema["schema-id"], 1);
    assert!(
        m2_schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["id"] == FIRST_PROJECTED_FIELD_ID && f["name"] == "tenant")
    );

    // Commit 3 with same evolved schema keeps schema-id = 1 (no duplicate schema entry)
    // and writes schema-id = "1" in the new manifest Avro header.
    let exp_v1_again = LakehouseExporter::new(Arc::clone(&store), cfg_v1).unwrap();
    exp_v1_again
        .export_records(&[sample_row("beta", "3", 3, r#"{"total":30}"#)], None)
        .await
        .unwrap();

    let v3 = read_metadata(&*store, "lakehouse/ns/ks/metadata/v3.metadata.json").await;
    assert_eq!(v3.current_schema_id, 1);
    assert_eq!(v3.schemas.len(), 2);
    let ml3 = store
        .get(
            &ObjectPath::parse(&v3.snapshots[2].manifest_list).unwrap(),
            None,
        )
        .await
        .unwrap();
    let entries3 = decode_manifest_list(&ml3.bytes).unwrap();
    assert_eq!(
        manifest_header(&*store, &entries3[2].manifest_path, "schema-id").await,
        "1"
    );
}

#[tokio::test]
async fn ice01_incompatible_field_id_reuse_rejected_before_uploading_parquet() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.projections = vec![
        ColumnProjection::parse_spec("tenant:string:@key.0", FIRST_PROJECTED_FIELD_ID).unwrap(),
        ColumnProjection::parse_spec("region:string:region", FIRST_PROJECTED_FIELD_ID + 1).unwrap(),
    ];
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();
    exp.export_records(
        &[sample_row("acme", "1", 1, r#"{"region":"us","total":10}"#)],
        None,
    )
    .await
    .unwrap();

    let data_prefix = ObjectPath::parse("lakehouse/ns/ks/data").unwrap();
    assert_eq!(store.list(Some(&data_prefix), None).await.unwrap().len(), 1);

    // Case A: field_id 100 changes type from string -> long.
    let mut bad_type = ExportConfig::new("ns", "ks");
    bad_type.projections = vec![
        ColumnProjection::parse_spec("total_cents:int64:total", FIRST_PROJECTED_FIELD_ID).unwrap(),
    ];
    let err = LakehouseExporter::new(Arc::clone(&store), bad_type)
        .unwrap()
        .export_records(&[sample_row("acme", "2", 2, r#"{"total":20}"#)], None)
        .await
        .unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)));
    assert_eq!(
        store.list(Some(&data_prefix), None).await.unwrap().len(),
        1,
        "incompatible schema must fail before uploading Parquet files"
    );

    // Case B: dropping tenant shifts region (string) onto field_id 100 (previously tenant).
    let mut shifted = ExportConfig::new("ns", "ks");
    shifted.projections = vec![
        ColumnProjection::parse_spec("region:string:region", FIRST_PROJECTED_FIELD_ID).unwrap(),
    ];
    let err = LakehouseExporter::new(Arc::clone(&store), shifted)
        .unwrap()
        .export_records(&[sample_row("acme", "3", 3, r#"{"region":"eu"}"#)], None)
        .await
        .unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)));

    // Case C: drop region (101) cleanly in schema 1, then attempt to reuse 101 as int64 -> rejected.
    let mut dropped = ExportConfig::new("ns", "ks");
    dropped.projections = vec![
        ColumnProjection::parse_spec("tenant:string:@key.0", FIRST_PROJECTED_FIELD_ID).unwrap(),
    ];
    LakehouseExporter::new(Arc::clone(&store), dropped)
        .unwrap()
        .export_records(&[sample_row("acme", "4", 4, r#"{"total":40}"#)], None)
        .await
        .unwrap();

    let mut reused = ExportConfig::new("ns", "ks");
    reused.projections = vec![
        ColumnProjection::parse_spec("tenant:string:@key.0", FIRST_PROJECTED_FIELD_ID).unwrap(),
        ColumnProjection::parse_spec("total:int64:total", FIRST_PROJECTED_FIELD_ID + 1).unwrap(),
    ];
    let err = LakehouseExporter::new(Arc::clone(&store), reused)
        .unwrap()
        .export_records(&[sample_row("acme", "5", 5, r#"{"total":50}"#)], None)
        .await
        .unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)));
}

#[tokio::test]
async fn ice02_missing_current_snapshot_fails_closed_without_dropping_prior_data() {
    let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();
    exp.export_records(&[sample_row("acme", "1", 1, r#"{"a":1}"#)], None)
        .await
        .unwrap();

    // Corrupt v1.metadata.json: current_snapshot_id still points to S1, but snapshots is empty.
    let v1_path = ObjectPath::parse("lakehouse/ns/ks/metadata/v1.metadata.json").unwrap();
    let v1_obj = store.get(&v1_path, None).await.unwrap();
    let mut meta: TableMetadata = serde_json::from_slice(&v1_obj.bytes).unwrap();
    assert!(meta.current_snapshot_id.is_some());
    meta.snapshots.clear();
    store
        .put(
            &v1_path,
            Bytes::from(serde_json::to_vec_pretty(&meta).unwrap()),
            PutMode::Update(v1_obj.token),
        )
        .await
        .unwrap();

    let err = exp
        .export_records(&[sample_row("acme", "2", 2, r#"{"a":2}"#)], None)
        .await
        .unwrap_err();
    assert!(matches!(err, LakehouseError::InvalidConfig(_)));
    let v2_path = ObjectPath::parse("lakehouse/ns/ks/metadata/v2.metadata.json").unwrap();
    assert!(matches!(
        store.head(&v2_path).await,
        Err(StoreError::NotFound(_))
    ));
}

struct CountingStore {
    inner: MemoryObjectStore,
    meta_heads: AtomicUsize,
    meta_gets: AtomicUsize,
}

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::SingleZone),
            meta_heads: AtomicUsize::new(0),
            meta_gets: AtomicUsize::new(0),
        }
    }
}

impl ObjectStore for CountingStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        if path.as_str().ends_with(".metadata.json") {
            self.meta_gets.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        if path.as_str().ends_with(".metadata.json") {
            self.meta_heads.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        self.inner.put(path, body, mode).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, start_after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}

fn synthetic_metadata_bytes(ver: u64) -> Bytes {
    let schema = ExportSchema::new(Vec::new()).unwrap();
    let mut meta = TableMetadata::new("lakehouse/ns/ks".to_owned(), &schema, 1_700_000_000_000);
    let state = ExportState {
        cursor_token: None,
        total_records: ver,
        total_files: ver,
        last_snapshot_id: None,
        last_commit_id: None,
        recent_commit_ids: Vec::new(),
    };
    meta.properties.insert(
        "strata.export.state".to_owned(),
        serde_json::to_string(&state).unwrap(),
    );
    Bytes::from(serde_json::to_vec(&meta).unwrap())
}

#[tokio::test]
async fn ice05_load_current_discovers_lag_past_1024_in_log_heads_and_one_get() {
    let store = Arc::new(CountingStore::new());
    for ver in 1..=1500_u64 {
        let path =
            ObjectPath::parse(format!("lakehouse/ns/ks/metadata/v{ver}.metadata.json")).unwrap();
        store
            .put(&path, synthetic_metadata_bytes(ver), PutMode::Create)
            .await
            .unwrap();
    }

    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();
    let state = exp.load_state().await.unwrap();
    assert_eq!(state.total_records, 1500);
    assert_eq!(
        store.meta_gets.load(Ordering::SeqCst),
        1,
        "load_current should only GET the discovered latest metadata file"
    );
    assert!(
        store.meta_heads.load(Ordering::SeqCst) <= 30,
        "exponential + binary HEAD probe should use O(log N) HEADs, got {}",
        store.meta_heads.load(Ordering::SeqCst)
    );

    let hint = store
        .get(
            &ObjectPath::parse("lakehouse/ns/ks/metadata/version-hint.text").unwrap(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(std::str::from_utf8(&hint.bytes).unwrap(), "1500");

    // Next commit advances cleanly to v1501.
    let c = exp
        .export_records(&[sample_row("acme", "1", 1, "{}")], None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c.metadata_version, 1501);
}

#[tokio::test]
async fn ice05_load_current_recovers_when_hinted_or_early_metadata_pruned() {
    let store = Arc::new(CountingStore::new());
    for ver in 50..=120_u64 {
        let path =
            ObjectPath::parse(format!("lakehouse/ns/ks/metadata/v{ver}.metadata.json")).unwrap();
        store
            .put(&path, synthetic_metadata_bytes(ver), PutMode::Create)
            .await
            .unwrap();
    }
    let hint_path = ObjectPath::parse("lakehouse/ns/ks/metadata/version-hint.text").unwrap();
    store
        .put(&hint_path, Bytes::from_static(b"10"), PutMode::Create)
        .await
        .unwrap();

    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();
    let state = exp.load_state().await.unwrap();
    assert_eq!(state.total_records, 120);
    let healed = store.get(&hint_path, None).await.unwrap();
    assert_eq!(std::str::from_utf8(&healed.bytes).unwrap(), "120");

    // Also recover when version-hint.text is absent and v1..=v49 were pruned.
    store.delete(&hint_path).await.unwrap();
    let state2 = exp.load_state().await.unwrap();
    assert_eq!(state2.total_records, 120);
    let healed2 = store.get(&hint_path, None).await.unwrap();
    assert_eq!(std::str::from_utf8(&healed2.bytes).unwrap(), "120");
}
