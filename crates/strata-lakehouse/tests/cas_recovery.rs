//! Regression tests for CAS commit crash recovery, `StoreError::Indeterminate` disambiguation,
//! cursor-token fencing, monotonic cursor merging, and duration config validation (LH-03..LH-05).

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_lakehouse::{
    CursorCondition, ExportConfig, ExportFormat, ExportOp, ExportRecord, LakehouseError,
    LakehouseExporter,
};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};

const DAY_2027_01_01_US: i64 = 1_798_761_600_000_000;

#[derive(Clone, Debug)]
enum PutFault {
    Unavailable,
    IndeterminateBeforeWrite,
    IndeterminateAfterWrite,
}

struct FaultInjectingStore {
    inner: MemoryObjectStore,
    put_faults: Mutex<BTreeMap<String, VecDeque<PutFault>>>,
}

impl FaultInjectingStore {
    fn new() -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::SingleZone),
            put_faults: Mutex::new(BTreeMap::new()),
        }
    }

    fn inject_put_fault(&self, suffix: &str, fault: PutFault) {
        self.put_faults
            .lock()
            .unwrap()
            .entry(suffix.to_owned())
            .or_default()
            .push_back(fault);
    }

    fn take_fault(&self, path: &ObjectPath) -> Option<PutFault> {
        let s = path.as_str();
        let mut map = self.put_faults.lock().unwrap();
        let key = map.keys().find(|k| s.ends_with(k.as_str())).cloned()?;
        let queue = map.get_mut(&key)?;
        let fault = queue.pop_front();
        if queue.is_empty() {
            map.remove(&key);
        }
        fault
    }
}

impl ObjectStore for FaultInjectingStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        match self.take_fault(path) {
            Some(PutFault::Unavailable) => {
                Err(StoreError::Unavailable("injected unavailable".into()))
            }
            Some(PutFault::IndeterminateBeforeWrite) => Err(StoreError::Indeterminate(
                "injected indeterminate before write".into(),
            )),
            Some(PutFault::IndeterminateAfterWrite) => {
                let _ = self.inner.put(path, body, mode).await?;
                Err(StoreError::Indeterminate(
                    "injected indeterminate after write".into(),
                ))
            }
            None => self.inner.put(path, body, mode).await,
        }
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

fn sample_row(id: &str, pos: i64) -> ExportRecord {
    ExportRecord {
        key: vec![KeyElement::String(id.to_owned())],
        key_json: format!("[\"{id}\"]"),
        namespace: "ns".to_owned(),
        keyspace: "ks".to_owned(),
        partition_id: "p0".to_owned(),
        op: ExportOp::Upsert,
        epoch: 1,
        position: pos,
        committed_at_micros: DAY_2027_01_01_US,
        delete_reason: None,
        document_json: Some(format!(r#"{{"id":"{id}"}}"#)),
        previous_json: None,
    }
}

fn encode_cursor_token(entries: &[(&str, u64)]) -> String {
    let mut map = BTreeMap::new();
    for (pid, pos) in entries {
        map.insert((*pid).to_owned(), *pos);
    }
    let json = serde_json::to_vec(&serde_json::json!({ "p": map })).unwrap();
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::from("v1.");
    let (chunks, rem) = json.as_chunks::<3>();
    for c in chunks {
        let n = (u32::from(c[0]) << 16) | (u32::from(c[1]) << 8) | u32::from(c[2]);
        out.push(alphabet[((n >> 18) & 0x3F) as usize] as char);
        out.push(alphabet[((n >> 12) & 0x3F) as usize] as char);
        out.push(alphabet[((n >> 6) & 0x3F) as usize] as char);
        out.push(alphabet[(n & 0x3F) as usize] as char);
    }
    match rem {
        [a] => {
            let n = u32::from(*a) << 16;
            out.push(alphabet[((n >> 18) & 0x3F) as usize] as char);
            out.push(alphabet[((n >> 12) & 0x3F) as usize] as char);
        }
        [a, b] => {
            let n = (u32::from(*a) << 16) | (u32::from(*b) << 8);
            out.push(alphabet[((n >> 18) & 0x3F) as usize] as char);
            out.push(alphabet[((n >> 12) & 0x3F) as usize] as char);
            out.push(alphabet[((n >> 6) & 0x3F) as usize] as char);
        }
        _ => {}
    }
    out
}

#[tokio::test]
async fn lh04_recovers_from_missing_and_stale_version_hint_without_wedging() {
    let store = Arc::new(FaultInjectingStore::new());
    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();

    // Commit 1: metadata/v1.metadata.json lands, but version-hint.text fails Unavailable.
    store.inject_put_fault("metadata/version-hint.text", PutFault::Unavailable);
    let c1 = exp
        .export_records(
            &[sample_row("r1", 1)],
            Some(encode_cursor_token(&[("p0", 1)])),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c1.metadata_version, 1);

    // version-hint.text is absent right after commit 1.
    let hint_path = ObjectPath::parse("lakehouse/ns/ks/metadata/version-hint.text").unwrap();
    assert!(matches!(
        store.get(&hint_path, None).await,
        Err(StoreError::NotFound(_))
    ));

    // load_state probes forward to v1.metadata.json and heals version-hint.text to "1".
    let loaded = exp.load_state().await.unwrap();
    assert_eq!(loaded.total_records, 1);
    let healed_hint = store.get(&hint_path, None).await.unwrap();
    assert_eq!(std::str::from_utf8(&healed_hint.bytes).unwrap(), "1");

    // Commit 2: v2.metadata.json lands, but version-hint.text stays stale at "1".
    store.inject_put_fault("metadata/version-hint.text", PutFault::Unavailable);
    let c2 = exp
        .export_records(
            &[sample_row("r2", 2)],
            Some(encode_cursor_token(&[("p0", 2)])),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c2.metadata_version, 2);
    let stale_hint = store.get(&hint_path, None).await.unwrap();
    assert_eq!(std::str::from_utf8(&stale_hint.bytes).unwrap(), "1");

    // Commit 3 must probe past stale hint "1" -> discover v2 -> commit v3 cleanly!
    let c3 = exp
        .export_records(
            &[sample_row("r3", 3)],
            Some(encode_cursor_token(&[("p0", 3)])),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c3.metadata_version, 3);
    assert_eq!(c3.state.total_records, 3);
    let final_hint = store.get(&hint_path, None).await.unwrap();
    assert_eq!(std::str::from_utf8(&final_hint.bytes).unwrap(), "3");
}

#[tokio::test]
async fn lh04_iceberg_disambiguates_indeterminate_metadata_write() {
    let store = Arc::new(FaultInjectingStore::new());
    let exp = LakehouseExporter::new(Arc::clone(&store), ExportConfig::new("ns", "ks")).unwrap();

    // Case A: v1.metadata.json actually landed before returning Indeterminate.
    store.inject_put_fault(
        "metadata/v1.metadata.json",
        PutFault::IndeterminateAfterWrite,
    );
    let c1 = exp
        .export_records(
            &[sample_row("r1", 1)],
            Some(encode_cursor_token(&[("p0", 1)])),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c1.metadata_version, 1);
    assert_eq!(c1.state.total_records, 1);

    // Case B: v2.metadata.json did NOT land before returning Indeterminate.
    store.inject_put_fault(
        "metadata/v2.metadata.json",
        PutFault::IndeterminateBeforeWrite,
    );
    let err = exp
        .export_records(
            &[sample_row("r2", 2)],
            Some(encode_cursor_token(&[("p0", 2)])),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakehouseError::Store(StoreError::Indeterminate(_))
    ));
    assert_eq!(exp.load_state().await.unwrap().total_records, 1);
}

#[tokio::test]
async fn lh04_parquet_committer_disambiguates_indeterminate_state_write() {
    let store = Arc::new(FaultInjectingStore::new());
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.format = ExportFormat::Parquet;
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    // Case A: write landed before Indeterminate -> recognized via last_commit_id, no duplicate.
    store.inject_put_fault(
        "_strata_export_state.json",
        PutFault::IndeterminateAfterWrite,
    );
    let c1 = exp
        .export_records(
            &[sample_row("r1", 1)],
            Some(encode_cursor_token(&[("p0", 1)])),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c1.state.total_records, 1);
    assert_eq!(c1.state.total_files, 1);

    // Case B: write did NOT land before Indeterminate -> returns StoreError::Indeterminate.
    store.inject_put_fault(
        "_strata_export_state.json",
        PutFault::IndeterminateBeforeWrite,
    );
    let err = exp
        .export_records(
            &[sample_row("r2", 2)],
            Some(encode_cursor_token(&[("p0", 2)])),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakehouseError::Store(StoreError::Indeterminate(_))
    ));
    assert_eq!(exp.load_state().await.unwrap().total_records, 1);
}

#[tokio::test]
async fn lh05_fenced_concurrent_commits_abort_instead_of_duplicating_or_regressing() {
    for format in [ExportFormat::Iceberg, ExportFormat::Parquet] {
        let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
        let mut cfg = ExportConfig::new("ns", "fenced");
        cfg.format = format;
        let exp_a = LakehouseExporter::new(Arc::clone(&store), cfg.clone()).unwrap();
        let exp_b = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

        let snap_a = encode_cursor_token(&[("p0", 100)]);
        let snap_b = encode_cursor_token(&[("p0", 100)]);
        let row_a = [sample_row("init-a", 1)];
        let row_b = [sample_row("init-b", 1)];
        let cond_none = CursorCondition::Expected(None);
        let (r_a, r_b) = tokio::join!(
            exp_a.export_records_with_condition(&row_a, Some(snap_a.clone()), &cond_none),
            exp_b.export_records_with_condition(&row_b, Some(snap_b), &cond_none),
        );
        assert_eq!(usize::from(r_a.is_ok()) + usize::from(r_b.is_ok()), 1);
        assert!(matches!(
            r_a.err().or_else(|| r_b.err()),
            Some(LakehouseError::CommitConflict(_))
        ));
        assert_eq!(exp_a.load_state().await.unwrap().total_records, 1);

        // Two overlapping incremental exporters from p0:100 -> one advances to 300, one tries 150.
        let tok_300 = encode_cursor_token(&[("p0", 300)]);
        let tok_150 = encode_cursor_token(&[("p0", 150)]);
        exp_b
            .export_records_with_condition(
                &[sample_row("b-300", 300)],
                Some(tok_300.clone()),
                &CursorCondition::Expected(Some(snap_a.clone())),
            )
            .await
            .unwrap();
        let err = exp_a
            .export_records_with_condition(
                &[sample_row("a-150", 150)],
                Some(tok_150),
                &CursorCondition::Expected(Some(snap_a)),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, LakehouseError::CommitConflict(_)));
        let st = exp_a.load_state().await.unwrap();
        assert_eq!(st.total_records, 2);
        assert_eq!(st.cursor_token.as_deref(), Some(tok_300.as_str()));
    }
}

#[tokio::test]
async fn lh05_unfenced_commits_preserve_monotonic_cursor_set_progress() {
    for format in [ExportFormat::Iceberg, ExportFormat::Parquet] {
        let store = Arc::new(MemoryObjectStore::new(Redundancy::SingleZone));
        let mut cfg = ExportConfig::new("ns", "monotonic");
        cfg.format = format;
        let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

        let tok_300 = encode_cursor_token(&[("p0", 300)]);
        let tok_150 = encode_cursor_token(&[("p0", 150)]);
        exp.export_records(&[sample_row("r1", 300)], Some(tok_300.clone()))
            .await
            .unwrap();
        exp.export_records(&[sample_row("r2", 150)], Some(tok_150))
            .await
            .unwrap();

        let st = exp.load_state().await.unwrap();
        assert_eq!(st.total_records, 2);
        assert_eq!(st.cursor_token.as_deref(), Some(tok_300.as_str()));
    }
}

#[test]
fn lh03_config_rejects_zero_flush_interval_and_idle_timeout() {
    let mut zero_idle = ExportConfig::new("ns", "ks");
    zero_idle.idle_timeout = Duration::ZERO;
    assert!(matches!(
        zero_idle.validate(),
        Err(LakehouseError::InvalidConfig(_))
    ));

    let mut zero_flush = ExportConfig::new("ns", "ks");
    zero_flush.flush_interval = Duration::ZERO;
    assert!(matches!(
        zero_flush.validate(),
        Err(LakehouseError::InvalidConfig(_))
    ));
}

#[tokio::test]
async fn ice04_parquet_conflict_and_partial_upload_clean_up_uncommitted_files() {
    let store = Arc::new(FaultInjectingStore::new());
    let mut cfg = ExportConfig::new("ns", "pq_cleanup");
    cfg.format = ExportFormat::Parquet;
    cfg.max_rows_per_file = 1;
    let exp_a = LakehouseExporter::new(Arc::clone(&store), cfg.clone()).unwrap();
    let exp_b = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    // Fenced concurrent commits on empty table: loser gets CommitConflict and deletes its file.
    let tok_a = encode_cursor_token(&[("p0", 10)]);
    let tok_b = encode_cursor_token(&[("p0", 10)]);
    let row_a = [sample_row("a", 1)];
    let row_b = [sample_row("b", 1)];
    let cond_none = CursorCondition::Expected(None);
    let (r_a, r_b) = tokio::join!(
        exp_a.export_records_with_condition(&row_a, Some(tok_a.clone()), &cond_none),
        exp_b.export_records_with_condition(&row_b, Some(tok_b), &cond_none),
    );
    assert_eq!(usize::from(r_a.is_ok()) + usize::from(r_b.is_ok()), 1);
    let data_prefix = ObjectPath::parse("lakehouse/ns/pq_cleanup/data").unwrap();
    let files_after_race = store.list(Some(&data_prefix), None).await.unwrap();
    assert_eq!(
        files_after_race.len(),
        1,
        "losing fenced Parquet writer must delete its uncommitted data file"
    );

    // Stale Expected cursor fails CommitConflict without leaving extra Parquet files in data/.
    let two_rows = [sample_row("c1", 2), sample_row("c2", 3)];
    let stale_err = exp_a
        .export_records_with_condition(
            &two_rows,
            Some(encode_cursor_token(&[("p0", 20)])),
            &CursorCondition::Expected(Some(encode_cursor_token(&[("p0", 999)]))),
        )
        .await
        .unwrap_err();
    assert!(matches!(stale_err, LakehouseError::CommitConflict(_)));
    let files_after_stale = store.list(Some(&data_prefix), None).await.unwrap();
    assert_eq!(files_after_stale.len(), 1);

    // Non-Indeterminate state write error after uploading 2 Parquet files cleans up both files.
    store.inject_put_fault("_strata_export_state.json", PutFault::Unavailable);
    let err = exp_a
        .export_records(&two_rows, Some(encode_cursor_token(&[("p0", 20)])))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakehouseError::Store(StoreError::Unavailable(_))
    ));
    let files_after_err = store.list(Some(&data_prefix), None).await.unwrap();
    assert_eq!(
        files_after_err.len(),
        1,
        "non-Indeterminate state write error must clean up uploaded Parquet files"
    );
}
