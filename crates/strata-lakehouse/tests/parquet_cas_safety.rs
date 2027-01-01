//! Regression tests for `ParquetTableCommitter` `Indeterminate` supersede disambiguation (ICE-03)
//! and mid-batch partial upload orphan cleanup (ICE-04).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use strata_keys::KeyElement;
use strata_lakehouse::{
    ExportConfig, ExportFormat, ExportOp, ExportRecord, ExportState, LakehouseError,
    LakehouseExporter,
};
use strata_substrate::memory::MemoryObjectStore;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError, Stored,
};

const DAY_2027_01_01_US: i64 = 1_798_761_600_000_000;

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
        document_json: Some("{}".to_owned()),
        previous_json: None,
    }
}

struct SupersededStateStore {
    inner: MemoryObjectStore,
    state_put_count: AtomicUsize,
    inject_on_put: usize,
    extra_commits_after: usize,
    fail_second_parquet: Mutex<bool>,
    parquet_put_count: AtomicUsize,
}

impl SupersededStateStore {
    fn new(inject_on_put: usize, extra_commits_after: usize) -> Self {
        Self {
            inner: MemoryObjectStore::new(Redundancy::SingleZone),
            state_put_count: AtomicUsize::new(0),
            inject_on_put,
            extra_commits_after,
            fail_second_parquet: Mutex::new(false),
            parquet_put_count: AtomicUsize::new(0),
        }
    }

    async fn append_intervening_commits(
        &self,
        path: &ObjectPath,
        mut cur_token: strata_substrate::VersionToken,
    ) -> Result<(), StoreError> {
        for idx in 0..self.extra_commits_after {
            let cur_obj = self.inner.get(path, None).await?;
            let mut st: ExportState = serde_json::from_slice(&cur_obj.bytes)
                .map_err(|e| StoreError::Invalid(e.to_string()))?;
            st.total_records += 3;
            st.total_files += 1;
            st.last_snapshot_id = Some(st.last_snapshot_id.unwrap_or(0) + 1);
            let cid = format!("other-writer-{idx}");
            st.last_commit_id = Some(cid.clone());
            st.recent_commit_ids.push(cid);
            if st.recent_commit_ids.len() > 32 {
                let excess = st.recent_commit_ids.len() - 32;
                st.recent_commit_ids.drain(0..excess);
            }
            let next = self
                .inner
                .put(
                    path,
                    Bytes::from(serde_json::to_vec(&st).unwrap()),
                    PutMode::Update(cur_token),
                )
                .await?;
            cur_token = next.token;
        }
        Ok(())
    }
}

impl ObjectStore for SupersededStateStore {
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
        if path.as_str().ends_with(".parquet") {
            let n = self.parquet_put_count.fetch_add(1, Ordering::SeqCst) + 1;
            if *self.fail_second_parquet.lock().unwrap() && n == 2 {
                return Err(StoreError::Unavailable("injected 2nd parquet fail".into()));
            }
            return self.inner.put(path, body, mode).await;
        }

        let stored = self.inner.put(path, body, mode).await?;
        if path.as_str().ends_with("_strata_export_state.json") {
            let n = self.state_put_count.fetch_add(1, Ordering::SeqCst) + 1;
            if n == self.inject_on_put {
                self.append_intervening_commits(path, stored.token).await?;
                return Err(StoreError::Indeterminate(
                    "injected indeterminate after write + concurrent supersede".into(),
                ));
            }
        }
        Ok(stored)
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

#[tokio::test]
async fn ice03_parquet_superseded_indeterminate_never_double_counts() {
    // Case A: 1 intervening commit after our Indeterminate write -> recognized via recent_commit_ids.
    let store = Arc::new(SupersededStateStore::new(2, 1));
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.format = ExportFormat::Parquet;
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    exp.export_records(&[sample_row("1", 1)], None)
        .await
        .unwrap();
    let c2 = exp
        .export_records(&[sample_row("2", 2), sample_row("3", 3)], None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c2.metadata_version, 2);
    // Final store state has commit1 (1) + commit2 (2) + intervening writer (3) = 6 (NOT 8!).
    let st = exp.load_state().await.unwrap();
    assert_eq!(st.total_records, 6);
    assert_eq!(st.total_files, 3);
    assert_eq!(st.last_snapshot_id, Some(3));

    // Case B: 35 intervening commits evict commit_id from recent_commit_ids -> fails closed with
    // Indeterminate, does NOT double-count, and does NOT delete our committed Parquet file.
    let store_evict = Arc::new(SupersededStateStore::new(2, 35));
    let mut cfg2 = ExportConfig::new("ns", "ks");
    cfg2.format = ExportFormat::Parquet;
    let exp2 = LakehouseExporter::new(Arc::clone(&store_evict), cfg2).unwrap();

    exp2.export_records(&[sample_row("1", 1)], None)
        .await
        .unwrap();
    let err = exp2
        .export_records(&[sample_row("2", 2), sample_row("3", 3)], None)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakehouseError::Store(StoreError::Indeterminate(_))
    ));
    let st2 = exp2.load_state().await.unwrap();
    assert_eq!(st2.total_records, 1 + 2 + 35 * 3);
    let data_prefix = ObjectPath::parse("lakehouse/ns/ks/data").unwrap();
    assert_eq!(
        store_evict
            .list(Some(&data_prefix), None)
            .await
            .unwrap()
            .len(),
        2,
        "Indeterminate error must NOT delete potentially committed Parquet files"
    );
}

#[tokio::test]
async fn ice04_parquet_partial_upload_failure_deletes_earlier_files() {
    let store = Arc::new(SupersededStateStore::new(999, 0));
    *store.fail_second_parquet.lock().unwrap() = true;
    let mut cfg = ExportConfig::new("ns", "ks");
    cfg.format = ExportFormat::Parquet;
    cfg.max_rows_per_file = 1;
    let exp = LakehouseExporter::new(Arc::clone(&store), cfg).unwrap();

    let err = exp
        .export_records(&[sample_row("1", 1), sample_row("2", 2)], None)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakehouseError::Store(StoreError::Unavailable(_))
    ));
    let data_prefix = ObjectPath::parse("lakehouse/ns/ks/data").unwrap();
    assert!(
        store
            .list(Some(&data_prefix), None)
            .await
            .unwrap()
            .is_empty(),
        "file 1 must be deleted when file 2 fails mid-batch"
    );
}
