use std::sync::atomic::AtomicUsize;

use strata_substrate::{PutAdmission, UnguardedPut};
use tokio::sync::{mpsc, oneshot};

use super::*;

type PausedRead = (ObjectPath, oneshot::Sender<()>);

#[derive(Default)]
pub(super) struct FaultedStore {
    inner: MemoryObjectStore,
    pub(super) fail_current_read: AtomicBool,
    pub(super) fail_manifest_read: AtomicBool,
    pub(super) corrupt_manifest_read: AtomicBool,
    pub(super) hold_current_write: AtomicBool,
    pub(super) hold_current_reply: AtomicBool,
    pub(super) reject_current_write: AtomicBool,
    pub(super) retry_current_write: AtomicBool,
    pub(super) lose_current_reply: AtomicBool,
    pub(super) hold_cut_checkpoint_write: AtomicBool,
    pub(super) reject_cut_checkpoint: AtomicBool,
    pub(super) lose_cut_checkpoint_reply: AtomicBool,
    pub(super) lose_manifest_reply: AtomicBool,
    pub(super) lose_table_reply: AtomicBool,
    pub(super) fail_table_readback: AtomicBool,
    pub(super) metadata_readbacks: AtomicUsize,
    table_reads: Mutex<Option<mpsc::UnboundedSender<PausedRead>>>,
    pub(super) hold_manifest_write: AtomicBool,
    pub(super) manifest_paused: Notify,
    pub(super) continue_manifest: Notify,
    pub(super) current_paused: Notify,
    pub(super) continue_current: Notify,
    pub(super) cut_checkpoint_paused: Notify,
    pub(super) continue_cut_checkpoint: Notify,
}

impl FaultedStore {
    pub(super) fn pause_table_reads(&self) -> mpsc::UnboundedReceiver<PausedRead> {
        let (started, reads) = mpsc::unbounded_channel();
        *self.table_reads.lock().unwrap() = Some(started);
        reads
    }

    async fn pause_table_read(&self, path: &ObjectPath) {
        let started = self.table_reads.lock().unwrap().clone();
        if let Some(started) = started {
            let (resume, paused) = oneshot::channel();
            if started.send((path.clone(), resume)).is_ok() {
                let _ = paused.await;
            }
        }
    }

    async fn write_manifest(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let lose_reply = self.lose_manifest_reply.swap(false, Ordering::AcqRel);
        if self.hold_manifest_write.swap(false, Ordering::AcqRel) {
            self.manifest_paused.notify_one();
            self.continue_manifest.notified().await;
        }
        let result = self.inner.put(path, bytes, mode).await;
        if lose_reply {
            return Err(StoreError::Indeterminate(
                "simulated dropped immutable manifest response".into(),
            ));
        }
        result
    }

    async fn write_current<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        if self.hold_current_write.swap(false, Ordering::AcqRel) {
            self.pause_current().await;
        }
        if self.reject_current_write.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Unavailable("simulated current pointer outage".into()).into());
        }
        let retry = self.retry_current_write.swap(false, Ordering::AcqRel);
        let lose_reply = self.lose_current_reply.swap(false, Ordering::AcqRel);
        let receipt = self
            .inner
            .put_admitted(path, bytes.clone(), mode.clone(), admission)
            .await?;
        if self.hold_current_reply.swap(false, Ordering::AcqRel) {
            self.pause_current().await;
        }
        if retry {
            return self.inner.put(path, bytes, mode).await.map_err(Into::into);
        }
        if lose_reply {
            return Err(StoreError::Indeterminate(
                "simulated dropped current pointer response".into(),
            )
            .into());
        }
        Ok(receipt)
    }

    async fn pause_current(&self) {
        self.current_paused.notify_one();
        self.continue_current.notified().await;
    }

    async fn write_cut_checkpoint(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if self.hold_cut_checkpoint_write.swap(false, Ordering::AcqRel) {
            self.cut_checkpoint_paused.notify_one();
            self.continue_cut_checkpoint.notified().await;
        }
        if self.reject_cut_checkpoint.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Unavailable("cut checkpoint unavailable".into()));
        }
        let receipt = self.inner.put(path, bytes, mode).await?;
        if self.lose_cut_checkpoint_reply.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Indeterminate(
                "lost cut checkpoint receipt".into(),
            ));
        }
        Ok(receipt)
    }
}

impl ObjectStore for FaultedStore {
    fn redundancy(&self) -> Redundancy {
        self.inner.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let name = path.as_str();
        let fail = if name.ends_with("/manifests/current") {
            self.fail_current_read.swap(false, Ordering::AcqRel)
        } else if name.contains("/manifests/m-") {
            if self.corrupt_manifest_read.swap(false, Ordering::AcqRel) {
                return Err(StoreError::Corrupt {
                    path: path.clone(),
                    reason: "simulated corrupt immutable manifest".into(),
                });
            }
            self.fail_manifest_read.swap(false, Ordering::AcqRel)
        } else {
            false
        };
        if fail {
            return Err(StoreError::Unavailable(
                "simulated metadata read outage".into(),
            ));
        }
        if name.contains("/sst/") {
            self.pause_table_read(path).await;
        }
        self.inner.get(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        self.inner.head(path).await
    }

    async fn get_for_readback(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        if path.as_str().contains("/manifests/") {
            self.metadata_readbacks.fetch_add(1, Ordering::AcqRel);
        }
        if path.as_str().contains("/sst/") && self.fail_table_readback.swap(false, Ordering::AcqRel)
        {
            return Err(StoreError::Unavailable(
                "simulated table readback outage".into(),
            ));
        }
        self.get(path, range).await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        if path.as_str().ends_with("/manifests/current") {
            return self.write_current(path, bytes, mode, UnguardedPut).await;
        }
        if path.as_str().contains("/manifests/m-") {
            return self.write_manifest(path, bytes, mode).await;
        }
        if path.as_str().contains("/manifests/cuts/") {
            return self.write_cut_checkpoint(path, bytes, mode).await;
        }
        let stored = self.inner.put(path, bytes, mode).await?;
        if path.as_str().contains("/sst/") && self.lose_table_reply.swap(false, Ordering::AcqRel) {
            return Err(StoreError::Indeterminate(
                "simulated dropped table write response".into(),
            ));
        }
        Ok(stored)
    }

    async fn put_admitted<A: PutAdmission>(
        &self,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
        admission: A,
    ) -> Result<Stored, A::Error> {
        if path.as_str().ends_with("/manifests/current") {
            return self.write_current(path, bytes, mode, admission).await;
        }
        self.inner.put_admitted(path, bytes, mode, admission).await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix, after).await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        self.inner.delete(path).await
    }
}
