//! Read-only access while excluding filesystem object-store mutations.

use std::future::{Future, ready};
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored, VersionToken,
};

use super::lock::StoreFileLocks;
use super::{FilesystemObjectStore, ReadMode};

/// Holds the cross-process locks that serialize head, fence and boot writes.
pub struct FilesystemWriteReservation {
    store: FilesystemObjectStore,
    _lock: StoreFileLocks,
}

impl FilesystemObjectStore {
    /// Reserves a stable view of the store against all object writes and deletes.
    /// Use the returned handle for reads to avoid waiting behind a queued writer.
    pub async fn reserve_writes(&self) -> Result<FilesystemWriteReservation, StoreError> {
        let lock = self.inner.lock.reserve_shared().await?;
        Ok(FilesystemWriteReservation {
            store: self.clone(),
            _lock: lock,
        })
    }
}

impl FilesystemWriteReservation {
    /// Checks a batch of object versions on one readback worker. `None` expects
    /// the path to be absent. Reads stop between objects if the caller cancels.
    pub async fn verify_versions(
        &self,
        expected: Vec<(ObjectPath, Option<VersionToken>)>,
    ) -> Result<(), StoreError> {
        let store = self.store.clone();
        ReadMode::Readback
            .run(move |check_cancelled| {
                for (path, token) in expected {
                    check_cancelled()
                        .map_err(|error| StoreError::Unavailable(error.to_string()))?;
                    let observed = match store.inner.head_blocking(&path) {
                        Ok(meta) => Some(meta.token),
                        Err(StoreError::NotFound(_)) => None,
                        Err(error) => return Err(error),
                    };
                    if token != observed {
                        return Err(StoreError::Precondition(path));
                    }
                }
                Ok(())
            })
            .await
    }
}

impl ObjectStore for FilesystemWriteReservation {
    fn redundancy(&self) -> Redundancy {
        self.store.redundancy()
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        self.store.get_for_readback(path, range).await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let store = self.store.clone();
        let path = path.clone();
        ReadMode::Readback
            .run(move |_| store.inner.head_blocking(&path))
            .await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let store = self.store.clone();
        let prefix = prefix.cloned();
        let start_after = start_after.cloned();
        ReadMode::Readback
            .run(move |check| {
                store
                    .inner
                    .list_blocking(prefix.as_ref(), start_after.as_ref(), check)
            })
            .await
    }

    fn put(
        &self,
        _: &ObjectPath,
        _: bytes::Bytes,
        _: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> {
        ready(Err(StoreError::Invalid(
            "store write reservation is read-only".into(),
        )))
    }

    fn delete(&self, _: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> {
        ready(Err(StoreError::Invalid(
            "store write reservation is read-only".into(),
        )))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs::{self, File};
    use std::os::unix::fs::symlink;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn reservation_blocks_writes_from_a_different_root_sharing_objects() {
        let dir = tempfile::tempdir().unwrap();
        let store = FilesystemObjectStore::open(dir.path().join("primary")).unwrap();
        let alias = dir.path().join("alias");
        fs::create_dir(&alias).unwrap();
        symlink("../primary/objects", alias.join("objects")).unwrap();
        let writer = FilesystemObjectStore::open(&alias).unwrap();
        let reservation = store.reserve_writes().await.unwrap();
        let path = ObjectPath::parse("partitions/p0/head").unwrap();
        let put = writer.put(
            &path,
            bytes::Bytes::from_static(b"new owner"),
            PutMode::Create,
        );
        tokio::pin!(put);
        let waiting = writer.inner.lock.contended.notified();
        tokio::select! {
            () = waiting => {}
            result = &mut put => panic!("publication escaped the reservation: {result:?}"),
            () = tokio::time::sleep(Duration::from_secs(5)) => panic!("writer never reached the lock"),
        }
        assert!(matches!(
            reservation.get(&path, None).await,
            Err(StoreError::NotFound(_))
        ));
        reservation
            .verify_versions(vec![(path.clone(), None)])
            .await
            .unwrap();
        drop(reservation);
        tokio::time::timeout(Duration::from_secs(5), put)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(store.get(&path, None).await.unwrap().bytes, "new owner");
    }

    #[tokio::test]
    async fn reservation_still_excludes_legacy_root_writers() {
        let dir = tempfile::tempdir().unwrap();
        let store = FilesystemObjectStore::open(dir.path()).unwrap();
        let legacy = File::open(dir.path().join(super::super::lock::LOCK_FILE_NAME)).unwrap();

        let reservation = store.reserve_writes().await.unwrap();
        assert!(matches!(
            legacy.try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ));
        drop(reservation);
        legacy.try_lock().unwrap();
    }
}
