//! Filesystem reads and bounded workers for advisory archive I/O.

use std::collections::BTreeSet;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use strata_substrate::{ByteRange, Object, ObjectPath, StoreError};
use tokio::sync::{Semaphore, oneshot};

use super::io::{
    ObjectHeader, object_file_path, open_object, read_header, read_payload_range, sync_dir,
    verify_object_link,
};
use super::lock::LockMode;
use super::{FilesystemObjectStore, FsStoreInner};

// A cancelled syscall can still occupy a thread. Limit those threads across
// all filesystem handles, independently of Tokio's blocking pool.
static ADVISORY_READ_SLOTS: Semaphore = Semaphore::const_new(8);
static ADVISORY_OBJECTS: Mutex<BTreeSet<(PathBuf, ObjectPath)>> = Mutex::new(BTreeSet::new());

struct AdvisoryObject((PathBuf, ObjectPath));

impl AdvisoryObject {
    fn acquire(root: &Path, path: &ObjectPath) -> Result<Self, StoreError> {
        let key = (root.to_path_buf(), path.clone());
        if !ADVISORY_OBJECTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone())
        {
            return Err(StoreError::Unavailable(format!(
                "filesystem advisory read already in progress for {path}"
            )));
        }
        Ok(Self(key))
    }
}

impl Drop for AdvisoryObject {
    fn drop(&mut self) {
        ADVISORY_OBJECTS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum ReadMode {
    Normal,
    Advisory,
    Readback,
}

impl ReadMode {
    pub(super) fn object_error(
        self,
        path: &ObjectPath,
        operation: &str,
        err: &io::Error,
    ) -> StoreError {
        match (self, err.kind()) {
            (Self::Readback, io::ErrorKind::PermissionDenied) => StoreError::Unreadable {
                path: path.clone(),
                reason: format!("{operation}: {err}"),
            },
            (Self::Readback, io::ErrorKind::NotADirectory | io::ErrorKind::IsADirectory) => {
                StoreError::Corrupt {
                    path: path.clone(),
                    reason: format!("{operation}: {err}"),
                }
            }
            _ => StoreError::Unavailable(format!("{operation} {path}: {err}")),
        }
    }

    pub(super) async fn run<T: Send + 'static>(
        self,
        read: impl FnOnce(&dyn Fn() -> io::Result<()>) -> Result<T, StoreError> + Send + 'static,
    ) -> Result<T, StoreError> {
        let (done, result) = oneshot::channel();
        let work = move || {
            let check_cancelled = || {
                if done.is_closed() {
                    Err(io::Error::other("filesystem read cancelled"))
                } else {
                    Ok(())
                }
            };
            if check_cancelled().is_ok() {
                let outcome = read(&check_cancelled);
                let _ = done.send(outcome);
            }
        };
        match self {
            Self::Normal => drop(tokio::task::spawn_blocking(work)),
            Self::Advisory | Self::Readback => {
                let slot = ADVISORY_READ_SLOTS.acquire().await.map_err(|err| {
                    StoreError::Unavailable(format!("acquire advisory read slot: {err}"))
                })?;
                std::thread::Builder::new()
                    .name("strata-fs-advisory".into())
                    .spawn(move || {
                        let _slot = slot;
                        work();
                    })
                    .map_err(|err| {
                        StoreError::Unavailable(format!("start advisory read worker: {err}"))
                    })?;
            }
        }
        result
            .await
            .map_err(|err| StoreError::Unavailable(format!("filesystem read task failed: {err}")))?
    }
}

impl FilesystemObjectStore {
    /// Returns a handle for optional, cancellable reads. Its GET and child
    /// object page calls perform blocking reads independently of Tokio teardown.
    /// An in-flight filesystem syscall may finish after the caller cancels.
    /// Writes still use the store's normal locking and durability checks.
    #[must_use]
    pub fn with_advisory_reads(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            read_mode: ReadMode::Advisory,
        }
    }

    pub(super) async fn read_object(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let mode = self.read_mode;
        #[cfg(all(test, unix))]
        let stall = self.inner.payload_stall.lock().unwrap().take();
        let read_payload = move |file: &mut File,
                                 path: &ObjectPath,
                                 header: &ObjectHeader,
                                 range: Option<ByteRange>| {
            #[cfg(all(test, unix))]
            if let Some(mut stall) = stall {
                stall.wait_once();
            }
            read_payload_range(file, path, header, range, mode)
        };
        if !matches!(mode, ReadMode::Normal) {
            return self
                .read_advisory_with(path, range, sync_dir, read_payload)
                .await;
        }
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        let open_path = path.clone();
        let (mut file, header) = self
            .inner
            .lock
            .run(
                LockMode::Shared,
                move || {
                    let obj_path = object_file_path(&inner.objects_root, &open_path)?;
                    let mut file = open_object(&obj_path, &open_path, mode)?;
                    let header = read_header(&mut file, &open_path, mode)?;
                    inner
                        .sync_object_dirs(&obj_path)
                        .map_err(|err| dir_sync_error(mode, &open_path, &err))?;
                    Ok((file, header))
                },
                || StoreError::Unavailable("filesystem object open task failed".to_owned()),
            )
            .await?;

        // Atomic replacement and deletion leave the opened version readable.
        self.read_mode
            .run(move |_| {
                let bytes = read_payload(&mut file, &path, &header, range)?;
                Ok(read_result(header, bytes))
            })
            .await
    }

    pub(super) async fn read_advisory_with(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
        mut sync: impl FnMut(&Path) -> io::Result<()> + Send + 'static,
        read_payload: impl FnOnce(
            &mut File,
            &ObjectPath,
            &ObjectHeader,
            Option<ByteRange>,
        ) -> Result<Bytes, StoreError>
        + Send
        + 'static,
    ) -> Result<Object, StoreError> {
        let mode = self.read_mode;
        let admission = matches!(mode, ReadMode::Readback)
            .then(|| AdvisoryObject::acquire(&self.inner.objects_root, path))
            .transpose()?;
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        ReadMode::Advisory
            .run(move |check_cancelled| {
                // The worker retains admission even if the caller cancels during a syscall.
                let _admission = admission;
                let cancelled = |err: io::Error| StoreError::Unavailable(err.to_string());
                let obj_path = object_file_path(&inner.objects_root, &path)?;
                let mut file = open_object(&obj_path, &path, mode)?;
                // A prior rename may be visible before the write syncs the tree.
                // Store writes always install fresh inodes and never relink old
                // ones. Checking the open inode is still linked after syncing
                // proves the same version was reachable throughout the sync.
                inner
                    .sync_object_dirs_with(&obj_path, |dir| {
                        check_cancelled()?;
                        sync(dir)
                    })
                    .map_err(|err| dir_sync_error(mode, &path, &err))?;
                check_cancelled().map_err(cancelled)?;
                verify_object_link(&file, &obj_path, &path, mode)?;
                check_cancelled().map_err(cancelled)?;
                let header = read_header(&mut file, &path, mode)?;
                check_cancelled().map_err(cancelled)?;
                let bytes = read_payload(&mut file, &path, &header, range)?;
                Ok(read_result(header, bytes))
            })
            .await
    }
}

fn dir_sync_error(mode: ReadMode, path: &ObjectPath, err: &io::Error) -> StoreError {
    mode.object_error(path, "confirm object directory durability", err)
}

fn read_result(header: ObjectHeader, bytes: Bytes) -> Object {
    Object {
        bytes,
        token: header.token,
        server_time: Some(FsStoreInner::now_wall()),
    }
}
