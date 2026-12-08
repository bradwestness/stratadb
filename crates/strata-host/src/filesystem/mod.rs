//! Local directory [`ObjectStore`] adapter with atomic create-only and CAS updates.
//!
//! Stores each object's version token and payload inside a single framed file
//! (`<root>/objects/.../<leaf>@obj`) committed via `sync_data` + `rename` + directory
//! `fsync`, serialized across threads, handles, and processes via `<root>/.store.lock`.
//!
//! Enables zero-container laptop development and single-host testing while
//! satisfying `OS1`–`OS12`.

mod io;

use std::fs::{self, File, TryLockError};
use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_substrate::memory::matches_prefix;
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored, VersionToken, WallTime,
};
use uuid::Uuid;

use self::io::{
    LOCK_FILE_NAME, ensure_subdirs_synced, lock_exclusive, lock_shared, object_file_path,
    open_lock_file, prune_empty_parents, read_header, read_payload_range, sweep_tmp_dir, sync_dir,
    walk_objects, write_framed_atomic,
};

#[derive(Debug)]
struct FsStoreInner {
    objects_root: PathBuf,
    tmp_root: PathBuf,
    lock_path: PathBuf,
    /// In-process read/write lock paired with the OS advisory lock on `lock_path`.
    in_process_lock: RwLock<()>,
    version_seq: AtomicU64,
}

/// Local-directory [`ObjectStore`] implementation (`filesystem` adapter).
///
/// Always declared [`Redundancy::SingleZone`] (`OS12`).
#[derive(Clone, Debug)]
pub struct FilesystemObjectStore {
    inner: Arc<FsStoreInner>,
}

impl FilesystemObjectStore {
    /// Opens or creates a filesystem-backed object store at `root`.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        let root_existed = root.is_dir();
        fs::create_dir_all(&root)
            .map_err(|e| StoreError::Unavailable(format!("init filesystem store root: {e}")))?;
        if !root_existed {
            sync_dir(&root)
                .map_err(|e| StoreError::Unavailable(format!("sync store root: {e}")))?;
            if let Some(parent) = root.parent()
                && !parent.as_os_str().is_empty()
                && parent.is_dir()
            {
                let _ = sync_dir(parent);
            }
        }

        let objects_root = root.join("objects");
        let tmp_root = root.join("tmp");
        ensure_subdirs_synced(&root, &objects_root)
            .and_then(|()| ensure_subdirs_synced(&root, &tmp_root))
            .map_err(|e| StoreError::Unavailable(format!("init filesystem store dirs: {e}")))?;

        let lock_path = root.join(LOCK_FILE_NAME);
        let lock_existed = lock_path.exists();
        let lock_file = open_lock_file(&lock_path)?;
        if !lock_existed {
            sync_dir(&root)
                .map_err(|e| StoreError::Unavailable(format!("sync store lock entry: {e}")))?;
        }

        // Safely reclaim abandoned staging files only when no other handle/process is active.
        match lock_file.try_lock() {
            Ok(()) => {
                sweep_tmp_dir(&tmp_root)
                    .map_err(|e| StoreError::Unavailable(format!("sweep tmp dir: {e}")))?;
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(e)) => {
                return Err(StoreError::Unavailable(format!(
                    "try-lock store for tmp sweep: {e}"
                )));
            }
        }
        drop(lock_file);

        Ok(Self {
            inner: Arc::new(FsStoreInner {
                objects_root,
                tmp_root,
                lock_path,
                in_process_lock: RwLock::new(()),
                version_seq: AtomicU64::new(1),
            }),
        })
    }
}

impl FsStoreInner {
    fn next_token(&self) -> VersionToken {
        let seq = self.version_seq.fetch_add(1, Ordering::Relaxed);
        VersionToken::new(format!("fs-{seq:020}-{}", Uuid::new_v4().simple()))
    }

    fn now_wall() -> WallTime {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        WallTime(u64::try_from(dur.as_micros()).unwrap_or(u64::MAX))
    }

    fn get_blocking(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> Result<Object, StoreError> {
        let _guard = lock_shared(&self.in_process_lock, &self.lock_path)?;
        let obj_path = object_file_path(&self.objects_root, path)?;
        let mut file = File::open(&obj_path).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                StoreError::NotFound(path.clone())
            } else {
                StoreError::Unavailable(format!("open object {path}: {e}"))
            }
        })?;
        let header = read_header(&mut file, path)?;
        let bytes = read_payload_range(&mut file, path, &header, range)?;
        Ok(Object {
            bytes,
            token: header.token,
            server_time: Some(Self::now_wall()),
        })
    }

    fn head_blocking(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let _guard = lock_shared(&self.in_process_lock, &self.lock_path)?;
        let obj_path = object_file_path(&self.objects_root, path)?;
        let mut file = File::open(&obj_path).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                StoreError::NotFound(path.clone())
            } else {
                StoreError::Unavailable(format!("open object {path}: {e}"))
            }
        })?;
        let header = read_header(&mut file, path)?;
        Ok(ObjectMeta {
            path: path.clone(),
            size: header.payload_len,
            token: header.token,
            server_time: Some(Self::now_wall()),
        })
    }

    fn put_blocking(
        &self,
        path: &ObjectPath,
        body: &[u8],
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let _guard = lock_exclusive(&self.in_process_lock, &self.lock_path)?;
        let obj_path = object_file_path(&self.objects_root, path)?;
        match mode {
            PutMode::Create => match File::open(&obj_path) {
                Ok(_) => return Err(StoreError::AlreadyExists(path.clone())),
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(StoreError::Unavailable(format!(
                        "check existing object {path}: {e}"
                    )));
                }
            },
            PutMode::Update(expected) => {
                let mut file = match File::open(&obj_path) {
                    Ok(f) => f,
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        return Err(StoreError::Precondition(path.clone()));
                    }
                    Err(e) => {
                        return Err(StoreError::Unavailable(format!(
                            "open object for CAS update {path}: {e}"
                        )));
                    }
                };
                let header = read_header(&mut file, path)?;
                if header.token != expected {
                    return Err(StoreError::Precondition(path.clone()));
                }
            }
        }
        let token = self.next_token();
        write_framed_atomic(&self.objects_root, &self.tmp_root, &obj_path, &token, body)?;
        Ok(Stored {
            token,
            server_time: Some(Self::now_wall()),
        })
    }

    fn list_blocking(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let _guard = lock_shared(&self.in_process_lock, &self.lock_path)?;
        let walk_root = match prefix {
            Some(p) => self.objects_root.join(p.as_str()),
            None => self.objects_root.clone(),
        };
        let mut collected = Vec::new();
        walk_objects(&self.objects_root, &walk_root, &mut collected)?;
        collected.sort_by(|a, b| a.0.cmp(&b.0));

        let prefix_str = prefix.map(ObjectPath::as_str);
        let mut out = Vec::new();
        for (path, file_path) in collected {
            if let Some(p) = prefix_str
                && !matches_prefix(path.as_str(), p)
            {
                continue;
            }
            if let Some(after) = start_after
                && &path <= after
            {
                continue;
            }
            let mut file = File::open(&file_path)
                .map_err(|e| StoreError::Unavailable(format!("open listed object {path}: {e}")))?;
            let header = read_header(&mut file, &path)?;
            out.push(ObjectMeta {
                path,
                size: header.payload_len,
                token: header.token,
                server_time: Some(Self::now_wall()),
            });
        }
        Ok(out)
    }

    fn delete_blocking(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let _guard = lock_exclusive(&self.in_process_lock, &self.lock_path)?;
        let obj_path = object_file_path(&self.objects_root, path)?;
        match fs::remove_file(&obj_path) {
            Ok(()) => {
                if let Some(parent) = obj_path.parent() {
                    sync_dir(parent).map_err(|e| {
                        StoreError::Unavailable(format!("sync parent dir after delete: {e}"))
                    })?;
                    prune_empty_parents(&self.objects_root, parent);
                }
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::Unavailable(format!(
                "delete object {path}: {e}"
            ))),
        }
    }
}

impl ObjectStore for FilesystemObjectStore {
    fn redundancy(&self) -> Redundancy {
        Redundancy::SingleZone
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        tokio::task::spawn_blocking(move || inner.get_blocking(&path, range))
            .await
            .map_err(|e| StoreError::Unavailable(format!("filesystem get task failed: {e}")))?
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        tokio::task::spawn_blocking(move || inner.head_blocking(&path))
            .await
            .map_err(|e| StoreError::Unavailable(format!("filesystem head task failed: {e}")))?
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        tokio::task::spawn_blocking(move || inner.put_blocking(&path, &body, mode))
            .await
            .map_err(|e| StoreError::Indeterminate(format!("filesystem put task failed: {e}")))?
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let start_after = start_after.cloned();
        tokio::task::spawn_blocking(move || {
            inner.list_blocking(prefix.as_ref(), start_after.as_ref())
        })
        .await
        .map_err(|e| StoreError::Unavailable(format!("filesystem list task failed: {e}")))?
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        tokio::task::spawn_blocking(move || inner.delete_blocking(&path))
            .await
            .map_err(|e| StoreError::Unavailable(format!("filesystem delete task failed: {e}")))?
    }
}

#[cfg(test)]
mod tests;
