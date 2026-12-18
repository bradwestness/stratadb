//! Local directory [`ObjectStore`] adapter with atomic create-only and CAS updates.
//!
//! Stores each object's version token and payload inside a single framed file
//! (`<root>/objects/.../<leaf>@obj`) committed via `sync_data` + `rename` + directory
//! `fsync`, serialized across threads, handles, and processes via `<root>/.store.lock`.
//!
//! Enables zero-container laptop development and single-host testing while
//! satisfying `OS1`–`OS12`.

mod io;
mod lock;
#[cfg(unix)]
mod root;

#[cfg(unix)]
use std::fs::TryLockError;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_substrate::memory::matches_prefix;
use strata_substrate::{
    ByteRange, ChildObjectPage, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy,
    StoreError, Stored, VersionToken, WallTime,
};
use uuid::Uuid;

use self::io::{
    object_file_path, prune_empty_parents, read_header, read_payload_range, sync_dir, walk_objects,
    write_framed_atomic,
};
use self::lock::{LockMode, StoreLock};
#[cfg(unix)]
use self::{
    io::sweep_tmp_dir,
    lock::{LOCK_FILE_NAME, open_lock_file},
};

#[derive(Debug)]
struct FsStoreInner {
    objects_root: PathBuf,
    tmp_root: PathBuf,
    lock: StoreLock,
    version_seq: AtomicU64,
    #[cfg(test)]
    fail_object_dir_sync: std::sync::atomic::AtomicBool,
}

/// Local-directory [`ObjectStore`] implementation (`filesystem` adapter).
///
/// Always declared [`Redundancy::SingleZone`] (`OS12`).
/// Cancelling an operation waiting for a lock releases the caller's resources.
/// Writes that have started their filesystem work can still land after cancellation.
#[derive(Clone, Debug)]
pub struct FilesystemObjectStore {
    inner: Arc<FsStoreInner>,
}

impl FilesystemObjectStore {
    /// Opens or creates a filesystem-backed object store at `root`.
    ///
    /// Requires Unix and a filesystem that supports syncing the store directories
    /// and their ancestry, including any symlink targets and alias directories
    /// traversed during open.
    ///
    /// Keep the configured paths and aliases stable while the store is in use.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        #[cfg(unix)]
        {
            Self::open_with_dir_sync(root.into(), sync_dir)
        }
        #[cfg(not(unix))]
        {
            let _ = root;
            Err(StoreError::Invalid(
                "filesystem object store requires Unix directory sync support".to_owned(),
            ))
        }
    }

    #[cfg(unix)]
    fn open_with_dir_sync(
        root: PathBuf,
        mut sync_directory: impl FnMut(&Path) -> std::io::Result<()>,
    ) -> Result<Self, StoreError> {
        let dirs = root::StoreDirectories::create(root)?;
        let lock_path = dirs.root.join(LOCK_FILE_NAME);
        let lock_file = open_lock_file(&lock_path)?;

        // Visible directories can belong to a concurrent or failed open. Sync the
        // whole path on every open so the store is reachable after a crash.
        for dir in &dirs.sync_paths {
            sync_directory(dir).map_err(|e| {
                StoreError::Unavailable(format!(
                    "sync filesystem store directory {}: {e}",
                    dir.display()
                ))
            })?;
        }

        // Safely reclaim abandoned staging files only when no other handle/process is active.
        match lock_file.try_lock() {
            Ok(()) => {
                sweep_tmp_dir(&dirs.staging)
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
                objects_root: dirs.objects,
                tmp_root: dirs.staging,
                lock: StoreLock::new(lock_path),
                version_seq: AtomicU64::new(1),
                #[cfg(test)]
                fail_object_dir_sync: std::sync::atomic::AtomicBool::new(false),
            }),
        })
    }
}

impl FsStoreInner {
    fn sync_object_dirs(&self, object: &Path) -> std::io::Result<()> {
        #[cfg(test)]
        if self.fail_object_dir_sync.load(Ordering::Relaxed) {
            return Err(std::io::Error::other(
                "injected object directory sync failure",
            ));
        }
        // A prior failed write may have created visible subdirectories as well as the leaf.
        for dir in object
            .ancestors()
            .skip(1)
            .take_while(|dir| dir.starts_with(&self.objects_root))
        {
            sync_dir(dir)?;
        }
        Ok(())
    }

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
        let obj_path = object_file_path(&self.objects_root, path)?;
        let mut file = File::open(&obj_path).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                StoreError::NotFound(path.clone())
            } else {
                StoreError::Unavailable(format!("open object {path}: {e}"))
            }
        })?;
        let header = read_header(&mut file, path)?;
        // A prior rename can be visible even when its directory sync failed.
        self.sync_object_dirs(&obj_path).map_err(|e| {
            StoreError::Unavailable(format!(
                "confirm object directory durability for {path}: {e}"
            ))
        })?;
        let bytes = read_payload_range(&mut file, path, &header, range)?;
        Ok(Object {
            bytes,
            token: header.token,
            server_time: Some(Self::now_wall()),
        })
    }

    fn head_blocking(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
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
        write_framed_atomic(&self.tmp_root, &obj_path, &token, body)?;
        self.sync_object_dirs(&obj_path).map_err(|e| {
            StoreError::Indeterminate(format!("sync object directories after rename: {e}"))
        })?;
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
        self.inner
            .lock
            .run(
                LockMode::Shared,
                move || inner.get_blocking(&path, range),
                || StoreError::Unavailable("filesystem get task failed".to_owned()),
            )
            .await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        self.inner
            .lock
            .run(
                LockMode::Shared,
                move || inner.head_blocking(&path),
                || StoreError::Unavailable("filesystem head task failed".to_owned()),
            )
            .await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        self.inner
            .lock
            .run(
                LockMode::Exclusive,
                move || inner.put_blocking(&path, &body, mode),
                || StoreError::Indeterminate("filesystem put task failed".to_owned()),
            )
            .await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let start_after = start_after.cloned();
        self.inner
            .lock
            .run(
                LockMode::Shared,
                move || inner.list_blocking(prefix.as_ref(), start_after.as_ref()),
                || StoreError::Unavailable("filesystem list task failed".to_owned()),
            )
            .await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let inner = Arc::clone(&self.inner);
        let path = path.clone();
        self.inner
            .lock
            .run(
                LockMode::Exclusive,
                move || inner.delete_blocking(&path),
                || StoreError::Unavailable("filesystem delete task failed".to_owned()),
            )
            .await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.clone();
        let continuation = continuation.map(str::to_owned);
        self.inner
            .lock
            .run(
                LockMode::Shared,
                move || {
                    self::io::child_object_page(
                        &inner.objects_root,
                        &prefix,
                        continuation.as_deref(),
                        limit,
                    )
                },
                || StoreError::Unavailable("filesystem child object list task failed".into()),
            )
            .await
    }

    async fn list_child_prefixes(
        &self,
        prefix: &ObjectPath,
    ) -> Result<Vec<ObjectPath>, StoreError> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.clone();
        self.inner
            .lock
            .run(
                LockMode::Shared,
                move || self::io::child_prefixes(&inner.objects_root, &prefix),
                || StoreError::Unavailable("filesystem child prefix list task failed".into()),
            )
            .await
    }
}

#[cfg(all(test, unix))]
mod tests;

#[cfg(all(test, not(unix)))]
#[test]
fn open_rejects_unsupported_directory_durability_before_creating_store() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let root = dir.path().join("store");
    assert!(matches!(
        FilesystemObjectStore::open(&root),
        Err(StoreError::Invalid(message)) if message.contains("directory sync")
    ));
    assert!(!root.exists());
}
