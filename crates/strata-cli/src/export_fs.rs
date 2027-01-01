//! Raw unframed local-filesystem [`ObjectStore`] adapter for `strata-cli export --store file://...`.
//!
//! Unlike `strata-host`'s framed `FilesystemObjectStore` (which wraps internal StrataDB objects
//! with a magic/ETag header and `@obj` suffix), lakehouse analytics engines (`DuckDB`, Spark,
//! Trino, `PyIceberg`) expect standard unframed Parquet, Avro, and Iceberg JSON files directly
//! at `<root>/<path>`.
//!
//! Cross-process and intra-process CAS safety is enforced via an in-process async `RwLock`
//! paired with an advisory OS file lock on `<root>/.strata-export.lock`. Writes stage into
//! hidden temp files, fsync payload and ancestor directories, and publish atomically.

#[path = "export_fs_io.rs"]
mod io;

use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use strata_substrate::{
    ByteRange, ChildObjectPage, ChildObjectPageBuilder, Object, ObjectMeta, ObjectPath,
    ObjectStore, PutMode, Redundancy, StoreError, Stored,
};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};

use self::io::{
    INTERNAL_PREFIX, LockMode, collect_files, content_token, ensure_lock_file_not_symlink,
    hash_file, list_direct_child_page, map_io_err, now_wall_time, open_regular_file_checked,
    publish_create, publish_replace, read_and_hash_range, stage_temp_file, sync_created_dirs,
    sync_dir, try_open_and_lock,
};

const LOCK_FILE_NAME: &str = ".strata-export.lock";
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(5);

enum LocalGuard {
    Read { _guard: OwnedRwLockReadGuard<()> },
    Write { _guard: OwnedRwLockWriteGuard<()> },
}

enum ResolvedPath {
    Path(PathBuf),
    Missing,
}

/// Unframed local filesystem [`ObjectStore`] writing raw Parquet/Avro/Iceberg files with
/// cross-process advisory file locking, staged atomic writes, ancestor directory fsyncs,
/// and SHA-256 content-token CAS.
#[derive(Clone, Debug)]
pub(crate) struct RawFilesystemExportStore {
    inner: Arc<RawFsInner>,
}

#[derive(Debug)]
struct RawFsInner {
    root: PathBuf,
    lock_path: PathBuf,
    local_lock: Arc<RwLock<()>>,
    #[cfg(test)]
    fail_dir_sync: AtomicBool,
}

impl RawFilesystemExportStore {
    pub(crate) fn open(root: &Path) -> std::io::Result<Self> {
        let abs_root = std::path::absolute(root)?;
        let existing_ancestor = abs_root
            .ancestors()
            .find(|p| p.exists())
            .map(Path::to_path_buf);
        fs::create_dir_all(&abs_root)?;
        let canonical_root = fs::canonicalize(&abs_root)?;

        let lock_path = canonical_root.join(LOCK_FILE_NAME);
        ensure_lock_file_not_symlink(&lock_path)?;
        drop(
            OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)?,
        );
        sync_created_dirs(&abs_root, existing_ancestor.as_deref())?;
        sync_dir(&canonical_root)?;

        Ok(Self {
            inner: Arc::new(RawFsInner {
                root: canonical_root,
                lock_path,
                local_lock: Arc::new(RwLock::new(())),
                #[cfg(test)]
                fail_dir_sync: AtomicBool::new(false),
            }),
        })
    }

    async fn run_locked<T: Send + 'static>(
        &self,
        mode: LockMode,
        op: impl FnOnce(Arc<RawFsInner>) -> Result<T, StoreError> + Send + 'static,
        task_failed: impl FnOnce() -> StoreError + Send,
    ) -> Result<T, StoreError> {
        let local = match mode {
            LockMode::Shared => LocalGuard::Read {
                _guard: Arc::clone(&self.inner.local_lock).read_owned().await,
            },
            LockMode::Exclusive => LocalGuard::Write {
                _guard: Arc::clone(&self.inner.local_lock).write_owned().await,
            },
        };
        let lock_file = acquire_file_lock(self.inner.lock_path.clone(), mode).await?;
        let inner = Arc::clone(&self.inner);
        tokio::task::spawn_blocking(move || {
            let outcome = op(inner);
            drop(lock_file);
            drop(local);
            outcome
        })
        .await
        .map_err(|_| task_failed())?
    }
}

impl RawFsInner {
    fn resolve_checked(
        &self,
        path: &ObjectPath,
        for_write: bool,
    ) -> Result<ResolvedPath, StoreError> {
        ObjectPath::parse(path.as_str()).map_err(|e| StoreError::Invalid(e.to_string()))?;
        let mut cur = self.root.clone();
        let mut segments = path.as_str().split('/').peekable();
        while let Some(seg) = segments.next() {
            if seg.starts_with(INTERNAL_PREFIX) {
                return Err(StoreError::Invalid(
                    "object path uses reserved internal prefix".into(),
                ));
            }
            cur.push(seg);
            let is_last = segments.peek().is_none();
            if let Some(early) = inspect_path_component(&cur, is_last, for_write)? {
                return Ok(early);
            }
        }
        Ok(ResolvedPath::Path(cur))
    }

    fn get_sync(&self, path: &ObjectPath, range: Option<&ByteRange>) -> Result<Object, StoreError> {
        let full = self.require_regular_file(path)?;
        self.sync_ancestor_dirs(&full)
            .map_err(|e| StoreError::Unavailable(format!("confirm directory durability: {e}")))?;
        let mut file = open_regular_file_checked(&full).map_err(|e| map_io_err(path, &e))?;
        let (bytes, token) =
            read_and_hash_range(&mut file, range).map_err(|e| map_io_err(path, &e))?;
        Ok(Object {
            bytes,
            token,
            server_time: Some(now_wall_time()),
        })
    }

    fn head_sync(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let full = self.require_regular_file(path)?;
        self.sync_ancestor_dirs(&full)
            .map_err(|e| StoreError::Unavailable(format!("confirm directory durability: {e}")))?;
        let (size, token) = hash_file(&full).map_err(|e| map_io_err(path, &e))?;
        Ok(ObjectMeta {
            path: path.clone(),
            size,
            token,
            server_time: Some(now_wall_time()),
        })
    }

    fn require_regular_file(&self, path: &ObjectPath) -> Result<PathBuf, StoreError> {
        let ResolvedPath::Path(full) = self.resolve_checked(path, false)? else {
            return Err(StoreError::NotFound(path.clone()));
        };
        let meta = fs::symlink_metadata(&full).map_err(|e| map_io_err(path, &e))?;
        if meta.file_type().is_dir() {
            return Err(StoreError::NotFound(path.clone()));
        }
        if !meta.file_type().is_file() {
            return Err(StoreError::Invalid(format!(
                "non-regular file at {}",
                full.display()
            )));
        }
        Ok(full)
    }

    fn put_sync(
        &self,
        path: &ObjectPath,
        body: &[u8],
        mode: &PutMode,
    ) -> Result<Stored, StoreError> {
        let ResolvedPath::Path(full) = self.resolve_checked(path, true)? else {
            return Err(StoreError::Invalid("invalid target path".into()));
        };
        check_put_precondition(&full, path, mode)?;
        let parent = full
            .parent()
            .ok_or_else(|| StoreError::Invalid("missing parent directory".into()))?;
        fs::create_dir_all(parent).map_err(|e| StoreError::Unavailable(e.to_string()))?;

        let tmp = stage_temp_file(parent, body)?;
        let new_token = content_token(body);
        match mode {
            PutMode::Create => publish_create(&tmp, &full, path)?,
            PutMode::Update(_) => publish_replace(&tmp, &full)?,
        }
        self.sync_ancestor_dirs(&full).map_err(|e| {
            StoreError::Indeterminate(format!("sync directories after publish: {e}"))
        })?;
        Ok(Stored {
            token: new_token,
            server_time: Some(now_wall_time()),
        })
    }

    fn list_sync(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let start_dir = match prefix {
            None => self.root.clone(),
            Some(p) => match self.resolve_checked(p, false)? {
                ResolvedPath::Missing => return Ok(Vec::new()),
                ResolvedPath::Path(dir) => dir,
            },
        };
        let mut all = Vec::new();
        collect_files(&self.root, &start_dir, &mut all)?;
        all.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(all
            .into_iter()
            .filter(|m| start_after.is_none_or(|sa| m.path > *sa))
            .collect())
    }

    fn list_child_objects_page_sync(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        let ResolvedPath::Path(dir) = self.resolve_checked(prefix, false)? else {
            return Ok(ChildObjectPageBuilder::new(prefix, continuation, limit)?.finish());
        };
        list_direct_child_page(&dir, prefix, continuation, limit)
    }

    fn delete_sync(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let ResolvedPath::Path(full) = self.resolve_checked(path, false)? else {
            return Ok(());
        };
        match fs::symlink_metadata(&full) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(StoreError::Unavailable(e.to_string())),
            Ok(m) if m.file_type().is_dir() => return Ok(()),
            Ok(m) if !m.file_type().is_file() => {
                return Err(StoreError::Invalid(format!(
                    "refusing to delete non-regular file {}",
                    full.display()
                )));
            }
            Ok(_) => {}
        }
        match fs::remove_file(&full) {
            Ok(()) => {
                if let Some(parent) = full.parent() {
                    sync_dir(parent).map_err(|e| {
                        StoreError::Unavailable(format!("sync dir after delete: {e}"))
                    })?;
                }
                Ok(())
            }
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::Unavailable(e.to_string())),
        }
    }

    fn sync_ancestor_dirs(&self, target: &Path) -> std::io::Result<()> {
        #[cfg(test)]
        if self.fail_dir_sync.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        for dir in target
            .ancestors()
            .skip(1)
            .take_while(|d| d.starts_with(&self.root))
        {
            sync_dir(dir)?;
        }
        Ok(())
    }
}

impl ObjectStore for RawFilesystemExportStore {
    fn redundancy(&self) -> Redundancy {
        Redundancy::SingleZone
    }

    async fn get(&self, path: &ObjectPath, range: Option<ByteRange>) -> Result<Object, StoreError> {
        let path = path.clone();
        self.run_locked(
            LockMode::Shared,
            move |inner| inner.get_sync(&path, range.as_ref()),
            || StoreError::Unavailable("filesystem get task failed".into()),
        )
        .await
    }

    async fn head(&self, path: &ObjectPath) -> Result<ObjectMeta, StoreError> {
        let path = path.clone();
        self.run_locked(
            LockMode::Shared,
            move |inner| inner.head_sync(&path),
            || StoreError::Unavailable("filesystem head task failed".into()),
        )
        .await
    }

    async fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let path = path.clone();
        self.run_locked(
            LockMode::Exclusive,
            move |inner| inner.put_sync(&path, &body, &mode),
            || StoreError::Indeterminate("filesystem put task failed".into()),
        )
        .await
    }

    async fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let prefix = prefix.cloned();
        let start_after = start_after.cloned();
        self.run_locked(
            LockMode::Shared,
            move |inner| inner.list_sync(prefix.as_ref(), start_after.as_ref()),
            || StoreError::Unavailable("filesystem list task failed".into()),
        )
        .await
    }

    async fn list_child_objects_page(
        &self,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        let prefix = prefix.clone();
        let continuation = continuation.map(str::to_owned);
        self.run_locked(
            LockMode::Shared,
            move |inner| {
                inner.list_child_objects_page_sync(&prefix, continuation.as_deref(), limit)
            },
            || StoreError::Unavailable("filesystem list_child_objects_page task failed".into()),
        )
        .await
    }

    async fn delete(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let path = path.clone();
        self.run_locked(
            LockMode::Exclusive,
            move |inner| inner.delete_sync(&path),
            || StoreError::Unavailable("filesystem delete task failed".into()),
        )
        .await
    }
}

fn inspect_path_component(
    cur: &Path,
    is_last: bool,
    for_write: bool,
) -> Result<Option<ResolvedPath>, StoreError> {
    let meta = match fs::symlink_metadata(cur) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(StoreError::Unavailable(e.to_string())),
    };
    if meta.file_type().is_symlink() {
        return Err(StoreError::Invalid(format!(
            "symlink not permitted at {}",
            cur.display()
        )));
    }
    if !is_last && !meta.file_type().is_dir() {
        return if for_write {
            Err(StoreError::Invalid(format!(
                "non-directory component {}",
                cur.display()
            )))
        } else {
            Ok(Some(ResolvedPath::Missing))
        };
    }
    if is_last && for_write && meta.file_type().is_dir() {
        return Err(StoreError::Invalid(format!(
            "target path is a directory: {}",
            cur.display()
        )));
    }
    Ok(None)
}

fn check_put_precondition(
    full: &Path,
    path: &ObjectPath,
    mode: &PutMode,
) -> Result<(), StoreError> {
    match mode {
        PutMode::Create => match fs::symlink_metadata(full) {
            Ok(_) => Err(StoreError::AlreadyExists(path.clone())),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(StoreError::Unavailable(e.to_string())),
        },
        PutMode::Update(expected) => match fs::symlink_metadata(full) {
            Err(e) if e.kind() == ErrorKind::NotFound => {
                Err(StoreError::Precondition(path.clone()))
            }
            Err(e) => Err(StoreError::Unavailable(e.to_string())),
            Ok(meta) if !meta.file_type().is_file() => Err(StoreError::Precondition(path.clone())),
            Ok(_) => {
                let (_, current_token) = hash_file(full).map_err(|e| {
                    if e.kind() == ErrorKind::NotFound {
                        StoreError::Precondition(path.clone())
                    } else {
                        StoreError::Unavailable(e.to_string())
                    }
                })?;
                if &current_token != expected {
                    return Err(StoreError::Precondition(path.clone()));
                }
                Ok(())
            }
        },
    }
}

async fn acquire_file_lock(lock_path: PathBuf, mode: LockMode) -> Result<File, StoreError> {
    loop {
        let path = lock_path.clone();
        let acquired = tokio::task::spawn_blocking(move || try_open_and_lock(&path, mode))
            .await
            .map_err(|_| StoreError::Unavailable("store lock task failed".into()))??;
        if let Some(file) = acquired {
            return Ok(file);
        }
        tokio::time::sleep(LOCK_RETRY_DELAY).await;
    }
}

#[cfg(test)]
#[path = "export_fs_tests.rs"]
mod tests;
