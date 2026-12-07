//! Local directory [`ObjectStore`] adapter with atomic create-only and CAS updates.
//!
//! Enables zero-container laptop development and single-host testing while
//! satisfying `OS1`–`OS11`.

use std::fs::{self, OpenOptions};
use std::future::{Future, ready};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use strata_substrate::memory::{matches_prefix, slice_bytes};
use strata_substrate::{
    ByteRange, Object, ObjectMeta, ObjectPath, ObjectStore, PutMode, Redundancy, StoreError,
    Stored, VersionToken, WallTime,
};
use uuid::Uuid;

/// Local-directory [`ObjectStore`] implementation (`filesystem` adapter).
///
/// Always declared [`Redundancy::SingleZone`] (`OS12`).
#[derive(Debug)]
pub struct FilesystemObjectStore {
    root: PathBuf,
    /// Serializes conditional writes within this process for clean CAS semantics.
    cas_lock: Mutex<()>,
    version_seq: AtomicU64,
}

impl FilesystemObjectStore {
    /// Opens or creates a filesystem-backed object store at `root`.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self, StoreError> {
        let root = root.into();
        fs::create_dir_all(root.join("objects"))
            .and_then(|()| fs::create_dir_all(root.join("tokens")))
            .and_then(|()| fs::create_dir_all(root.join("tmp")))
            .map_err(|e| StoreError::Unavailable(format!("init filesystem store: {e}")))?;
        Ok(Self {
            root,
            cas_lock: Mutex::new(()),
            version_seq: AtomicU64::new(1),
        })
    }

    fn object_file(&self, path: &ObjectPath) -> PathBuf {
        self.root.join("objects").join(path.as_str())
    }

    fn token_file(&self, path: &ObjectPath) -> PathBuf {
        self.root
            .join("tokens")
            .join(format!("{}.tok", path.as_str()))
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

    fn write_atomic(&self, target: &Path, bytes: &[u8]) -> Result<(), StoreError> {
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| StoreError::Unavailable(format!("create parent dir: {e}")))?;
        }
        let tmp_path = self
            .root
            .join("tmp")
            .join(format!("{}.tmp", Uuid::new_v4().simple()));
        let mut tmp = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
            .map_err(|e| StoreError::Unavailable(format!("create temp file: {e}")))?;
        tmp.write_all(bytes)
            .and_then(|()| tmp.sync_data())
            .map_err(|e| {
                let _ = fs::remove_file(&tmp_path);
                StoreError::Unavailable(format!("write temp file: {e}"))
            })?;
        drop(tmp);
        fs::rename(&tmp_path, target).map_err(|e| {
            let _ = fs::remove_file(&tmp_path);
            StoreError::Unavailable(format!("atomic rename: {e}"))
        })
    }

    fn read_token(&self, path: &ObjectPath) -> Result<VersionToken, StoreError> {
        let raw = fs::read_to_string(self.token_file(path)).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                StoreError::NotFound(path.clone())
            } else {
                StoreError::Unavailable(format!("read token: {e}"))
            }
        })?;
        Ok(VersionToken::new(raw.trim().to_owned()))
    }
}

impl ObjectStore for FilesystemObjectStore {
    fn redundancy(&self) -> Redundancy {
        Redundancy::SingleZone
    }

    fn get(
        &self,
        path: &ObjectPath,
        range: Option<ByteRange>,
    ) -> impl Future<Output = Result<Object, StoreError>> + Send {
        let res = (|| {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            let data = fs::read(self.object_file(path)).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    StoreError::NotFound(path.clone())
                } else {
                    StoreError::Unavailable(format!("read object: {e}"))
                }
            })?;
            let token = self.read_token(path)?;
            let bytes = slice_bytes(&Bytes::from(data), range);
            Ok(Object {
                bytes,
                token,
                server_time: Some(Self::now_wall()),
            })
        })();
        ready(res)
    }

    fn head(
        &self,
        path: &ObjectPath,
    ) -> impl Future<Output = Result<ObjectMeta, StoreError>> + Send {
        let res = (|| {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            let meta = fs::metadata(self.object_file(path)).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    StoreError::NotFound(path.clone())
                } else {
                    StoreError::Unavailable(format!("stat object: {e}"))
                }
            })?;
            let token = self.read_token(path)?;
            Ok(ObjectMeta {
                path: path.clone(),
                size: meta.len(),
                token,
                server_time: Some(Self::now_wall()),
            })
        })();
        ready(res)
    }

    fn put(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> impl Future<Output = Result<Stored, StoreError>> + Send {
        let res = (|| {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            let obj_path = self.object_file(path);
            let tok_path = self.token_file(path);
            match mode {
                PutMode::Create => {
                    if obj_path.exists() {
                        return Err(StoreError::AlreadyExists(path.clone()));
                    }
                }
                PutMode::Update(expected) => {
                    if !obj_path.exists() {
                        return Err(StoreError::Precondition(path.clone()));
                    }
                    let current = self.read_token(path)?;
                    if current != expected {
                        return Err(StoreError::Precondition(path.clone()));
                    }
                }
            }
            let token = self.next_token();
            self.write_atomic(&obj_path, &body)?;
            self.write_atomic(&tok_path, token.as_str().as_bytes())?;
            Ok(Stored {
                token,
                server_time: Some(Self::now_wall()),
            })
        })();
        ready(res)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> impl Future<Output = Result<Vec<ObjectMeta>, StoreError>> + Send {
        let res = (|| {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            let objects_root = self.root.join("objects");
            let mut collected = Vec::new();
            walk_objects(&objects_root, &objects_root, &mut collected)?;
            collected.sort_by(|a, b| a.0.cmp(&b.0));

            let prefix_str = prefix.map(ObjectPath::as_str);
            let mut out = Vec::new();
            for (path, size) in collected {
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
                let token = self.read_token(&path)?;
                out.push(ObjectMeta {
                    path,
                    size,
                    token,
                    server_time: Some(Self::now_wall()),
                });
            }
            Ok(out)
        })();
        ready(res)
    }

    fn delete(&self, path: &ObjectPath) -> impl Future<Output = Result<(), StoreError>> + Send {
        let res = (|| {
            let _guard = self
                .cas_lock
                .lock()
                .map_err(|e| StoreError::Unavailable(e.to_string()))?;
            for file in [self.object_file(path), self.token_file(path)] {
                if let Err(e) = fs::remove_file(&file)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(StoreError::Unavailable(format!("delete file: {e}")));
                }
            }
            Ok(())
        })();
        ready(res)
    }
}

fn walk_objects(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(ObjectPath, u64)>,
) -> Result<(), StoreError> {
    let entries = fs::read_dir(dir)
        .map_err(|e| StoreError::Unavailable(format!("read dir {}: {e}", dir.display())))?;
    for entry in entries {
        let entry = entry.map_err(|e| StoreError::Unavailable(format!("dir entry: {e}")))?;
        let path = entry.path();
        let meta = entry
            .metadata()
            .map_err(|e| StoreError::Unavailable(format!("entry metadata: {e}")))?;
        if meta.is_dir() {
            walk_objects(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| StoreError::Unavailable(format!("strip prefix: {e}")))?;
            let normalized = rel.to_string_lossy().replace('\\', "/");
            let obj_path = ObjectPath::parse(normalized)
                .map_err(|e| StoreError::Invalid(format!("unexpected file path: {e}")))?;
            out.push((obj_path, meta.len()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use strata_substrate::testkit::{ObjectStoreSuiteConfig, run_object_store_suite};
    use tempfile::TempDir;

    use super::FilesystemObjectStore;

    #[tokio::test]
    async fn filesystem_object_store_passes_conformance_suite() {
        let dir = TempDir::new().expect("tempdir");
        let store = Arc::new(FilesystemObjectStore::open(dir.path()).expect("open fs store"));
        run_object_store_suite(store, ObjectStoreSuiteConfig::fast())
            .await
            .expect("filesystem object store must pass OS1-OS11");
    }
}
