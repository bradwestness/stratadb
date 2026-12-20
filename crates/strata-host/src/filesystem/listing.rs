//! Directory discovery for ordinary listings and deadline-bound archive readback.

use std::fs::{self, File, ReadDir};
use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use strata_substrate::memory::matches_prefix;
use strata_substrate::{
    ChildObjectListing, ChildObjectPage, ChildObjectPageFuture, ObjectMeta, ObjectPath, StoreError,
};

use super::io::{child_object_page, child_object_path, read_header, walk_objects};
use super::{FilesystemObjectStore, FsStoreInner, ReadMode};

pub(super) struct DirectoryListing {
    pub(super) prefix: ObjectPath,
    pub(super) limit: NonZeroUsize,
    pub(super) mode: ReadMode,
    pub(super) cursor: Option<DirectoryCursor>,
    pub(super) page: usize,
}

pub(super) enum DirectoryCursor {
    Start(PathBuf),
    Open(ReadDir),
}

impl ChildObjectListing for DirectoryListing {
    fn next_page(&mut self) -> ChildObjectPageFuture<'_> {
        Box::pin(async {
            let cursor = self.cursor.take().ok_or_else(|| {
                StoreError::Invalid("filesystem directory traversal has ended".into())
            })?;
            let prefix = self.prefix.clone();
            let limit = self.limit.get();
            let (paths, next) = self
                .mode
                .run(move |check_cancelled| cursor.read(&prefix, limit, check_cancelled))
                .await?;
            self.cursor = next;
            self.page += 1;
            Ok(ChildObjectPage {
                paths,
                continuation: self.cursor.as_ref().map(|_| self.page.to_string()),
            })
        })
    }
}

impl DirectoryCursor {
    fn read(
        self,
        prefix: &ObjectPath,
        limit: usize,
        check_cancelled: &dyn Fn() -> io::Result<()>,
    ) -> Result<(Vec<ObjectPath>, Option<Self>), StoreError> {
        let mut entries = match self {
            Self::Open(entries) => entries,
            Self::Start(dir) => match fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), None)),
                Err(err) => {
                    return Err(StoreError::Unavailable(format!(
                        "read dir {}: {err}",
                        dir.display()
                    )));
                }
            },
        };
        let mut paths = Vec::new();
        // Skipped directory entries also consume work from this page.
        for _ in 0..limit {
            check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
            let Some(entry) = entries.next() else {
                return Ok((paths, None));
            };
            check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
            paths.extend(child_object_path(prefix, entry)?);
        }
        Ok((paths, Some(Self::Open(entries))))
    }
}

impl FilesystemObjectStore {
    pub(super) async fn readback_listing(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let start_after = start_after.cloned();
        // Atomic publishes allow enumeration to race writes. The archive proof
        // verifies selected bodies separately and rechecks owner authority.
        ReadMode::Readback
            .run(move |check_cancelled| {
                #[cfg(all(test, unix))]
                {
                    let stall = inner.listing_stall.lock().unwrap().take();
                    if let Some(mut stall) = stall {
                        stall.wait_once();
                    }
                }
                inner.list_blocking(prefix.as_ref(), start_after.as_ref(), check_cancelled)
            })
            .await
    }

    pub(super) async fn child_object_page(
        &self,
        mode: ReadMode,
        prefix: &ObjectPath,
        continuation: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<ChildObjectPage, StoreError> {
        // A later GET confirms the listed object and can observe a deletion.
        let directory = self.inner.objects_root.join(prefix.as_str());
        let prefix = prefix.clone();
        let continuation = continuation.map(str::to_owned);
        mode.run(move |check_cancelled| {
            child_object_page(
                &directory,
                &prefix,
                continuation.as_deref(),
                limit,
                check_cancelled,
            )
        })
        .await
    }
}

impl FsStoreInner {
    pub(super) fn list_blocking(
        &self,
        prefix: Option<&ObjectPath>,
        start_after: Option<&ObjectPath>,
        check_cancelled: &dyn Fn() -> io::Result<()>,
    ) -> Result<Vec<ObjectMeta>, StoreError> {
        let walk_root = match prefix {
            Some(p) => self.objects_root.join(p.as_str()),
            None => self.objects_root.clone(),
        };
        let mut out = Vec::new();
        walk_objects(
            &self.objects_root,
            &walk_root,
            check_cancelled,
            &mut |path, file_path| {
                check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
                if prefix.is_some_and(|p| !matches_prefix(path.as_str(), p.as_str()))
                    || start_after.is_some_and(|after| &path <= after)
                {
                    return Ok(());
                }
                let mut file = File::open(file_path).map_err(|e| {
                    StoreError::Unavailable(format!("open listed object {path}: {e}"))
                })?;
                let header = read_header(&mut file, &path, ReadMode::Normal)?;
                out.push(ObjectMeta {
                    path,
                    size: header.payload_len,
                    token: header.token,
                    server_time: Some(Self::now_wall()),
                });
                Ok(())
            },
        )?;
        check_cancelled().map_err(|err| StoreError::Unavailable(err.to_string()))?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
}
