//! Cancellable access to the in-process and cross-process store locks.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{PutAdmission, StoreError, UnguardedPut};
use tokio::sync::{
    OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, Semaphore, SemaphorePermit, oneshot,
};

#[cfg(unix)]
pub(super) const LOCK_FILE_NAME: &str = ".store.lock";
// The @ keeps this entry outside the portable object path namespace.
#[cfg(unix)]
pub(super) const OBJECT_LOCK_FILE_NAME: &str = ".store-objects@lock";
const RETRY_DELAY: Duration = Duration::from_millis(10);

// A blocked syscall keeps its slot even when the caller gives up. Keep this
// pool separate from advisory reads and from Tokio's blocking pool.
static BACKGROUND_WRITE_SLOTS: Semaphore = Semaphore::const_new(8);

#[derive(Clone, Copy)]
pub(super) enum LockExecution {
    Direct,
    Background,
}

enum Worker {
    Direct,
    Background { _slot: SemaphorePermit<'static> },
}

impl Worker {
    fn spawn(self, work: impl FnOnce(Self) + Send + 'static) -> Result<(), StoreError> {
        match self {
            Self::Direct => drop(tokio::task::spawn_blocking(move || work(self))),
            Self::Background { .. } => {
                std::thread::Builder::new()
                    .name("strata-fs-background-write".into())
                    .spawn(move || work(self))
                    .map_err(|e| StoreError::Unavailable(format!("start background write: {e}")))?;
            }
        }
        Ok(())
    }

    async fn try_lock(
        execution: LockExecution,
        paths: [PathBuf; 2],
        mode: LockMode,
        open: impl FnMut(&Path) -> Result<File, StoreError> + Send + 'static,
    ) -> Result<Option<(StoreFileLocks, Self)>, StoreError> {
        let worker = match execution {
            LockExecution::Direct => Self::Direct,
            LockExecution::Background => Self::Background {
                _slot: BACKGROUND_WRITE_SLOTS.try_acquire().map_err(|e| {
                    StoreError::Unavailable(format!("acquire background write slot: {e}"))
                })?,
            },
        };
        let (done, result) = oneshot::channel();
        worker.spawn(move |worker| {
            if !done.is_closed() {
                let found = try_lock_files_with(&paths, mode, open, || done.is_closed())
                    .map(|locks| locks.map(|locks| (locks, worker)));
                let _ = done.send(found);
            }
        })?;
        result
            .await
            .map_err(|e| StoreError::Unavailable(format!("store lock task failed: {e}")))?
    }
}

#[derive(Clone, Copy)]
pub(super) enum LockMode {
    Shared,
    Exclusive,
}

enum LocalGuard {
    Read { _guard: OwnedRwLockReadGuard<()> },
    Write { _guard: OwnedRwLockWriteGuard<()> },
}

#[derive(Debug)]
pub(super) struct StoreLock {
    paths: [PathBuf; 2],
    local: Arc<RwLock<()>>,
    #[cfg(all(test, unix))]
    pub(super) contended: tokio::sync::Notify,
}

impl StoreLock {
    #[cfg(unix)]
    pub(super) fn new(paths: [PathBuf; 2]) -> Self {
        Self {
            paths,
            local: Arc::new(RwLock::new(())),
            #[cfg(test)]
            contended: tokio::sync::Notify::new(),
        }
    }

    pub(super) async fn run<T: Send + 'static>(
        &self,
        mode: LockMode,
        operation: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
        task_failed: impl FnOnce() -> StoreError + Send,
    ) -> Result<T, StoreError> {
        self.run_admitted(
            mode,
            LockExecution::Direct,
            operation,
            task_failed,
            UnguardedPut,
        )
        .await
    }

    pub(super) async fn run_admitted<T: Send + 'static, A: PutAdmission>(
        &self,
        mode: LockMode,
        execution: LockExecution,
        operation: impl FnOnce() -> Result<T, StoreError> + Send + 'static,
        task_failed: impl FnOnce() -> StoreError + Send,
        admission: A,
    ) -> Result<T, A::Error> {
        let local = match mode {
            LockMode::Shared => LocalGuard::Read {
                _guard: Arc::clone(&self.local).read_owned().await,
            },
            LockMode::Exclusive => LocalGuard::Write {
                _guard: Arc::clone(&self.local).write_owned().await,
            },
        };
        let (file, worker) = self.acquire_file(mode, execution).await?;
        let (done, result) = oneshot::channel();
        admission.dispatch(|| {
            worker.spawn(move |worker| {
                let outcome = (!done.is_closed()).then(operation);
                drop(file);
                drop(local);
                drop(worker);
                if let Some(outcome) = outcome {
                    let _ = done.send(outcome);
                }
            })
        })??;
        result.await.map_err(|_| task_failed())?.map_err(Into::into)
    }

    pub(super) async fn reserve_shared(&self) -> Result<StoreFileLocks, StoreError> {
        self.acquire_file(LockMode::Shared, LockExecution::Background)
            .await
            .map(|(file, _)| file)
    }

    async fn acquire_file(
        &self,
        mode: LockMode,
        execution: LockExecution,
    ) -> Result<(StoreFileLocks, Worker), StoreError> {
        loop {
            if let Some(locked) =
                Worker::try_lock(execution, self.paths.clone(), mode, open_lock_file).await?
            {
                return Ok(locked);
            }
            #[cfg(all(test, unix))]
            self.contended.notify_one();
            // Lock contention parks the caller, with no blocking task holding its payload.
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }
}

pub(super) struct StoreFileLocks {
    _objects: File,
    _legacy: File,
}

pub(super) fn try_lock_files(
    paths: &[PathBuf; 2],
    mode: LockMode,
) -> Result<Option<StoreFileLocks>, StoreError> {
    try_lock_files_with(paths, mode, open_lock_file, || false)
}

fn try_lock_files_with(
    [legacy, objects]: &[PathBuf; 2],
    mode: LockMode,
    mut open: impl FnMut(&Path) -> Result<File, StoreError>,
    cancelled: impl FnOnce() -> bool,
) -> Result<Option<StoreFileLocks>, StoreError> {
    // Opening either file can stall after the caller cancels. Hold no locks
    // across those syscalls.
    let legacy = open(legacy)?;
    let objects = open(objects)?;
    if cancelled() {
        return Ok(None);
    }
    // Keep the legacy lock for older processes using the same root. The object
    // tree lock also covers upgraded processes using different root layouts.
    let Some(legacy) = try_lock_file(legacy, mode)? else {
        return Ok(None);
    };
    Ok(try_lock_file(objects, mode)?.map(|objects| StoreFileLocks {
        _objects: objects,
        _legacy: legacy,
    }))
}

fn try_lock_file(file: File, mode: LockMode) -> Result<Option<File>, StoreError> {
    let result = match mode {
        LockMode::Shared => file.try_lock_shared(),
        LockMode::Exclusive => file.try_lock(),
    };
    match result {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(StoreError::Unavailable(format!("lock store: {e}"))),
    }
}

pub(super) fn open_lock_file(lock_path: &Path) -> Result<File, StoreError> {
    OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|e| StoreError::Unavailable(format!("open store lock file: {e}")))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelling_a_reservation_during_open_leaves_the_legacy_lock_available() {
        let dir = tempfile::tempdir().unwrap();
        let paths = [
            dir.path().join(LOCK_FILE_NAME),
            dir.path().join(OBJECT_LOCK_FILE_NAME),
        ];
        let external = open_lock_file(&paths[0]).unwrap();
        let (entered, opening) = oneshot::channel();
        let (resume, paused) = std::sync::mpsc::channel();
        let (opened, finished) = oneshot::channel();
        let mut stall = Some((entered, paused, opened));
        let acquisition = tokio::spawn(Worker::try_lock(
            LockExecution::Background,
            paths,
            LockMode::Shared,
            move |path| {
                if path.ends_with(OBJECT_LOCK_FILE_NAME) {
                    let (entered, paused, opened) = stall.take().unwrap();
                    entered.send(()).unwrap();
                    let _ = paused.recv();
                    let file = open_lock_file(path);
                    opened.send(()).unwrap();
                    return file;
                }
                open_lock_file(path)
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), opening)
            .await
            .unwrap()
            .unwrap();
        acquisition.abort();
        assert!(acquisition.await.err().unwrap().is_cancelled());
        let takeover = external.try_lock();
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), finished)
            .await
            .unwrap()
            .unwrap();
        takeover.unwrap();
    }
}
