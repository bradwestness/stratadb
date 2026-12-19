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
        path: PathBuf,
        mode: LockMode,
    ) -> Result<Option<(File, Self)>, StoreError> {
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
                let found = try_lock_file(&path, mode).map(|file| file.map(|file| (file, worker)));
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
    path: PathBuf,
    local: Arc<RwLock<()>>,
    #[cfg(all(test, unix))]
    pub(super) contended: tokio::sync::Notify,
}

impl StoreLock {
    #[cfg(unix)]
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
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

    async fn acquire_file(
        &self,
        mode: LockMode,
        execution: LockExecution,
    ) -> Result<(File, Worker), StoreError> {
        loop {
            if let Some(locked) = Worker::try_lock(execution, self.path.clone(), mode).await? {
                return Ok(locked);
            }
            #[cfg(all(test, unix))]
            self.contended.notify_one();
            // Lock contention parks the caller, with no blocking task holding its payload.
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }
}

fn try_lock_file(path: &Path, mode: LockMode) -> Result<Option<File>, StoreError> {
    let file = open_lock_file(path)?;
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
