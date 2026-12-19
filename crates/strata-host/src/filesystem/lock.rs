//! Cancellable access to the in-process and cross-process store locks.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use strata_substrate::{PutAdmission, StoreError, UnguardedPut};
use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock, oneshot};

#[cfg(unix)]
pub(super) const LOCK_FILE_NAME: &str = ".store.lock";
const RETRY_DELAY: Duration = Duration::from_millis(10);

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
        self.run_admitted(mode, operation, task_failed, UnguardedPut)
            .await
    }

    pub(super) async fn run_admitted<T: Send + 'static, A: PutAdmission>(
        &self,
        mode: LockMode,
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
        let file = self.acquire_file(mode).await?;
        let (done, result) = oneshot::channel();
        admission.dispatch(|| {
            tokio::task::spawn_blocking(move || {
                let outcome = (!done.is_closed()).then(operation);
                drop(file);
                drop(local);
                if let Some(outcome) = outcome {
                    let _ = done.send(outcome);
                }
            })
        })?;
        result.await.map_err(|_| task_failed())?.map_err(Into::into)
    }

    async fn acquire_file(&self, mode: LockMode) -> Result<File, StoreError> {
        loop {
            let path = self.path.clone();
            let file = tokio::task::spawn_blocking(move || try_lock_file(&path, mode))
                .await
                .map_err(|e| StoreError::Unavailable(format!("store lock task failed: {e}")))??;
            if let Some(file) = file {
                return Ok(file);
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
