//! Guards manifest CAS dispatch with the journal's durable promise.

use bytes::Bytes;
use strata_substrate::{Epoch, LogDevice, ObjectPath, ObjectStore, PutAdmission, PutMode, Stored};

use crate::object_io::MetadataIo;

use super::ManifestError;

pub(super) enum JournalAdmission<'a, L> {
    Unchecked,
    Promised { log: &'a L, epoch: Epoch },
}

impl<'a, L: LogDevice> JournalAdmission<'a, L> {
    pub(super) fn is_guarded(&self) -> bool {
        matches!(self, Self::Promised { .. })
    }

    pub(super) fn new(
        log: Option<&'a L>,
        epoch: Epoch,
        required: bool,
    ) -> Result<Self, ManifestError> {
        match log {
            Some(log) => Ok(Self::Promised { log, epoch }),
            None if required => Err(ManifestError::MissingFoldJournal),
            None => Ok(Self::Unchecked),
        }
    }

    pub(super) async fn check(self) -> Result<(), ManifestError> {
        let Self::Promised { log, epoch } = self else {
            return Ok(());
        };
        if with_promise(log, epoch, || ())?.is_some() {
            return Ok(());
        }
        reject_mismatch(log, epoch).await
    }

    pub(super) async fn put(
        self,
        store: &impl ObjectStore,
        path: &ObjectPath,
        bytes: Bytes,
        mode: PutMode,
        io_mode: MetadataIo,
        on_dispatch: impl FnOnce() + Send,
    ) -> Result<Stored, ManifestError> {
        let Self::Promised { log, epoch } = self else {
            on_dispatch();
            return Ok(io_mode.put(store, path, bytes, mode).await?);
        };
        let mut mismatch = false;
        let guard = JournalPut {
            log,
            epoch,
            on_dispatch,
            mismatch: &mut mismatch,
        };
        let result = io_mode.put_admitted(store, path, bytes, mode, guard).await;
        if mismatch {
            return reject_mismatch(log, epoch).await;
        }
        result
    }
}

struct JournalPut<'a, L, F> {
    log: &'a L,
    epoch: Epoch,
    on_dispatch: F,
    mismatch: &'a mut bool,
}

impl<L: LogDevice, F: FnOnce() + Send> PutAdmission for JournalPut<'_, L, F> {
    type Error = ManifestError;

    fn dispatch<T>(self, submit: impl FnOnce() -> T) -> Result<T, ManifestError> {
        let result = with_promise(self.log, self.epoch, || {
            (self.on_dispatch)();
            submit()
        })?;
        *self.mismatch = result.is_none();
        result.ok_or(ManifestError::PromiseBusy)
    }
}

fn with_promise<T>(
    log: &impl LogDevice,
    epoch: Epoch,
    operation: impl FnOnce() -> T,
) -> Result<Option<T>, ManifestError> {
    let mut result = None;
    if log
        .with_promised_epoch(epoch, || {
            result = Some(operation());
            true
        })?
        .is_none()
    {
        return Err(ManifestError::PromiseBusy);
    }
    Ok(result)
}

async fn reject_mismatch<T>(log: &impl LogDevice, epoch: Epoch) -> Result<T, ManifestError> {
    // This read reports the rejection. The promise may have changed after the check.
    let promised = log.load_meta().await?.unwrap_or_default().promised_epoch;
    Err(if promised == epoch {
        ManifestError::PromiseBusy
    } else {
        ManifestError::ReplicaPromise(promised)
    })
}
