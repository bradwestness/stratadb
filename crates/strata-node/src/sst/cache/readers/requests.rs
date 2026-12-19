//! Per-key results for lookups that join one cold table fill.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

use bytes::Bytes;
use strata_substrate::StoreError;
use tokio::sync::watch;

use super::locked;
use crate::sst::{SstRecord, SstStoreError};

type ResultSlot = Option<Result<Option<SstRecord>, Arc<SstStoreError>>>;
type Waiters = BTreeMap<Bytes, watch::Sender<ResultSlot>>;

pub(super) struct Completed(Vec<(watch::Sender<ResultSlot>, ResultSlot)>);

impl Completed {
    pub(super) fn send(self) {
        for (sender, result) in self.0 {
            let _ = sender.send(result);
        }
    }
}

// Each key is at most MAX_ENCODED_KEY_BYTES, bounding owned keys to 128 KiB
// and limiting the number of channels and map entries as well.
pub(super) const MAX_PENDING_KEYS: usize = 128;

/// The worker seals registrations before delivering results. Completed results
/// own only the requested record bytes, even if a caller stays suspended.
pub(super) struct Requests(Mutex<Option<Waiters>>);

pub(super) struct Pending {
    result: watch::Receiver<ResultSlot>,
    // The receiver drops first so pruning sees the updated subscriber count.
    _registration: Registration,
}

struct Registration {
    key: Bytes,
    requests: Weak<Requests>,
}

impl Requests {
    pub(super) fn start(key: &[u8]) -> (Arc<Self>, Pending) {
        let key = Bytes::copy_from_slice(key);
        let (sender, result) = watch::channel(None);
        let requests = Arc::new(Self(Mutex::new(Some(BTreeMap::from([(
            key.clone(),
            sender,
        )])))));
        let pending = Pending::new(key, result, &requests);
        (requests, pending)
    }

    pub(super) fn join(self: &Arc<Self>, key: &[u8]) -> Result<Option<Pending>, SstStoreError> {
        locked(&self.0, |waiters| {
            let Some(waiters) = waiters.as_mut() else {
                return Ok(None);
            };
            let (key, result) = if let Some((key, sender)) = waiters.get_key_value(key) {
                (key.clone(), sender.subscribe())
            } else {
                if waiters.len() >= MAX_PENDING_KEYS {
                    return Err(SstStoreError::ReaderFillBusy);
                }
                let key = Bytes::copy_from_slice(key);
                let (sender, result) = watch::channel(None);
                waiters.insert(key.clone(), sender);
                (key, result)
            };
            Ok(Some(Pending::new(key, result, self)))
        })
    }

    pub(super) fn finish(
        &self,
        mut lookup: impl FnMut(&[u8]) -> Result<Option<SstRecord>, SstStoreError>,
    ) -> Completed {
        Completed(
            self.take()
                .into_iter()
                .filter(|(_, sender)| sender.receiver_count() != 0)
                .map(|(key, sender)| {
                    let result = lookup(&key).map(|record| record.map(owned_record));
                    (sender, Some(result.map_err(Arc::new)))
                })
                .collect(),
        )
    }

    pub(super) fn fail(&self, error: SstStoreError) -> Completed {
        let error = Arc::new(error);
        Completed(
            self.take()
                .into_values()
                .map(|sender| (sender, Some(Err(Arc::clone(&error)))))
                .collect(),
        )
    }

    pub(super) fn close(&self) {
        drop(self.take());
    }

    fn take(&self) -> Waiters {
        locked(&self.0, Option::take).unwrap_or_default()
    }

    fn prune(&self, key: &[u8]) {
        locked(&self.0, |waiters| {
            if let Some(waiters) = waiters.as_mut()
                && waiters
                    .get(key)
                    .is_some_and(|sender| sender.receiver_count() == 0)
            {
                waiters.remove(key);
            }
        });
    }
}

impl Pending {
    fn new(key: Bytes, result: watch::Receiver<ResultSlot>, requests: &Arc<Requests>) -> Self {
        Self {
            result,
            _registration: Registration {
                key,
                requests: Arc::downgrade(requests),
            },
        }
    }

    pub(super) async fn wait(mut self) -> Result<Option<SstRecord>, SstStoreError> {
        self.result.changed().await.map_err(|_| interrupted())?;
        let outcome = self
            .result
            .borrow_and_update()
            .clone()
            .ok_or_else(interrupted)?;
        outcome.map_err(SstStoreError::from_shared_fill)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(requests) = self.requests.upgrade() {
            requests.prune(&self.key);
        }
    }
}

fn interrupted() -> SstStoreError {
    StoreError::Unavailable("SST reader fill ended without a result".into()).into()
}

fn owned_record(record: SstRecord) -> SstRecord {
    SstRecord {
        key: Bytes::copy_from_slice(&record.key),
        value: record.value.map(|value| Bytes::copy_from_slice(&value)),
        ..record
    }
}
