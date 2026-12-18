use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MetadataPutFault {
    LegacyUnavailable,
    LegacyIndeterminateBeforeCreate,
    LegacyIndeterminateAfterCreate,
    HeadIndeterminate,
}

impl TestStore {
    pub(super) fn check_read(&self, path: &ObjectPath) -> Result<(), StoreError> {
        let mut fault = self.unavailable_read.lock().unwrap();
        if fault.as_ref() == Some(path) {
            fault.take();
            return Err(StoreError::Unavailable("injected read outage".into()));
        }
        Ok(())
    }

    pub(super) async fn put_metadata(
        &self,
        path: &ObjectPath,
        body: Bytes,
        mode: PutMode,
    ) -> Result<Stored, StoreError> {
        let head_update = path.as_str().ends_with("/head") && matches!(mode, PutMode::Update(_));
        let legacy_create = path.as_str().contains("/degraded/") && matches!(mode, PutMode::Create);
        if head_update && self.hold_next_head_cas.swap(false, Ordering::SeqCst) {
            self.head_cas_entered.notify_one();
            self.head_cas_release.acquire().await.unwrap().forget();
        }
        if legacy_create && self.hold_next_legacy_put.swap(false, Ordering::SeqCst) {
            self.legacy_put_entered.notify_one();
            self.legacy_put_release.acquire().await.unwrap().forget();
        }
        let fault = {
            let mut fault = self.metadata_put_fault.lock().unwrap();
            match *fault {
                Some(
                    MetadataPutFault::LegacyUnavailable
                    | MetadataPutFault::LegacyIndeterminateBeforeCreate
                    | MetadataPutFault::LegacyIndeterminateAfterCreate,
                ) if legacy_create => fault.take(),
                Some(MetadataPutFault::HeadIndeterminate) if head_update => fault.take(),
                _ => None,
            }
        };
        match fault {
            Some(MetadataPutFault::LegacyUnavailable) => {
                return Err(StoreError::Unavailable(
                    "injected legacy create outage".into(),
                ));
            }
            Some(MetadataPutFault::LegacyIndeterminateBeforeCreate) => {
                return Err(StoreError::Indeterminate(
                    "injected legacy create timeout".into(),
                ));
            }
            _ => {}
        }
        let stored = self.inner.put(path, body, mode).await?;
        if fault.is_some() {
            *self.unavailable_read.lock().unwrap() = Some(path.clone());
            return Err(StoreError::Indeterminate(
                "injected lost metadata response".into(),
            ));
        }
        Ok(stored)
    }
}
