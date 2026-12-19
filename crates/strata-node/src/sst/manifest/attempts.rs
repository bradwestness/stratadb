//! Tracks the possible outcomes of CAS calls sharing one reservation token.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use bytes::Bytes;
use strata_substrate::{ObjectPath, StoreError};

use crate::coord::CoordError;

use super::{CurrentManifest, ManifestError, SstManifest};

#[derive(Default)]
pub(super) struct PublicationAttempts {
    state: Mutex<AttemptState>,
    created_table_digests: OnceLock<BTreeMap<ObjectPath, String>>,
}

#[derive(Default)]
struct AttemptState {
    in_flight: usize,
    may_have_committed: bool,
    ruled_out: bool,
    confirmed: Option<ConfirmedPublication>,
}

impl AttemptState {
    fn may_have_committed(&self) -> bool {
        !self.ruled_out && (self.in_flight != 0 || self.may_have_committed)
    }
}

struct ConfirmedPublication {
    bytes: Bytes,
    current: CurrentManifest,
}

impl PublicationAttempts {
    pub(super) fn remember_created_tables(&self, manifest: &SstManifest) {
        // At most one manifest body can be created for this reservation.
        self.created_table_digests.get_or_init(|| {
            manifest
                .table_digests()
                .map(|(path, digest)| (path.clone(), digest.to_owned()))
                .collect()
        });
    }

    pub(super) fn restore_created_digests(&self, manifest: &mut SstManifest) {
        // A replay can reconstruct the exact manifest even after its tables are gone.
        if let Some(digests) = self.created_table_digests.get() {
            for table in manifest.levels.iter_mut().flatten() {
                if table.content_sha256.is_none() {
                    table.content_sha256 = digests.get(&table.path).cloned();
                }
            }
        }
    }

    pub(super) fn begin(&self) -> PublicationAttempt<'_> {
        PublicationAttempt {
            attempts: self,
            submitted: false,
        }
    }

    pub(super) fn confirm(
        &self,
        bytes: &Bytes,
        current: &CurrentManifest,
        manifest_path: &ObjectPath,
    ) -> Result<(), ManifestError> {
        let mut state = self.state();
        if let Some(receipt) = &state.confirmed {
            if receipt.bytes != *bytes {
                return Err(ManifestError::ImmutableConflict(manifest_path.clone()));
            }
        } else {
            state.confirmed = Some(ConfirmedPublication {
                bytes: bytes.clone(),
                current: current.clone(),
            });
        }
        Ok(())
    }

    pub(super) fn without_readback(
        &self,
        bytes: &Bytes,
        manifest_path: &ObjectPath,
        current_path: &ObjectPath,
    ) -> Result<Option<CurrentManifest>, ManifestError> {
        let state = self.state();
        match &state.confirmed {
            Some(receipt) if receipt.bytes == *bytes => Ok(Some(receipt.current.clone())),
            Some(_) => Err(ManifestError::ImmutableConflict(manifest_path.clone())),
            None if state.may_have_committed() => {
                Err(ManifestError::Ambiguous(current_path.clone()))
            }
            None => Ok(None),
        }
    }

    // A changed CAS token with a lower visible version excludes every attempt
    // using this reservation, including attempts whose replies have yet to arrive.
    pub(super) fn rule_out(&self) {
        self.state().ruled_out = true;
    }

    pub(super) fn after_confirmation_failure(
        &self,
        bytes: &Bytes,
        manifest_path: &ObjectPath,
        current_path: &ObjectPath,
        error: ManifestError,
    ) -> Result<CurrentManifest, ManifestError> {
        let unknown_create =
            matches!(&error, ManifestError::Ambiguous(path) if path == manifest_path);
        if !unknown_create && !prevents_confirmation(&error) {
            return Err(error);
        }
        self.without_readback(bytes, manifest_path, current_path)?
            .ok_or(error)
    }

    fn state(&self) -> MutexGuard<'_, AttemptState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(super) fn prevents_confirmation(error: &ManifestError) -> bool {
    match error {
        ManifestError::Store(error) | ManifestError::Coordination(CoordError::Store(error)) => {
            prevents_readback(error)
        }
        ManifestError::Fenced(_)
        | ManifestError::MissingFoldJournal
        | ManifestError::PromiseBusy
        | ManifestError::ReplicaPromise(_)
        | ManifestError::Journal(_)
        | ManifestError::Coordination(
            CoordError::HeadNotFound(_) | CoordError::SupersededBoot { .. },
        ) => true,
        _ => false,
    }
}

pub(super) fn prevents_readback(error: &StoreError) -> bool {
    matches!(
        error,
        StoreError::Unavailable(_)
            | StoreError::Indeterminate(_)
            | StoreError::NotFound(_)
            | StoreError::Unreadable { .. }
    )
}

pub(super) struct PublicationAttempt<'a> {
    attempts: &'a PublicationAttempts,
    submitted: bool,
}

impl<'a> PublicationAttempt<'a> {
    pub(super) fn submitted(&mut self) {
        self.attempts.state().in_flight += 1;
        self.submitted = true;
    }

    pub(super) fn finish(self) -> &'a PublicationAttempts {
        self.attempts
    }

    pub(super) fn reject(mut self) -> &'a PublicationAttempts {
        if self.submitted {
            self.attempts.state().in_flight -= 1;
            self.submitted = false;
        }
        self.attempts
    }
}

impl Drop for PublicationAttempt<'_> {
    fn drop(&mut self) {
        if self.submitted {
            let mut state = self.attempts.state();
            state.in_flight -= 1;
            // Cancellation after submission leaves the write outcome unknown.
            state.may_have_committed = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn definite_rejection_preserves_another_attempts_unknown_outcome() {
        let attempts = PublicationAttempts::default();
        let mut uncertain = attempts.begin();
        uncertain.submitted();
        drop(uncertain);

        let mut rejected = attempts.begin();
        rejected.submitted();
        rejected.reject();

        let manifest = ObjectPath::parse("manifests/m-1.json").unwrap();
        let current = ObjectPath::parse("manifests/current").unwrap();
        assert!(matches!(
            attempts.without_readback(&Bytes::new(), &manifest, &current),
            Err(ManifestError::Ambiguous(path)) if path == current
        ));
    }
}
