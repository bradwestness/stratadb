//! Reserves immutable versions and publishes them through an exact epoch-fenced CAS.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use rand::RngCore;
use strata_substrate::{Clock, Env, Epoch, LogDevice, LogPosition, ObjectPath};

use crate::coord::PartitionHead;
use crate::sst::{SstStore, SstStoreError};

use super::{
    CurrentManifest, ManifestError, ManifestScope, SstManifest, SstRef,
    attempts::PublicationAttempts,
    authority::OwnerStamp,
    io::{self, ObservedCurrent, Publication},
};

/// Reads the current base and admits the activated owner to publish newer manifests.
pub struct ManifestStore<'a, E: Env> {
    env: &'a E,
    scope: ManifestScope,
    current_path: ObjectPath,
}

/// One observed pointer and the corresponding immutable manifest, when present.
#[derive(Debug)]
pub struct ManifestSnapshot {
    pub current: CurrentManifest,
    pub manifest: Option<SstManifest>,
}

impl<'a, E: Env> ManifestStore<'a, E> {
    pub fn new(env: &'a E, scope: ManifestScope) -> Result<Self, ManifestError> {
        let current_path = scope.current_path()?;
        Ok(Self {
            env,
            scope,
            current_path,
        })
    }

    pub async fn load(&self) -> Result<Option<ManifestSnapshot>, ManifestError> {
        let Some(current) = self.read_current().await? else {
            return Ok(None);
        };
        let manifest = self.read_visible(&current.value).await?;
        Ok(Some(ManifestSnapshot {
            current: current.value,
            manifest,
        }))
    }

    /// Reads the visibility pointer for scheduling without opening the immutable manifest.
    pub async fn load_current(&self) -> Result<Option<CurrentManifest>, ManifestError> {
        Ok(self.read_current().await?.map(|current| current.value))
    }

    /// Advances the manifest fence after the local owner's barrier activates.
    /// A fence preserves the current base and every allocated manifest version.
    pub async fn fence(
        &self,
        head: &PartitionHead,
    ) -> Result<ManifestWriter<'_, 'a, E>, ManifestError> {
        let writer = self.writer(head);
        let prior = self.read_current().await?;
        if let Some(current) = &prior {
            self.read_visible(&current.value).await?;
        }
        writer.verify_owner().await?;
        let next = match prior.as_ref() {
            Some(current) if current.value.writer_epoch == head.epoch => return Ok(writer),
            Some(current) if current.value.writer_epoch > head.epoch => {
                return Err(ManifestError::Fenced(head.epoch));
            }
            Some(current) => self.updated(current.value.clone())?,
            None => self.empty_pointer(head.epoch),
        };
        io::update_current(
            self.env.primary_store(),
            &self.current_path,
            prior.as_ref(),
            CurrentManifest {
                writer_epoch: head.epoch,
                ..next
            },
        )
        .await?;
        Ok(writer)
    }

    pub(crate) fn writer(&self, head: &PartitionHead) -> ManifestWriter<'_, 'a, E> {
        ManifestWriter {
            store: self,
            authority: OwnerStamp::new(head),
        }
    }

    async fn read_current(&self) -> Result<Option<ObservedCurrent>, ManifestError> {
        let current = io::read_current(self.env.primary_store(), &self.current_path).await?;
        if current.as_ref().is_some_and(|current| {
            current.value.generation != self.scope.generation()
                || current.value.partition_id != self.scope.partition_id()
        }) {
            return Err(ManifestError::Invalid("current pointer scope mismatch"));
        }
        Ok(current)
    }

    async fn read_visible(
        &self,
        current: &CurrentManifest,
    ) -> Result<Option<SstManifest>, ManifestError> {
        let Some(version) = NonZeroU64::new(current.manifest_version) else {
            return Ok(None);
        };
        let path = self.scope.manifest_path(version)?;
        let (_, manifest) =
            io::read_visible_manifest(self.env.primary_store(), &self.scope, &path, current)
                .await?;
        Ok(Some(manifest))
    }

    async fn verify_tables(
        &self,
        manifest: &mut SstManifest,
        previous: Option<&SstManifest>,
    ) -> Result<(), ManifestError> {
        let tables = SstStore::new(self.env, self.scope.clone());
        let prior_digests: BTreeMap<_, _> = previous
            .into_iter()
            .flat_map(SstManifest::table_digests)
            .collect();
        for reference in manifest.levels.iter_mut().flatten() {
            let digest = tables
                .verify_prefix(
                    reference,
                    manifest.applied_position,
                    manifest.writer_epoch,
                    prior_digests.get(&reference.path).copied(),
                )
                .await
                .map_err(|error| match error {
                    SstStoreError::Store(error) => ManifestError::Store(error),
                    source => ManifestError::TableVerification {
                        path: reference.path.clone(),
                        source: Box::new(source),
                    },
                })?;
            reference.content_sha256 = Some(digest);
        }
        Ok(())
    }

    fn updated(&self, mut current: CurrentManifest) -> Result<CurrentManifest, ManifestError> {
        let next = current
            .updated_at_ms
            .checked_add(1)
            .ok_or(ManifestError::Invalid("current timestamp exhausted"))?;
        current.updated_at_ms = next.max(self.env.clock().wall().0 / 1000);
        current.write_nonce = self.env.with_rng(RngCore::next_u64);
        Ok(current)
    }

    fn empty_pointer(&self, epoch: Epoch) -> CurrentManifest {
        CurrentManifest {
            generation: self.scope.generation(),
            partition_id: self.scope.partition_id().to_owned(),
            manifest_version: 0,
            writer_epoch: epoch,
            applied_position: LogPosition(0),
            updated_at_ms: self.env.clock().wall().0 / 1000,
            reserved_through: 0,
            manifest_crc32c: None,
            write_nonce: self.env.with_rng(RngCore::next_u64),
        }
    }
}

/// Publication authority bound to the local owner's activated partition epoch.
pub struct ManifestWriter<'s, 'a, E: Env> {
    store: &'s ManifestStore<'a, E>,
    authority: OwnerStamp,
}

impl<'s, 'a, E: Env> ManifestWriter<'s, 'a, E> {
    /// Reserves a fresh immutable object name using the current pointer CAS.
    /// The reservation keeps the existing visible snapshot in place.
    pub async fn reserve(&self) -> Result<ManifestReservation<'_, 's, 'a, E>, ManifestError> {
        let current = self.read_fenced().await?;
        self.reserve_current(current, false).await
    }

    pub(crate) async fn reserve_fold(
        &self,
        through: LogPosition,
    ) -> Result<Option<ManifestReservation<'_, 's, 'a, E>>, ManifestError> {
        let current = self.read_fenced().await?;
        if current.value.applied_position >= through {
            return Ok(None);
        }
        self.reserve_current(current, true).await.map(Some)
    }

    pub(crate) fn resume_fold(
        &self,
        reserved: ReservedManifest,
    ) -> ManifestReservation<'_, 's, 'a, E> {
        ManifestReservation {
            writer: self,
            reserved,
        }
    }

    async fn reserve_current(
        &self,
        current: ObservedCurrent,
        is_fold: bool,
    ) -> Result<ManifestReservation<'_, 's, 'a, E>, ManifestError> {
        let version = current
            .value
            .reserved_through
            .checked_add(1)
            .and_then(NonZeroU64::new)
            .ok_or(ManifestError::Invalid("manifest version space exhausted"))?;
        let next = CurrentManifest {
            reserved_through: version.get(),
            ..self.store.updated(current.value.clone())?
        };
        self.verify_admission(is_fold).await?;
        let base = io::update_current(
            self.store.env.primary_store(),
            &self.store.current_path,
            Some(&current),
            next,
        )
        .await?;
        Ok(ManifestReservation {
            writer: self,
            reserved: ReservedManifest {
                base: Arc::new(base),
                version,
                attempts: Arc::default(),
            },
        })
    }

    async fn read_fenced(&self) -> Result<ObservedCurrent, ManifestError> {
        let current = self.store.read_current().await?;
        current
            .filter(|current| current.value.writer_epoch == self.authority.epoch)
            .ok_or(ManifestError::Fenced(self.authority.epoch))
    }

    async fn verify_admission(&self, require_journal: bool) -> Result<(), ManifestError> {
        self.verify_owner().await?;
        let Some(log) = self.store.env.log_device() else {
            return if require_journal {
                Err(ManifestError::MissingFoldJournal)
            } else {
                Ok(())
            };
        };
        // Check the durable promise after the object-store reads, before the write.
        let promised = log.load_meta().await?.unwrap_or_default().promised_epoch;
        if promised != self.authority.epoch {
            return Err(ManifestError::ReplicaPromise(promised));
        }
        Ok(())
    }

    async fn verify_owner(&self) -> Result<(), ManifestError> {
        self.authority
            .verify(self.store.env, &self.store.scope)
            .await
    }
}

/// An allocated version tied to the current pointer token that reserved it.
pub struct ManifestReservation<'w, 's, 'a, E: Env> {
    writer: &'w ManifestWriter<'s, 'a, E>,
    reserved: ReservedManifest,
}

#[derive(Clone)]
pub(crate) struct ReservedManifest {
    base: Arc<ObservedCurrent>,
    version: NonZeroU64,
    attempts: Arc<PublicationAttempts>,
}

impl<E: Env> ManifestReservation<'_, '_, '_, E> {
    #[must_use]
    pub const fn version(&self) -> NonZeroU64 {
        self.reserved.version
    }

    pub(crate) fn reserved(&self) -> ReservedManifest {
        self.reserved.clone()
    }

    pub(crate) async fn superseded_for_fold(&self) -> Result<bool, ManifestError> {
        let current = self.writer.store.read_current().await?;
        Ok(current.is_some_and(|current| {
            let visible = current.value.manifest_version;
            let reserved = self.version().get();
            // A retry can still confirm this version even if the token changed.
            visible > reserved || (visible < reserved && current.token != self.reserved.base.token)
        }))
    }

    pub(crate) async fn base_manifest(&self) -> Result<Option<SstManifest>, ManifestError> {
        self.writer
            .store
            .read_visible(&self.reserved.base.value)
            .await
    }

    /// Verifies the durable SST references and publishes the caller-verified committed prefix.
    /// A retry must supply the same prefix and table set.
    /// If readback is unavailable or a newer version becomes visible, a
    /// confirmed retry returns the pointer snapshot recorded for this reservation.
    pub async fn publish(
        &self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<ManifestSnapshot, ManifestError> {
        self.publish_with(applied_position, applied_hlc_us, levels, false)
            .await
    }

    pub(crate) fn preflight_fold(
        &self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<(), ManifestError> {
        self.candidate(applied_position, applied_hlc_us, levels)
            .check_verified_size(&self.writer.store.scope)
    }

    pub(crate) async fn verify_fold_upload(&self) -> Result<(), ManifestError> {
        let current = self.writer.read_fenced().await?;
        if current.token != self.reserved.base.token {
            return Err(ManifestError::Conflict);
        }
        self.writer.verify_admission(true).await
    }

    pub(crate) async fn publish_fold(
        &self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        levels: Vec<Vec<SstRef>>,
    ) -> Result<ManifestSnapshot, ManifestError> {
        self.publish_with(applied_position, applied_hlc_us, levels, true)
            .await
    }

    async fn publish_with(
        &self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        levels: Vec<Vec<SstRef>>,
        is_fold: bool,
    ) -> Result<ManifestSnapshot, ManifestError> {
        let writer = self.writer;
        let store = writer.store;
        let attempts = &self.reserved.attempts;
        let mut manifest = self.candidate(applied_position, applied_hlc_us, levels);
        manifest.validate(&store.scope)?;
        let observed = store.read_current().await;
        attempts.restore_created_digests(&mut manifest);
        let result = match observed {
            Ok(Some(current)) => self.publish_from(current, &mut manifest, is_fold).await,
            Ok(None) => Err(ManifestError::Fenced(writer.authority.epoch)),
            Err(error) => Err(error),
        };
        let current = result.or_else(|error| {
            attempts.restore_created_digests(&mut manifest);
            let publication = Publication::new(&manifest, &store.scope)?;
            attempts.after_confirmation_failure(
                &publication.bytes,
                &publication.path,
                &store.current_path,
                error,
            )
        })?;
        Ok(ManifestSnapshot {
            current,
            manifest: Some(manifest),
        })
    }

    fn candidate(
        &self,
        applied_position: LogPosition,
        applied_hlc_us: u64,
        levels: Vec<Vec<SstRef>>,
    ) -> SstManifest {
        SstManifest {
            generation: self.writer.store.scope.generation(),
            partition_id: self.writer.store.scope.partition_id().to_owned(),
            manifest_version: self.reserved.version,
            writer_epoch: self.writer.authority.epoch,
            applied_position,
            applied_hlc_us,
            table_refs_verified: true,
            levels,
        }
    }

    async fn publish_from(
        &self,
        current: ObservedCurrent,
        manifest: &mut SstManifest,
        is_fold: bool,
    ) -> Result<CurrentManifest, ManifestError> {
        let store = self.writer.store;
        let publication = Publication::new(manifest, &store.scope)?;
        let attempts = &self.reserved.attempts;
        match current.value.manifest_version.cmp(&self.version().get()) {
            std::cmp::Ordering::Equal => {
                publication
                    .confirm_visible(store.env.primary_store(), &current.value, attempts)
                    .await?;
                return Ok(current.value);
            }
            std::cmp::Ordering::Greater => {
                if let Some(receipt) = attempts.without_readback(
                    &publication.bytes,
                    &publication.path,
                    &store.current_path,
                )? {
                    return Ok(receipt);
                }
            }
            std::cmp::Ordering::Less if current.token != self.reserved.base.token => {
                attempts.rule_out();
            }
            std::cmp::Ordering::Less => {}
        }
        self.commit_publication(current, manifest, is_fold).await
    }

    async fn commit_publication(
        &self,
        current: ObservedCurrent,
        manifest: &mut SstManifest,
        is_fold: bool,
    ) -> Result<CurrentManifest, ManifestError> {
        let writer = self.writer;
        let store = writer.store;
        if current.value.writer_epoch != writer.authority.epoch {
            return Err(ManifestError::Fenced(writer.authority.epoch));
        }
        let previous = self.verify_base(&current, manifest).await?;
        store.verify_tables(manifest, previous.as_ref()).await?;
        let publication = Publication::new(manifest, &store.scope)?;
        writer.verify_owner().await?;
        let objects = store.env.primary_store();
        io::create_manifest(objects, &publication.path, &publication.bytes).await?;
        self.reserved.attempts.remember_created_tables(manifest);
        let next = CurrentManifest {
            manifest_version: self.reserved.version.get(),
            applied_position: manifest.applied_position,
            manifest_crc32c: Some(publication.checksum),
            ..store.updated(current.value.clone())?
        };
        // Track the attempt before checking authority, which can race with a successor.
        let attempt = self.reserved.attempts.begin();
        writer.verify_admission(is_fold).await?;
        publication
            .commit(objects, &store.current_path, &current, next, attempt)
            .await
    }

    async fn verify_base(
        &self,
        current: &ObservedCurrent,
        next: &SstManifest,
    ) -> Result<Option<SstManifest>, ManifestError> {
        if current.token != self.reserved.base.token {
            return Err(ManifestError::Conflict);
        }
        let previous = self.writer.store.read_visible(&current.value).await?;
        if next.applied_position < current.value.applied_position
            || previous
                .as_ref()
                .is_some_and(|prior| next.applied_hlc_us < prior.applied_hlc_us)
        {
            return Err(ManifestError::Invalid(
                "manifest publication regresses the applied prefix",
            ));
        }
        Ok(previous)
    }
}
