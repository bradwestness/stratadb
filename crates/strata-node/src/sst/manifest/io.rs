//! Bounded metadata I/O and exact recovery of uncertain object-store writes.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::num::NonZeroU64;

use bytes::Bytes;
use serde::Serialize;
use serde_json::value::RawValue;
use strata_substrate::{
    LogDevice, Object, ObjectPath, ObjectStore, PutMode, StoreError, Stored, VersionToken,
};

use crate::coord::error::MAX_COORD_JSON_BYTES;
use crate::object_io::MetadataIo;
use crate::repl::crc32c;

use super::admission::JournalAdmission;
use super::attempts::{
    PublicationAttempt, PublicationAttempts, prevents_confirmation, prevents_readback,
};
use super::{
    CurrentManifest, MAX_MANIFEST_BYTES, ManifestError, ManifestScope, ManifestSnapshot,
    SstManifest,
};

// Legacy pointers can use the full coordination limit. Leave room above their
// extension payload for all known fields at their maximum serialized widths.
const MAX_CURRENT_BYTES: usize = MAX_COORD_JSON_BYTES + 512;
const CURRENT_FIELDS: &[&str] = &[
    "generation",
    "partition_id",
    "manifest_version",
    "writer_epoch",
    "applied_position",
    "updated_at_ms",
    "reserved_through",
    "manifest_crc32c",
    "write_nonce",
];

pub(in crate::sst) struct ObservedCurrent {
    pub(in crate::sst) value: CurrentManifest,
    pub(super) token: VersionToken,
    bytes: Bytes,
}

impl ObservedCurrent {
    fn new(value: CurrentManifest, token: VersionToken, bytes: Bytes) -> Self {
        Self {
            value,
            token,
            bytes,
        }
    }
}

pub(super) async fn read_current(
    store: &impl ObjectStore,
    path: &ObjectPath,
    mode: MetadataIo,
) -> Result<Option<ObservedCurrent>, ManifestError> {
    let object = match read_bytes(store, path, MAX_CURRENT_BYTES, mode).await {
        Ok(found) => found,
        Err(ManifestError::Store(StoreError::NotFound(_))) => return Ok(None),
        Err(err) => return Err(err),
    };
    decode_current(object).map(Some)
}

pub(in crate::sst) async fn load_snapshot(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    path: &ObjectPath,
    mode: MetadataIo,
) -> Result<Option<ManifestSnapshot>, ManifestError> {
    let Some(current) = read_scoped_current(store, scope, path, mode).await? else {
        return Ok(None);
    };
    let manifest = read_visible(store, scope, &current.value, mode).await?;
    Ok(Some(ManifestSnapshot {
        current: current.value,
        manifest,
    }))
}

pub(in crate::sst) async fn read_scoped_current(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    path: &ObjectPath,
    mode: MetadataIo,
) -> Result<Option<ObservedCurrent>, ManifestError> {
    let current = read_current(store, path, mode).await?;
    if current.as_ref().is_some_and(|current| {
        current.value.generation != scope.generation()
            || current.value.partition_id != scope.partition_id()
    }) {
        return Err(ManifestError::Invalid("current pointer scope mismatch"));
    }
    Ok(current)
}

pub(super) async fn read_visible(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    current: &CurrentManifest,
    mode: MetadataIo,
) -> Result<Option<SstManifest>, ManifestError> {
    let Some(version) = std::num::NonZeroU64::new(current.manifest_version) else {
        return Ok(None);
    };
    let path = scope.manifest_path(version)?;
    let (_, manifest) = read_visible_manifest(store, scope, &path, current, mode).await?;
    Ok(Some(manifest))
}

fn decode_current(object: Object) -> Result<ObservedCurrent, ManifestError> {
    let value: CurrentManifest = serde_json::from_slice(&object.bytes)?;
    value.validate()?;
    if object.bytes.len() > MAX_COORD_JSON_BYTES {
        encode_json(&current_extensions(&object.bytes)?, MAX_COORD_JSON_BYTES)?;
    }
    Ok(ObservedCurrent::new(value, object.token, object.bytes))
}

async fn read_bytes(
    store: &impl ObjectStore,
    path: &ObjectPath,
    limit: usize,
    mode: MetadataIo,
) -> Result<Object, ManifestError> {
    let range = Some(0..(limit as u64 + 1));
    let object = mode.get(store, path, range).await?;
    if object.bytes.len() > limit {
        return Err(ManifestError::TooLarge(limit));
    }
    Ok(object)
}

pub(super) async fn read_visible_manifest(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    path: &ObjectPath,
    current: &CurrentManifest,
    mode: MetadataIo,
) -> Result<(Bytes, SstManifest), ManifestError> {
    let checksum = current
        .manifest_crc32c
        .ok_or_else(|| ManifestError::Checksum(path.clone()))?;
    let (bytes, manifest) = read_bound_manifest(store, scope, path, checksum, mode).await?;
    if manifest.manifest_version.get() != current.manifest_version
        || manifest.writer_epoch > current.writer_epoch
        || manifest.applied_position != current.applied_position
    {
        return Err(ManifestError::Invalid(
            "current pointer does not match its manifest",
        ));
    }
    Ok((bytes, manifest))
}

/// Loads immutable fold metadata pinned by the version and checksum of a published manifest.
pub(crate) async fn read_manifest_checkpoint(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    version: NonZeroU64,
    checksum: u32,
) -> Result<SstManifest, ManifestError> {
    let path = scope.manifest_path(version)?;
    let (_, manifest) =
        read_bound_manifest(store, scope, &path, checksum, MetadataIo::Background).await?;
    if manifest.manifest_version != version {
        return Err(ManifestError::Invalid(
            "checkpoint manifest version mismatch",
        ));
    }
    Ok(manifest)
}

async fn read_bound_manifest(
    store: &impl ObjectStore,
    scope: &ManifestScope,
    path: &ObjectPath,
    checksum: u32,
    mode: MetadataIo,
) -> Result<(Bytes, SstManifest), ManifestError> {
    let object = read_bytes(store, path, MAX_MANIFEST_BYTES, mode).await?;
    if checksum != crc32c(&object.bytes) {
        return Err(ManifestError::Checksum(path.clone()));
    }
    let manifest: SstManifest = serde_json::from_slice(&object.bytes)?;
    manifest.validate(scope)?;
    Ok((object.bytes, manifest))
}

async fn create_manifest(
    store: &impl ObjectStore,
    path: &ObjectPath,
    bytes: &Bytes,
    mode: MetadataIo,
) -> Result<(), ManifestError> {
    let ambiguous = match mode.put(store, path, bytes.clone(), PutMode::Create).await {
        Ok(_) => return Ok(()),
        Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => false,
        Err(StoreError::Indeterminate(_)) => true,
        Err(err) => return Err(err.into()),
    };
    match mode
        .get(store, path, Some(0..(MAX_MANIFEST_BYTES as u64 + 1)))
        .await
    {
        Ok(object) if object.bytes == *bytes => Ok(()),
        Ok(_) => Err(ManifestError::ImmutableConflict(path.clone())),
        Err(err) if ambiguous && prevents_readback(&err) => {
            Err(ManifestError::Ambiguous(path.clone()))
        }
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn update_current(
    store: &impl ObjectStore,
    path: &ObjectPath,
    base: Option<&ObservedCurrent>,
    next: CurrentManifest,
    admission: JournalAdmission<'_, impl LogDevice>,
    io_mode: MetadataIo,
) -> Result<ObservedCurrent, ManifestError> {
    let bytes = encode_current(base, &next)?;
    let mode = base.map_or(PutMode::Create, |base| PutMode::Update(base.token.clone()));
    let guarded = admission.is_guarded();
    let result = admission
        .put(store, path, bytes.clone(), mode, io_mode, || {})
        .await;
    if guarded
        && matches!(
            result,
            Err(ManifestError::Store(
                StoreError::AlreadyExists(_) | StoreError::Precondition(_)
            ))
        )
    {
        return Err(ManifestError::Conflict);
    }
    resolve_current_write(store, path, next, bytes, result, io_mode).await
}

async fn resolve_current_write(
    store: &impl ObjectStore,
    path: &ObjectPath,
    next: CurrentManifest,
    bytes: Bytes,
    result: Result<Stored, ManifestError>,
    io_mode: MetadataIo,
) -> Result<ObservedCurrent, ManifestError> {
    let conditional_rejection = match result {
        Ok(stored) => return Ok(ObservedCurrent::new(next, stored.token, bytes)),
        Err(ManifestError::Store(StoreError::AlreadyExists(_) | StoreError::Precondition(_))) => {
            true
        }
        Err(ManifestError::Store(StoreError::Indeterminate(_))) => false,
        Err(err) => return Err(err),
    };
    let observed = read_bytes(store, path, MAX_CURRENT_BYTES, io_mode).await;
    match observed {
        Ok(object) if object.bytes == bytes => Ok(ObservedCurrent::new(next, object.token, bytes)),
        Ok(_) | Err(ManifestError::TooLarge(_) | ManifestError::Store(StoreError::NotFound(_)))
            if conditional_rejection =>
        {
            Err(ManifestError::Conflict)
        }
        _ => Err(ManifestError::Ambiguous(path.clone())),
    }
}

pub(super) async fn invalidate_current(
    store: &impl ObjectStore,
    path: &ObjectPath,
    base: &ObservedCurrent,
) -> Result<(), ManifestError> {
    let mut next = base.value.clone();
    next.updated_at_ms = next
        .updated_at_ms
        .checked_add(1)
        .ok_or(ManifestError::Invalid("current timestamp exhausted"))?;
    let body = encode_current(Some(base), &next)?;
    let mode = PutMode::Update(base.token.clone());
    let result = store
        .put(path, body.clone(), mode)
        .await
        .map_err(Into::into);
    resolve_current_write(store, path, next, body, result, MetadataIo::Direct)
        .await
        .map(|_| ())
}

pub(super) struct Publication<'a> {
    pub(super) manifest: &'a SstManifest,
    scope: &'a ManifestScope,
    pub(super) path: ObjectPath,
    pub(super) bytes: Bytes,
    pub(super) checksum: u32,
    io_mode: MetadataIo,
}

impl<'a> Publication<'a> {
    pub(super) fn new(
        manifest: &'a SstManifest,
        scope: &'a ManifestScope,
        io_mode: MetadataIo,
    ) -> Result<Self, ManifestError> {
        let path = scope.manifest_path(manifest.manifest_version)?;
        let bytes = encode_json(manifest, MAX_MANIFEST_BYTES)?;
        let checksum = crc32c(&bytes);
        Ok(Self {
            manifest,
            scope,
            path,
            bytes,
            checksum,
            io_mode,
        })
    }

    pub(super) async fn create(&self, store: &impl ObjectStore) -> Result<(), ManifestError> {
        create_manifest(store, &self.path, &self.bytes, self.io_mode).await
    }

    pub(super) async fn commit(
        &self,
        store: &impl ObjectStore,
        current_path: &ObjectPath,
        base: &ObservedCurrent,
        next: CurrentManifest,
        mut attempt: PublicationAttempt<'_>,
        admission: JournalAdmission<'_, impl LogDevice>,
    ) -> Result<CurrentManifest, ManifestError> {
        let bytes = encode_current(Some(base), &next)?;
        let mode = PutMode::Update(base.token.clone());
        let guarded = matches!(admission, JournalAdmission::Promised { .. });
        let result = admission
            .put(store, current_path, bytes, mode, self.io_mode, || {
                attempt.submitted();
            })
            .await;
        match result {
            Ok(_) => {
                attempt.finish().confirm(&self.bytes, &next, &self.path)?;
                Ok(next)
            }
            Err(ManifestError::Store(
                StoreError::AlreadyExists(_) | StoreError::Precondition(_),
            )) if guarded => {
                let attempts = attempt.reject();
                self.recover(store, current_path, base, attempts).await
            }
            // An unguarded provider retry can report a conflict after applying the write.
            Err(ManifestError::Store(
                StoreError::Indeterminate(_)
                | StoreError::AlreadyExists(_)
                | StoreError::Precondition(_),
            )) => {
                self.recover(store, current_path, base, attempt.finish())
                    .await
            }
            Err(error) => {
                attempt.reject();
                Err(error)
            }
        }
    }

    pub(super) async fn confirm_visible(
        &self,
        store: &impl ObjectStore,
        current: &CurrentManifest,
        attempts: &PublicationAttempts,
    ) -> Result<(), ManifestError> {
        let (bytes, _) =
            read_visible_manifest(store, self.scope, &self.path, current, self.io_mode).await?;
        if bytes != self.bytes {
            return Err(ManifestError::ImmutableConflict(self.path.clone()));
        }
        attempts.confirm(&self.bytes, current, &self.path)
    }

    async fn recover(
        &self,
        store: &impl ObjectStore,
        current_path: &ObjectPath,
        base: &ObservedCurrent,
        attempts: &PublicationAttempts,
    ) -> Result<CurrentManifest, ManifestError> {
        let version = self.manifest.manifest_version.get();
        let observed = match read_current(store, current_path, self.io_mode).await {
            Ok(observed) => observed,
            Err(error) if prevents_confirmation(&error) => None,
            Err(error) => return Err(error),
        };
        if let Some(current) = observed {
            if !self.matches_scope(&current.value) {
                return Err(ManifestError::Invalid("current pointer scope mismatch"));
            }
            if current.value.manifest_version == version {
                self.confirm_visible(store, &current.value, attempts)
                    .await?;
                return Ok(current.value);
            }
            if current.value.manifest_version < version && current.token != base.token {
                attempts.rule_out();
            }
        }
        attempts
            .without_readback(&self.bytes, &self.path, current_path)?
            .ok_or(ManifestError::Conflict)
    }

    fn matches_scope(&self, current: &CurrentManifest) -> bool {
        current.generation == self.manifest.generation
            && current.partition_id == self.manifest.partition_id
    }
}

fn current_extensions(bytes: &[u8]) -> Result<BTreeMap<String, &RawValue>, ManifestError> {
    // Retain extension values without interpreting their JSON or rounding numbers.
    let mut fields: BTreeMap<String, &RawValue> = serde_json::from_slice(bytes)?;
    fields.retain(|name, _| !CURRENT_FIELDS.contains(&name.as_str()));
    Ok(fields)
}

fn encode_current(
    base: Option<&ObservedCurrent>,
    next: &CurrentManifest,
) -> Result<Bytes, ManifestError> {
    next.validate()?;
    let bytes = encode_json(next, MAX_COORD_JSON_BYTES)?;
    let Some(base) = base else {
        return Ok(bytes);
    };
    let mut fields = current_extensions(&base.bytes)?;
    fields.extend(serde_json::from_slice::<BTreeMap<String, &RawValue>>(
        &bytes,
    )?);
    encode_json(&fields, MAX_CURRENT_BYTES)
}

pub(super) fn encode_json(value: &impl Serialize, limit: usize) -> Result<Bytes, ManifestError> {
    let mut buffer = BoundedBuffer {
        bytes: Vec::new(),
        limit,
        overflow: false,
    };
    let result = serde_json::to_writer(&mut buffer, value);
    if buffer.overflow {
        return Err(ManifestError::TooLarge(limit));
    }
    result?;
    Ok(Bytes::from(buffer.bytes))
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    overflow: bool,
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.overflow = true;
            return Err(io::Error::other("base-store JSON exceeds its size limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
