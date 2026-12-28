//! Controller-free monotonic keyspace ID allocation via create-only claim objects
//! (`gen-{g}/keyspace_ids/{id:08}.claim`, `specs/formats.md` §5).

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_keys::KeyspaceId;
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError};

use super::error::CatalogError;
use super::{MAX_CATALOG_JSON_BYTES, parse_catalog_path, validate_keyspace_name};

const MAX_CLAIM_ATTEMPTS: usize = 128;

/// Immutable claim object binding a unique [`KeyspaceId`] to `(namespace, keyspace)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyspaceIdClaim {
    pub generation: NonZeroU64,
    pub keyspace_id: KeyspaceId,
    pub namespace: String,
    pub keyspace: String,
    pub created_at_ms: u64,
}

/// Returns the canonical path `gen-{g}/keyspace_ids/{id:08}.claim`.
pub fn claim_path(
    generation: NonZeroU64,
    keyspace_id: KeyspaceId,
) -> Result<ObjectPath, CatalogError> {
    parse_catalog_path(format!(
        "gen-{}/keyspace_ids/{:08}.claim",
        generation.get(),
        keyspace_id.get()
    ))
}

/// Returns the listing prefix `gen-{g}/keyspace_ids`.
pub fn claims_prefix(generation: NonZeroU64) -> Result<ObjectPath, CatalogError> {
    parse_catalog_path(format!("gen-{}/keyspace_ids", generation.get()))
}

/// Allocates the next free [`KeyspaceId`] for `(namespace, keyspace)` using create-only
/// claim objects (`PutMode::Create`).
///
/// If a prior interrupted creation already claimed an ID for the exact `(namespace, keyspace)`,
/// returns that existing claim idempotently instead of leaking a duplicate ID.
pub async fn claim_next_keyspace_id(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
    now_ms: u64,
) -> Result<KeyspaceIdClaim, CatalogError> {
    validate_keyspace_name(namespace, keyspace)?;
    let (existing, highest_id) =
        scan_existing_claims(store, generation, namespace, keyspace).await?;
    if let Some(claim) = existing {
        return Ok(claim);
    }

    let mut candidate = highest_id.checked_add(1).ok_or(CatalogError::IdExhausted)?;
    for _ in 0..MAX_CLAIM_ATTEMPTS {
        let ks_id = KeyspaceId::new(candidate)?;
        match try_create_claim(store, generation, ks_id, namespace, keyspace, now_ms).await? {
            ClaimAttempt::Claimed(claim) => return Ok(claim),
            ClaimAttempt::TakenByOther => {
                candidate = candidate.checked_add(1).ok_or(CatalogError::IdExhausted)?;
            }
            ClaimAttempt::RetrySame => {}
        }
    }
    Err(CatalogError::IdExhausted)
}

enum ClaimAttempt {
    Claimed(KeyspaceIdClaim),
    TakenByOther,
    RetrySame,
}

const MAX_CLAIM_LIST_PAGES: usize = 64;

async fn scan_existing_claims(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    namespace: &str,
    keyspace: &str,
) -> Result<(Option<KeyspaceIdClaim>, u32), CatalogError> {
    let prefix = claims_prefix(generation)?;
    let mut start_after: Option<ObjectPath> = None;
    let mut highest_id: u32 = 0;
    for _ in 0..MAX_CLAIM_LIST_PAGES {
        let listed = store.list(Some(&prefix), start_after.as_ref()).await?;
        if listed.is_empty() {
            break;
        }
        for meta in &listed {
            let Some(id) = parse_claim_id(&meta.path) else {
                continue;
            };
            highest_id = highest_id.max(id);
            if let Ok(existing) = read_claim(store, &meta.path).await
                && existing.namespace == namespace
                && existing.keyspace == keyspace
            {
                return Ok((Some(existing), highest_id));
            }
        }
        let next_cursor = listed.last().map(|m| m.path.clone());
        if next_cursor == start_after {
            break;
        }
        start_after = next_cursor;
    }
    Ok((None, highest_id))
}

async fn try_create_claim(
    store: &impl ObjectStore,
    generation: NonZeroU64,
    ks_id: KeyspaceId,
    namespace: &str,
    keyspace: &str,
    now_ms: u64,
) -> Result<ClaimAttempt, CatalogError> {
    let path = claim_path(generation, ks_id)?;
    let claim = KeyspaceIdClaim {
        generation,
        keyspace_id: ks_id,
        namespace: namespace.to_owned(),
        keyspace: keyspace.to_owned(),
        created_at_ms: now_ms,
    };
    let body = Bytes::from(serde_json::to_vec(&claim)?);
    match store.put(&path, body, PutMode::Create).await {
        Ok(_) => Ok(ClaimAttempt::Claimed(claim)),
        Err(
            StoreError::AlreadyExists(_)
            | StoreError::Precondition(_)
            | StoreError::Indeterminate(_),
        ) => match read_claim(store, &path).await {
            Ok(existing) if existing.namespace == namespace && existing.keyspace == keyspace => {
                Ok(ClaimAttempt::Claimed(existing))
            }
            Ok(_) => Ok(ClaimAttempt::TakenByOther),
            Err(CatalogError::Store(StoreError::NotFound(_))) => Ok(ClaimAttempt::RetrySame),
            Err(err) => Err(err),
        },
        Err(err) => Err(err.into()),
    }
}

async fn read_claim(
    store: &impl ObjectStore,
    path: &ObjectPath,
) -> Result<KeyspaceIdClaim, CatalogError> {
    let obj = store
        .get_for_readback(path, Some(0..MAX_CATALOG_JSON_BYTES as u64 + 1))
        .await?;
    if obj.bytes.len() > MAX_CATALOG_JSON_BYTES {
        return Err(CatalogError::InvalidSchema(format!(
            "keyspace claim at {path} exceeds {MAX_CATALOG_JSON_BYTES} bytes"
        )));
    }
    let claim: KeyspaceIdClaim = serde_json::from_slice(&obj.bytes)?;
    Ok(claim)
}

fn parse_claim_id(path: &ObjectPath) -> Option<u32> {
    let file = path.as_str().rsplit('/').next()?;
    let stem = file.strip_suffix(".claim")?;
    if stem.len() != 8 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse::<u32>().ok().filter(|&id| id > 0)
}
