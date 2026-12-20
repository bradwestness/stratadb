//! Serializes boot retirement and physical stream sealing with head transitions.

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Object, ObjectStore, PutMode, StoreError, VersionToken};

use crate::archive::StreamFenceIntent;

use super::error::{CoordError, MAX_COORD_JSON_BYTES};
use super::head::{PartitionHead, head_path};
use super::head_store::load_head_record;
use super::liveness_tracker::{RetirementCas, RetirementIntent};

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct HeadRetirement {
    // The head itself is unchanged. Keep the token exposed to callers stable
    // while using the real object version for every conditional head write.
    head_token: VersionToken,
    serial: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    intent: Option<RetirementIntent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stream_fence: Option<StreamFenceIntent>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    owner_stream_sealed: bool,
}

#[derive(Deserialize)]
struct HeadRecordFields {
    boot_retirement: Option<HeadRetirement>,
    retirement_revision: Option<u64>,
    retirement_checkpoint_revision: Option<u64>,
    retirement_staged_a5_revision: Option<u64>,
    retirement_shared_a5_revision: Option<u64>,
    retirement_journal_cut_revision: Option<u64>,
}

pub(super) struct HeadRecord {
    pub head: PartitionHead,
    pub physical_token: VersionToken,
    pub retirement: Option<HeadRetirement>,
    pub journal_cut_fence_serial: Option<NonZeroU64>,
}

impl HeadRecord {
    pub fn decode(object: Object) -> Result<Self, CoordError> {
        let (head, journal_cut_fence_serial) =
            PartitionHead::decode_with_fence_serial(&object.bytes)?;
        let fields: HeadRecordFields = serde_json::from_slice(&object.bytes)
            .map_err(|err| CoordError::Codec(format!("decode head record fields: {err}")))?;
        let marked = fields
            .retirement_revision
            .or(fields.retirement_checkpoint_revision)
            .or(fields.retirement_staged_a5_revision)
            .or(fields.retirement_shared_a5_revision)
            .or(fields.retirement_journal_cut_revision)
            .is_some();
        if marked != fields.boot_retirement.is_some() {
            return Err(CoordError::Codec(
                "incomplete head retirement intent".into(),
            ));
        }
        if fields.boot_retirement.as_ref().is_some_and(|retirement| {
            retirement.intent.is_some() == retirement.stream_fence.is_some()
        }) {
            return Err(CoordError::Codec("invalid head retirement phase".into()));
        }
        Ok(Self {
            head,
            physical_token: object.token,
            retirement: fields.boot_retirement,
            journal_cut_fence_serial,
        })
    }

    pub fn token(&self) -> &VersionToken {
        self.retirement
            .as_ref()
            .map_or(&self.physical_token, |retirement| &retirement.head_token)
    }

    pub async fn before_update(
        &self,
        store: &impl ObjectStore,
        next: &PartitionHead,
    ) -> Result<(), CoordError> {
        if let Some(prior) = &self.retirement {
            let keeps_owner_boot = next.owner == self.head.owner
                && next.owner_node_epoch == self.head.owner_node_epoch;
            let sealed = prior.resolve(store, &self.head).await?;
            if (prior.owner_stream_sealed && keeps_owner_boot)
                || (sealed
                    && prior
                        .stream_fence
                        .as_ref()
                        .is_some_and(|slot| slot.targets_owner(next)))
            {
                return Err(CoordError::InvalidTransition(format!(
                    "archive stream for owner {:?} boot {} is fenced",
                    next.owner, next.owner_node_epoch
                )));
            }
        }
        Ok(())
    }

    async fn reserve<R: From<CoordError>>(
        &self,
        store: &impl ObjectStore,
        intent: Option<RetirementIntent>,
        stream_fence: Option<StreamFenceIntent>,
        admit: impl AsyncFnOnce() -> Result<(), R>,
    ) -> Result<bool, R> {
        let (serial, owner_stream_sealed) = if let Some(prior) = &self.retirement {
            let sealed = prior.resolve(store, &self.head).await?;
            let owner_stream_sealed = prior.owner_stream_sealed
                || (sealed
                    && prior
                        .stream_fence
                        .as_ref()
                        .is_some_and(|slot| slot.targets_owner(&self.head)));
            let serial = prior
                .serial
                .checked_add(1)
                .ok_or_else(|| CoordError::Codec("head retirement serial overflow".into()))?;
            (serial, owner_stream_sealed)
        } else {
            (1, false)
        };
        let retirement = HeadRetirement {
            head_token: self.token().clone(),
            serial,
            intent,
            stream_fence,
            owner_stream_sealed,
        };
        let path = head_path(&self.head.partition_id)?;
        let body = retirement.encode(&self.head)?;
        admit().await?;
        match store
            .put(&path, body, PutMode::Update(self.physical_token.clone()))
            .await
        {
            Ok(_) => Ok(true),
            Err(StoreError::Precondition(_)) => Ok(false),
            // The caller may act on a reservation only after a successful CAS or
            // after loading the exact intent again.
            Err(StoreError::Indeterminate(message)) => {
                Err(CoordError::AmbiguousWrite(message).into())
            }
            Err(err) => Err(CoordError::from(err).into()),
        }
    }
}

impl HeadRetirement {
    async fn resolve(
        &self,
        store: &impl ObjectStore,
        head: &PartitionHead,
    ) -> Result<bool, CoordError> {
        if let Some(slot) = &self.stream_fence {
            return slot.finish(store, head).await;
        }
        if let Some(intent) = &self.intent {
            intent.cancel(store).await?;
        }
        Ok(false)
    }

    fn encode(&self, head: &PartitionHead) -> Result<Bytes, CoordError> {
        let body = head.to_json_bytes()?;
        let mut fields: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(&body)
            .map_err(|err| CoordError::Codec(format!("decode head for retirement: {err}")))?;
        let intent = serde_json::to_value(self)
            .map_err(|err| CoordError::Codec(format!("encode retirement intent: {err}")))?;
        fields.insert("boot_retirement".into(), intent);
        // Readers unaware of the intent must fail closed before acquiring its CAS token.
        for (old, new) in [
            ("revision", "retirement_revision"),
            ("checkpoint_revision", "retirement_checkpoint_revision"),
            ("staged_a5_revision", "retirement_staged_a5_revision"),
            ("shared_a5_revision", "retirement_shared_a5_revision"),
            ("journal_cut_revision", "retirement_journal_cut_revision"),
        ] {
            if let Some(revision) = fields.remove(old) {
                fields.insert(new.into(), revision);
            }
        }
        let bytes = serde_json::to_vec(&fields)
            .map_err(|err| CoordError::Codec(format!("encode head retirement: {err}")))?;
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(
                "head with retirement intent exceeds size limit".into(),
            ));
        }
        Ok(Bytes::from(bytes))
    }
}

impl RetirementCas {
    /// Reserves retirement with a CAS against the exact pinned head. The intent
    /// remains on that head until the next transition, so a cancelled caller or
    /// an ambiguous response leaves enough evidence to retry or abort safely.
    pub(crate) async fn reserve<R: From<CoordError>>(
        &self,
        store: &impl ObjectStore,
        partition_id: &str,
        expected: &VersionToken,
        admit: impl FnOnce() -> Result<(), CoordError>,
        check_authority: impl AsyncFnOnce() -> Result<(), R>,
    ) -> Result<bool, R> {
        let record = load_head_record(store, partition_id).await?;
        if record.token() != expected {
            return Ok(false);
        }
        admit()?;
        if record
            .retirement
            .as_ref()
            .and_then(|prior| prior.intent.as_ref())
            == Some(&self.intent)
        {
            check_authority().await?;
            return Ok(true);
        }
        record
            .reserve(store, Some(self.intent.clone()), None, check_authority)
            .await
    }
}

/// Publishes the exact create after boot retirement is durable. Competing head writers
/// either win the head CAS first or resolve this create before they can commit.
pub(crate) async fn reserve_stream_fence<R: From<CoordError>>(
    store: &impl ObjectStore,
    partition_id: &str,
    expected: &VersionToken,
    slot: StreamFenceIntent,
    admit: impl AsyncFnOnce() -> Result<(), R>,
) -> Result<Option<StreamFenceIntent>, R> {
    let record = load_head_record(store, partition_id).await?;
    if record.token() != expected {
        return Ok(None);
    }
    if let Some(prior) = record
        .retirement
        .as_ref()
        .and_then(|prior| prior.stream_fence.as_ref())
        && prior.same_slot(&slot)
    {
        // The exact create was already reserved. Finish it even if admission closes.
        return Ok(Some(prior.clone()));
    }
    Ok(record
        .reserve(store, None, Some(slot.clone()), admit)
        .await?
        .then_some(slot))
}
