//! Durable boot identities independent of replaceable node heartbeats.

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectStore, PutMode, StoreError, WallTime};

use crate::repl::crc32c;

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, coord_read_range, parse_coord_path, validate_segment_id,
};
use super::head::{HEADS_PREFIX, load_head};
use super::liveness::read_previous_liveness_incarnation;
use super::owner_history::max_owner_incarnation;

#[derive(Serialize, Deserialize)]
struct Reservation {
    node_epoch: NonZeroU64,
    checksum_crc32c: u32,
}

impl Reservation {
    fn new(node_id: &str, node_epoch: NonZeroU64) -> Self {
        Self {
            node_epoch,
            checksum_crc32c: crc32c(format!("{node_id}:{node_epoch}").as_bytes()),
        }
    }

    fn decode(node_id: &str, bytes: &[u8]) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(
                "boot incarnation record is too large".into(),
            ));
        }
        let reservation: Self = serde_json::from_slice(bytes)
            .map_err(|err| CoordError::Codec(format!("decode boot incarnation: {err}")))?;
        if reservation.checksum_crc32c != Self::new(node_id, reservation.node_epoch).checksum_crc32c
        {
            return Err(CoordError::Codec(
                "boot incarnation checksum mismatch".into(),
            ));
        }
        Ok(reservation)
    }
}

/// Reserves a unique boot incarnation before publishing liveness or acting as an owner.
///
/// The first reservation takes the maximum of retained ownership evidence and any
/// liveness incarnation hint. Subsequent boots advance the durable reservation.
/// Keep the reservation for as long as the node ID can be reused.
pub async fn reserve_boot_incarnation<S: ObjectStore>(
    store: &S,
    node_id: &str,
    wall: WallTime,
) -> Result<NonZeroU64, CoordError> {
    validate_segment_id(node_id)?;
    let path = parse_coord_path(format!("cluster/node-incarnations/{node_id}"))?;
    let heartbeat = read_previous_liveness_incarnation(store, node_id).await?;
    for _ in 0..8 {
        let (previous, mode) = match store.get(&path, Some(coord_read_range())).await {
            Ok(obj) => (
                Reservation::decode(node_id, &obj.bytes)?.node_epoch.get(),
                PutMode::Update(obj.token),
            ),
            Err(StoreError::NotFound(_)) => {
                (migration_floor(store, node_id).await?, PutMode::Create)
            }
            Err(err) => return Err(err.into()),
        };
        let minimum = previous.max(heartbeat).checked_add(1).ok_or_else(|| {
            CoordError::InvalidTransition(format!("boot incarnation overflow for node {node_id:?}"))
        })?;
        let epoch = NonZeroU64::new(minimum.max(wall.0)).unwrap_or(NonZeroU64::MIN);
        let body = serde_json::to_vec(&Reservation::new(node_id, epoch))
            .map(Bytes::from)
            .map_err(|err| CoordError::Codec(format!("encode boot incarnation: {err}")))?;
        match store.put(&path, body, mode).await {
            Ok(_) => return Ok(epoch),
            Err(StoreError::AlreadyExists(_) | StoreError::Precondition(_)) => {}
            // A competing boot can write identical bytes. Only a confirmed CAS
            // grants an incarnation, so a later boot must reserve again.
            Err(StoreError::Indeterminate(msg)) => return Err(CoordError::AmbiguousWrite(msg)),
            Err(err) => return Err(err.into()),
        }
    }
    Err(CoordError::InvalidTransition(format!(
        "boot incarnation reservation contention for node {node_id:?}"
    )))
}

async fn migration_floor<S: ObjectStore>(store: &S, node_id: &str) -> Result<u64, CoordError> {
    let prefix = parse_coord_path(HEADS_PREFIX.into())?;
    let mut maximum = 0;
    for child in store.list_child_prefixes(&prefix).await? {
        let (_, partition_id) = child
            .as_str()
            .split_once('/')
            .ok_or_else(|| CoordError::Codec(format!("invalid partition prefix {child}")))?;
        let head = match load_head(store, partition_id).await {
            Ok((head, _)) => head,
            Err(CoordError::HeadNotFound(_)) => continue,
            Err(err) => return Err(err),
        };
        maximum = maximum.max(max_owner_incarnation(store, &head, node_id).await?);
        for placement in head
            .fresh_members
            .iter()
            .filter(|entry| entry.node_id == node_id)
        {
            maximum = maximum.max(placement.node_epoch);
        }
    }
    Ok(maximum)
}
