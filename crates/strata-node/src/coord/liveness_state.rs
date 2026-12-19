//! Durable heartbeat state and the incarnation floor enforced by renewal CAS.

use std::num::NonZeroU64;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectPath, ObjectStore, StoreError, VersionToken};

use crate::object_io::MetadataIo;

use super::error::{CoordError, MAX_COORD_JSON_BYTES, coord_read_range};
use super::liveness::LivenessRecord;
use super::metadata::cap_owned_partition_list;

#[derive(Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct Heartbeat {
    #[serde(flatten)]
    pub record: LivenessRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retired_through: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence_cancellations: Option<NonZeroU64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Retirement {
    node_id: String,
    retired_through: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fence_cancellations: Option<NonZeroU64>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum LivenessState {
    Heartbeat(Box<Heartbeat>),
    Retired(Retirement),
}

impl LivenessState {
    pub fn decode(node_id: &str, bytes: &[u8]) -> Result<Self, CoordError> {
        check_size(bytes.len())?;
        let state: Self = serde_json::from_slice(bytes)
            .map_err(|err| CoordError::Codec(format!("decode liveness state: {err}")))?;
        let stored_node = match &state {
            Self::Heartbeat(heartbeat) => {
                heartbeat
                    .record
                    .validate()
                    .map_err(super::error::map_decode_validation_err)?;
                &heartbeat.record.node_id
            }
            Self::Retired(retirement) => {
                if retirement.retired_through == 0 && retirement.fence_cancellations.is_none() {
                    return Err(CoordError::Codec("zero liveness retirement floor".into()));
                }
                &retirement.node_id
            }
        };
        if stored_node != node_id {
            return Err(CoordError::Codec(format!(
                "liveness state node_id {stored_node:?} does not match path {node_id:?}"
            )));
        }
        Ok(state)
    }

    pub fn encode(&mut self) -> Result<Bytes, CoordError> {
        if let Some(heartbeat) = self.heartbeat() {
            heartbeat.record.validate()?;
        }
        let mut bytes = self.encode_json()?;
        if bytes.len() > MAX_COORD_JSON_BYTES
            && let Self::Heartbeat(heartbeat) = self
            && (heartbeat.retired_through.is_some() || heartbeat.fence_cancellations.is_some())
        {
            // Ownership lists are discovery hints. Use the normal publisher limits
            // to make room for retirement on a legacy record near the size limit.
            let record = &mut heartbeat.record;
            let (degraded, degraded_truncated) =
                cap_owned_partition_list(std::mem::take(&mut record.degraded_owned));
            let (oblog, oblog_truncated) =
                cap_owned_partition_list(std::mem::take(&mut record.oblog_owned));
            record.degraded_owned = degraded;
            record.degraded_owned_truncated |= degraded_truncated;
            record.oblog_owned = oblog;
            record.oblog_owned_truncated |= oblog_truncated;
            bytes = self.encode_json()?;
        }
        check_size(bytes.len())?;
        Ok(Bytes::from(bytes))
    }

    fn encode_json(&self) -> Result<Vec<u8>, CoordError> {
        serde_json::to_vec(self)
            .map_err(|err| CoordError::Codec(format!("encode liveness state: {err}")))
    }

    pub fn heartbeat(&self) -> Option<&Heartbeat> {
        match self {
            Self::Heartbeat(heartbeat) => Some(heartbeat),
            Self::Retired(_) => None,
        }
    }

    pub fn retired_through(&self) -> u64 {
        match self {
            Self::Heartbeat(heartbeat) => heartbeat.retired_through.map_or(0, NonZeroU64::get),
            Self::Retired(retirement) => retirement.retired_through,
        }
    }

    pub fn supersedes(&self, incarnation: u64) -> bool {
        if let Some(heartbeat) = self.heartbeat() {
            if heartbeat.record.incarnation == incarnation {
                return false;
            }
            if heartbeat.record.incarnation > incarnation {
                return true;
            }
        }
        let floor = self.retired_through();
        floor != 0 && incarnation <= floor
    }

    pub fn retire(state: Option<Self>, node_id: &str, incarnation: u64) -> Self {
        let floor = state.as_ref().map_or(incarnation, |state| {
            state.retired_through().max(incarnation)
        });
        if let Some(Self::Heartbeat(mut heartbeat)) = state
            && heartbeat.record.incarnation != incarnation
        {
            // An older boot can remain live for its own partitions.
            heartbeat.retired_through = NonZeroU64::new(floor);
            return Self::Heartbeat(heartbeat);
        }
        Self::Retired(Retirement {
            node_id: node_id.to_owned(),
            retired_through: floor,
            fence_cancellations: None,
        })
    }

    /// Invalidates an outstanding retirement CAS without renewing or retiring a boot.
    pub fn cancel_retirement(state: Option<Self>, node_id: &str) -> Result<Self, CoordError> {
        let mut state = state.unwrap_or_else(|| {
            Self::Retired(Retirement {
                node_id: node_id.to_owned(),
                retired_through: 0,
                fence_cancellations: None,
            })
        });
        let revision = match &mut state {
            Self::Heartbeat(heartbeat) => &mut heartbeat.fence_cancellations,
            Self::Retired(retirement) => &mut retirement.fence_cancellations,
        };
        *revision = Some(
            revision
                .map_or(0, NonZeroU64::get)
                .checked_add(1)
                .and_then(NonZeroU64::new)
                .ok_or_else(|| CoordError::Codec("liveness fence cancellation overflow".into()))?,
        );
        Ok(state)
    }
}

pub(super) async fn read<S: ObjectStore>(
    store: &S,
    node_id: &str,
    path: &ObjectPath,
) -> Result<Option<(LivenessState, VersionToken)>, CoordError> {
    read_with_mode(store, node_id, path, MetadataIo::Direct).await
}

pub(super) async fn read_with_mode(
    store: &impl ObjectStore,
    node_id: &str,
    path: &ObjectPath,
    mode: MetadataIo,
) -> Result<Option<(LivenessState, VersionToken)>, CoordError> {
    match mode.get(store, path, Some(coord_read_range())).await {
        Ok(obj) => Ok(Some((
            LivenessState::decode(node_id, &obj.bytes)?,
            obj.token,
        ))),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn check_size(len: usize) -> Result<(), CoordError> {
    if len > MAX_COORD_JSON_BYTES {
        return Err(CoordError::Codec(format!(
            "liveness record exceeds {MAX_COORD_JSON_BYTES} bytes"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::LivenessState;

    #[test]
    fn cancelling_a_missing_heartbeat_leaves_every_incarnation_eligible() {
        let mut state = LivenessState::cancel_retirement(None, "node").unwrap();
        let encoded = state.encode().unwrap();
        let decoded = LivenessState::decode("node", &encoded).unwrap();
        assert!(decoded.heartbeat().is_none());
        assert!(!decoded.supersedes(0));
        assert!(!decoded.supersedes(1));
    }
}
