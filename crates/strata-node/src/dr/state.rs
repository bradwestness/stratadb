//! Durable per-region DR state (`dr/state.json`) and cluster generation marker
//! (`cluster/generation.json`) updated atomically via object-store CAS (`OS1`–`OS3`).

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{ObjectPath, ObjectStore, PutMode, StoreError, VersionToken};

use super::DrError;

/// Canonical object-store path storing this region's durable DR state.
pub const DR_STATE_PATH: &str = "dr/state.json";

/// Canonical object-store path storing the active cluster generation marker.
pub const CLUSTER_GENERATION_PATH: &str = "cluster/generation.json";

const MAX_DR_STATE_BYTES: usize = 64 * 1024;

/// Authoritative DR lifecycle state of a region recorded in `dr/state.json`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RegionState {
    #[default]
    Active,
    /// Region has been fenced for planned switchover or post-failover demotion; writes rejected.
    Frozen,
    /// Region is operating as a read-only cross-region replica tailing the active region.
    ReadReplica,
}

/// Durable DR state document persisted at `dr/state.json` in a region's object store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionDrState {
    pub region_id: String,
    pub role: RegionState,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_at_us: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_at_us: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_region_endpoint: Option<String>,
    #[serde(default)]
    pub reason: String,
}

/// Cluster-wide generation marker persisted at `cluster/generation.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterGenerationMarker {
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_region: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub promoted_at_us: Option<u64>,
}

/// Loads `dr/state.json` and its CAS [`VersionToken`], returning `Ok(None)` if absent.
pub async fn load_region_dr_state<S: ObjectStore>(
    store: &S,
) -> Result<Option<(RegionDrState, VersionToken)>, DrError> {
    let path = ObjectPath::parse(DR_STATE_PATH).map_err(|e| DrError::InvalidPath(e.to_string()))?;
    let obj = match store
        .get(&path, Some(0..MAX_DR_STATE_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => obj,
        Err(StoreError::NotFound(_)) => return Ok(None),
        Err(err) => return Err(DrError::Store(err)),
    };
    if obj.bytes.len() > MAX_DR_STATE_BYTES {
        return Err(DrError::InvalidOrchestration(format!(
            "{DR_STATE_PATH} exceeds {MAX_DR_STATE_BYTES} bytes"
        )));
    }
    let state: RegionDrState = serde_json::from_slice(&obj.bytes)
        .map_err(|e| DrError::InvalidOrchestration(format!("decode {DR_STATE_PATH}: {e}")))?;
    Ok(Some((state, obj.token)))
}

/// Atomically persists `state` to `dr/state.json` via `Create` (when `expected_token` is `None`)
/// or `IfMatch(token)`.
pub async fn save_region_dr_state_cas<S: ObjectStore>(
    store: &S,
    state: &RegionDrState,
    expected_token: Option<&VersionToken>,
) -> Result<VersionToken, DrError> {
    let path = ObjectPath::parse(DR_STATE_PATH).map_err(|e| DrError::InvalidPath(e.to_string()))?;
    let raw = serde_json::to_vec(state)
        .map_err(|e| DrError::InvalidOrchestration(format!("encode {DR_STATE_PATH}: {e}")))?;
    let mode = match expected_token {
        Some(tok) => PutMode::Update(tok.clone()),
        None => PutMode::Create,
    };
    let payload = Bytes::from(raw);
    match store.put(&path, payload.clone(), mode).await {
        Ok(stored) => Ok(stored.token),
        Err(err @ StoreError::Indeterminate(_)) => {
            let obj = store
                .get_for_readback(&path, Some(0..MAX_DR_STATE_BYTES as u64 + 1))
                .await
                .map_err(|_| DrError::Store(err.clone()))?;
            if obj.bytes == payload {
                Ok(obj.token)
            } else {
                Err(DrError::Store(err))
            }
        }
        Err(err) => Err(DrError::Store(err)),
    }
}

/// Loads `cluster/generation.json`, returning `Ok(None)` if absent.
pub async fn load_cluster_generation<S: ObjectStore>(
    store: &S,
) -> Result<Option<(ClusterGenerationMarker, VersionToken)>, DrError> {
    let path = ObjectPath::parse(CLUSTER_GENERATION_PATH)
        .map_err(|e| DrError::InvalidPath(e.to_string()))?;
    let obj = match store
        .get(&path, Some(0..MAX_DR_STATE_BYTES as u64 + 1))
        .await
    {
        Ok(obj) => obj,
        Err(StoreError::NotFound(_)) => return Ok(None),
        Err(err) => return Err(DrError::Store(err)),
    };
    if obj.bytes.len() > MAX_DR_STATE_BYTES {
        return Err(DrError::InvalidOrchestration(format!(
            "{CLUSTER_GENERATION_PATH} exceeds {MAX_DR_STATE_BYTES} bytes"
        )));
    }
    let marker: ClusterGenerationMarker = serde_json::from_slice(&obj.bytes).map_err(|e| {
        DrError::InvalidOrchestration(format!("decode {CLUSTER_GENERATION_PATH}: {e}"))
    })?;
    Ok(Some((marker, obj.token)))
}

/// Advances `cluster/generation.json` monotonically to `new_generation` via CAS.
pub async fn advance_cluster_generation<S: ObjectStore>(
    store: &S,
    new_generation: u64,
    promoted_region: &str,
    promoted_at_us: u64,
) -> Result<(), DrError> {
    let path = ObjectPath::parse(CLUSTER_GENERATION_PATH)
        .map_err(|e| DrError::InvalidPath(e.to_string()))?;
    let existing = load_cluster_generation(store).await?;
    let (cluster_id, mode) = match existing {
        Some((prev, tok)) => {
            if prev.generation == new_generation
                && prev.promoted_region.as_deref() == Some(promoted_region)
            {
                return Ok(());
            }
            if prev.generation >= new_generation {
                return Err(DrError::GenerationConflict {
                    current: prev.generation,
                    requested: new_generation,
                });
            }
            (prev.cluster_id, PutMode::Update(tok))
        }
        None => (None, PutMode::Create),
    };
    let next = ClusterGenerationMarker {
        generation: new_generation,
        cluster_id,
        promoted_region: Some(promoted_region.to_owned()),
        promoted_at_us: Some(promoted_at_us),
    };
    let raw = serde_json::to_vec(&next).map_err(|e| {
        DrError::InvalidOrchestration(format!("encode {CLUSTER_GENERATION_PATH}: {e}"))
    })?;
    let payload = Bytes::from(raw);
    match store.put(&path, payload.clone(), mode).await {
        Ok(_) => Ok(()),
        Err(err @ StoreError::Indeterminate(_)) => {
            let obj = store
                .get_for_readback(&path, Some(0..MAX_DR_STATE_BYTES as u64 + 1))
                .await
                .map_err(|_| DrError::Store(err.clone()))?;
            if obj.bytes == payload {
                Ok(())
            } else {
                Err(DrError::Store(err))
            }
        }
        Err(err) => Err(DrError::Store(err)),
    }
}
