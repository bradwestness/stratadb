//! Partition head records (`partitions/{pid}/head`) with monotonic epochs,
//! structured owner history, tier/retention metadata, and conditional CAS updates (`OS1`–`OS3`).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectPath};

use crate::repl::crc32c;

use super::error::{
    CoordError, MAX_COORD_JSON_BYTES, map_decode_validation_err, parse_coord_path,
    validate_segment_id,
};
pub use super::head_store::{HeadCasOutcome, cas_update_head, create_head, load_head};
pub(crate) use super::head_transitions::validate_takeover_fence;
use super::metadata::{
    FreshMember, KeyRangeHex, MAX_FOLLOWERS, OwnerHistoryEntry, PartitionState, RetentionClass,
    TierProfile,
};
use super::owner_history::validate_checkpoint_ref;

/// Maximum number of entries retained in [`PartitionHead::owner_history`].
pub const MAX_OWNER_HISTORY: usize = 64;

/// Maximum number of active replicas permitted in [`PartitionHead::replicas`].
pub const MAX_REPLICAS: usize = 64;

/// Maximum number of learners permitted in [`PartitionHead::learners`].
pub const MAX_LEARNERS: usize = 64;

/// Maximum number of former replicas retained in [`PartitionHead::standby`].
pub const MAX_STANDBY: usize = MAX_REPLICAS;

/// Maximum number of newly placed members retained in [`PartitionHead::fresh_members`].
pub const MAX_FRESH_MEMBERS: usize = MAX_REPLICAS + MAX_LEARNERS;

const fn default_target_rf() -> u8 {
    2
}

const fn initial_generation() -> u64 {
    1
}

pub(super) const HEADS_PREFIX: &str = "partitions";

/// Object-store path for a partition's authoritative head record (`partitions/{pid}/head`).
pub fn head_path(partition_id: &str) -> Result<ObjectPath, CoordError> {
    validate_segment_id(partition_id)?;
    parse_coord_path(format!("{HEADS_PREFIX}/{partition_id}/head"))
}

/// Object-store path for a create-only archive takeover fence (`A6`).
pub fn archive_fence_path(
    partition_id: &str,
    survivor_node: &str,
    epoch: Epoch,
    next_seq: u64,
) -> Result<ObjectPath, CoordError> {
    validate_segment_id(partition_id)?;
    validate_segment_id(survivor_node)?;
    if epoch.0 == 0 {
        return Err(CoordError::InvalidTransition(
            "archive fence epoch must be >= 1".to_owned(),
        ));
    }
    parse_coord_path(format!(
        "partitions/{partition_id}/fences/{survivor_node}-e{:020}-s{next_seq:020}",
        epoch.0
    ))
}

/// Reference to a create-only archive takeover fence placed before activating a takeover epoch (`A6`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveFenceRef {
    pub survivor_node: String,
    pub next_seq: u64,
}

/// Reference to the last activated non-degraded epoch and its active replica set (`A1`, `I1`, `I3`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrevQuorumRef {
    pub epoch: Epoch,
    pub replicas: BTreeSet<String>,
}

/// Authoritative partition state stored as JSON at `partitions/{pid}/head`.
///
/// Reads legacy inline-only heads. The persisted checkpoint format requires a
/// checkpoint-aware reader (`specs/formats.md` §5.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionHead {
    pub partition_id: String,
    /// Generation of the archive namespace referenced by this head.
    #[serde(default = "initial_generation")]
    pub generation: u64,
    pub epoch: Epoch,
    /// Strictly monotonic per-CAS write revision (`head_version`) so bytes always change (`OS3`).
    #[serde(
        alias = "head_version",
        alias = "checkpoint_revision",
        alias = "retirement_revision",
        alias = "retirement_checkpoint_revision"
    )]
    pub revision: u64,
    /// Deterministic write nonce used to resolve `StoreError::Indeterminate` CAS outcomes.
    pub write_nonce: u64,
    pub owner: String,
    #[serde(default)]
    pub owner_node_epoch: u64,
    pub replicas: BTreeSet<String>,
    pub learners: BTreeSet<String>,
    #[serde(default = "default_target_rf")]
    pub target_rf: u8,
    pub degraded: bool,
    pub activated: bool,
    /// This unactivated claim must use sealed archive recovery.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed_recovery_required: bool,
    #[serde(default)]
    pub tier_profile: TierProfile,
    #[serde(default)]
    pub retention_class: RetentionClass,
    #[serde(default)]
    pub state: PartitionState,
    /// Former replicas removed during an RF shrink, prioritized for takeover and regrow.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub standby: BTreeSet<String>,
    /// Newly placed members/learners stamped with their `node_epoch` at placement.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fresh_members: Vec<FreshMember>,
    /// Warm non-quorum followers (`memory-object` profile).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub followers: Vec<String>,
    /// Partition key range `[min_key_hex, max_key_hex)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<KeyRangeHex>,
    /// Bounded map of recent `epoch -> OwnerHistoryEntry` for archive/restore verification.
    pub owner_history: BTreeMap<u64, OwnerHistoryEntry>,
    /// Newest immutable checkpoint of epochs evicted from inline history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_checkpoint: Option<ObjectPath>,
    /// Archive takeover fence (`A6`) or an A5 recovery floor carried by reconfiguration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_fence: Option<ArchiveFenceRef>,
    /// Last activated non-degraded quorum whose replica set must be fenced and recovered
    /// before activating a successor epoch (`A1`, `I1`, `I3`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_quorum: Option<PrevQuorumRef>,
    /// Monotonic millisecond update timestamp.
    #[serde(default)]
    pub updated_at_ms: u64,
}

#[derive(Deserialize)]
struct CheckpointWireFields {
    #[serde(alias = "retirement_checkpoint_revision")]
    checkpoint_revision: Option<u64>,
    history_checkpoint_crc32c: Option<u32>,
}

impl CheckpointWireFields {
    fn validate(&self, head: &PartitionHead) -> Result<(), CoordError> {
        match (
            self.checkpoint_revision,
            self.history_checkpoint_crc32c,
            head.history_checkpoint.as_ref(),
        ) {
            (None, None, None) => Ok(()),
            (Some(_), Some(checksum), Some(path)) => {
                if checksum != head.history_checksum(path)? {
                    return Err(CoordError::Codec(
                        "head owner history checkpoint checksum mismatch".into(),
                    ));
                }
                Ok(())
            }
            _ => Err(CoordError::Codec(
                "checkpointed head requires checkpoint_revision, history_checkpoint and history_checkpoint_crc32c".into(),
            )),
        }
    }
}

impl PartitionHead {
    /// Constructs an initial Epoch-1 head record before barrier activation.
    pub fn initial(
        partition_id: impl Into<String>,
        owner: impl Into<String>,
        replicas: BTreeSet<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        let partition_id = partition_id.into();
        let owner = owner.into();
        let degraded = replicas.len() == 1;
        let target_rf = u8::try_from(replicas.len().clamp(1, 3)).unwrap_or(2);
        let mut owner_history = BTreeMap::new();
        owner_history.insert(1, OwnerHistoryEntry::new(Epoch(1), owner.clone()));
        let head = Self {
            partition_id,
            generation: initial_generation(),
            epoch: Epoch(1),
            revision: 1,
            write_nonce,
            owner,
            owner_node_epoch: 0,
            replicas,
            learners: BTreeSet::new(),
            target_rf,
            degraded,
            activated: false,
            sealed_recovery_required: false,
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::Standard,
            state: PartitionState::Active,
            standby: BTreeSet::new(),
            fresh_members: Vec::new(),
            followers: Vec::new(),
            range: None,
            owner_history,
            history_checkpoint: None,
            archive_fence: None,
            prev_quorum: None,
            updated_at_ms: 0,
        };
        head.validate()?;
        Ok(head)
    }

    /// Validates all structural and protocol invariants of this head record.
    pub fn validate(&self) -> Result<(), CoordError> {
        validate_segment_id(&self.partition_id)?;
        validate_segment_id(&self.owner)?;
        if self.generation == 0 {
            return Err(CoordError::Codec("head generation must be >= 1".to_owned()));
        }
        if self.epoch.0 == 0 {
            return Err(CoordError::Codec("head epoch must be >= 1".to_owned()));
        }
        if self.revision == 0 {
            return Err(CoordError::Codec("head revision must be >= 1".to_owned()));
        }
        if !(1..=3).contains(&self.target_rf) {
            return Err(CoordError::Codec(format!(
                "head target_rf {} out of valid range 1..=3",
                self.target_rf
            )));
        }
        self.validate_membership()?;
        self.validate_owner_history()?;
        self.validate_partition_refs()
    }

    fn validate_membership(&self) -> Result<(), CoordError> {
        if self.replicas.is_empty() || self.replicas.len() > MAX_REPLICAS {
            return Err(CoordError::Codec(format!(
                "head replicas count {} out of valid range 1..={MAX_REPLICAS}",
                self.replicas.len()
            )));
        }
        if self.learners.len() > MAX_LEARNERS {
            return Err(CoordError::Codec(format!(
                "head learners exceeds bound {MAX_LEARNERS}"
            )));
        }
        if !self.replicas.contains(&self.owner) {
            return Err(CoordError::Codec(
                "head owner must be a member of replicas".to_owned(),
            ));
        }
        for replica in &self.replicas {
            validate_segment_id(replica)?;
        }
        for learner in &self.learners {
            validate_segment_id(learner)?;
            if self.replicas.contains(learner) {
                return Err(CoordError::Codec(format!(
                    "node {learner:?} cannot be both replica and learner"
                )));
            }
        }
        if matches!(
            self.tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) && self.replicas.len() != 1
        {
            return Err(CoordError::Codec(format!(
                "tier_profile {:?} requires exactly 1 replica, got {}",
                self.tier_profile,
                self.replicas.len()
            )));
        }
        let expected_degraded = match self.tier_profile {
            TierProfile::Full => self.replicas.len() == 1,
            TierProfile::Object | TierProfile::MemoryObject => false,
        };
        if self.degraded != expected_degraded {
            return Err(CoordError::Codec(format!(
                "head degraded flag ({}) inconsistent with tier_profile {:?} and {} replica(s)",
                self.degraded,
                self.tier_profile,
                self.replicas.len()
            )));
        }
        if self.standby.len() > MAX_STANDBY {
            return Err(CoordError::Codec(format!(
                "head standby exceeds bound {MAX_STANDBY}"
            )));
        }
        if self.fresh_members.len() > MAX_FRESH_MEMBERS {
            return Err(CoordError::Codec(format!(
                "head fresh_members exceeds bound {MAX_FRESH_MEMBERS}"
            )));
        }
        if self.followers.len() > MAX_FOLLOWERS {
            return Err(CoordError::Codec(format!(
                "head followers exceeds bound {MAX_FOLLOWERS}"
            )));
        }
        for node in &self.standby {
            validate_segment_id(node)?;
            if self.replicas.contains(node) {
                return Err(CoordError::Codec(format!(
                    "node {node:?} cannot be both active replica and standby"
                )));
            }
        }
        let mut seen_fresh = BTreeSet::new();
        for member in &self.fresh_members {
            member.validate()?;
            if !seen_fresh.insert(member.node_id.as_str()) {
                return Err(CoordError::Codec(format!(
                    "duplicate fresh_members entry for node {:?}",
                    member.node_id
                )));
            }
        }
        for follower in &self.followers {
            validate_segment_id(follower)?;
        }
        Ok(())
    }

    fn validate_owner_history(&self) -> Result<(), CoordError> {
        if self.owner_history.len() > MAX_OWNER_HISTORY {
            return Err(CoordError::Codec(format!(
                "owner_history exceeds bound {MAX_OWNER_HISTORY}"
            )));
        }
        for (&ep, entry) in &self.owner_history {
            if ep == 0 || ep > self.epoch.0 {
                return Err(CoordError::Codec(format!(
                    "owner_history epoch {ep} out of valid range 1..={}",
                    self.epoch.0
                )));
            }
            entry.validate(ep)?;
        }
        let Some(current) = self
            .owner_history
            .get(&self.epoch.0)
            .filter(|e| e.node_id == self.owner && e.node_epoch == self.owner_node_epoch)
        else {
            return Err(CoordError::Codec(
                "owner_history must record current epoch owner and owner_node_epoch".to_owned(),
            ));
        };
        if current.is_abandoned() {
            return Err(CoordError::Codec(
                "current owner history cannot be abandoned".into(),
            ));
        }
        if !self.activated && current.first_position.is_some() {
            return Err(CoordError::Codec(
                "unactivated head cannot record a current epoch activation barrier".to_owned(),
            ));
        }
        validate_checkpoint_ref(self)
    }

    fn validate_partition_refs(&self) -> Result<(), CoordError> {
        if self.sealed_recovery_required
            && (self.activated
                || !self.degraded
                || self.owner_node_epoch == 0
                || self.prev_quorum.is_some()
                || self.archive_fence.is_none())
        {
            return Err(CoordError::Codec(
                "sealed recovery requires a boot-stamped, unactivated A5 claim".into(),
            ));
        }
        if let Some(fence) = &self.archive_fence {
            validate_segment_id(&fence.survivor_node)?;
        }
        if let Some(prev) = &self.prev_quorum {
            validate_prev_quorum(prev, self.epoch)?;
        }
        if let Some(range) = &self.range {
            range.validate()?;
        }
        Ok(())
    }

    /// Serializes this head record to JSON bytes after validating invariants and size bounds.
    pub fn to_json_bytes(&self) -> Result<Bytes, CoordError> {
        self.validate()?;
        let bytes = if let Some(path) = &self.history_checkpoint {
            self.encode_checkpointed(path)?
        } else {
            serde_json::to_vec(self).map_err(|err| encode_head_error(&err))?
        };
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        Ok(Bytes::from(bytes))
    }

    /// Validated single-replica heads require archive-backed takeover.
    pub(super) fn requires_archive_takeover(&self) -> bool {
        self.replicas.len() == 1
    }

    /// A stamped archive-backed head is covered only by its owner's exact incarnation.
    pub(super) fn owner_is_live(&self, live_incarnation: u64) -> bool {
        !self.requires_archive_takeover()
            || self.owner_node_epoch == 0
            || live_incarnation == self.owner_node_epoch
    }

    fn encode_checkpointed(&self, checkpoint: &ObjectPath) -> Result<Vec<u8>, CoordError> {
        let serde_json::Value::Object(mut fields) =
            serde_json::to_value(self).map_err(|err| encode_head_error(&err))?
        else {
            return Err(CoordError::Codec(
                "partition head must encode as an object".into(),
            ));
        };
        // Legacy writers require revision (or head_version) to decode a head and
        // acquire its CAS token. Fence them atomically with the first spill.
        fields.insert("checkpoint_revision".into(), self.revision.into());
        fields.insert(
            "history_checkpoint_crc32c".into(),
            self.history_checksum(checkpoint)?.into(),
        );
        fields.remove("revision");
        serde_json::to_vec(&fields).map_err(|err| encode_head_error(&err))
    }

    fn history_checksum(&self, checkpoint: &ObjectPath) -> Result<u32, CoordError> {
        let bytes = serde_json::to_vec(&(checkpoint, &self.owner_history))
            .map_err(|err| encode_head_error(&err))?;
        Ok(crc32c(&bytes))
    }

    /// Decodes and validates a JSON head record with bounded payload size.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, CoordError> {
        if bytes.len() > MAX_COORD_JSON_BYTES {
            return Err(CoordError::Codec(format!(
                "partition head exceeds {MAX_COORD_JSON_BYTES} bytes"
            )));
        }
        let head: Self = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode partition head: {e}")))?;
        let wire: CheckpointWireFields = serde_json::from_slice(bytes)
            .map_err(|e| CoordError::Codec(format!("decode head checkpoint fields: {e}")))?;
        head.validate().map_err(map_decode_validation_err)?;
        wire.validate(&head)?;
        Ok(head)
    }
}

fn encode_head_error(err: &serde_json::Error) -> CoordError {
    CoordError::Codec(format!("encode partition head: {err}"))
}

fn validate_prev_quorum(prev: &PrevQuorumRef, head_epoch: Epoch) -> Result<(), CoordError> {
    if prev.epoch.0 == 0 || prev.epoch >= head_epoch {
        return Err(CoordError::Codec(format!(
            "prev_quorum epoch {} out of valid range 1..{}",
            prev.epoch.0, head_epoch.0
        )));
    }
    if prev.replicas.len() < 2 || prev.replicas.len() > MAX_REPLICAS {
        return Err(CoordError::Codec(format!(
            "prev_quorum replicas count {} out of valid range 2..={MAX_REPLICAS}",
            prev.replicas.len()
        )));
    }
    for replica in &prev.replicas {
        validate_segment_id(replica)?;
    }
    Ok(())
}
