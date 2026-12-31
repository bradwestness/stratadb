//! Partition head records (`partitions/{pid}/head`) with monotonic epochs,
//! structured owner history, tier/retention metadata, and conditional CAS updates (`OS1`–`OS3`).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use strata_substrate::{Epoch, ObjectPath};

use crate::doc::ArchivedJournalCutRef;

use super::error::{CoordError, parse_coord_path, validate_segment_id};
pub use super::head_store::{HeadCasOutcome, cas_update_head, create_head, load_head};
pub(crate) use super::head_transitions::validate_takeover_fence;
use super::metadata::{
    A5ArchiveMode, FreshMember, KeyRangeHex, MAX_FOLLOWERS, OwnerHistoryEntry, PartitionState,
    RetentionClass, TierProfile, validate_prev_quorum,
};
pub use super::metadata::{PrevQuorumRef, SealedRecoveryAnchor};
use super::owner_history::validate_checkpoint_ref;
use super::split_meta::{SplitIntent, SplitLineage, SplitResultMeta};

mod wire;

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
    /// Strictly monotonic revision of logical head transitions (`head_version`).
    #[serde(
        alias = "head_version",
        alias = "checkpoint_revision",
        alias = "retirement_revision",
        alias = "retirement_checkpoint_revision",
        alias = "staged_a5_revision",
        alias = "retirement_staged_a5_revision",
        alias = "shared_a5_revision",
        alias = "retirement_shared_a5_revision",
        alias = "journal_cut_revision",
        alias = "retirement_journal_cut_revision",
        alias = "journal_cut_fence_revision"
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
    /// Verified local prefix that can be reused when retrying this sealed claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_recovery_anchor: Option<Box<SealedRecoveryAnchor>>,
    /// Newest pinned journal cut evidence. Successors retain this reference and its chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_journal_cut: Option<Box<ArchivedJournalCutRef>>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_intent: Option<Box<SplitIntent>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_result: Option<Box<SplitResultMeta>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_lineage: Option<Box<SplitLineage>>,
    /// Bounded map of recent `epoch -> OwnerHistoryEntry` for archive/restore verification.
    pub owner_history: BTreeMap<u64, OwnerHistoryEntry>,
    /// Newest immutable checkpoint of epochs evicted from inline history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_checkpoint: Option<ObjectPath>,
    /// The first staged A5 epoch stored in the immutable checkpoint chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_a5_checkpoint_epoch: Option<NonZeroU64>,
    /// First epoch in which the shared archive replaced synchronous legacy A5 copies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared_a5_since_epoch: Option<NonZeroU64>,
    /// Archive takeover fence (`A6`) or an A5 recovery floor carried by reconfiguration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_fence: Option<ArchiveFenceRef>,
    /// Last activated non-degraded quorum whose replica set must be fenced and recovered
    /// before activating a successor epoch (`A1`, `I1`, `I3`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_quorum: Option<PrevQuorumRef>,
    /// Highest stateless epoch that cooperatively folded its overlay to SST and fenced itself
    /// locally before handing off ownership. Future takeovers skip `STFN`-fencing epochs at or
    /// below this watermark so live former owners' shared canonical archive streams are never
    /// poisoned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folded_handoff_epoch: Option<Epoch>,
    /// Monotonic millisecond update timestamp.
    #[serde(default)]
    pub updated_at_ms: u64,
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
            sealed_recovery_anchor: None,
            archived_journal_cut: None,
            tier_profile: TierProfile::Full,
            retention_class: RetentionClass::Standard,
            state: PartitionState::Active,
            standby: BTreeSet::new(),
            fresh_members: Vec::new(),
            followers: Vec::new(),
            range: None,
            split_intent: None,
            split_result: None,
            split_lineage: None,
            owner_history,
            history_checkpoint: None,
            staged_a5_checkpoint_epoch: None,
            shared_a5_since_epoch: None,
            archive_fence: None,
            prev_quorum: None,
            folded_handoff_epoch: None,
            updated_at_ms: 0,
        };
        head.validate()?;
        Ok(head)
    }

    /// Constructs an initial Epoch-1 head record for a stateless `object` or `memory-object`
    /// partition before barrier activation (`specs/protocol.md` §6).
    pub fn initial_stateless(
        partition_id: impl Into<String>,
        owner: impl Into<String>,
        owner_node_epoch: NonZeroU64,
        tier_profile: TierProfile,
        retention_class: RetentionClass,
        followers: Vec<String>,
        write_nonce: u64,
    ) -> Result<Self, CoordError> {
        if !matches!(
            tier_profile,
            TierProfile::Object | TierProfile::MemoryObject
        ) {
            return Err(CoordError::InvalidTransition(format!(
                "initial_stateless requires object or memory-object profile, got {tier_profile:?}"
            )));
        }
        let owner = owner.into();
        let mut head = Self::initial(
            partition_id,
            owner.clone(),
            BTreeSet::from([owner]),
            write_nonce,
        )?;
        head.owner_node_epoch = owner_node_epoch.get();
        head.owner_history.get_mut(&1).expect("epoch 1").node_epoch = owner_node_epoch.get();
        head.degraded = false;
        head.tier_profile = tier_profile;
        head.retention_class = retention_class;
        head.followers = followers;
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
        self.validate_shared_a5()?;
        if self
            .archived_journal_cut()
            .is_some_and(|cut| cut.head_revision().get() > self.revision)
        {
            return Err(CoordError::Codec(
                "journal cut cannot follow head revision".into(),
            ));
        }
        self.validate_partition_refs()
    }

    /// Reads the immutable cut reference while keeping heads without cuts compact.
    #[must_use]
    pub fn archived_journal_cut(&self) -> Option<ArchivedJournalCutRef> {
        self.archived_journal_cut.as_deref().copied()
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
        if current.a5_archive_mode.requires_shared_receipt() && !self.degraded {
            return Err(CoordError::Codec(
                "current staged archive history requires a degraded head".into(),
            ));
        }
        validate_checkpoint_ref(self)
    }

    fn validate_partition_refs(&self) -> Result<(), CoordError> {
        self.validate_sealed_recovery()?;
        if let Some(fence) = &self.archive_fence {
            validate_segment_id(&fence.survivor_node)?;
        }
        if let Some(prev) = &self.prev_quorum {
            validate_prev_quorum(prev, self.epoch)?;
        }
        if let Some(range) = &self.range {
            range.validate()?;
        }
        if let Some(intent) = &self.split_intent {
            intent.validate(&self.partition_id)?;
        }
        if let Some(result) = &self.split_result {
            result.validate(&self.partition_id)?;
        }
        if let Some(lineage) = &self.split_lineage {
            lineage.validate(&self.partition_id)?;
        }
        Ok(())
    }

    fn validate_sealed_recovery(&self) -> Result<(), CoordError> {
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
        if let Some(anchor) = &self.sealed_recovery_anchor
            && (!self.sealed_recovery_required
                || anchor.point.position.0 == 0
                || anchor.point.epoch.0 == 0
                || anchor.point.epoch >= self.epoch)
        {
            return Err(CoordError::Codec("invalid sealed recovery anchor".into()));
        }
        Ok(())
    }

    /// Single-replica heads and pending regrows carrying a shared A5 prefix need archive takeover.
    pub(super) fn requires_archive_takeover(&self) -> bool {
        self.replicas.len() == 1 || self.requires_protected_a5_recovery()
    }

    /// A stamped archive-backed head is covered only by its owner's exact incarnation.
    pub(super) fn owner_is_live(&self, live_incarnation: u64) -> bool {
        !self.requires_archive_takeover()
            || self.owner_node_epoch == 0
            || live_incarnation == self.owner_node_epoch
    }
}
